#!/usr/bin/env python
#
#    Pure python p7zr implementation
#
#    This library is free software; you can redistribute it and/or
#    modify it under the terms of the GNU Lesser General Public
#    License as published by the Free Software Foundation; either
#    version 2.1 of the License, or (at your option) any later version.
#
#    This library is distributed in the hope that it will be useful,
#    but WITHOUT ANY WARRANTY; without even the implied warranty of
#    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
#    Lesser General Public License for more details.
#
#    You should have received a copy of the GNU Lesser General Public
#    License along with this library; if not, write to the Free Software
#    Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301  USA
"""Explicit byte quotas for archive extraction.

The 7z header declares member sizes, but those metadata values must not be
trusted as a compression-bomb boundary: a small archive can decode into a
very large payload, and solid archives decode (and discard) every preceding
member before reaching a requested file.  This module implements three
independent, enforced budgets that are counted from the actual decoder
output and the actual writes handed to destination objects:

* ``max_member_bytes`` -- bytes delivered to any single output member;
  repeated ``write`` calls accumulate on the same counter and never reset;
* ``max_total_bytes`` -- bytes delivered to all output members for one
  extraction run (regular files on disk and custom ``WriterFactory``
  products share the same accounting);
* ``max_decoded_bytes`` -- cumulative bytes produced by the decoder,
  including bytes decoded for members that are filtered out or skipped while
  walking a solid folder (those bytes are discarded but still consume the
  budget).

All counters are guarded by a lock so that the parallel folder workers used
by :meth:`py7zr.SevenZipFile.extractall` claim the shared budgets atomically.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Mapping

from py7zr.exceptions import QuotaExceededError

__all__ = [
    "SCOPE_MEMBER",
    "SCOPE_TOTAL",
    "SCOPE_DECODED",
    "QuotaLimits",
    "QuotaStats",
    "Quota",
    "ExtractionQuota",
    "QuotaManager",
    "QuotaConfig",
    "ExtractionQuotaManager",
    "ExtractionQuotaConfig",
    "coerce_quota",
    "validate_budget",
]

#: Violation scope: a single output member crossed its per-member budget.
SCOPE_MEMBER = "member"
#: Violation scope: the whole extraction's delivered-byte budget was crossed.
SCOPE_TOTAL = "total"
#: Violation scope: the cumulative decoded-byte budget was crossed.
SCOPE_DECODED = "decoded"

#: Accepted mapping keys for each budget, including ``max_extract_size``-style
#: and shorter aliases used by callers.
_MEMBER_KEYS = (
    "max_member_bytes",
    "max_member_size",
    "max_per_member_bytes",
    "max_per_member_size",
    "max_file_bytes",
    "max_file_size",
    "member_bytes",
    "member",
)
_TOTAL_KEYS = (
    "max_total_bytes",
    "max_total_size",
    "max_delivered_bytes",
    "max_delivered_size",
    "max_output_bytes",
    "max_output_size",
    "total_bytes",
    "total",
)
_DECODED_KEYS = (
    "max_decoded_bytes",
    "max_decoded_size",
    "max_decompressed_bytes",
    "max_decompressed_size",
    "decoded_bytes",
    "decoded",
)


def validate_budget(value: Any, name: str) -> int | None:
    """Validate a quota budget.

    Budgets must be ``None`` (unlimited) or a non-negative ``int``.  ``bool``
    is explicitly rejected even though ``bool`` is a subclass of ``int``:
    ``True`` would silently mean one byte and ``False`` zero bytes.
    """
    if value is None:
        return None
    # bool must be checked before int because isinstance(True, int) is True.
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be a non-negative integer or None; got {type(value).__name__}: {value!r}")
    if value < 0:
        raise ValueError(f"{name} must be non-negative; got {value}")
    return value


@dataclass(frozen=True)
class QuotaLimits:
    """Immutable description of the three extraction byte budgets.

    A budget of ``0`` means no bytes of that kind are allowed.  ``None`` means
    the budget is unlimited.
    """

    max_member_bytes: int | None = None
    max_total_bytes: int | None = None
    max_decoded_bytes: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "max_member_bytes", validate_budget(self.max_member_bytes, "max_member_bytes"))
        object.__setattr__(self, "max_total_bytes", validate_budget(self.max_total_bytes, "max_total_bytes"))
        object.__setattr__(self, "max_decoded_bytes", validate_budget(self.max_decoded_bytes, "max_decoded_bytes"))

    @property
    def is_unlimited(self) -> bool:
        return self.max_member_bytes is None and self.max_total_bytes is None and self.max_decoded_bytes is None

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any]) -> QuotaLimits:
        """Build limits from a mapping using the accepted key aliases."""

        def pick(keys: tuple[str, ...]) -> Any:
            for key in keys:
                if key in data and data[key] is not None:
                    return data[key]
            return None

        return cls(
            max_member_bytes=pick(_MEMBER_KEYS),
            max_total_bytes=pick(_TOTAL_KEYS),
            max_decoded_bytes=pick(_DECODED_KEYS),
        )

    @classmethod
    def coerce(cls, value: Any) -> QuotaLimits | None:
        """Coerce a user-supplied quota specification into :class:`QuotaLimits`.

        Accepts ``None``, a :class:`QuotaLimits`, a :class:`Quota` manager
        (its limits are taken), a mapping with the documented keys, or a
        ``(member, total, decoded)`` tuple/list.
        """
        if value is None:
            return None
        if isinstance(value, QuotaLimits):
            return value
        if isinstance(value, Quota):
            return value.limits
        if isinstance(value, Mapping):
            return cls.from_mapping(value)
        if isinstance(value, (tuple, list)):
            if len(value) != 3:
                raise TypeError(
                    f"quota tuple must be (max_member_bytes, max_total_bytes, max_decoded_bytes); got {len(value)} elements"
                )
            return cls(value[0], value[1], value[2])
        raise TypeError(
            f"quota must be a QuotaLimits, Quota, mapping, or a (member, total, decoded) tuple; got {type(value).__name__}"
        )

    def with_overrides(
        self,
        *,
        max_member_bytes: Any = None,
        max_total_bytes: Any = None,
        max_decoded_bytes: Any = None,
        replace: bool = False,
    ) -> QuotaLimits:
        """Return a copy with explicit keyword budgets applied.

        When *replace* is false (the default), ``None`` overrides leave the
        existing limit untouched; a non-``None`` value always replaces it.
        """
        member = max_member_bytes if (replace or max_member_bytes is not None) else self.max_member_bytes
        total = max_total_bytes if (replace or max_total_bytes is not None) else self.max_total_bytes
        decoded = max_decoded_bytes if (replace or max_decoded_bytes is not None) else self.max_decoded_bytes
        return QuotaLimits(
            max_member_bytes=member,
            max_total_bytes=total,
            max_decoded_bytes=decoded,
        )


@dataclass
class QuotaStats:
    """Consumption counters for one extraction run.

    ``member_bytes`` maps the archive member name to the number of delivered
    bytes accounted for that member.  Counters are committed only for chunks
    that pass the budgets; the chunk that triggers a violation is not
    included in the committed totals (its size is reported on the raised
    :class:`QuotaExceededError` as ``requested``).
    """

    decoded_bytes: int = 0
    delivered_bytes: int = 0
    member_bytes: dict[str, int] = field(default_factory=dict)

    def snapshot(self) -> QuotaStats:
        """Return an independent deep-ish copy of the statistics."""
        return QuotaStats(
            decoded_bytes=self.decoded_bytes,
            delivered_bytes=self.delivered_bytes,
            member_bytes=dict(self.member_bytes),
        )

    def as_dict(self) -> dict[str, Any]:
        """Return a JSON-friendly representation of the statistics."""
        return {
            "decoded_bytes": self.decoded_bytes,
            "delivered_bytes": self.delivered_bytes,
            "member_bytes": dict(self.member_bytes),
        }

    @property
    def total_bytes(self) -> int:
        """Alias for :attr:`delivered_bytes` (whole-run delivered total)."""
        return self.delivered_bytes

    @property
    def delivered(self) -> int:
        """Alias for :attr:`delivered_bytes`."""
        return self.delivered_bytes

    @property
    def decoded(self) -> int:
        """Alias for :attr:`decoded_bytes`."""
        return self.decoded_bytes

    def __str__(self) -> str:
        members = ", ".join(f"{name}={size}" for name, size in sorted(self.member_bytes.items()))
        return (
            f"QuotaStats(decoded_bytes={self.decoded_bytes}, "
            f"delivered_bytes={self.delivered_bytes}, member_bytes={{ {members} }})"
        )


class Quota:
    """Thread-safe runtime enforcer and consumption tracker for one run.

    Create one instance per extraction (or pass a shared instance to several
    runs if the caller wants aggregated accounting) and assign it to
    :attr:`py7zr.py7zr.Worker.quota`.  Worker threads call
    :meth:`claim_decoded` and :meth:`claim_delivery`; each check-and-commit
    pair is atomic under an internal lock, so parallel folder workers can
    compete for the remaining budget without overshooting.
    """

    def __init__(
        self,
        max_member_bytes: int | None = None,
        max_total_bytes: int | None = None,
        max_decoded_bytes: int | None = None,
        max_member_size: int | None = None,
        max_total_size: int | None = None,
        max_decoded_size: int | None = None,
        *,
        limits: QuotaLimits | Mapping[str, Any] | tuple[Any, ...] | None = None,
    ) -> None:
        # ``*_size`` are readability aliases matching the historical
        # ``max_extract_size`` naming; the explicit ``*_bytes`` form wins.
        max_member_bytes = max_member_bytes if max_member_bytes is not None else max_member_size
        max_total_bytes = max_total_bytes if max_total_bytes is not None else max_total_size
        max_decoded_bytes = max_decoded_bytes if max_decoded_bytes is not None else max_decoded_size
        if limits is not None and any(value is not None for value in (max_member_bytes, max_total_bytes, max_decoded_bytes)):
            raise TypeError("pass either limits= or the individual budget arguments, not both")
        if limits is not None:
            self.limits: QuotaLimits = QuotaLimits.coerce(limits) or QuotaLimits()
        else:
            self.limits = QuotaLimits(
                max_member_bytes=max_member_bytes,
                max_total_bytes=max_total_bytes,
                max_decoded_bytes=max_decoded_bytes,
            )
        self._lock = threading.RLock()
        self._decoded_bytes = 0
        self._delivered_bytes = 0
        # Member identity is the stable archive file id (int); names are kept
        # for reporting and for the stats mapping.
        self._member_bytes: dict[int, int] = {}
        self._member_names: dict[int, str] = {}

    @property
    def stats(self) -> QuotaStats:
        """A consistent snapshot of the current consumption statistics."""
        with self._lock:
            return self._snapshot_locked()

    def snapshot(self) -> QuotaStats:
        return self.stats

    def reset(self) -> None:
        """Reset all consumption counters while keeping the limits."""
        with self._lock:
            self._decoded_bytes = 0
            self._delivered_bytes = 0
            self._member_bytes.clear()
            self._member_names.clear()

    def consumed(self, scope: str) -> int:
        """Return the committed consumption for ``scope``."""
        with self._lock:
            if scope == SCOPE_DECODED:
                return self._decoded_bytes
            if scope == SCOPE_TOTAL:
                return self._delivered_bytes
            raise ValueError(f"unknown quota scope: {scope!r}")

    def member_consumed(self, member_id: int) -> int:
        with self._lock:
            return self._member_bytes.get(member_id, 0)

    def claim_decoded(
        self,
        num_bytes: int,
        member_id: int | None = None,
        member_name: str | None = None,
    ) -> int:
        """Account ``num_bytes`` of actual decoder output against the decoded budget.

        Raises :class:`QuotaExceededError` *before* committing when the chunk
        would cross ``max_decoded_bytes``.  Returns the new cumulative decoded
        count on success.
        """
        chunk = _chunk_size(num_bytes)
        with self._lock:
            limit = self.limits.max_decoded_bytes
            if limit is not None and self._decoded_bytes + chunk > limit:
                self._raise(SCOPE_DECODED, limit, self._decoded_bytes, chunk, member_name)
            self._decoded_bytes += chunk
            if member_id is not None and member_name is not None:
                self._member_names.setdefault(member_id, member_name)
            return self._decoded_bytes

    def claim_delivery(
        self,
        member_id: int | None,
        member_name: str | None,
        num_bytes: int,
    ) -> tuple[int, int]:
        """Atomically claim ``num_bytes`` for one member and the whole run.

        Checks the per-member budget first and then the total delivered
        budget.  On success both counters are committed and the method returns
        ``(member_total, run_total)``.  On violation a
        :class:`QuotaExceededError` is raised and no counter is changed; the
        caller must therefore not perform the destination ``write``.
        """
        chunk = _chunk_size(num_bytes)
        with self._lock:
            member_used = self._member_bytes.get(member_id, 0) if member_id is not None else 0
            member_limit = self.limits.max_member_bytes
            if member_limit is not None and member_used + chunk > member_limit:
                self._raise(SCOPE_MEMBER, member_limit, member_used, chunk, member_name)
            total_limit = self.limits.max_total_bytes
            if total_limit is not None and self._delivered_bytes + chunk > total_limit:
                self._raise(SCOPE_TOTAL, total_limit, self._delivered_bytes, chunk, member_name)
            if member_id is not None:
                self._member_bytes[member_id] = member_used + chunk
                if member_name is not None:
                    self._member_names[member_id] = member_name
            self._delivered_bytes += chunk
            member_total = self._member_bytes.get(member_id, 0) if member_id is not None else self._delivered_bytes
            return member_total, self._delivered_bytes

    def _snapshot_locked(self) -> QuotaStats:
        member_bytes: dict[str, int] = {}
        for member_id, count in self._member_bytes.items():
            name = self._member_names.get(member_id) or f"member-{member_id}"
            member_bytes[name] = member_bytes.get(name, 0) + count
        return QuotaStats(
            decoded_bytes=self._decoded_bytes,
            delivered_bytes=self._delivered_bytes,
            member_bytes=member_bytes,
        )

    def _raise(
        self,
        scope: str,
        limit: int,
        consumed: int,
        requested: int,
        member_name: str | None,
    ) -> None:
        stats = self._snapshot_locked()
        raise QuotaExceededError(
            scope=scope,
            limit=limit,
            consumed=consumed,
            requested=requested,
            member=member_name,
            stats=stats,
        )

    # multiprocessing extraction (SevenZipFile(mp=True)) pickles the Worker;
    # a threading lock is not picklable, so drop and recreate it.  Counters
    # are per-process in that mode just like the previous racy total; the
    # default thread-based parallel extraction shares this instance.
    def __getstate__(self) -> dict[str, Any]:
        state = self.__dict__.copy()
        state["_lock"] = None
        return state

    def __setstate__(self, state: Mapping[str, Any]) -> None:
        self.__dict__.update(state)
        self._lock = threading.RLock()

    def __repr__(self) -> str:
        return f"Quota(limits={self.limits!r}, stats={self.stats!r})"


#: Readability aliases for callers that prefer the "extraction quota" or
#: "quota manager/config" naming.
ExtractionQuota = Quota
QuotaManager = Quota
ExtractionQuotaManager = Quota
QuotaConfig = QuotaLimits
ExtractionQuotaConfig = QuotaLimits


def _chunk_size(num_bytes: Any) -> int:
    if isinstance(num_bytes, bool) or not isinstance(num_bytes, int):
        raise TypeError(f"chunk size must be an int; got {type(num_bytes).__name__}")
    if num_bytes < 0:
        raise ValueError(f"chunk size must be non-negative; got {num_bytes}")
    return num_bytes


def coerce_quota(
    spec: Any = None,
    *,
    max_member_bytes: Any = None,
    max_total_bytes: Any = None,
    max_decoded_bytes: Any = None,
    legacy_max_extract_size: int | None = None,
) -> Quota | None:
    """Resolve user-supplied quota arguments into a ready-to-use :class:`Quota`.

    *spec* is the ``quota=`` argument (a :class:`Quota` manager,
    :class:`QuotaLimits`, mapping, tuple, or ``None``).  The explicit keyword
    budgets override the corresponding values from *spec* when provided.
    *legacy_max_extract_size* preserves the pre-existing
    ``SevenZipFile(max_extract_size=...)`` behavior by mapping it to the
    decoded-byte budget when no decoded budget was given.

    Returns ``None`` when every budget is unlimited, so callers can skip all
    accounting overhead.  A :class:`Quota` instance passed as *spec* is
    returned as-is when no overriding keyword budgets are supplied, allowing
    the caller to own and inspect the same manager.
    """
    explicit = any(value is not None for value in (max_member_bytes, max_total_bytes, max_decoded_bytes))
    if isinstance(spec, Quota) and not explicit:
        return spec

    limits = QuotaLimits.coerce(spec) if spec is not None else QuotaLimits()
    if limits is None:  # pragma: no cover - coerce returns QuotaLimits for non-None spec
        limits = QuotaLimits()
    limits = limits.with_overrides(
        max_member_bytes=max_member_bytes,
        max_total_bytes=max_total_bytes,
        max_decoded_bytes=max_decoded_bytes,
    )
    if limits.max_decoded_bytes is None and legacy_max_extract_size is not None:
        limits = QuotaLimits(
            max_member_bytes=limits.max_member_bytes,
            max_total_bytes=limits.max_total_bytes,
            max_decoded_bytes=validate_budget(legacy_max_extract_size, "max_extract_size"),
        )
    if limits.is_unlimited:
        return None
    return Quota(limits=limits)
