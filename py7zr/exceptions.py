#
# p7zr library
#
# Copyright (c) 2019 Hiroshi Miura <miurahr@linux.com>
# Copyright (c) 2004-2015 by Joachim Bauch, mail@joachim-bauch.de
# 7-Zip Copyright (C) 1999-2010 Igor Pavlov
# LZMA SDK Copyright (C) 1999-2010 Igor Pavlov
#
# This library is free software; you can redistribute it and/or
# modify it under the terms of the GNU Lesser General Public
# License as published by the Free Software Foundation; either
# version 2.1 of the License, or (at your option) any later version.
#
# This library is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
# Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public
# License along with this library; if not, write to the Free Software
# Foundation, Inc., 59 Temple Place, Suite 330, Boston, MA  02111-1307  USA
#


from __future__ import annotations

from typing import Any


class ArchiveError(Exception):
    """Base class for exceptions."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)


class Bad7zFile(ArchiveError):
    """Raised when a file is not a valid 7z archive or its headers are malformed."""


class CrcError(ArchiveError):
    """Exception raised for CRC error when decompression.

    Attributes:
      expected -- expected CRC bytes
      actual -- actual CRC data
      filename -- filename that has CRC error
    """

    def __init__(self, expected: Any, actual: Any, filename: Any) -> None:
        super().__init__(expected, actual, filename)
        self.expected = expected
        self.actual = actual
        self.filename = filename


class UnsupportedCompressionMethodError(ArchiveError):
    """Exception raised for unsupported compression parameter given.

    Attributes:
      data -- unknown property data
      message -- explanation of error
    """

    def __init__(self, data: Any, message: Any) -> None:
        super().__init__(data, message)
        self.data = data
        self.message = message


class DecompressionError(ArchiveError):
    """Raised when extraction fails, for example when a directory cannot be created."""


class InternalError(ArchiveError):
    """Raised on an unexpected internal state; indicates a bug in py7zr."""


class PasswordRequired(Exception):
    """Raised when reading or writing an encrypted archive without a password."""


class DecompressionBombError(ArchiveError):
    """Exception raised when decompressed size exceeds the configured limit."""

    pass


class QuotaExceededError(DecompressionBombError):
    """Raised when an extraction crosses one of the explicit byte quotas.

    The quota check happens on every decoded chunk and *before* the chunk is
    handed to the destination writer, so the violating bytes are never
    written. The exception carries stable, machine-readable consumption
    statistics:

    Attributes:
        scope: Which budget was violated. One of ``"member"`` (a single output
            member), ``"total"`` (bytes delivered for the whole extraction), or
            ``"decoded"`` (cumulative bytes produced by the decoder, including
            data decoded and discarded while skipping members of a solid
            archive).
        limit: The configured budget in bytes (``None`` when no limit was set
            for that scope).
        consumed: Bytes already accounted against the violated budget before
            the offending chunk.
        requested: Size in bytes of the chunk that would cross the budget.
        member: Archive member name associated with the chunk, when known.
        stats: A :class:`py7zr.quota.QuotaStats` snapshot taken at the point
            of failure.
    """

    def __init__(
        self,
        message: str | None = None,
        *,
        scope: str = "",
        limit: int | None = None,
        consumed: int = 0,
        requested: int = 0,
        member: str | None = None,
        stats: Any = None,
    ) -> None:
        if message is None:
            target = f" for member {member!r}" if member else ""
            message = (
                f"Extraction quota exceeded ({scope}): {consumed} bytes already accounted, "
                f"chunk of {requested} bytes would exceed limit of {limit} bytes{target}"
            )
        super().__init__(message)
        self.scope: str = scope
        # ``kind`` is a friendly alias for ``scope``.
        self.kind: str = scope
        self.limit: int | None = limit
        self.consumed: int = consumed
        # Aliases for callers that prefer ``used``/``allowed`` terminology.
        self.used: int = consumed
        self.allowed: int | None = limit
        self.requested: int = requested
        self.member: str | None = member
        # ``filename`` mirrors the attribute used by CrcError.
        self.filename: str | None = member
        self.stats: Any = stats


#: Alternative stable names for the quota violation exception.
QuotaError = QuotaExceededError
ExtractionQuotaError = QuotaExceededError
QuotaLimitExceededError = QuotaExceededError


class AbsolutePathError(Exception):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
