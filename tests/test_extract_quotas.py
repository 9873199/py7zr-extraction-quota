"""Explicit extraction quota tests.

These tests independently build small (including solid and multi-folder)
7z archives with py7zr's own writer and drive extraction through a
recording :class:`py7zr.io.WriterFactory`.  They cover the three budgets
(per-member delivered, whole-run delivered, cumulative decoded), the solid
skip-and-discard accounting, chunked writes, atomic parallel claims,
cleanup semantics, and re-opening after a failure.
"""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

import py7zr
import py7zr.py7zr as py7zr_module
from py7zr import FILTER_COPY, Quota, QuotaExceededError, QuotaLimits
from py7zr.io import Py7zIO, WriterFactory
from py7zr.quota import QuotaStats

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


class RecordingIO(Py7zIO):
    """Py7zIO that records every write chunk and close call."""

    def __init__(self, filename: str, lock: threading.Lock) -> None:
        self.filename = filename
        self._lock = lock
        self.chunk_sizes: list[int] = []
        self.payload = bytearray()
        self.close_count = 0
        self.closed = False

    def write(self, s: bytes | bytearray) -> int:
        with self._lock:
            self.chunk_sizes.append(len(s))
            self.payload.extend(s)
        return len(s)

    def read(self, size: int | None = None) -> bytes:
        with self._lock:
            if size is None:
                return bytes(self.payload)
            return bytes(self.payload[:size])

    def seek(self, offset: int, whence: int = 0) -> int:
        return 0

    def flush(self) -> None:
        return None

    def size(self) -> int:
        with self._lock:
            return len(self.payload)

    def close(self) -> None:
        with self._lock:
            self.close_count += 1
            self.closed = True


class RecordingFactory(WriterFactory):
    """Factory that keeps every created recording writer."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.products: dict[str, RecordingIO] = {}
        self.created: list[str] = []

    def create(self, filename: str) -> Py7zIO:
        product = RecordingIO(filename, self._lock)
        with self._lock:
            self.products[filename] = product
            self.created.append(filename)
        return product

    def total_recorded(self) -> int:
        return sum(product.size() for product in self.products.values())


def build_solid_directory_archive(archive_path: Path, files: dict[str, bytes], *, arcroot: str = "root") -> Path:
    """Build a genuinely solid archive by writing a directory tree.

    All files land in one 7z folder with multiple substreams, exactly like
    the archives produced by ``writeall`` on a directory.
    """
    source_dir = archive_path.parent / f"{archive_path.stem}_src"
    source_dir.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        target = source_dir / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    with py7zr.SevenZipFile(archive_path, "w") as archive:
        archive.writeall(source_dir, arcroot)
    return archive_path


def build_writestr_archive(archive_path: Path, members: dict[str, bytes]) -> Path:
    """Build a one-folder (solid, multi-substream) archive via writestr."""
    with py7zr.SevenZipFile(archive_path, "w") as archive:
        for name, data in members.items():
            archive.writestr(data, name)
    return archive_path


def build_multi_folder_archive(archive_path: Path, members: list[tuple[str, bytes]]) -> Path:
    """Build an archive with one folder per member (forces parallel workers).

    The public write API reuses a single folder for all members; here we reset
    the header initialization state between members and finalize each folder
    stream explicitly, writing the header once at the end.  This uses only
    real compression/decompression paths and never touches header sizes.
    """
    archive = py7zr.SevenZipFile(archive_path, "w", filters=[{"id": FILTER_COPY}])
    try:
        for index, (name, data) in enumerate(members):
            if index > 0:
                archive.header._initialized = False  # noqa: SLF001 - test fixture
            archive.writestr(data, name)
            folder = archive.header.main_streams.unpackinfo.folders[-1]
            archive.worker.flush_archive(archive.fp, folder)  # noqa: SLF001
        archive._write_header()  # noqa: SLF001
    finally:
        archive._fpclose()  # noqa: SLF001
    return archive_path


@pytest.fixture
def one_byte_chunks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Force Worker.decompress to hand out at most one decoded byte per call."""
    monkeypatch.setattr(py7zr_module, "get_memory_limit", lambda: 1)


def assert_stable_quota_error(exc_info: pytest.ExceptionInfo[QuotaExceededError], scope: str) -> QuotaExceededError:
    error = exc_info.value
    assert isinstance(error, QuotaExceededError)
    assert isinstance(error, py7zr.DecompressionBombError)
    assert error.scope == scope
    assert error.kind == scope
    assert error.limit is not None and error.limit >= 0
    assert error.consumed >= 0
    assert error.requested >= 0
    assert error.stats is not None
    assert isinstance(error.stats, QuotaStats)
    snapshot = error.stats.snapshot()
    assert snapshot.decoded_bytes == error.stats.decoded_bytes
    assert snapshot.delivered_bytes == error.stats.delivered_bytes
    assert str(error)
    return error


# ---------------------------------------------------------------------------
# budget validation
# ---------------------------------------------------------------------------


def test_budgets_are_non_negative_ints_and_reject_bool() -> None:
    for bad in (True, False):
        with pytest.raises(TypeError):
            QuotaLimits(max_member_bytes=bad)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            Quota(max_total_bytes=bad)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            Quota(max_decoded_bytes=bad)  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        QuotaLimits(max_member_bytes=-1)
    with pytest.raises(ValueError):
        Quota(max_total_bytes=-2)

    # zero is a valid budget meaning "no bytes allowed"; None means unlimited.
    limits = QuotaLimits(0, 0, 0)
    assert limits.max_member_bytes == 0
    assert limits.max_total_bytes == 0
    assert limits.max_decoded_bytes == 0
    assert Quota(max_member_bytes=0).limits.max_member_bytes == 0
    assert Quota(None, None, None).limits.is_unlimited


def test_constructor_and_extract_reject_bool_budgets(tmp_path: Path) -> None:
    archive = build_writestr_archive(tmp_path / "a.7z", {"f.txt": b"x"})
    with pytest.raises(TypeError):
        py7zr.SevenZipFile(archive, max_member_bytes=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        py7zr.SevenZipFile(archive, max_total_bytes=-3)

    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(TypeError):
            sevenzip.extractall(max_decoded_bytes=False)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            sevenzip.extract(
                ["f.txt"],
                quota={"max_member_bytes": True},  # type: ignore[arg-type]
            )


def test_exception_type_is_stable_and_public() -> None:
    from py7zr.exceptions import QuotaExceededError as ExceptionModuleError

    assert QuotaExceededError is ExceptionModuleError
    assert issubclass(QuotaExceededError, py7zr.DecompressionBombError)
    assert issubclass(QuotaExceededError, py7zr.ArchiveError)


# ---------------------------------------------------------------------------
# zero budgets
# ---------------------------------------------------------------------------


def test_zero_member_budget_allows_empty_members_only(tmp_path: Path) -> None:
    archive = build_writestr_archive(tmp_path / "zero.7z", {"empty.txt": b"", "data.txt": b"hello"})
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory, quota=Quota(max_member_bytes=0))

    error = assert_stable_quota_error(exc_info, "member")
    assert error.limit == 0
    assert error.consumed == 0
    assert error.requested == 5
    assert error.member == "data.txt"
    assert factory.created == ["empty.txt", "data.txt"]
    assert factory.products["empty.txt"].chunk_sizes == []
    assert factory.products["empty.txt"].close_count == 1
    # The violating member's write was never invoked and its output was closed.
    assert factory.products["data.txt"].chunk_sizes == []
    assert factory.products["data.txt"].close_count == 1
    assert factory.total_recorded() == 0


def test_zero_total_and_decoded_budgets(tmp_path: Path) -> None:
    archive = build_writestr_archive(tmp_path / "zero2.7z", {"data.txt": b"hello"})

    factory_total = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory_total, quota=Quota(max_total_bytes=0))
    assert exc_info.value.scope == "total"
    assert factory_total.products["data.txt"].chunk_sizes == []

    factory_decoded = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory_decoded, quota=Quota(max_decoded_bytes=0))
    assert exc_info.value.scope == "decoded"
    assert factory_decoded.products["data.txt"].chunk_sizes == []

    # An archive containing only an empty member succeeds under all-zero budgets.
    empty_archive = build_writestr_archive(tmp_path / "only-empty.7z", {"empty.txt": b""})
    factory_empty = RecordingFactory()
    with py7zr.SevenZipFile(empty_archive) as sevenzip:
        sevenzip.extractall(
            factory=factory_empty,
            quota=Quota(max_member_bytes=0, max_total_bytes=0, max_decoded_bytes=0),
        )
    assert factory_empty.products["empty.txt"].size() == 0
    assert factory_empty.products["empty.txt"].close_count == 1


# ---------------------------------------------------------------------------
# exact fit and one-byte-over boundaries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "quota_spec",
    [
        Quota(max_member_bytes=100, max_total_bytes=164, max_decoded_bytes=164),
        QuotaLimits(100, 164, 164),
        {"max_member_bytes": 100, "max_total_bytes": 164, "max_decoded_bytes": 164},
        (100, 164, 164),
    ],
    ids=["quota-manager", "limits-positional", "mapping", "tuple"],
)
def test_exact_limits_just_fit_and_deliver_full_payload(tmp_path: Path, quota_spec: object) -> None:
    files = {"aaa_first.bin": b"0123456789" * 10, "zzz_last.bin": b"T" * 64}
    archive = build_solid_directory_archive(tmp_path / "solid.7z", files)
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        sevenzip.extractall(factory=factory, quota=quota_spec)  # type: ignore[arg-type]

    expected_names = {f"root/{name}": data for name, data in files.items()}
    for name, expected in expected_names.items():
        product = factory.products[name]
        assert bytes(product.payload) == expected
        assert product.size() == len(expected)
        assert product.close_count == 1
    assert factory.total_recorded() == 164


def test_constructor_quota_kwargs_apply_to_extraction(tmp_path: Path) -> None:
    files = {"a.txt": b"a" * 40, "b.txt": b"b" * 40}
    archive = build_writestr_archive(tmp_path / "ctor.7z", files)
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive, max_member_bytes=40, max_total_bytes=80, max_decoded_bytes=80) as sevenzip:
        sevenzip.extractall(factory=factory)
    assert bytes(factory.products["a.txt"].payload) == b"a" * 40
    assert bytes(factory.products["b.txt"].payload) == b"b" * 40


def test_exact_limits_work_for_directory_output(tmp_path: Path) -> None:
    files = {"a.txt": b"a" * 33, "b.txt": b"b" * 33}
    archive = build_writestr_archive(tmp_path / "dir-exact.7z", files)
    out = tmp_path / "out"
    with py7zr.SevenZipFile(archive) as sevenzip:
        sevenzip.extractall(path=out, quota=Quota(max_member_bytes=33, max_total_bytes=66, max_decoded_bytes=66))
    assert (out / "a.txt").read_bytes() == b"a" * 33
    assert (out / "b.txt").read_bytes() == b"b" * 33


def test_member_limit_one_byte_over_stops_before_the_write(tmp_path: Path, one_byte_chunks: None) -> None:
    payload = bytes(range(12))
    archive = build_writestr_archive(tmp_path / "boundary.7z", {"chunked.bin": payload})
    quota = Quota(max_member_bytes=11)
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory, quota=quota)

    error = assert_stable_quota_error(exc_info, "member")
    assert error.limit == 11
    assert error.consumed == 11
    assert error.requested == 1
    assert error.member == "chunked.bin"
    product = factory.products["chunked.bin"]
    # Eleven one-byte writes landed; the twelfth write is the blocked one.
    assert product.chunk_sizes == [1] * 11
    assert bytes(product.payload) == payload[:11]
    assert product.close_count == 1
    assert quota.stats.delivered_bytes == 11
    assert quota.stats.member_bytes == {"chunked.bin": 11}
    assert error.stats.delivered_bytes == 11


def test_exact_member_limit_survives_many_writes(tmp_path: Path, one_byte_chunks: None) -> None:
    payload = bytes((i % 251 for i in range(37)))
    archive = build_writestr_archive(tmp_path / "manywrites.7z", {"chunked.bin": payload})
    quota = Quota(max_member_bytes=len(payload))
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        sevenzip.extractall(factory=factory, quota=quota)
    product = factory.products["chunked.bin"]
    assert product.chunk_sizes == [1] * len(payload)
    assert bytes(product.payload) == payload
    assert quota.stats.member_bytes == {"chunked.bin": len(payload)}
    assert quota.stats.delivered_bytes == len(payload)


def test_total_limit_one_byte_over_across_two_members(tmp_path: Path, one_byte_chunks: None) -> None:
    archive = build_writestr_archive(tmp_path / "total-boundary.7z", {"a.bin": b"a" * 10, "b.bin": b"b" * 10})
    quota = Quota(max_total_bytes=19)
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory, quota=quota)

    error = assert_stable_quota_error(exc_info, "total")
    assert error.limit == 19
    assert error.consumed == 19
    assert error.requested == 1
    assert error.member == "b.bin"
    assert factory.products["a.bin"].chunk_sizes == [1] * 10
    assert bytes(factory.products["a.bin"].payload) == b"a" * 10
    assert factory.products["b.bin"].chunk_sizes == [1] * 9
    assert bytes(factory.products["b.bin"].payload) == b"b" * 9
    assert factory.total_recorded() == 19
    assert quota.stats.delivered_bytes == 19


def test_directory_and_factory_share_same_gate(tmp_path: Path, one_byte_chunks: None) -> None:
    payload = bytes(range(12))
    archive = build_writestr_archive(tmp_path / "gate.7z", {"gate.bin": payload})

    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory, quota=Quota(max_member_bytes=5))
    assert exc_info.value.scope == "member"
    assert factory.products["gate.bin"].size() == 5

    out_dir = tmp_path / "disk-out"
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(path=out_dir, quota=Quota(max_member_bytes=5))
    assert exc_info.value.scope == "member"
    assert (out_dir / "gate.bin").read_bytes() == payload[:5]


# ---------------------------------------------------------------------------
# solid archives: skipped predecessors still consume decoded budget
# ---------------------------------------------------------------------------


def test_solid_archive_filtered_last_member_counts_discarded_decode(tmp_path: Path) -> None:
    skip_payload = b"X" * 120
    target_payload = b"T" * 40
    files = {"00_skip.bin": skip_payload, "99_target.bin": target_payload}
    archive = build_solid_directory_archive(tmp_path / "solid.7z", files)

    with py7zr.SevenZipFile(archive) as sevenzip:
        solid_files = [f for f in sevenzip.files if f.is_file and f.folder is not None]
        assert len(solid_files) == 2
        assert all(f.folder.solid for f in solid_files)

    # Exact decoded budget covering skipped + target: filtered extraction of
    # the last member succeeds and only the target is delivered.
    quota_ok = Quota(max_decoded_bytes=len(skip_payload) + len(target_payload))
    factory_ok = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        sevenzip.extract(targets=["root/99_target.bin"], factory=factory_ok, quota=quota_ok)
    assert factory_ok.created == ["root/99_target.bin"]
    assert bytes(factory_ok.products["root/99_target.bin"].payload) == target_payload
    assert quota_ok.stats.decoded_bytes == 160
    assert quota_ok.stats.delivered_bytes == 40
    assert quota_ok.stats.member_bytes == {"root/99_target.bin": 40}

    # Budget only large enough for the target: the skipped predecessor is
    # decoded-and-discarded first and trips the decoded budget itself.
    factory_skip = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extract(
                targets=["root/99_target.bin"],
                factory=factory_skip,
                quota=Quota(max_decoded_bytes=len(target_payload)),
            )
    error = assert_stable_quota_error(exc_info, "decoded")
    assert error.member == "root/00_skip.bin"
    assert factory_skip.created == []

    # Budget covers the skipped data but not skipped+target: failure is on the
    # target chunk, and the consumed counter proves the skip was counted.
    factory_mid = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extract(
                targets=["root/99_target.bin"],
                factory=factory_mid,
                quota=Quota(max_decoded_bytes=159),
            )
    error = assert_stable_quota_error(exc_info, "decoded")
    assert error.limit == 159
    assert error.consumed == len(skip_payload)
    assert error.member == "root/99_target.bin"
    product = factory_mid.products["root/99_target.bin"]
    assert product.chunk_sizes == []
    assert product.close_count == 1


# ---------------------------------------------------------------------------
# cleanup and reopen isolation
# ---------------------------------------------------------------------------


def test_failure_closes_outputs_but_keeps_caller_files(tmp_path: Path, one_byte_chunks: None) -> None:
    archive = build_writestr_archive(tmp_path / "cleanup.7z", {"aaa.txt": b"a" * 40, "bbb.txt": b"b" * 40})
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    sentinel = out_dir / "sentinel.txt"
    sentinel.write_bytes(b"precious-caller-file")
    keep_dir = out_dir / "keepdir"
    keep_dir.mkdir()
    keep_note = keep_dir / "note.txt"
    keep_note.write_bytes(b"keep-me")

    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(path=out_dir, quota=Quota(max_total_bytes=50))
    assert exc_info.value.scope == "total"

    # Caller-owned files/directories are untouched.
    assert sentinel.read_bytes() == b"precious-caller-file"
    assert keep_note.read_bytes() == b"keep-me"
    assert keep_dir.is_dir()
    assert out_dir.is_dir()
    # Completed member is whole; the blocked member has exactly the bytes
    # that passed the atomic check before the failing chunk.
    assert (out_dir / "aaa.txt").read_bytes() == b"a" * 40
    assert (out_dir / "bbb.txt").read_bytes() == b"b" * 10

    # Re-opening the archive into a fresh directory with no quota succeeds
    # completely and does not touch the failed run's output directory.
    fresh_dir = tmp_path / "fresh"
    with py7zr.SevenZipFile(archive) as sevenzip:
        sevenzip.extractall(path=fresh_dir)
    assert (fresh_dir / "aaa.txt").read_bytes() == b"a" * 40
    assert (fresh_dir / "bbb.txt").read_bytes() == b"b" * 40
    assert sentinel.read_bytes() == b"precious-caller-file"


def test_reopen_and_reset_after_failure_have_independent_counters(tmp_path: Path) -> None:
    archive = build_writestr_archive(tmp_path / "reopen.7z", {"one.txt": b"1" * 64, "two.txt": b"2" * 64})

    # First run fails against a tight decoded budget.
    bad_quota = Quota(max_decoded_bytes=100)
    factory_bad = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory_bad, quota=bad_quota)
    assert exc_info.value.scope == "decoded"
    assert bad_quota.stats.decoded_bytes == 64
    assert bad_quota.stats.delivered_bytes == 64

    # A brand-new archive handle with an observing unlimited quota sees a
    # clean slate and delivers everything.
    good_quota = Quota()
    factory_good = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        sevenzip.extractall(factory=factory_good, quota=good_quota)
    assert good_quota.stats.decoded_bytes == 128
    assert good_quota.stats.delivered_bytes == 128
    assert bytes(factory_good.products["one.txt"].payload) == b"1" * 64
    assert bytes(factory_good.products["two.txt"].payload) == b"2" * 64

    # Same handle: a failed extraction followed by reset() and a successful
    # retry must not leak the previous quota state or decompressor state.
    factory_retry_bad = RecordingFactory()
    factory_retry_ok = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError):
            sevenzip.extractall(factory=factory_retry_bad, quota=Quota(max_member_bytes=10))
        sevenzip.reset()
        sevenzip.extractall(
            factory=factory_retry_ok,
            quota=Quota(max_member_bytes=64, max_total_bytes=128, max_decoded_bytes=128),
        )
    assert bytes(factory_retry_ok.products["one.txt"].payload) == b"1" * 64
    assert bytes(factory_retry_ok.products["two.txt"].payload) == b"2" * 64
    assert all(product.close_count == 1 for product in factory_retry_ok.products.values())


# ---------------------------------------------------------------------------
# parallel workers sharing one atomic quota
# ---------------------------------------------------------------------------


def test_parallel_folder_workers_claim_shared_total_quota_atomically(tmp_path: Path, one_byte_chunks: None) -> None:
    member_count = 12
    payload_size = 48
    members = [
        (f"worker_{index:02d}.bin", f"file-{index:02d}-".encode() + bytes([65 + index]) * (payload_size - 10))
        for index in range(member_count)
    ]
    archive = build_multi_folder_archive(tmp_path / "multi.7z", members)

    with py7zr.SevenZipFile(archive) as sevenzip:
        assert sevenzip.header.main_streams.unpackinfo.numfolders == member_count

    # Repeat the concurrent run a few times to shake out scheduling races.
    for run in range(3):
        quota = Quota(max_total_bytes=150)
        factory = RecordingFactory()
        with py7zr.SevenZipFile(archive) as sevenzip:
            with pytest.raises(QuotaExceededError) as exc_info:
                sevenzip.extractall(factory=factory, quota=quota)

        error = assert_stable_quota_error(exc_info, "total")
        assert error.limit == 150
        # No thread can commit beyond the shared budget.
        assert quota.stats.delivered_bytes <= 150
        assert error.stats.delivered_bytes <= 150
        recorded = factory.total_recorded()
        assert recorded <= 150
        # Accounting and actual recorded writes agree exactly.
        assert recorded == quota.stats.delivered_bytes
        assert len(factory.created) == member_count
        for product in factory.products.values():
            assert product.size() == sum(product.chunk_sizes)
            assert product.close_count == 1


def test_quota_claims_are_atomic_under_thread_contention() -> None:
    # Total-budget contention: 16 threads claim one byte at a time against a
    # 100-byte budget; exactly 100 claims commit, never more.
    quota = Quota(max_total_bytes=100)
    barrier = threading.Barrier(16)
    failures: list[BaseException] = []

    def claim_total() -> None:
        barrier.wait()
        for _ in range(10_000):
            try:
                quota.claim_delivery(threading.get_ident(), None, 1)
            except QuotaExceededError:
                return
            except BaseException as exc:  # pragma: no cover - diagnostic
                failures.append(exc)
                return

    threads = [threading.Thread(target=claim_total) for _ in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
        assert not thread.is_alive()
    assert failures == []
    assert quota.stats.delivered_bytes == 100
    assert sum(quota.stats.member_bytes.values()) == 100

    # Per-member contention on a single shared member identity.
    member_quota = Quota(max_member_bytes=50)
    barrier2 = threading.Barrier(16)

    def claim_member() -> None:
        barrier2.wait()
        for _ in range(10_000):
            try:
                member_quota.claim_delivery(7, "shared-member", 1)
            except QuotaExceededError:
                return

    threads = [threading.Thread(target=claim_member) for _ in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
        assert not thread.is_alive()
    assert member_quota.member_consumed(7) == 50
    assert member_quota.stats.member_bytes == {"shared-member": 50}


# ---------------------------------------------------------------------------
# compression-bomb motivation and legacy compatibility
# ---------------------------------------------------------------------------


def test_tiny_archive_with_large_decode_is_bounded_by_real_bytes(tmp_path: Path) -> None:
    payload = b"Z" * 300_000
    archive = build_writestr_archive(tmp_path / "bomb.7z", {"bomb.bin": payload})
    archive_size = archive.stat().st_size
    # The compressed archive is a small file (metadata/compressed size is not
    # the boundary); the decoder expands it ~hundreds of times.
    assert archive_size < 20_000
    assert archive_size < len(payload) // 50

    quota = Quota(max_decoded_bytes=4096)
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory, quota=quota)
    error = assert_stable_quota_error(exc_info, "decoded")
    assert error.limit == 4096
    assert error.requested == len(payload)
    assert factory.products["bomb.bin"].chunk_sizes == []
    assert factory.products["bomb.bin"].close_count == 1


def test_legacy_max_extract_size_maps_to_decoded_quota(tmp_path: Path) -> None:
    archive = build_writestr_archive(tmp_path / "legacy.7z", {"one.txt": b"1" * 64, "two.txt": b"2" * 64})
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive, max_extract_size=100) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory)
    assert exc_info.value.scope == "decoded"
    assert exc_info.value.limit == 100
    assert isinstance(exc_info.value, py7zr.DecompressionBombError)


def test_public_aliases_and_size_named_kwargs(tmp_path: Path, one_byte_chunks: None) -> None:
    assert py7zr.QuotaError is QuotaExceededError
    assert py7zr.ExtractionQuotaError is QuotaExceededError
    assert py7zr.QuotaManager is Quota
    assert py7zr.ExtractionQuotaManager is Quota
    assert py7zr.QuotaConfig is QuotaLimits
    assert py7zr.ExtractionQuotaConfig is QuotaLimits

    archive = build_writestr_archive(tmp_path / "aliases.7z", {"alias.bin": bytes(range(12))})

    # The historical ``*_size`` keyword naming is accepted on extract calls.
    factory = RecordingFactory()
    with py7zr.SevenZipFile(archive) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory, max_member_size=5)
    assert exc_info.value.scope == "member"
    assert exc_info.value.limit == 5
    assert factory.products["alias.bin"].size() == 5

    # And on the constructor together with a Quota manager using ``*_size``.
    quota = Quota(max_member_size=7)
    assert quota.limits.max_member_bytes == 7
    factory_ctor = RecordingFactory()
    with py7zr.SevenZipFile(archive, max_total_size=100) as sevenzip:
        with pytest.raises(QuotaExceededError) as exc_info:
            sevenzip.extractall(factory=factory_ctor, quota=quota)
    assert exc_info.value.scope == "member"
    assert exc_info.value.limit == 7
    assert factory_ctor.products["alias.bin"].size() == 7
