.. _advanced_usage:

**************
Advanced usage
**************

Extract selected members
========================

:meth:`~py7zr.SevenZipFile.extract` takes a collection of member names as
``targets``. Combine it with :meth:`~py7zr.SevenZipFile.getnames` to select
members by pattern:

.. code-block:: python

    import re
    from py7zr import SevenZipFile

    filter_pattern = re.compile(r'scripts.*')
    with SevenZipFile('archive.7z', 'r') as archive:
        allfiles = archive.getnames()
        targets = [f for f in allfiles if filter_pattern.match(f)]
        archive.extract(path='out', targets=targets)

With ``recursive=True``, a target also selects every member whose name starts
with it, so naming a directory extracts its whole subtree:

.. code-block:: python

    with SevenZipFile('archive.7z', 'r') as archive:
        archive.extract(path='out', targets=['scripts'], recursive=True)

An archive can be extracted only once per open. To extract again from the same
:class:`~py7zr.SevenZipFile` object, call :meth:`~py7zr.SevenZipFile.reset`
first, or reopen the archive.


.. _extraction-quota-usage:

Extraction quotas (compression-bomb protection)
================================================

The sizes declared in a 7z header describe the archive metadata and must not
be treated as a safe boundary: a small archive can decode into a very large
payload, and a solid archive decodes (and discards) every member preceding a
selected last member.  py7zr therefore provides three independent byte
budgets that are counted from the actual decoded chunks and the actual
``write`` calls:

``max_member_bytes``
    Maximum number of bytes delivered to any single output member.  All
    ``write`` calls of one member accumulate on the same counter, so a member
    split into many chunks cannot reset the limit.
``max_total_bytes``
    Maximum number of bytes delivered to all members of one extraction run.
    Plain directory output and custom :class:`~py7zr.WriterFactory` products
    pass through the same check.
``max_decoded_bytes``
    Maximum cumulative number of bytes produced by the decoder.  This includes
    bytes decoded for members that are filtered out or skipped while walking a
    solid folder to reach a later target; those bytes are discarded but still
    consume the budget.

Every budget is a non-negative integer or ``None`` (unlimited).  A budget of
``0`` forbids producing any bytes of that kind (empty members still succeed),
and ``bool`` values are rejected with :class:`TypeError` because ``True`` is an
``int`` subclass.  When a chunk would cross a budget,
:class:`~py7zr.QuotaExceededError` (a subclass of
:class:`~py7zr.DecompressionBombError`) is raised *before* the offending
``write``.  The exception carries stable statistics: ``scope`` (``"member"``,
``"total"`` or ``"decoded"``), ``limit``, ``consumed``, ``requested``,
``member`` and a :class:`~py7zr.QuotaStats` snapshot (``decoded_bytes``,
``delivered_bytes`` and per-member ``member_bytes``).

Quotas can be configured on the archive or per extraction call:

.. code-block:: python

    from py7zr import Quota, QuotaLimits, QuotaExceededError, SevenZipFile

    # Constructor defaults for every extract/extractall call on this handle.
    with SevenZipFile(
        'untrusted.7z',
        max_member_bytes=10 * 1024 * 1024,   # 10 MiB per member
        max_total_bytes=100 * 1024 * 1024,   # 100 MiB delivered in total
        max_decoded_bytes=200 * 1024 * 1024,  # incl. solid skip decode
    ) as archive:
        try:
            archive.extractall(path='out')
        except QuotaExceededError as exc:
            print(exc.scope, exc.limit, exc.consumed, exc.requested, exc.member)
            print(exc.stats.as_dict())

    # Per-call configuration; a Quota manager may be inspected after the run
    # and is shared atomically by the parallel folder workers.
    quota = Quota(
        limits=QuotaLimits(
            max_member_bytes=1_000_000,
            max_total_bytes=10_000_000,
            max_decoded_bytes=50_000_000,
        )
    )
    with SevenZipFile('untrusted.7z') as archive:
        archive.extract(targets=['last.txt'], factory=my_factory, quota=quota)
    print(quota.stats)

You may also pass a mapping or a ``(member, total, decoded)`` tuple as
``quota=``.  The legacy ``max_extract_size`` constructor argument keeps working
and is equivalent to setting ``max_decoded_bytes``.  On a quota failure py7zr
closes the outputs it opened for the run (including factory products); it
never deletes files that already existed in the target directory.  Reopening
the archive (or calling :meth:`~py7zr.SevenZipFile.reset`) starts with fresh
counters.


.. _stream-7z-content:

Stream 7z content
=================

:meth:`~py7zr.SevenZipFile.extract` and :meth:`~py7zr.SevenZipFile.extractall`
accept a ``factory`` argument: an object implementing the
:class:`py7zr.WriterFactory` interface. When it is given, py7zr does not write
files to disk. For each regular file or symbolic link in the archive it calls
the factory's ``create`` method with the output file name, and writes the
member's data to the returned object. Directories and special files are skipped.

The object returned by ``create`` must implement the :class:`py7zr.Py7zIO`
interface, which is similar to Python's standard :class:`typing.BinaryIO`
with an additional ``size`` method:

``write(data)``
    Called repeatedly, on the fly, with successive chunks of the member's data
    while it is decompressed. Append each chunk; py7zr never holds the whole
    archive in memory, so this is where data can be streamed elsewhere.

``read``, ``seek``, ``flush``, ``size``
    Standard stream operations; ``size`` returns the number of bytes written.

``close()``
    Called once when the member is complete. It is optional to override; use it
    to release per-member resources or to finalize an upload before py7zr
    moves on to the next member.

.. note::

   py7zr may extract members in worker threads, so your classes should be
   thread-safe.


Example: keep data in memory
----------------------------

This factory keeps at most ``limit`` bytes of each member in memory.

.. code-block:: python

    from typing import Optional, Union

    from py7zr import Py7zIO, SevenZipFile, WriterFactory


    class MyIO(Py7zIO):
        def __init__(self, limit: int):
            self._limit = limit
            self._buffer = bytearray()

        def write(self, s: Union[bytes, bytearray]) -> int:
            """Keep only the first ``limit`` bytes."""
            room = self._limit - len(self._buffer)
            if room > 0:
                self._buffer += s[:room]
            return len(s)

        def read(self, size: Optional[int] = None) -> bytes:
            if size is None:
                return bytes(self._buffer)
            return bytes(self._buffer[:size])

        def seek(self, offset: int, whence: int = 0) -> int:
            return 0

        def flush(self) -> None:
            pass

        def size(self) -> int:
            return len(self._buffer)


    class MyFactory(WriterFactory):
        def __init__(self, limit: int):
            self.limit = limit
            self.products = {}

        def create(self, filename: str) -> Py7zIO:
            product = MyIO(self.limit)
            self.products[filename] = product
            return product


    factory = MyFactory(10)
    with SevenZipFile('archive.7z', 'r') as archive:
        archive.extractall(factory=factory)
    for filename, fileobj in factory.products.items():
        print(f'{filename}: {fileobj.read()}...')


Example: extract into network storage
-------------------------------------

Here is pseudo code that streams contents to cloud storage.
To keep the example simple, authentication, bucket operations and
mandatory headers are omitted.

.. code-block:: python

    from typing import Optional, Union

    import requests

    import py7zr


    class StreamIO(py7zr.Py7zIO):
        """Example network storage writer."""

        def __init__(self, fname: str):
            self.fname = fname
            self.length = 0

        def write(self, data: Union[bytes, bytearray]) -> int:
            # py7zr calls write multiple times, so append the data.
            self.length += len(data)
            requests.put("https://your.custom.network.storage.example.com/append/to/file/command/", data=data)
            return len(data)

        def read(self, size: Optional[int] = None) -> bytes:
            return b''

        def seek(self, offset: int, whence: int = 0) -> int:
            return offset

        def flush(self) -> None:
            pass

        def size(self) -> int:
            return self.length

        def close(self) -> None:
            # The member is complete; commit the upload here.
            pass


    class StreamIOFactory(py7zr.WriterFactory):
        """Factory class returning StreamIO objects."""

        def __init__(self):
            self.products = {}

        def create(self, filename: str) -> py7zr.Py7zIO:
            product = StreamIO(filename)
            self.products[filename] = product
            return product


    def extract_stream():
        factory = StreamIOFactory()
        with py7zr.SevenZipFile("target.7z") as archive:
            archive.extractall(factory=factory)
