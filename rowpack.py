"""Block-packed ``(key, text)`` row artifacts with a separately trusted catalog.

A pack file is a sequence of non-empty blocks.  Each block starts with a
40-byte header: the magic ``RPK1``, a 4-byte big-endian unsigned payload
length and the 32-byte SHA-256 digest of the payload.  The payload is the
concatenation of whole row encodings:

* one key tag byte: ``0`` for ``None``, or ``1`` followed by the key as an
  8-byte big-endian signed 64-bit integer;
* two big-endian unsigned bytes of UTF-8 text length;
* the UTF-8 text bytes.

The catalog is a standalone UTF-8 JSON byte string describing every block
in file order.  It is saved independently of the pack.  A reader that is
also given the SHA-256 of the exact catalog bytes (obtained through a
trusted channel) may use the catalog range fields to skip blocks, headers
included; without that evidence every block reached is read and verified
and range fields are only used to filter decoded rows.
"""

import hashlib
import json
import re
import struct
from collections import deque

__all__ = [
    "PackIntegrityError",
    "ReadBudgetExceeded",
    "write_pack",
    "read_rows",
]

_MAGIC = b"RPK1"
_HEADER_SIZE = 40
_MAX_ROWS = 200_000
_MAX_BLOCKS = 4096
_MAX_CATALOG_BYTES = 1 << 20
_MIN_PAYLOAD_LIMIT = 2048
_MAX_PAYLOAD_LIMIT = 65536
_KEY_MIN = -(1 << 63)
_KEY_MAX = (1 << 63) - 1
_MAX_TEXT_BYTES = 1024
_MAX_READ_BUDGET = 1 << 30
_MAX_RETAIN_BYTES = 65536
_TAG_NULL = 0
_TAG_KEY = 1
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")


class PackIntegrityError(Exception):
    """The pack bytes or catalog do not match the documented format."""


class ReadBudgetExceeded(Exception):
    """Reading the next required byte would exceed the read byte budget."""


def _is_int(value):
    # ``bool`` is a subclass of ``int`` but is never accepted as a key,
    # boundary or size argument.
    return type(value) is int


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

def write_pack(rows, sink, *, payload_limit=65536):
    """Write ``rows`` to the empty binary stream ``sink`` in one pass.

    Returns the standalone UTF-8 JSON catalog bytes; the caller is
    responsible for closing ``sink``.  At most one block's worth of encoded
    rows is buffered at any time.  Invalid input raises :class:`ValueError`;
    exceptions raised by the upstream row iterator propagate unchanged.  A
    failure may leave partial bytes in ``sink`` but never returns a catalog.
    """
    if not _is_int(payload_limit) or not (
        _MIN_PAYLOAD_LIMIT <= payload_limit <= _MAX_PAYLOAD_LIMIT
    ):
        raise ValueError(
            "payload_limit must be an integer in "
            f"[{_MIN_PAYLOAD_LIMIT}, {_MAX_PAYLOAD_LIMIT}]"
        )
    try:
        iterator = iter(rows)
    except TypeError as exc:
        raise ValueError("rows must be an iterable of (key, text) pairs") from exc

    catalog = []
    row_count = 0
    block_count = 0
    offset = 0

    buffer = bytearray()
    block_rows = 0
    block_nulls = 0
    block_min = None
    block_max = None
    seen_number = False
    last_number = None

    def flush_block():
        nonlocal offset, block_count, buffer
        nonlocal block_rows, block_nulls, block_min, block_max
        if not buffer:
            return
        if block_count >= _MAX_BLOCKS:
            raise ValueError(
                f"pack would contain more than {_MAX_BLOCKS} blocks"
            )
        digest = hashlib.sha256(buffer).digest()
        sink.write(_MAGIC)
        sink.write(struct.pack(">I", len(buffer)))
        sink.write(digest)
        sink.write(bytes(buffer))
        catalog.append({
            "offset": offset,
            "payload_bytes": len(buffer),
            "rows": block_rows,
            "nulls": block_nulls,
            "min_key": block_min,
            "max_key": block_max,
            "sha256": digest.hex(),
        })
        offset += _HEADER_SIZE + len(buffer)
        block_count += 1
        buffer = bytearray()
        block_rows = 0
        block_nulls = 0
        block_min = None
        block_max = None

    while True:
        try:
            upstream = next(iterator)
        except StopIteration:
            break
        # Upstream exceptions other than StopIteration propagate unchanged.

        try:
            key, text = upstream
        except (TypeError, ValueError) as exc:
            raise ValueError("each row must be a (key, text) pair") from exc
        if key is not None and (
            not _is_int(key) or not _KEY_MIN <= key <= _KEY_MAX
        ):
            raise ValueError(
                "key must be a signed 64-bit integer or None (bools are not keys)"
            )
        if not isinstance(text, str):
            raise ValueError("text must be a string")
        try:
            text_bytes = text.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError("text must be valid UTF-8") from exc
        if len(text_bytes) > _MAX_TEXT_BYTES:
            raise ValueError(
                f"text must encode to at most {_MAX_TEXT_BYTES} UTF-8 bytes"
            )

        if key is None:
            if seen_number:
                raise ValueError(
                    "rows must be ordered with None keys before numeric keys"
                )
        else:
            if seen_number and key < last_number:
                raise ValueError("numeric keys must be non-decreasing")
            seen_number = True
            last_number = key

        if key is None:
            encoded = b"".join((
                bytes((_TAG_NULL,)),
                struct.pack(">H", len(text_bytes)),
                text_bytes,
            ))
        else:
            encoded = b"".join((
                bytes((_TAG_KEY,)),
                struct.pack(">q", key),
                struct.pack(">H", len(text_bytes)),
                text_bytes,
            ))

        # A single encoded row is at most 9 + 2 + 1024 = 1035 bytes, which
        # always fits inside the smallest allowed payload limit.
        if buffer and len(buffer) + len(encoded) > payload_limit:
            flush_block()
        buffer.extend(encoded)
        block_rows += 1
        if key is None:
            block_nulls += 1
        else:
            if block_min is None or key < block_min:
                block_min = key
            if block_max is None or key > block_max:
                block_max = key

        row_count += 1
        if row_count > _MAX_ROWS:
            raise ValueError(f"pack may contain at most {_MAX_ROWS} rows")

    flush_block()
    catalog_bytes = json.dumps(
        catalog, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    if len(catalog_bytes) > _MAX_CATALOG_BYTES:
        raise ValueError(
            f"catalog must be at most {_MAX_CATALOG_BYTES} bytes"
        )
    return catalog_bytes


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

def _bounded_size(value, high, label):
    if not _is_int(value) or not 0 <= value <= high:
        raise ValueError(f"{label} must be an integer in [0, {high}]")
    return value


def _validate_catalog(catalog):
    if not isinstance(catalog, (bytes, bytearray)):
        raise ValueError("catalog must be the raw UTF-8 JSON catalog bytes")
    try:
        parsed = json.loads(bytes(catalog))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise PackIntegrityError("catalog is not valid JSON") from exc
    if not isinstance(parsed, list):
        raise PackIntegrityError("catalog must be a JSON array")

    entries = []
    expected_offset = 0
    for raw in parsed:
        if not isinstance(raw, dict):
            raise PackIntegrityError("catalog entry must be an object")
        try:
            offset = raw["offset"]
            payload_bytes = raw["payload_bytes"]
            rows = raw["rows"]
            nulls = raw["nulls"]
            min_key = raw["min_key"]
            max_key = raw["max_key"]
            sha = raw["sha256"]
        except KeyError as exc:
            raise PackIntegrityError(
                f"catalog entry is missing field {exc.args[0]!r}"
            ) from exc
        if not _is_int(offset) or offset < 0 or offset != expected_offset:
            raise PackIntegrityError(
                "catalog offsets must describe one contiguous run of blocks"
            )
        if (
            not _is_int(payload_bytes)
            or not 1 <= payload_bytes <= 0xFFFFFFFF - _HEADER_SIZE
        ):
            raise PackIntegrityError("invalid catalog payload_bytes")
        if not _is_int(rows) or rows < 1:
            raise PackIntegrityError("blocks must contain at least one row")
        if not _is_int(nulls) or not 0 <= nulls <= rows:
            raise PackIntegrityError("invalid catalog nulls count")
        for label, bound in (("min_key", min_key), ("max_key", max_key)):
            if bound is not None and (
                not _is_int(bound) or not _KEY_MIN <= bound <= _KEY_MAX
            ):
                raise PackIntegrityError(f"invalid catalog {label}")
        if nulls == rows:
            if min_key is not None or max_key is not None:
                raise PackIntegrityError(
                    "null-only block must have null min_key/max_key"
                )
        else:
            if min_key is None or max_key is None or min_key > max_key:
                raise PackIntegrityError(
                    "block with numeric rows needs an ordered min_key/max_key"
                )
        if not isinstance(sha, str) or _HEX64.fullmatch(sha) is None:
            raise PackIntegrityError("catalog sha256 must be 64 lowercase hex chars")

        entries.append({
            "offset": offset,
            "payload_bytes": payload_bytes,
            "rows": rows,
            "nulls": nulls,
            "min_key": min_key,
            "max_key": max_key,
            "sha256": sha,
        })
        expected_offset = offset + _HEADER_SIZE + payload_bytes

    return entries, expected_offset


class _PackReader:
    """Single-pass, closeable iterator over verified pack rows.

    Reads on the source are the only thing charged to ``read_budget``;
    ``seek``/``tell`` and the catalog itself are free.  Rows retained for
    later delivery are charged by their original encoded size against
    ``retain_bytes``; the block currently being verified lives in a parse
    workspace and is released before any of its rows is delivered.
    """

    def __init__(self, source, entries, *, trusted, low, high,
                 include_null, budget, retain):
        self._source = source
        self._entries = entries
        self._trusted = trusted
        self._low = low
        self._high = high
        self._include_null = include_null
        self._budget = budget
        self._retain_limit = retain

        self._used = 0
        self._index = 0
        self._phase = "queue"  # "queue" delivers retained rows, "replay" re-reads
        self._queue = deque()  # (key, text, encoded_size)
        self._retained = 0
        self._replay_remaining = 0
        self._seen_number = False
        self._last_number = None
        self._closed = False

    # -- iterator protocol -------------------------------------------------

    def __iter__(self):
        return self

    def __next__(self):
        if self._closed:
            raise StopIteration
        while True:
            if self._phase == "replay":
                row = self._next_replay_row()
                if row is not None:
                    return row
                # Replay of this block finished; fall through to the next.
            if self._queue:
                key, text, encoded_size = self._queue.popleft()
                self._retained -= encoded_size
                return key, text
            if self._index >= len(self._entries):
                raise StopIteration
            entry = self._entries[self._index]
            self._index += 1
            # Only a digest-authenticated catalog lets range fields skip
            # bytes; without that evidence every block is read and verified,
            # and the filters only remove decoded rows afterwards.
            if self._trusted and not self._block_wanted(entry):
                continue
            self._verify_and_stage(entry)

    def close(self):
        # The source stream is owned by the caller and is not closed here.
        self._closed = True
        self._queue.clear()
        self._retained = 0
        self._replay_remaining = 0
        self._phase = "queue"

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # -- filtering ---------------------------------------------------------

    def _row_wanted(self, key):
        if key is None:
            return self._include_null
        if self._low is not None and key < self._low:
            return False
        if self._high is not None and key > self._high:
            return False
        return True

    def _block_wanted(self, entry):
        wanted = self._include_null and entry["nulls"] > 0
        min_key = entry["min_key"]
        if min_key is not None:
            low_ok = self._low is None or entry["max_key"] >= self._low
            high_ok = self._high is None or min_key <= self._high
            wanted = wanted or (low_ok and high_ok)
        return wanted

    # -- bounded IO --------------------------------------------------------

    def _read_exact(self, size):
        parts = []
        remaining = size
        while remaining:
            allowed = self._budget - self._used
            if allowed <= 0:
                raise ReadBudgetExceeded(
                    f"read budget of {self._budget} bytes exhausted"
                )
            # Ask for exactly what is still needed.  The allowance check
            # above runs before every read, so a source obeying the standard
            # ``read(n)`` contract (at most ``n`` bytes) can never consume
            # past the budget; short reads are handled by the fill loop.
            chunk = self._source.read(remaining)
            if not chunk:
                raise PackIntegrityError(
                    "pack file ended before the catalog-declared bytes were read"
                )
            if not isinstance(chunk, (bytes, bytearray)) or len(chunk) > remaining:
                raise PackIntegrityError(
                    "source.read(n) returned invalid or oversized data"
                )
            if len(chunk) > allowed:
                raise ReadBudgetExceeded(
                    f"read budget of {self._budget} bytes exhausted"
                )
            self._used += len(chunk)
            remaining -= len(chunk)
            parts.append(chunk)
        return b"".join(parts)

    # -- block verification and staging ------------------------------------

    def _verify_and_stage(self, entry):
        self._source.seek(entry["offset"])
        header = self._read_exact(_HEADER_SIZE)
        if header[:4] != _MAGIC:
            raise PackIntegrityError("bad block magic")
        header_length = struct.unpack(">I", header[4:8])[0]
        header_digest = header[8:40]
        if header_length != entry["payload_bytes"]:
            raise PackIntegrityError(
                "block header length does not match the catalog"
            )

        payload = self._read_exact(entry["payload_bytes"])
        digest = hashlib.sha256(payload).digest()
        if digest != header_digest or digest.hex() != entry["sha256"]:
            raise PackIntegrityError("block payload hash mismatch")

        queue = deque()
        retained = 0
        overflow = False
        rows = 0
        nulls = 0
        observed_min = None
        observed_max = None
        position = 0
        payload_len = len(payload)

        while position < payload_len:
            key, text, encoded_size, position = self._parse_row(
                payload, position
            )

            if key is None:
                if self._seen_number:
                    raise PackIntegrityError(
                        "None key appears after a numeric key"
                    )
                nulls += 1
            else:
                if self._seen_number and key < self._last_number:
                    raise PackIntegrityError("numeric keys are not ordered")
                self._seen_number = True
                self._last_number = key
                if observed_min is None or key < observed_min:
                    observed_min = key
                if observed_max is None or key > observed_max:
                    observed_max = key
            rows += 1

            if self._row_wanted(key):
                if not overflow and retained + encoded_size <= self._retain_limit:
                    queue.append((key, text, encoded_size))
                    retained += encoded_size
                else:
                    # Hits do not fit in the residence budget together;
                    # forget them and re-read the verified payload instead.
                    overflow = True
                    queue.clear()
                    retained = 0

        if rows != entry["rows"] or nulls != entry["nulls"]:
            raise PackIntegrityError(
                "block row/null counts do not match the catalog"
            )
        if observed_min != entry["min_key"] or observed_max != entry["max_key"]:
            raise PackIntegrityError(
                "block key range does not match the catalog"
            )

        # The verification workspace (the payload bytes) is released before
        # any row of this block is delivered.
        if overflow:
            # Guarantee: one extra payload read (no header) must cover every
            # hit of the block; confirm the budget before the first row goes
            # out so a short budget never yields a partial block.
            if self._used + entry["payload_bytes"] > self._budget:
                raise ReadBudgetExceeded(
                    "not enough read budget to re-fetch matching rows"
                )
            self._source.seek(entry["offset"] + _HEADER_SIZE)
            self._phase = "replay"
            self._replay_remaining = payload_len
            self._queue.clear()
            self._retained = 0
        else:
            self._phase = "queue"
            self._queue = queue
            self._retained = retained

    @staticmethod
    def _parse_row(payload, position):
        start = position
        payload_len = len(payload)
        if position >= payload_len:
            raise PackIntegrityError("truncated row encoding")
        tag = payload[position]
        position += 1
        if tag == _TAG_NULL:
            key = None
        elif tag == _TAG_KEY:
            if position + 8 > payload_len:
                raise PackIntegrityError("truncated key encoding")
            key = int.from_bytes(
                payload[position:position + 8], "big", signed=True
            )
            position += 8
        else:
            raise PackIntegrityError(f"unknown key tag {tag}")
        if position + 2 > payload_len:
            raise PackIntegrityError("truncated text length")
        text_len = int.from_bytes(
            payload[position:position + 2], "big"
        )
        position += 2
        if text_len > _MAX_TEXT_BYTES:
            raise PackIntegrityError("text longer than 1024 UTF-8 bytes")
        if position + text_len > payload_len:
            raise PackIntegrityError("truncated text bytes")
        text_bytes = payload[position:position + text_len]
        position += text_len
        try:
            text = bytes(text_bytes).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PackIntegrityError("text is not valid UTF-8") from exc
        encoded_size = position - start
        return key, text, encoded_size, position

    def _next_replay_row(self):
        # Re-fetching rows of an already verified, immutable block.  Only
        # the current row is held while it is being returned.
        while self._replay_remaining:
            tag = self._read_exact(1)[0]
            if tag == _TAG_NULL:
                key = None
            elif tag == _TAG_KEY:
                key = int.from_bytes(self._read_exact(8), "big", signed=True)
            else:
                raise PackIntegrityError(f"unknown key tag {tag}")
            text_len = int.from_bytes(self._read_exact(2), "big")
            if text_len > _MAX_TEXT_BYTES:
                raise PackIntegrityError("text longer than 1024 UTF-8 bytes")
            text_bytes = self._read_exact(text_len)
            row_size = (1 if key is None else 9) + 2 + text_len
            self._replay_remaining -= row_size
            if self._replay_remaining < 0:
                raise PackIntegrityError("replay ran past the block payload")
            try:
                text = text_bytes.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise PackIntegrityError("text is not valid UTF-8") from exc
            if self._row_wanted(key):
                return key, text
        if self._replay_remaining != 0:
            raise PackIntegrityError("replay ended mid-block")
        self._phase = "queue"
        return None


def read_rows(source, catalog, *, low=None, high=None, include_null=False,
              catalog_sha256=None, read_budget, retain_bytes):
    """Return a closeable, single-use iterator of ``(key, text)`` rows.

    ``low``/``high`` are inclusive numeric bounds; ``None`` means unbounded.
    ``include_null`` alone controls whether ``None``-keyed rows are emitted.
    ``read_budget`` counts every byte actually read from ``source``
    (headers and re-reads included); ``retain_bytes`` caps rows kept for
    later delivery, charged by their original encoded size.  The source
    stream is never closed by the reader.
    """
    if low is not None and (not _is_int(low)):
        raise ValueError("low must be an integer or None")
    if high is not None and (not _is_int(high)):
        raise ValueError("high must be an integer or None")
    if low is not None and high is not None and low > high:
        raise ValueError("low must not be greater than high")
    if not isinstance(include_null, bool):
        raise ValueError("include_null must be a boolean")
    _bounded_size(read_budget, _MAX_READ_BUDGET, "read_budget")
    _bounded_size(retain_bytes, _MAX_RETAIN_BYTES, "retain_bytes")
    if catalog_sha256 is not None and not isinstance(catalog_sha256, str):
        raise ValueError("catalog_sha256 must be a hex string or None")

    entries, expected_end = _validate_catalog(catalog)

    trusted = False
    if catalog_sha256 is not None:
        wanted = catalog_sha256.lower()
        actual = hashlib.sha256(bytes(catalog)).hexdigest()
        if _HEX64.fullmatch(wanted) is None or actual != wanted:
            # No silent downgrade: an unauthenticated catalog must not be
            # trusted for block skipping.
            raise PackIntegrityError(
                "catalog bytes do not match the trusted catalog_sha256"
            )
        trusted = True

    # Length-only evidence (seek/tell are not charged) catches truncation
    # and trailing bytes even when no block ever needs to be read.
    source.seek(0, 2)
    file_size = source.tell()
    if not _is_int(file_size) or file_size < 0 or file_size != expected_end:
        raise PackIntegrityError(
            "file length does not match the catalog block layout"
        )

    return _PackReader(
        source, entries,
        trusted=trusted, low=low, high=high,
        include_null=include_null,
        budget=read_budget, retain=retain_bytes,
    )
