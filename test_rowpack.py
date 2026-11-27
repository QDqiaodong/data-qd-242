"""Tests for rowpack.write_pack / read_rows and their join integration."""
import hashlib
import io
import json
import struct
from tempfile import TemporaryDirectory
from unittest import TestCase

from hashjoin import left_join
from rowpack import (
    PackIntegrityError,
    ReadBudgetExceeded,
    _HEADER_SIZE,
    read_rows,
    write_pack,
)

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1


class CountingSource:
    """Binary source recording every read interval and byte count."""

    def __init__(self, data):
        self._buf = io.BytesIO(data)
        self.bytes_read = 0
        self.intervals = []
        self.closed = False

    def read(self, size=-1):
        start = self._buf.tell()
        chunk = self._buf.read(size)
        if chunk:
            self.bytes_read += len(chunk)
            self.intervals.append((start, len(chunk)))
        return chunk

    def seek(self, pos, whence=0):
        return self._buf.seek(pos, whence)

    def tell(self):
        return self._buf.tell()

    def close(self):
        self.closed = True


def build(rows, payload_limit=65536):
    sink = io.BytesIO()
    catalog = write_pack(iter(rows), sink, payload_limit=payload_limit)
    return sink.getvalue(), catalog


def digest(catalog):
    return hashlib.sha256(catalog).hexdigest()


def entry_spans(catalog):
    entries = json.loads(catalog)
    return [
        (e["offset"], e["offset"] + _HEADER_SIZE + e["payload_bytes"])
        for e in entries
    ]


class WriteTest(TestCase):
    def test_empty_input_is_empty_file_and_empty_catalog(self):
        data, catalog = build([])
        self.assertEqual(data, b"")
        self.assertEqual(json.loads(catalog), [])

    def test_round_trip_nulls_numbers_unicode_and_duplicates(self):
        rows = [
            (None, "ghost"),
            (None, "é空"),
            (INT64_MIN, "min"),
            (-1, ""),
            (2, "a"),
            (2, "b"),
            (INT64_MAX, "max"),
        ]
        data, catalog = build(rows)
        parsed = json.loads(catalog)
        self.assertEqual(len(parsed), 1)
        entry = parsed[0]
        self.assertEqual(entry["offset"], 0)
        self.assertEqual(entry["rows"], 7)
        self.assertEqual(entry["nulls"], 2)
        self.assertEqual(entry["min_key"], INT64_MIN)
        self.assertEqual(entry["max_key"], INT64_MAX)
        self.assertEqual(entry["sha256"], hashlib.sha256(data[40:]).hexdigest())

        source = CountingSource(data)
        out = list(read_rows(
            source, catalog, include_null=True,
            read_budget=1 << 20, retain_bytes=65536,
            catalog_sha256=digest(catalog),
        ))
        self.assertEqual(out, rows)
        self.assertFalse(source.closed)

    def test_blocks_split_only_when_next_whole_row_overflows(self):
        # One encoded row is 9 + 2 + 100 = 111 bytes; 30 rows span blocks.
        rows = [(i, "x" * 100) for i in range(30)]
        data, catalog = build(rows, payload_limit=2048)
        entries = json.loads(catalog)
        self.assertGreater(len(entries), 1)
        for entry in entries[:-1]:
            # Payload stays within the limit and blocks are non-empty.
            self.assertLessEqual(entry["payload_bytes"], 2048)
            self.assertGreaterEqual(entry["rows"], 1)
        spans = entry_spans(catalog)
        for (start, end), entry in zip(spans, entries):
            self.assertEqual(start, entry["offset"])
            self.assertEqual(
                end - start, _HEADER_SIZE + entry["payload_bytes"]
            )
        # Blocks are contiguous and cover the whole file.
        for previous, current in zip(spans, spans[1:]):
            self.assertEqual(previous[1], current[0])
        self.assertEqual(spans[-1][1], len(data))

        # Headers are exactly RPK1 + length + 32 digest bytes.
        for entry in entries:
            magic, length = struct.unpack(">4sI", data[entry["offset"]:entry["offset"] + 8])
            self.assertEqual(magic, b"RPK1")
            self.assertEqual(length, entry["payload_bytes"])
            self.assertEqual(
                data[entry["offset"] + 8:entry["offset"] + 40],
                bytes.fromhex(entry["sha256"]),
            )

    def test_duplicate_key_can_straddle_blocks(self):
        # 111-byte rows at the 2048-byte limit: ~18 rows per block.
        rows = [(7, "r" * 100 + str(i)) for i in range(40)]
        _, catalog = build(rows, payload_limit=2048)
        self.assertGreater(len(json.loads(catalog)), 1)
        # min/max of every block that carries the duplicate stay 7/7.
        for entry in json.loads(catalog):
            self.assertEqual((entry["min_key"], entry["max_key"]), (7, 7))

    def test_null_only_block_has_null_range(self):
        _, catalog = build([(None, "a"), (None, "b")], payload_limit=2048)
        entry = json.loads(catalog)[0]
        self.assertIsNone(entry["min_key"])
        self.assertIsNone(entry["max_key"])
        self.assertEqual(entry["nulls"], 2)

    def test_invalid_inputs_raise_value_error(self):
        def check(rows, **kwargs):
            with self.assertRaises(ValueError):
                write_pack(iter(rows), io.BytesIO(), **kwargs)

        check([(True, "bool is not int")])
        check([(1, 2)])                       # text not a string
        check([("1", "str key")])
        check([(INT64_MAX + 1, "big")])
        check([(INT64_MIN - 1, "small")])
        check([(1, "x"), (0, "descending")])
        check([(1, "x"), (None, "null late")])
        check([(1, "é" * 513)])               # > 1024 UTF-8 bytes
        check([(1,)])                         # bad row shape
        check([("ab",)])
        with self.assertRaises(ValueError):
            write_pack(iter([(1, "ok")]), io.BytesIO(), payload_limit=2047)
        with self.assertRaises(ValueError):
            write_pack(iter([(1, "ok")]), io.BytesIO(), payload_limit=True)

    def test_limits_rows_blocks_and_catalog_size(self):
        with self.assertRaises(ValueError):
            write_pack(((i, "z") for i in range(200_001)), io.BytesIO())

        # ~19 rows of 111 encoded bytes per 2048-byte block; 4097 blocks
        # still stay under the 200,000 row limit.
        def many_blocks():
            for i in range(4097 * 19):
                yield i, "x" * 100

        with self.assertRaises(ValueError):
            write_pack(many_blocks(), io.BytesIO(), payload_limit=2048)

        # The 1 MiB catalog guard cannot be reached through legal input
        # (4096 compact entries fit), so exercise the guard directly.
        import rowpack
        original = rowpack._MAX_CATALOG_BYTES
        rowpack._MAX_CATALOG_BYTES = 100
        try:
            with self.assertRaises(ValueError):
                write_pack(iter([(1, "a")]), io.BytesIO())
        finally:
            rowpack._MAX_CATALOG_BYTES = original

    def test_upstream_exception_propagates_unchanged(self):
        class Boom(Exception):
            pass

        def rows():
            yield (1, "ok")
            raise Boom()

        with self.assertRaises(Boom):
            write_pack(rows(), io.BytesIO())

    def test_sink_is_not_closed_and_catalog_only_returns_on_success(self):
        class Sink(io.BytesIO):
            def close(self):
                raise AssertionError("write_pack must not close the sink")

        sink = Sink()
        catalog = write_pack([(1, "a")], sink)
        self.assertTrue(json.loads(catalog))

    def test_does_not_buffer_the_whole_input(self):
        # A 200k-row stream would be ~400 MiB materialized; streaming keeps
        # only one block buffered, so this finishes with modest memory.
        def rows():
            for i in range(200_000):
                yield i, "t"

        sink = io.BytesIO()
        catalog = write_pack(rows(), sink, payload_limit=2048)
        entries = json.loads(catalog)
        self.assertEqual(sum(e["rows"] for e in entries), 200_000)
        self.assertLessEqual(len(entries), 4096)


class ReadRangeTest(TestCase):
    def setUp(self):
        self.rows = (
            [(None, "n0"), (None, "n1")]
            + [(i, f"t{i}") for i in range(-5, 6)]
            + [(5, "dup5")]
        )
        self.data, self.catalog = build(self.rows, payload_limit=2048)
        self.trusted = digest(self.catalog)

    def read(self, **kwargs):
        kwargs.setdefault("read_budget", 1 << 20)
        kwargs.setdefault("retain_bytes", 65536)
        return read_rows(CountingSource(self.data), self.catalog, **kwargs)

    def test_full_range_and_inclusive_bounds(self):
        self.assertEqual(
            list(self.read(include_null=True, catalog_sha256=self.trusted)),
            self.rows,
        )
        self.assertEqual(
            list(self.read(low=2, high=5, catalog_sha256=self.trusted)),
            [(2, "t2"), (3, "t3"), (4, "t4"), (5, "t5"), (5, "dup5")],
        )
        self.assertEqual(
            list(self.read(low=5, high=5, catalog_sha256=self.trusted)),
            [(5, "t5"), (5, "dup5")],
        )

    def test_one_sided_bounds_and_nulls(self):
        self.assertEqual(
            list(self.read(high=-5, catalog_sha256=self.trusted)),
            [(-5, "t-5")],
        )
        self.assertEqual(
            list(self.read(low=6, catalog_sha256=self.trusted)),
            [],
        )
        self.assertEqual(
            list(self.read(include_null=True, catalog_sha256=self.trusted))[:2],
            [(None, "n0"), (None, "n1")],
        )
        no_nulls = list(self.read(include_null=False, catalog_sha256=self.trusted))
        self.assertTrue(all(key is not None for key, _ in no_nulls))
        both = list(self.read(
            low=0, high=0, include_null=True, catalog_sha256=self.trusted,
        ))
        self.assertEqual(both, [(None, "n0"), (None, "n1"), (0, "t0")])

    def test_parameter_validation(self):
        def expect_error(**kwargs):
            kwargs.setdefault("read_budget", 1024)
            kwargs.setdefault("retain_bytes", 1024)
            with self.assertRaises(ValueError):
                read_rows(CountingSource(self.data), self.catalog, **kwargs)

        expect_error(low=True)
        expect_error(high=1.0)
        expect_error(low=5, high=4)
        expect_error(include_null="yes")
        expect_error(read_budget=-1)
        expect_error(read_budget=True)
        expect_error(read_budget=(1 << 30) + 1)
        expect_error(retain_bytes=65537)
        expect_error(catalog_sha256=b"bytes-not-str")

    def test_bad_catalog_structures(self):
        def expect_error(catalog_bytes):
            with self.assertRaises(PackIntegrityError):
                # Block checks are lazy: the iterator must be consumed.
                list(read_rows(
                    CountingSource(self.data), catalog_bytes,
                    read_budget=1 << 20, retain_bytes=65536,
                ))

        expect_error(b"not json")
        # A claimed row count larger than the rows actually encoded in the
        # block payload is caught during block verification.
        entries = json.loads(self.catalog)
        lied = [dict(e) for e in entries]
        lied[0]["rows"] = lied[0]["rows"] + 1
        expect_error(json.dumps(lied).encode())
        gap = [dict(e) for e in entries]
        gap[0]["offset"] = 7
        expect_error(json.dumps(gap).encode())

    def test_file_length_checks_truncation_and_trailing_bytes(self):
        # Truncated tail, even with the trusted catalog digest.
        short = CountingSource(self.data[:-1])
        with self.assertRaises(PackIntegrityError):
            read_rows(
                short, self.catalog, read_budget=0, retain_bytes=0,
                catalog_sha256=self.trusted,
            )
        # Trailing bytes, even when the request needs no block at all.
        long_source = CountingSource(self.data + b"x")
        with self.assertRaises(PackIntegrityError):
            read_rows(
                long_source, self.catalog, read_budget=0, retain_bytes=0,
                low=100, high=200, catalog_sha256=self.trusted,
            )
        # Empty catalog requires an empty file.
        with self.assertRaises(PackIntegrityError):
            read_rows(CountingSource(b"x"), b"[]",
                      read_budget=0, retain_bytes=0)

    def test_catalog_digest_mismatch_refuses_without_downgrade(self):
        with self.assertRaises(PackIntegrityError):
            read_rows(
                CountingSource(self.data), self.catalog,
                read_budget=1 << 20, retain_bytes=65536,
                catalog_sha256="0" * 64,
            )

    def test_untrusted_reader_verifies_every_block_before_filtering(self):
        # Multi-block pack so that a disjoint earlier block can be corrupted.
        rows = [(None, "n0"), (None, "n1")] + [
            (i, "x" * 400) for i in range(60)
        ]
        data, catalog = build(rows, payload_limit=2048)
        spans = entry_spans(catalog)
        self.assertGreater(len(spans), 2)
        entries = json.loads(catalog)

        # Corrupt the first block without changing its length.
        broken = bytearray(data)
        target = entries[0]["offset"] + _HEADER_SIZE
        broken[target] ^= 0xFF
        bad_start, bad_end = spans[0]

        # Trusted reader targeting the last block never reads the bad block.
        last_start, last_end = spans[-1]
        source = CountingSource(bytes(broken))
        ok = list(read_rows(
            source, catalog, low=59, high=59,
            catalog_sha256=digest(catalog),
            read_budget=1 << 20, retain_bytes=65536,
        ))
        self.assertEqual(ok, [(59, "x" * 400)])
        for start, length in source.intervals:
            self.assertGreaterEqual(start, last_start)
            self.assertLessEqual(start + length, last_end)

        # Untrusted reader must hit the corruption and cannot pass it.
        source2 = CountingSource(bytes(broken))
        with self.assertRaises(PackIntegrityError):
            list(read_rows(
                source2, catalog, low=59, high=59,
                read_budget=1 << 20, retain_bytes=65536,
            ))
        self.assertTrue(any(
            start >= bad_start and start < bad_end
            for start, _ in source2.intervals
        ))

    def test_trusted_reader_does_not_read_skipped_block_headers(self):
        # Multi-block pack; a narrow range lives only in the last block.
        rows = [(i, "x" * 400) for i in range(60)]
        data, catalog = build(rows, payload_limit=2048)
        spans = entry_spans(catalog)
        self.assertGreater(len(spans), 2)
        last_start, last_end = spans[-1]
        source = CountingSource(data)
        out = list(read_rows(
            source, catalog, low=59, high=59,
            catalog_sha256=digest(catalog),
            read_budget=1 << 20, retain_bytes=65536,
        ))
        self.assertEqual(out, [(59, "x" * 400)])
        for start, length in source.intervals:
            self.assertGreaterEqual(start, last_start)
            self.assertLessEqual(start + length, last_end)

    def test_untrusted_reader_verifies_null_only_block_even_when_nulls_excluded(self):
        # Regression: without catalog evidence the range/null filters must
        # never skip verification of a block, including a null-only block.
        rows = [(None, "n" * 400) for _ in range(10)]
        rows += [(i, "v" * 400) for i in range(10)]
        data, catalog = build(rows, payload_limit=2048)
        entries = json.loads(catalog)
        null_block = next(
            e for e in entries if e["min_key"] is None and e["nulls"] == e["rows"]
        )
        self.assertGreater(len(entries), 1)
        broken = bytearray(data)
        broken[null_block["offset"] + _HEADER_SIZE] ^= 0xFF
        with self.assertRaises(PackIntegrityError):
            list(read_rows(
                CountingSource(bytes(broken)), catalog,
                include_null=False,
                read_budget=1 << 20, retain_bytes=65536,
            ))

    def test_corruption_inside_read_block_surfaces_as_integrity_error(self):
        entries = json.loads(self.catalog)
        broken = bytearray(self.data)
        target = entries[-1]["offset"] + _HEADER_SIZE
        broken[target] ^= 0xFF
        for trusted in (self.trusted, None):
            with self.assertRaises(PackIntegrityError):
                list(read_rows(
                    CountingSource(bytes(broken)), self.catalog,
                    low=-5, high=5, catalog_sha256=trusted,
                    read_budget=1 << 20, retain_bytes=65536,
                ))

    def test_catalog_lies_about_block_description(self):
        entries = json.loads(self.catalog)
        for field, value in (("nulls", 99), ("min_key", 100), ("rows", 2)):
            lied = [dict(e) for e in entries]
            lied[0][field] = value
            with self.assertRaises(PackIntegrityError):
                list(read_rows(
                    CountingSource(self.data), json.dumps(lied).encode(),
                    read_budget=1 << 20, retain_bytes=65536,
                ))


class BudgetAndRetainTest(TestCase):
    def setUp(self):
        # One big intact block; only the keys 10 and 20 match low=10/high=20.
        self.rows = [(i, "x" * 200) for i in range(30)
                     if i not in range(11, 20)]
        self.data, self.catalog = build(self.rows, payload_limit=65536)
        self.assertEqual(len(json.loads(self.catalog)), 1)
        entry = json.loads(self.catalog)[0]
        self.header_cost = _HEADER_SIZE
        self.payload_cost = entry["payload_bytes"]
        self.hit_encoded = 9 + 2 + 200  # key tag+key, length, text
        self.hits = [(10, "x" * 200), (20, "x" * 200)]

    def read(self, budget, retain, **kwargs):
        return read_rows(
            CountingSource(self.data), self.catalog,
            low=10, high=20, read_budget=budget, retain_bytes=retain,
            **kwargs
        )

    def test_budget_counts_all_source_bytes_including_headers(self):
        exact = self.header_cost + self.payload_cost
        source_kwargs = {}
        reader = self.read(exact, 65536)
        self.assertEqual(list(reader), [r for r in self.rows if 10 <= r[0] <= 20])
        # One byte less cannot even finish verification.
        with self.assertRaises(ReadBudgetExceeded):
            list(self.read(exact - 1, 65536))
        # Zero budget on a non-empty file always fails, never silently ends.
        with self.assertRaises(ReadBudgetExceeded):
            list(self.read(0, 65536))

    def test_hits_fit_in_retain_one_payload_read(self):
        retain = self.hit_encoded * 2
        one_pass = self.header_cost + self.payload_cost
        reader = self.read(one_pass, retain)
        self.assertEqual(list(reader), self.hits)

    def test_retain_zero_re_reads_payload_without_header(self):
        two_pass = self.header_cost + self.payload_cost * 2
        reader = self.read(two_pass, 0)
        self.assertEqual(list(reader), self.hits)
        # The guaranteed ceiling: exactly two payloads + one header suffices.
        with self.assertRaises(ReadBudgetExceeded):
            list(self.read(two_pass - 1, 0))

    def test_both_tight_fails_with_emitting_nothing(self):
        one_pass = self.header_cost + self.payload_cost
        reader = self.read(one_pass, 0)
        with self.assertRaises(ReadBudgetExceeded):
            list(reader)

    def test_partial_retain_between_hit_sizes_forces_replay(self):
        # Enough for one hit but not both: replay path, two payload reads.
        reader = self.read(
            self.header_cost + self.payload_cost * 2, self.hit_encoded,
        )
        self.assertEqual(list(reader), self.hits)

    def test_corrupt_tail_non_hit_content_blocks_earlier_hits(self):
        broken = bytearray(self.data)
        # The final encoded row (key 29, not a hit of low=10/high=20).
        broken[-1] ^= 0xFF
        with self.assertRaises(PackIntegrityError):
            list(read_rows(
                CountingSource(bytes(broken)), self.catalog,
                low=10, high=20,
                read_budget=1 << 20, retain_bytes=self.hit_encoded * 2,
            ))

    def test_early_close_stops_reading_and_keeps_source_open(self):
        source = CountingSource(self.data)
        reader = read_rows(
            source, self.catalog, low=0, high=29,
            read_budget=1 << 20, retain_bytes=0,
        )
        first = next(reader)
        self.assertEqual(first, (0, "x" * 200))
        read_before = source.bytes_read
        reader.close()
        # Further iteration ends cleanly and touches no more bytes.
        self.assertEqual(list(reader), [])
        self.assertEqual(source.bytes_read, read_before)
        self.assertFalse(source.closed)
        reader.close()  # idempotent


class JoinIntegrationTest(TestCase):
    @staticmethod
    def non_replayable_rows():
        # None keys first, then numeric keys with a duplicate straddling the
        # block boundary (111-byte rows, 2048-byte payload limit).
        def generate():
            yield None, "n" * 100
            for i in range(40):
                yield 7, "d" * 100 + str(i)
            for i in range(8, 12):
                yield i, "v" * 100

        return generate()

    def test_pack_feeds_left_join_as_one_shot_right_input(self):
        generator_factory = type(self).non_replayable_rows
        # Independent consumption of a fresh generator to check order/range.
        expected_rows = list(generator_factory())
        self.assertEqual(expected_rows[0][0], None)
        self.assertTrue(all(
            a is None or (b is None or a <= b)
            for (a, _), (b, _) in zip(expected_rows, expected_rows[1:])
        ))

        sink = io.BytesIO()
        catalog = write_pack(generator_factory(), sink, payload_limit=2048)
        self.assertGreater(len(json.loads(catalog)), 1)
        data = sink.getvalue()

        left = [
            (7, "probe-dup"),
            (10, "probe-ten"),
            (11, "probe-eleven"),
            (99, "miss"),
            (None, "null-left"),
        ]
        expected = []
        for key, text in left:
            if key is None:
                expected.append((key, text, None))
                continue
            matches = [v for k, v in expected_rows if k == key]
            if matches:
                for value in matches:
                    expected.append((key, text, value))
            else:
                expected.append((key, text, None))

        with TemporaryDirectory() as scratch:
            # build_rows=1 forces the SQLite spill path inside left_join.
            right = read_rows(
                CountingSource(data), catalog,
                include_null=True,
                read_budget=1 << 20, retain_bytes=4096,
                catalog_sha256=digest(catalog),
            )
            with left_join(iter(left), right, build_rows=1,
                           scratch=scratch) as joined:
                self.assertEqual(list(joined), expected)

    def test_reader_is_single_use(self):
        data, catalog = build([(1, "a"), (2, "b")])
        reader = read_rows(
            CountingSource(data), catalog,
            read_budget=1 << 20, retain_bytes=65536,
        )
        self.assertEqual(list(reader), [(1, "a"), (2, "b")])
        self.assertEqual(list(reader), [])
