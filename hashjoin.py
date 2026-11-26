"""Streaming joins with bounded build/state and disk overflow."""
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple, Optional


def _checked(rows):
    for key, data in rows:
        if key is not None and (type(key) is not int or not -(1 << 63) <= key < 1 << 63):
            raise ValueError("expected signed 64-bit integer or None")
        if type(data) is not str:
            raise ValueError("expected text payload")
        yield key, data


def _memory(table, left):
    for key, left_data in left:
        matches = table.get(key) if key is not None else None
        for right_data in matches or (None,):
            yield key, left_data, right_data


def _disk(db, left, buckets):
    for key, left_data in left:
        found = False
        if key is not None:
            with closing(db.execute(
                "SELECT value FROM build WHERE bucket=? AND key=? ORDER BY seq", (key % buckets, key)
            )) as values:
                for (right_data,) in values:
                    found = True
                    yield key, left_data, right_data
        if not found:
            yield key, left_data, None


@contextmanager
def left_join(left, right, *, build_rows=64, partitions=8, scratch=None):
    """Yield join rows in left order and, for duplicates, right order."""
    if type(build_rows) is not int or build_rows < 1:
        raise ValueError("build_rows must be positive")
    if type(partitions) is not int or not 1 <= partitions <= 65536:
        raise ValueError("invalid partition count")
    table = {}
    count = 0
    right = _checked(right)
    for key, data in right:
        if key is None:
            continue
        if count == build_rows:
            break
        table.setdefault(key, []).append(data)
        count += 1
    else:
        with closing(_memory(table, _checked(left))) as rows:
            yield rows
        return

    with TemporaryDirectory(prefix="join-", dir=scratch) as tmp:
        with closing(sqlite3.connect(Path(tmp) / "build.sqlite")) as db:
            db.execute("CREATE TABLE build(seq INTEGER PRIMARY KEY, bucket INTEGER, key INTEGER, value TEXT)")
            db.execute("CREATE INDEX lookup ON build(bucket, key, seq)")

            def entries():
                for old_key, values in table.items():
                    for value in values:
                        yield old_key % partitions, old_key, value
                yield key % partitions, key, data
                for rest_key, value in right:
                    if rest_key is not None:
                        yield rest_key % partitions, rest_key, value

            with db:
                db.executemany("INSERT INTO build(bucket,key,value) VALUES (?,?,?)", entries())
            table.clear()
            with closing(_disk(db, _checked(left), partitions)) as rows:
                yield rows


_TS_MAX = 10 ** 12
_KEY_MIN = -(1 << 63)
_KEY_MAX = (1 << 63) - 1
# Larger than every legal timestamp plus distance; used for an explicit end.
# Keep it below SQLite's maximum signed 64-bit integer.
_INF_WATERMARK = 10 ** 18


class _WindowRow(NamedTuple):
    rid: int
    side: str
    seq: int
    key: Optional[int]
    ts: int
    text: str
    matched: int


def _bounded_int(value, low, high, label):
    # ``bool`` is a subclass of int, but is deliberately not accepted here.
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{label} must be an integer in [{low}, {high}]")
    return value


def _parse_window_event(event):
    if not isinstance(event, (tuple, list)) or not event:
        raise ValueError("window join event must be a non-empty tuple")

    kind = event[0]
    if kind == "row":
        if len(event) != 5:
            raise ValueError("row event must be ('row', side, key, timestamp, text)")
        _, side, key, ts, text = event
        if side not in ("L", "R"):
            raise ValueError("side must be 'L' or 'R'")
        if key is not None and (
            type(key) is not int or not _KEY_MIN <= key <= _KEY_MAX
        ):
            raise ValueError("key must be a signed 64-bit integer or None")
        _bounded_int(ts, 0, _TS_MAX, "timestamp")
        if not isinstance(text, str):
            raise ValueError("text must be a string")
        try:
            text_size = len(text.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise ValueError("text must be valid UTF-8") from exc
        if text_size > 1024:
            raise ValueError("text must encode to at most 1024 UTF-8 bytes")
        return "row", side, key, ts, text

    if kind == "watermark":
        if len(event) != 3:
            raise ValueError("watermark event must be ('watermark', side, timestamp)")
        _, side, ts = event
        if side not in ("L", "R"):
            raise ValueError("side must be 'L' or 'R'")
        _bounded_int(ts, 0, _TS_MAX, "watermark timestamp")
        return "watermark", side, ts

    if kind == "end":
        if len(event) != 2:
            raise ValueError("end event must be ('end', side)")
        _, side = event
        if side not in ("L", "R"):
            raise ValueError("side must be 'L' or 'R'")
        return "end", side

    raise ValueError("unknown window join event type")


class _WindowJoinEngine:
    def __init__(self, source, distance, state_rows, spill, scratch):
        self.source = source
        self.distance = distance
        self.state_rows = state_rows
        self.spill = spill
        self.scratch = scratch

        self.rid_sequence = 0
        self.sequences = {"L": 0, "R": 0}
        self.watermarks = {"L": None, "R": None}
        self.ended = {"L": False, "R": False}
        self.resident = 0
        self.closed = False

        # The caller promises no concurrent calls; disabling the thread
        # affinity check also supports sequential hand-off between threads.
        self.memory = sqlite3.connect(":memory:", check_same_thread=False)
        self._create_schema(self.memory, "mem")
        self.memory.commit()

        self.disk = None
        self.temporary_directory = None

    @staticmethod
    def _create_schema(conn, table):
        conn.execute(
            f"""
            CREATE TABLE {table} (
                rid INTEGER PRIMARY KEY,
                side TEXT NOT NULL,
                seq INTEGER NOT NULL,
                key INTEGER,
                ts INTEGER NOT NULL,
                text TEXT NOT NULL,
                matched INTEGER NOT NULL
            )
            """
        )
        conn.execute(f"CREATE INDEX {table}_due ON {table}(side, ts, rid)")
        conn.execute(f"CREATE INDEX {table}_match ON {table}(side, key, ts, rid)")

    def close(self):
        if self.closed:
            return
        self.closed = True

        for conn in (self.memory, self.disk):
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

        if self.temporary_directory is not None:
            try:
                self.temporary_directory.cleanup()
            except OSError:
                pass

    def commit(self):
        self.memory.commit()
        if self.disk is not None:
            self.disk.commit()

    def apply_watermark(self, side, ts):
        if self.ended[side]:
            raise ValueError("event received after side end")
        old = self.watermarks[side]
        if old is not None and ts < old:
            raise ValueError("watermark moved backwards")
        self.watermarks[side] = ts

    def apply_end(self, side):
        if self.ended[side]:
            raise ValueError("duplicate end for side")
        self.ended[side] = True
        self.watermarks[side] = _INF_WATERMARK

    def prepare_row(self, side, key, ts, text):
        if self.ended[side]:
            raise ValueError("row received after side end")
        lower_bound = self.watermarks[side]
        if lower_bound is not None and ts < lower_bound:
            raise ValueError("row timestamp is below the side watermark")

        self.sequences[side] += 1
        self.rid_sequence += 1
        return _WindowRow(
            self.rid_sequence,
            side,
            self.sequences[side],
            key,
            ts,
            text,
            0,
        )

    def settles_immediately(self, row):
        opposite = "R" if row.side == "L" else "L"
        watermark = self.watermarks[opposite]
        return watermark is not None and watermark > row.ts + self.distance

    def add_pending(self, row):
        values = tuple(row)
        if self.resident < self.state_rows:
            self.memory.execute("INSERT INTO mem VALUES (?, ?, ?, ?, ?, ?, ?)", values)
            self.resident += 1
            return

        if not self.spill:
            raise BufferError("window join state_rows buffer is full")

        if self.disk is None:
            self.temporary_directory = TemporaryDirectory(
                prefix="window-full-", dir=self.scratch
            )
            path = Path(self.temporary_directory.name) / "spill.sqlite3"
            self.disk = sqlite3.connect(
                str(path), check_same_thread=False
            )
            # Temporary spill data needs no crash durability.
            self.disk.execute("PRAGMA synchronous=OFF")
            self._create_schema(self.disk, "pending")
            self.disk.commit()

        self.disk.execute(
            "INSERT INTO pending VALUES (?, ?, ?, ?, ?, ?, ?)", values
        )

    def _pop_due(self, conn, table, side, watermark):
        if conn is None or watermark is None:
            return None

        # watermark > ts + distance is equivalent, for integers, to
        # ts < watermark - distance.
        threshold = watermark - self.distance
        cursor = conn.execute(
            f"""
            SELECT rid, side, seq, key, ts, text, matched
            FROM {table}
            WHERE side = ? AND ts < ?
            ORDER BY ts, rid
            LIMIT 1
            """,
            (side, threshold),
        )
        data = cursor.fetchone()
        cursor.close()
        if data is None:
            return None

        row = _WindowRow(*data)
        conn.execute(f"DELETE FROM {table} WHERE rid = ?", (row.rid,))
        if table == "mem":
            self.resident -= 1
        return row

    def pop_due_row(self, side):
        opposite = "R" if side == "L" else "L"
        watermark = self.watermarks[opposite]

        row = self._pop_due(self.memory, "mem", side, watermark)
        if row is not None:
            return row
        return self._pop_due(self.disk, "pending", side, watermark)

    def candidates(self, conn, table, row):
        if conn is None or row.key is None:
            return

        low = row.ts - self.distance
        high = row.ts + self.distance
        cursor = conn.execute(
            f"""
            SELECT rid, side, seq, key, ts, text, matched
            FROM {table}
            WHERE side = ? AND key = ? AND ts BETWEEN ? AND ?
            ORDER BY ts, rid
            """,
            ("R" if row.side == "L" else "L", row.key, low, high),
        )
        try:
            while True:
                data = cursor.fetchone()
                if data is None:
                    break
                candidate = _WindowRow(*data)
                if not candidate.matched:
                    conn.execute(
                        f"UPDATE {table} SET matched = 1 WHERE rid = ?",
                        (candidate.rid,),
                    )
                yield candidate
        finally:
            cursor.close()

    @staticmethod
    def _record(row):
        return row.seq, row.key, row.ts, row.text

    def _pair(self, first, second):
        if first.side == "L":
            left, right = first, second
        else:
            left, right = second, first
        return self._record(left), self._record(right)

    def emit_settled(self, row):
        """Yield all not-yet-emitted pairs for a row that is now settling."""
        found_new_pair = False

        for conn, table in ((self.memory, "mem"), (self.disk, "pending")):
            if conn is None:
                continue
            for candidate in self.candidates(conn, table, row):
                found_new_pair = True
                yield self._pair(row, candidate)

        # row.matched records pairs already emitted when the other endpoint
        # settled first.  Such pairs are intentionally not emitted again.
        if not found_new_pair and not row.matched:
            if row.side == "L":
                yield self._record(row), None
            else:
                yield None, self._record(row)

    def settle_due(self, side):
        while True:
            row = self.pop_due_row(side)
            if row is None:
                return
            yield from self.emit_settled(row)


def _window_result_stream(engine):
    try:
        while True:
            try:
                event = next(engine.source)
            except StopIteration:
                if not engine.ended["L"] or not engine.ended["R"]:
                    raise ValueError("both event sides must have an explicit end")
                return

            parsed = _parse_window_event(event)
            kind = parsed[0]
            row = None
            side = key = ts = text = None

            if kind == "row":
                _, side, key, ts, text = parsed
                row = engine.prepare_row(side, key, ts, text)

                if key is None or engine.settles_immediately(row):
                    yield from engine.emit_settled(row)
                else:
                    # Raises BufferError for spill=False when the resident
                    # budget is already full.
                    engine.add_pending(row)

            elif kind == "watermark":
                _, side, ts = parsed
                engine.apply_watermark(side, ts)
                opposite = "R" if side == "L" else "L"
                yield from engine.settle_due(opposite)
                # Commit only after a settlement barrier, not per row.  The
                # single connection still sees its own uncommitted inserts.
                engine.commit()

            else:  # end
                _, side = parsed
                engine.apply_end(side)
                opposite = "R" if side == "L" else "L"
                yield from engine.settle_due(opposite)
                engine.commit()

            # Release the processed event's Python-level temporary values
            # before asking the source for another event.
            event = None
            parsed = None
            row = None
            side = key = ts = text = None
    finally:
        engine.close()


def window_full_join(events, *, distance, state_rows=64, spill=True, scratch=None):
    """Context manager returning a lazy event-time full outer join iterator."""
    _bounded_int(distance, 0, 1_000_000, "distance")
    if type(state_rows) is not int or state_rows <= 0:
        raise ValueError("state_rows must be a positive integer")
    if type(spill) is not bool:
        raise ValueError("spill must be a boolean")
    scratch_dir = None
    if scratch is not None:
        try:
            scratch_path = os.fspath(scratch)
        except TypeError as exc:
            raise ValueError("scratch must be a path-like directory or None") from exc
        # TemporaryDirectory mixes a str prefix with a bytes directory badly.
        scratch_dir = (
            os.fsdecode(scratch_path)
            if isinstance(scratch_path, bytes)
            else scratch_path
        )

    try:
        source = iter(events)
    except TypeError as exc:
        raise ValueError("events must be an iterable of window events") from exc

    @contextmanager
    def manager():
        engine = _WindowJoinEngine(
            source, distance, state_rows, spill, scratch_dir
        )
        results = _window_result_stream(engine)
        try:
            yield results
        finally:
            # Closing the generator runs its cleanup if it was started.
            results.close()
            # Also covers a context entered but never iterated.
            engine.close()

    return manager()
