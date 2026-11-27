"""Streaming joins with bounded build/state and disk overflow."""
import os
import shutil
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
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


# ---------------------------------------------------------------------------
# Cross-query scratch pool
#
# A ScratchPool hands out a fixed number of scratch slots on two
# caller-provided disks ("primary" and "overflow") to queries interleaved
# in this one process and thread.  The operators keep their existing
# behaviour: a query asks the pool for a slot only at the moment it would
# otherwise create its temporary SQLite database, and the slot's private
# workspace then plays the role of the scratch directory.  The pool does
# not track other processes, pre-existing files, or total filesystem
# usage, and it offers no crash or restart recovery.


class ScratchUnavailable(Exception):
    """No slot in the request's allowed locations can take the query now."""


class ScratchRevoked(Exception):
    """The query's borrowed scratch slot was reclaimed by a priority query."""


_PAGE_SIZE = 4096
_LOCATIONS = ("primary", "overflow")
_REQUEST_KINDS = ("regular", "trial", "priority")


class _Revocation:
    __slots__ = ("revoked",)

    def __init__(self):
        self.revoked = False


def _revoking(db, revocation):
    """Close the query's database and poison its pending result iterator."""

    def revoke():
        revocation.revoked = True
        try:
            db.close()
        except sqlite3.Error:
            pass

    return revoke


class _GuardedRows:
    """Iterator wrapper raising ScratchRevoked once the slot is reclaimed.

    Rows already delivered stay delivered.  After a reclaim every further
    fetch raises ScratchRevoked without touching the upstream stream or
    the (already closed) database again, instead of emitting more rows or
    pretending the iteration finished.
    """

    def __init__(self, rows, revocation):
        self._rows = rows
        self._revocation = revocation

    def __iter__(self):
        return self

    def __next__(self):
        if self._revocation.revoked:
            raise ScratchRevoked(
                "borrowed scratch slot was reclaimed by a priority query"
            )
        return next(self._rows)

    def close(self):
        close = getattr(self._rows, "close", None)
        if close is None:
            return
        if not self._revocation.revoked:
            close()
            return
        try:
            close()
        except sqlite3.Error:
            # The pool already closed the database during the reclaim, so
            # cursor-level cleanup inside the operator may legitimately
            # fail; the slot itself is handled by the pool.
            pass


@contextmanager
def _scratch_workspace(scratch, prefix):
    """Yield ``(workspace_dir, grant)`` for a spilling operator.

    A plain path (or None) keeps the historical self-cleaning temporary
    directory.  A ScratchRequest leases a pool slot first; the pool owns
    the workspace directory and removes it when the grant is released or
    reclaimed.
    """
    if not isinstance(scratch, ScratchRequest):
        with TemporaryDirectory(prefix=prefix, dir=scratch) as tmp:
            yield tmp, None
        return
    grant = scratch._pool._acquire(scratch, prefix)
    try:
        yield grant.workspace, grant
    finally:
        grant._release()


class ScratchRequest:
    """Reusable allocation policy created by :meth:`ScratchPool.request`.

    The request itself occupies no slot and may be shared by any number of
    independent queries; pass it as the ``scratch=`` argument of
    :func:`left_join` or :func:`window_full_join`.  A slot is leased only
    if that call actually spills to disk.
    """

    __slots__ = ("_pool", "kind", "locations")

    def __init__(self, pool, kind, locations):
        self._pool = pool
        self.kind = kind
        self.locations = locations

    def __repr__(self):
        return (
            f"ScratchRequest(kind={self.kind!r}, locations={self.locations!r})"
        )


class _Slot:
    __slots__ = ("location", "index", "reserved", "state", "grant")

    def __init__(self, location, index, reserved):
        self.location = location
        self.index = index
        self.reserved = reserved
        self.state = "free"  # "free" | "busy" | "broken"
        self.grant = None


class _Grant:
    """One query's lease on one slot; created and owned by the pool."""

    def __init__(self, pool, slot, kind, borrowed, workspace):
        self._pool = pool
        self._slot = slot
        self.kind = kind
        self.location = slot.location
        self.borrowed = borrowed
        self.workspace = workspace
        self.max_pages = pool._pages_per_slot
        self._revoke_callback = None
        self._state = "active"  # "active" | "released" | "reclaimed"

    def _arm(self, revoke_callback):
        self._revoke_callback = revoke_callback

    def _revoke(self):
        callback, self._revoke_callback = self._revoke_callback, None
        if callback is not None:
            callback()

    def _release(self):
        # A reclaimed slot already belongs to the next query, so the late
        # exit of the evicted query's context must not free it again.
        if self._state != "active":
            return
        self._state = "released"
        self._pool._release_grant(self)


class ScratchPool:
    """Fixed set of scratch disk slots shared by interleaved queries.

    ``primary`` and ``overflow`` are two existing, distinct directories;
    neither may contain the other.  The primary disk holds
    ``primary_slots`` slots, the last ``priority_reserved`` of which are
    reserved for priority queries; the overflow disk holds
    ``overflow_slots`` regular slots.  Each managed database is limited to
    ``pages_per_slot`` 4096-byte main-database pages, indexes and free
    pages included.  Journals and other side files are not budgeted, and
    the pool does not control overall filesystem usage.

    The pool coordinates queries interleaved in this one process and
    thread only.  It does not claim pre-existing files in the directories,
    does not quota other processes, and must not be re-entered from
    upstream stream callbacks.
    """

    def __init__(self, primary, overflow, *, primary_slots, overflow_slots,
                 priority_reserved, pages_per_slot):
        paths = {
            "primary": self._check_location(primary, "primary"),
            "overflow": self._check_location(overflow, "overflow"),
        }
        if paths["primary"] == paths["overflow"]:
            raise ValueError(
                "primary and overflow must be different directories"
            )
        try:
            common = os.path.commonpath(list(paths.values()))
        except ValueError:
            common = None
        if common is not None and common in paths.values():
            raise ValueError(
                "primary and overflow must not contain one another"
            )

        _bounded_int(primary_slots, 0, 64, "primary_slots")
        _bounded_int(overflow_slots, 0, 64, "overflow_slots")
        _bounded_int(priority_reserved, 0, primary_slots, "priority_reserved")
        _bounded_int(pages_per_slot, 8, 65536, "pages_per_slot")

        self._paths = paths
        self._pages_per_slot = pages_per_slot
        normal = primary_slots - priority_reserved
        self._slots = {
            "primary": [
                _Slot("primary", index, reserved=index >= normal)
                for index in range(primary_slots)
            ],
            "overflow": [
                _Slot("overflow", index, reserved=False)
                for index in range(overflow_slots)
            ],
        }

    @staticmethod
    def _check_location(path, label):
        try:
            raw = os.fspath(path)
        except TypeError as exc:
            raise ValueError(
                f"{label} must be a path-like existing directory"
            ) from exc
        text = os.fsdecode(raw) if isinstance(raw, bytes) else raw
        if not os.path.isdir(text):
            raise ValueError(
                f"{label} is not an existing directory: {text!r}"
            )
        return os.path.realpath(text)

    def request(self, kind, *, locations=_LOCATIONS):
        """Return a reusable allocation policy for the ``scratch=`` argument.

        ``kind`` is "regular", "trial", or "priority"; ``locations`` is a
        non-empty sequence without duplicates drawn from "primary" and
        "overflow", in decreasing order of preference.
        """
        if kind not in _REQUEST_KINDS:
            raise ValueError(f"kind must be one of {_REQUEST_KINDS}")
        if isinstance(locations, (str, bytes)):
            raise ValueError(
                "locations must be a sequence of location names"
            )
        try:
            locations = tuple(locations)
        except TypeError as exc:
            raise ValueError(
                "locations must be a sequence of location names"
            ) from exc
        if not locations:
            raise ValueError("locations must not be empty")
        for location in locations:
            if location not in _LOCATIONS:
                raise ValueError(f"unknown scratch location: {location!r}")
        if len(set(locations)) != len(locations):
            raise ValueError("locations must not contain duplicates")
        return ScratchRequest(self, kind, locations)

    def occupancy(self):
        """Snapshot of slot usage per location, for deployers and tests."""
        report = {}
        for location, slots in self._slots.items():
            report[location] = {
                "slots": len(slots),
                "reserved": sum(1 for slot in slots if slot.reserved),
                "free": sum(1 for slot in slots if slot.state == "free"),
                "busy": sum(1 for slot in slots if slot.state == "busy"),
                "borrowed": sum(
                    1
                    for slot in slots
                    if slot.state == "busy"
                    and slot.grant is not None
                    and slot.grant.borrowed
                ),
                "broken": sum(1 for slot in slots if slot.state == "broken"),
            }
        return report

    def _acquire(self, request, prefix):
        slot, borrowed = self._select(request)
        if slot is None:
            raise ScratchUnavailable(
                f"no {request.kind!r} scratch slot available in "
                f"{list(request.locations)}"
            )
        workspace = mkdtemp(prefix=prefix, dir=self._paths[slot.location])
        grant = _Grant(self, slot, request.kind, borrowed, workspace)
        slot.state = "busy"
        slot.grant = grant
        return grant

    def _select(self, request):
        """Return a free ``(slot, borrowed)`` pair or ``(None, False)``.

        Evicts at most one borrower, and only when a priority request has
        no other way in.
        """
        if request.kind == "priority":
            # A free slot on any allowed location is always taken before
            # anyone is evicted; on the primary disk reserved slots are
            # directly usable as well.
            slot = self._first_free(request.locations, allow_reserved=True)
            if slot is not None:
                return slot, False
            if "primary" in request.locations:
                return self._reclaim(), False
            return None, False

        slot = self._first_free(request.locations, allow_reserved=False)
        if slot is not None:
            return slot, False
        if request.kind == "trial" and "primary" in request.locations:
            # No regular slot is free on any allowed location, so the
            # trial may borrow an empty reserved slot on the primary disk.
            slot = self._first_free(("primary",), allow_reserved=True)
            if slot is not None:
                return slot, True
        return None, False

    def _first_free(self, locations, allow_reserved):
        for location in locations:
            for slot in self._slots[location]:
                if slot.state != "free":
                    continue
                if slot.reserved and not allow_reserved:
                    continue
                return slot
        return None

    def _reclaim(self):
        """Evict one borrower on the primary disk and return its slot.

        The victim's database is closed and its private workspace removed
        before the slot changes hands.  Returns None when no borrowed slot
        exists; a slot whose workspace cannot be removed cleanly is broken
        and stays out of service.
        """
        for slot in self._slots["primary"]:
            grant = slot.grant
            if slot.state != "busy" or grant is None or not grant.borrowed:
                continue
            grant._revoke()
            try:
                shutil.rmtree(grant.workspace)
            except OSError:
                slot.state = "broken"
            else:
                slot.state = "free"
            slot.grant = None
            grant._state = "reclaimed"
            return slot if slot.state == "free" else None
        return None

    def _release_grant(self, grant):
        slot = grant._slot
        try:
            shutil.rmtree(grant.workspace)
        except OSError:
            # A slot whose private workspace was not cleaned up completely
            # is never handed out again.
            if slot.grant is grant:
                slot.state = "broken"
                slot.grant = None
            return
        if slot.grant is grant:
            slot.state = "free"
            slot.grant = None


@contextmanager
def left_join(left, right, *, build_rows=64, partitions=8, scratch=None):
    """Yield join rows in left order and, for duplicates, right order.

    ``scratch`` is a directory path, None, or a ScratchRequest from
    :meth:`ScratchPool.request`; it is only consulted when the build side
    spills to disk.
    """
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

    with _scratch_workspace(scratch, "join-") as (tmp, grant):
        with closing(sqlite3.connect(Path(tmp) / "build.sqlite")) as db:
            if grant is not None:
                # The slot budget covers every main-database page, indexes
                # and freelist included; hitting it fails this query with
                # a sqlite3.Error instead of growing past the slot.
                db.execute(f"PRAGMA page_size={_PAGE_SIZE}")
                db.execute(f"PRAGMA max_page_count={grant.max_pages}")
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
            rows = _disk(db, _checked(left), partitions)
            if grant is not None:
                revocation = _Revocation()
                grant._arm(_revoking(db, revocation))
                rows = _GuardedRows(rows, revocation)
            with closing(rows):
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
        self.grant = None
        self.revocation = _Revocation()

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

        if self.grant is not None:
            self.grant._release()
            self.grant = None

    def _revoke_spill(self):
        """Pool callback: the borrowed spill slot is being reclaimed."""
        self.revocation.revoked = True
        if self.disk is not None:
            try:
                self.disk.close()
            except sqlite3.Error:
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
            if isinstance(self.scratch, ScratchRequest):
                self.grant = self.scratch._pool._acquire(
                    self.scratch, "window-full-"
                )
                path = Path(self.grant.workspace) / "spill.sqlite3"
                self.disk = sqlite3.connect(
                    str(path), check_same_thread=False
                )
                # The slot budget covers every main-database page, indexes
                # and freelist included; hitting it fails this query with
                # a sqlite3.Error.
                self.disk.execute(f"PRAGMA page_size={_PAGE_SIZE}")
                self.disk.execute(
                    f"PRAGMA max_page_count={self.grant.max_pages}"
                )
                self.grant._arm(self._revoke_spill)
            else:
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
            try:
                cursor.close()
            except sqlite3.Error:
                # A reclaimed scratch pool slot closes the spill connection
                # before this abandoned generator is finalized.
                pass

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
    """Context manager returning a lazy event-time full outer join iterator.

    ``scratch`` is a directory path, None, or a ScratchRequest from
    :meth:`ScratchPool.request`; it is only consulted when the pending
    state actually spills to disk.
    """
    _bounded_int(distance, 0, 1_000_000, "distance")
    if type(state_rows) is not int or state_rows <= 0:
        raise ValueError("state_rows must be a positive integer")
    if type(spill) is not bool:
        raise ValueError("spill must be a boolean")
    scratch_dir = None
    scratch_request = None
    if scratch is not None:
        if isinstance(scratch, ScratchRequest):
            scratch_request = scratch
        else:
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
            source, distance, state_rows, spill,
            scratch_request if scratch_request is not None else scratch_dir,
        )
        results = _window_result_stream(engine)
        if scratch_request is not None:
            results = _GuardedRows(results, engine.revocation)
        try:
            yield results
        finally:
            # Closing the generator runs its cleanup if it was started.
            results.close()
            # Also covers a context entered but never iterated.
            engine.close()

    return manager()
