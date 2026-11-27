"""Tests for the cross-query scratch pool shared by both operators."""
import shutil
import sqlite3
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from hashjoin import (
    ScratchPool,
    ScratchRevoked,
    ScratchUnavailable,
    left_join,
    window_full_join,
)

LEFT = [(5, "x"), (9, "y"), (11, "z")]
RIGHT = [(5, "a"), (5, "b"), (9, "c")]
JOINED = [(5, "x", "a"), (5, "x", "b"), (9, "y", "c"), (11, "z", None)]

# Three pending rows with state_rows=1 force the window join to spill; the
# first miss is emitted once the right side ends.
WINDOW_EVENTS = [
    ("row", "L", 7, 100, "L0"),
    ("row", "L", 7, 101, "L1"),
    ("row", "L", 7, 102, "L2"),
    ("end", "L"),
    ("end", "R"),
]
WINDOWED = [
    ((1, 7, 100, "L0"), None),
    ((2, 7, 101, "L1"), None),
    ((3, 7, 102, "L2"), None),
]


def disk_join(scratch, left=LEFT, right=RIGHT, **kwargs):
    """A left_join call that always spills (right side exceeds build_rows)."""
    kwargs.setdefault("build_rows", 1)
    return left_join(iter(left), iter(right), scratch=scratch, **kwargs)


def disk_window(scratch, events=WINDOW_EVENTS, **kwargs):
    """A window_full_join call that spills on its second pending row."""
    kwargs.setdefault("distance", 10)
    kwargs.setdefault("state_rows", 1)
    return window_full_join(list(events), scratch=scratch, **kwargs)


class PoolTestCase(TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.primary = Path(self._tmp.name) / "primary"
        self.overflow = Path(self._tmp.name) / "overflow"
        self.primary.mkdir()
        self.overflow.mkdir()
        # Finalizing an abandoned query must never produce unraisable
        # errors (e.g. cursor cleanup on a connection the pool closed).
        self.unraisable = []
        old_hook = sys.unraisablehook
        sys.unraisablehook = self.unraisable.append

        def restore_hook():
            sys.unraisablehook = old_hook
            self.assertEqual(self.unraisable, [])

        self.addCleanup(restore_hook)

    def make_pool(self, **kwargs):
        defaults = dict(
            primary_slots=1,
            overflow_slots=1,
            priority_reserved=1,
            pages_per_slot=256,
        )
        defaults.update(kwargs)
        return ScratchPool(self.primary, self.overflow, **defaults)

    @staticmethod
    def entries(location):
        return sorted(p.name for p in location.iterdir())


class PoolValidationTest(PoolTestCase):
    def test_integer_fields_reject_bools_and_out_of_range(self):
        for bad in (True, -1, 65):
            with self.assertRaises(ValueError):
                self.make_pool(primary_slots=bad)
            with self.assertRaises(ValueError):
                self.make_pool(overflow_slots=bad)
        for bad in (True, 7, 65537):
            with self.assertRaises(ValueError):
                self.make_pool(pages_per_slot=bad)
        with self.assertRaises(ValueError):
            self.make_pool(priority_reserved=True)
        with self.assertRaises(ValueError):
            self.make_pool(priority_reserved=2)  # more than primary_slots

    def test_locations_must_be_distinct_existing_directories(self):
        with self.assertRaises(ValueError):
            ScratchPool(
                self.primary, self.primary,
                primary_slots=1, overflow_slots=0,
                priority_reserved=0, pages_per_slot=8,
            )
        nested = self.primary / "sub"
        nested.mkdir()
        for first, second in ((self.primary, nested), (nested, self.primary)):
            with self.assertRaises(ValueError):
                ScratchPool(
                    first, second,
                    primary_slots=1, overflow_slots=0,
                    priority_reserved=0, pages_per_slot=8,
                )
        with self.assertRaises(ValueError):
            ScratchPool(
                self.primary / "missing", self.overflow,
                primary_slots=1, overflow_slots=0,
                priority_reserved=0, pages_per_slot=8,
            )

    def test_zero_capacity_pool_is_legal(self):
        pool = self.make_pool(
            primary_slots=0, overflow_slots=0, priority_reserved=0
        )
        self.assertEqual(pool.occupancy()["primary"]["slots"], 0)
        self.assertEqual(pool.occupancy()["overflow"]["slots"], 0)

    def test_request_validation(self):
        pool = self.make_pool()
        with self.assertRaises(ValueError):
            pool.request("vip")
        for bad in ((), ("primary", "primary"), ("mars",), "primary"):
            with self.assertRaises(ValueError):
                pool.request("regular", locations=bad)
        request = pool.request("trial", locations=["overflow"])
        self.assertEqual(request.locations, ("overflow",))
        # A request is only a policy: creating it occupies no slot.
        self.assertEqual(pool.occupancy()["overflow"]["free"], 1)


class AllocationTest(PoolTestCase):
    def test_trial_borrows_reserved_slot_only_when_normal_slots_full(self):
        pool = self.make_pool(primary_slots=2, priority_reserved=1)
        trial = pool.request("trial", locations=("primary",))
        with disk_join(trial) as first:
            # A free normal slot exists: the trial runs like a regular
            # query and is not evictable.
            self.assertEqual(pool.occupancy()["primary"]["borrowed"], 0)
            with disk_join(trial) as second:
                self.assertEqual(pool.occupancy()["primary"]["borrowed"], 1)
                self.assertEqual(list(second), JOINED)
            self.assertEqual(list(first), JOINED)
        self.assertEqual(pool.occupancy()["primary"]["free"], 2)

    def test_non_borrowed_occupants_are_never_evicted(self):
        pool = self.make_pool(primary_slots=1, priority_reserved=0)
        priority = pool.request("priority", locations=("primary",))
        for kind in ("regular", "trial"):
            with self.subTest(kind=kind):
                occupant = pool.request(kind, locations=("primary",))
                with disk_join(occupant) as rows:
                    self.assertEqual(next(rows), JOINED[0])
                    with self.assertRaises(ScratchUnavailable):
                        with disk_join(priority):
                            pass
                    self.assertEqual(list(rows), JOINED[1:])

    def test_priority_uses_reserved_slot_directly_without_borrowing(self):
        pool = self.make_pool(primary_slots=1, priority_reserved=1)
        priority = pool.request("priority", locations=("primary",))
        with disk_join(priority) as rows:
            occupancy = pool.occupancy()["primary"]
            self.assertEqual(occupancy["busy"], 1)
            self.assertEqual(occupancy["borrowed"], 0)
            self.assertEqual(list(rows), JOINED)

    def test_request_is_reusable_and_slots_are_returned(self):
        pool = self.make_pool()
        request = pool.request("regular")
        for _ in range(2):
            with disk_join(request) as rows:
                self.assertEqual(list(rows), JOINED)
        occupancy = pool.occupancy()
        self.assertEqual(occupancy["primary"]["free"], 1)
        self.assertEqual(occupancy["overflow"]["free"], 1)
        self.assertEqual(self.entries(self.primary), [])
        self.assertEqual(self.entries(self.overflow), [])

    def test_early_exit_and_query_error_return_the_slot(self):
        pool = self.make_pool()
        request = pool.request("regular", locations=("overflow",))
        with disk_join(request) as rows:
            next(rows)
        self.assertEqual(pool.occupancy()["overflow"]["free"], 1)
        with self.assertRaises(ValueError):
            with disk_join(request, left=[(True, "bad")]) as rows:
                next(rows)
        self.assertEqual(pool.occupancy()["overflow"]["free"], 1)
        self.assertEqual(self.entries(self.overflow), [])

    def test_zero_capacity_pool_rejects_only_disk_queries(self):
        pool = self.make_pool(
            primary_slots=0, overflow_slots=0, priority_reserved=0
        )
        for kind in ("regular", "trial", "priority"):
            with self.assertRaises(ScratchUnavailable):
                with disk_join(pool.request(kind)):
                    pass
        # In-memory queries never consult the pool.
        with left_join(iter(LEFT), iter(RIGHT), build_rows=64,
                       scratch=pool.request("regular")) as rows:
            self.assertEqual(list(rows), JOINED)

    def test_window_join_acquires_lazily_when_spilling(self):
        pool = self.make_pool(
            primary_slots=0, overflow_slots=0, priority_reserved=0
        )
        request = pool.request("regular")
        # Fits in the resident budget: no slot is ever requested.
        with window_full_join(
            [("row", "L", 1, 5, "x"), ("end", "L"), ("end", "R")],
            distance=10, state_rows=4, scratch=request,
        ) as rows:
            self.assertEqual(list(rows), [((1, 1, 5, "x"), None)])
        # A spilling query hits the empty pool in the middle of iteration.
        with disk_window(request) as rows:
            with self.assertRaises(ScratchUnavailable):
                next(rows)

    def test_spill_false_never_consults_the_pool(self):
        pool = self.make_pool(
            primary_slots=0, overflow_slots=0, priority_reserved=0
        )
        events = [
            ("row", "L", 1, 5, "x"),
            ("row", "L", 2, 6, "y"),
            ("end", "L"),
            ("end", "R"),
        ]
        with window_full_join(
            events, distance=10, state_rows=1, spill=False,
            scratch=pool.request("regular"),
        ) as rows:
            with self.assertRaises(BufferError):
                list(rows)

    def test_one_reclaim_per_priority_request(self):
        pool = self.make_pool(primary_slots=2, priority_reserved=2)
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        with disk_join(trial) as first, disk_join(trial) as second:
            self.assertEqual(next(first), JOINED[0])
            self.assertEqual(next(second), JOINED[0])
            self.assertEqual(pool.occupancy()["primary"]["borrowed"], 2)
            # The emergency request evicts exactly one borrower; the other
            # trial is undisturbed.
            with disk_join(priority) as emergency:
                self.assertEqual(next(emergency), JOINED[0])
                with self.assertRaises(ScratchRevoked):
                    next(first)
                self.assertEqual(list(second), JOINED[1:])
                self.assertEqual(list(emergency), JOINED[1:])
            self.assertEqual(pool.occupancy()["primary"]["busy"], 1)

    def test_incompletely_cleaned_slot_stays_out_of_service(self):
        pool = self.make_pool()
        request = pool.request("regular", locations=("overflow",))
        context = disk_join(request)
        rows = context.__enter__()
        next(rows)
        (workspace,) = list(self.overflow.iterdir())
        shutil.rmtree(workspace)  # simulated external interference
        context.__exit__(None, None, None)
        self.assertEqual(pool.occupancy()["overflow"]["broken"], 1)
        with self.assertRaises(ScratchUnavailable):
            with disk_join(request):
                pass

    def test_failed_reclaim_marks_slot_broken(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        with disk_join(trial) as rows:
            next(rows)
            (workspace,) = list(self.primary.iterdir())
            shutil.rmtree(workspace)  # simulated external interference
            with self.assertRaises(ScratchUnavailable):
                with disk_join(priority):
                    pass
            with self.assertRaises(ScratchRevoked):
                next(rows)
        self.assertEqual(pool.occupancy()["primary"]["broken"], 1)

    def test_workspace_creation_failure_consumes_no_slot(self):
        pool = self.make_pool()
        request = pool.request("regular", locations=("overflow",))
        self.overflow.rmdir()  # the disk vanished before the query spilled
        with self.assertRaises(OSError):
            with disk_join(request):
                pass
        self.assertEqual(pool.occupancy()["overflow"]["free"], 1)


class PriorityHandoverTest(PoolTestCase):
    """Acceptance focus 1: one reserved slot on primary, one slot on overflow."""

    def test_both_locations_priority_spares_trial_via_overflow(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority")
        regular_overflow = pool.request("regular", locations=("overflow",))
        with disk_join(trial) as trial_rows:
            # The trial established its temp DB and is not fully read yet.
            self.assertEqual(next(trial_rows), JOINED[0])
            (trial_db,) = self.primary.glob("join-*/build.sqlite")
            self.assertTrue(trial_db.exists())
            self.assertEqual(pool.occupancy()["primary"]["borrowed"], 1)

            with disk_join(priority) as priority_rows:
                # The emergency query went straight to the overflow disk.
                (priority_db,) = self.overflow.glob("join-*/build.sqlite")
                self.assertTrue(priority_db.exists())
                self.assertEqual(
                    self.entries(self.primary), [trial_db.parent.name]
                )
                # The trial on primary keeps reading to the end.
                self.assertEqual(list(trial_rows), JOINED[1:])
                # Meanwhile an overflow-only regular query gets no slot.
                with self.assertRaises(ScratchUnavailable):
                    with disk_join(regular_overflow):
                        pass
                self.assertEqual(list(priority_rows), JOINED)
            self.assertEqual(pool.occupancy()["overflow"]["free"], 1)
        self.assertEqual(self.entries(self.primary), [])

    def test_overflow_only_priority_spares_trial(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("overflow",))
        with disk_join(trial) as trial_rows:
            self.assertEqual(next(trial_rows), JOINED[0])
            with disk_join(priority) as priority_rows:
                self.assertEqual(
                    len(list(self.overflow.glob("join-*/build.sqlite"))), 1
                )
                self.assertEqual(list(trial_rows), JOINED[1:])
                self.assertEqual(list(priority_rows), JOINED)

    def test_primary_only_priority_reclaims_borrowed_slot(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        regular_overflow = pool.request("regular", locations=("overflow",))
        with disk_join(trial) as trial_rows:
            self.assertEqual(next(trial_rows), JOINED[0])
            (old_workspace,) = list(self.primary.iterdir())
            with disk_join(priority) as priority_rows:
                # The old workspace disappeared before the new DB opened.
                self.assertFalse(old_workspace.exists())
                (new_db,) = self.primary.glob("join-*/build.sqlite")
                self.assertTrue(new_db.exists())
                # Delivered rows stay valid; the next fetch reports the
                # reclaim instead of emitting rows or ending silently.
                with self.assertRaises(ScratchRevoked):
                    next(trial_rows)
                with self.assertRaises(ScratchRevoked):
                    next(trial_rows)
                # An unrelated query can use the overflow disk in parallel.
                with disk_join(regular_overflow) as other_rows:
                    self.assertEqual(list(other_rows), JOINED)
                self.assertEqual(list(priority_rows), JOINED)
        occupancy = pool.occupancy()
        self.assertEqual(occupancy["primary"]["free"], 1)
        self.assertEqual(occupancy["overflow"]["free"], 1)
        self.assertEqual(self.entries(self.primary), [])

    def test_priority_occupant_cannot_be_displaced(self):
        pool = self.make_pool()
        occupant = pool.request("priority", locations=("primary",))
        for kind in ("regular", "trial", "priority"):
            with self.subTest(kind=kind):
                with disk_join(occupant) as occupant_rows:
                    self.assertEqual(next(occupant_rows), JOINED[0])
                    request = pool.request(kind, locations=("primary",))
                    with self.assertRaises(ScratchUnavailable):
                        with disk_join(request):
                            pass
                    # The old query still reads to the end.
                    self.assertEqual(list(occupant_rows), JOINED[1:])


class EvictionCleanupTest(PoolTestCase):
    """Acceptance focus 2: late exit of the evicted context frees nothing."""

    def test_late_victim_exit_does_not_release_the_handed_over_slot(self):
        self.check_late_victim_exit(victim="join")
        self.check_late_victim_exit(victim="window")

    def check_late_victim_exit(self, victim):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        third = pool.request("trial", locations=("primary",))

        if victim == "join":
            victim_ctx = disk_join(trial)
            victim_first = JOINED[0]
            successor_ctx = disk_window(priority)
            successor_rows = WINDOWED
        else:
            victim_ctx = disk_window(trial)
            victim_first = WINDOWED[0]
            successor_ctx = disk_join(priority)
            successor_rows = JOINED

        victim_rows = victim_ctx.__enter__()
        # Pause the victim after its first delivered result.
        self.assertEqual(next(victim_rows), victim_first)

        successor = successor_ctx.__enter__()
        # The successor evicted the victim and holds the only primary slot.
        self.assertEqual(pool.occupancy()["primary"]["busy"], 1)
        self.assertEqual(next(successor), successor_rows[0])

        with self.assertRaises(ScratchRevoked):
            next(victim_rows)
        # The evicted context exits late, while the successor is running.
        victim_ctx.__exit__(None, None, None)
        self.assertEqual(pool.occupancy()["primary"]["busy"], 1)
        # A third disk query on the same disk still gets no slot.
        with self.assertRaises(ScratchUnavailable):
            with disk_join(third):
                pass
        # Only after the successor exits may the disk accept new work.
        self.assertEqual(list(successor), successor_rows[1:])
        successor_ctx.__exit__(None, None, None)
        self.assertEqual(pool.occupancy()["primary"]["free"], 1)
        with disk_join(third) as third_rows:
            self.assertEqual(list(third_rows), JOINED)
        self.assertEqual(self.entries(self.primary), [])


class RevocationTest(PoolTestCase):
    def test_revoked_window_query_never_reads_upstream_again(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        pulled = []

        def events():
            for event in [
                ("row", "L", 7, 100, "L0"),
                ("row", "L", 7, 101, "L1"),
                ("watermark", "R", 200),  # settles the two pending rows
                ("row", "L", 7, 102, "L2"),
                ("end", "L"),
                ("end", "R"),
            ]:
                pulled.append(event)
                yield event

        with window_full_join(events(), distance=10, state_rows=1,
                              scratch=trial) as rows:
            self.assertEqual(next(rows), ((1, 7, 100, "L0"), None))
            pulled_so_far = len(pulled)
            with disk_join(priority) as priority_rows:
                next(priority_rows)
                with self.assertRaises(ScratchRevoked):
                    next(rows)
                # No further event was pulled and no further row emitted.
                self.assertEqual(len(pulled), pulled_so_far)
                list(priority_rows)

    def test_revocation_while_emitting_pairs_from_disk_cursor(self):
        # The victim is suspended in the middle of emitting matches read
        # back through a cursor on its (about to be closed) spill database.
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        events = [
            ("row", "R", 8, 100, "skip"),  # stays resident, never matches
            ("row", "R", 7, 101, "R1"),    # spills to disk
            ("row", "L", 7, 102, "L0"),    # spills to disk
            ("end", "R"),                  # settles L0 -> pair from disk
            ("end", "L"),
        ]
        with window_full_join(events, distance=10, state_rows=1,
                              scratch=trial) as rows:
            self.assertEqual(
                next(rows), ((1, 7, 102, "L0"), (2, 7, 101, "R1"))
            )
            with disk_join(priority) as priority_rows:
                next(priority_rows)
                with self.assertRaises(ScratchRevoked):
                    next(rows)
                list(priority_rows)
        # The late exit of the victim context cleaned up quietly.
        self.assertEqual(pool.occupancy()["primary"]["free"], 1)
        self.assertEqual(self.entries(self.primary), [])

    def test_victim_context_exit_via_exception_propagation(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        with self.assertRaises(ScratchRevoked):
            with disk_join(trial) as trial_rows:
                self.assertEqual(next(trial_rows), JOINED[0])
                with disk_join(priority) as priority_rows:
                    next(priority_rows)
                    list(trial_rows)  # raises ScratchRevoked
        # Both contexts unwound through the exception; every slot came back.
        occupancy = pool.occupancy()
        self.assertEqual(occupancy["primary"]["free"], 1)
        self.assertEqual(occupancy["overflow"]["free"], 1)
        self.assertEqual(self.entries(self.primary), [])


class PageBudgetTest(PoolTestCase):
    """Acceptance focus 3: tiny page budgets make the successor fail."""

    BIG_RIGHT = [(i, "v" * 2000) for i in range(40)]

    def make_pool(self, **kwargs):
        kwargs.setdefault("pages_per_slot", 8)
        return super().make_pool(**kwargs)

    def big_join(self, scratch):
        return left_join(
            iter([(1, "L")]), iter(self.BIG_RIGHT), build_rows=1,
            scratch=scratch,
        )

    def test_failed_overflow_write_leaves_primary_trial_running(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority")
        with disk_join(trial) as trial_rows:
            self.assertEqual(next(trial_rows), JOINED[0])
            # The emergency query spills to the overflow disk and its
            # writes exceed the slot's page budget.
            with self.assertRaises(sqlite3.Error):
                with self.big_join(priority):
                    pass
            # The trial on primary is not affected by the overflow failure.
            self.assertEqual(list(trial_rows), JOINED[1:])
        # The failed location was cleaned up and accepts small queries.
        self.assertEqual(self.entries(self.overflow), [])
        self.assertEqual(pool.occupancy()["overflow"]["free"], 1)
        small = pool.request("regular", locations=("overflow",))
        with disk_join(small) as rows:
            self.assertEqual(list(rows), JOINED)

    def test_failed_primary_takeover_keeps_trial_revoked(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        priority = pool.request("priority", locations=("primary",))
        with disk_join(trial) as trial_rows:
            self.assertEqual(next(trial_rows), JOINED[0])
            # The emergency query reclaims the borrowed slot, then its own
            # writes exceed the page budget on the primary disk.
            with self.assertRaises(sqlite3.Error):
                with self.big_join(priority):
                    pass
            # The evicted trial does not come back.
            with self.assertRaises(ScratchRevoked):
                next(trial_rows)
        # The failed location was cleaned up and accepts small queries.
        self.assertEqual(self.entries(self.primary), [])
        self.assertEqual(pool.occupancy()["primary"]["free"], 1)
        small = pool.request("trial", locations=("primary",))
        with disk_join(small) as rows:
            self.assertEqual(list(rows), JOINED)

    def test_memory_only_query_ignores_full_pool(self):
        pool = self.make_pool()
        trial = pool.request("trial", locations=("primary",))
        regular = pool.request("regular", locations=("overflow",))
        with disk_join(trial) as trial_rows:
            with disk_join(regular) as regular_rows:
                next(trial_rows)
                next(regular_rows)
                occupancy_before = pool.occupancy()
                files_before = (
                    self.entries(self.primary),
                    self.entries(self.overflow),
                )
                # This query never needs a temp DB: it must complete
                # without touching slots or on-disk files.
                with left_join(iter(LEFT), iter(RIGHT), build_rows=64,
                               scratch=pool.request("regular")) as rows:
                    self.assertEqual(list(rows), JOINED)
                self.assertEqual(pool.occupancy(), occupancy_before)
                self.assertEqual(
                    (self.entries(self.primary), self.entries(self.overflow)),
                    files_before,
                )
                self.assertEqual(list(trial_rows), JOINED[1:])
                self.assertEqual(list(regular_rows), JOINED[1:])
