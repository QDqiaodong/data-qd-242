"""Tests for ranked_query.ranked_enrich and ScoreBudgetExceeded."""
import random
from unittest import TestCase

from demo_ranked import run_budget_shortfall, run_ranked
from hashjoin import left_join
from ranked_query import ScoreBudgetExceeded, ranked_enrich

SHARD_A = [(1, 10), (3, 1), (5, 1), (7, 1)]
SHARD_B = [(2, 9), (1, 8), (4, 1), (6, 1)]
# Same as SHARD_B except the head score is 20 instead of 9.
SHARD_B_HOT = [(2, 20), (1, 8), (4, 1), (6, 1)]

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1


class ShardHarness:
    """A shard whose cursor and point callback record every use."""

    def __init__(self, name, records, events, with_point=True):
        self.name = name
        self.records = list(records)
        self.events = events
        self.with_point = with_point

    def cursor(self):
        for key, score in self.records:
            self.events.append(("pull", self.name, key))
            yield key, score

    def point(self, key):
        self.events.append(("point", self.name, key))
        for known_key, score in self.records:
            if known_key == key:
                return score
        return 0

    def triple(self):
        return (len(self.records), self.cursor(),
                self.point if self.with_point else None)


class DetailsHarness:
    def __init__(self, book):
        self.book = book
        self.requests = []

    def __call__(self, key):
        self.requests.append(key)
        return list(self.book.get(key, []))


def build(shards_data, book, with_point=True):
    events = []
    harnesses = [
        ShardHarness(index, data, events, with_point)
        for index, data in enumerate(shards_data)
    ]
    details = DetailsHarness(book)
    shards = [harness.triple() for harness in harnesses]
    return events, details, shards


def pulls(events):
    return [event for event in events if event[0] == "pull"]


def points(events):
    return [event for event in events if event[0] == "point"]


def check_point_discipline(test, events):
    """Point lookups only touch discovered keys, at most once per pair."""
    seen = set()
    pointed = set()
    for kind, shard, key in events:
        if kind == "pull":
            seen.add(key)
        else:
            test.assertIn(key, seen)
            test.assertNotIn((shard, key), pointed)
            pointed.add((shard, key))


class AcceptanceTest(TestCase):
    """The two-shard example from the specification, k=1."""

    def test_scan_4_point_0(self):
        events, details, shards = build([SHARD_A, SHARD_B], {1: ["one"]})
        with ranked_enrich(shards, details, k=1, scan_limit=4,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((1, 18),))
            self.assertEqual(details.requests, [])
            self.assertEqual(list(rows), [(1, 18, "one")])
        self.assertEqual(details.requests, [1])
        self.assertEqual(len(pulls(events)), 4)
        self.assertEqual(points(events), [])
        # Neither shard was read to its declared end.
        for shard in (0, 1):
            shard_pulls = [e for e in pulls(events) if e[1] == shard]
            self.assertLess(len(shard_pulls), 4)

    def test_scan_3_point_1_must_point(self):
        events, details, shards = build([SHARD_A, SHARD_B], {1: ["one"]})
        with ranked_enrich(shards, details, k=1, scan_limit=3,
                           point_limit=1) as (winners, rows):
            self.assertEqual(winners, ((1, 18),))
            self.assertEqual(details.requests, [])
            list(rows)
        self.assertEqual(len(pulls(events)), 3)
        # Exactly one point lookup, on shard 1 for key 1.
        self.assertEqual(points(events), [("point", 1, 1)])
        check_point_discipline(self, events)

    def test_scan_4_point_1(self):
        events, details, shards = build([SHARD_A, SHARD_B], {1: ["one"]})
        with ranked_enrich(shards, details, k=1, scan_limit=4,
                           point_limit=1) as (winners, rows):
            self.assertEqual(winners, ((1, 18),))
            list(rows)
        self.assertLessEqual(len(pulls(events)), 4)
        self.assertLessEqual(len(points(events)), 1)
        check_point_discipline(self, events)

    def test_scan_2_point_0_fails_without_details(self):
        events, details, shards = build([SHARD_A, SHARD_B], {1: ["one"]})
        with self.assertRaises(ScoreBudgetExceeded):
            with ranked_enrich(shards, details, k=1, scan_limit=2,
                               point_limit=0):
                pass
        self.assertEqual(details.requests, [])
        self.assertEqual(len(pulls(events)), 2)
        self.assertEqual(points(events), [])


class ModifiedShardTest(TestCase):
    """Raising shard B's head score to 20 moves the crown to key 2."""

    def test_hot_head_changes_winner_and_detail_target(self):
        book = {1: ["one"], 2: ["two"]}
        events, details, shards = build([SHARD_A, SHARD_B], book)
        with ranked_enrich(shards, details, k=1, scan_limit=4,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((1, 18),))
            self.assertEqual(list(rows), [(1, 18, "one")])
        self.assertEqual(details.requests, [1])

        events, details, shards = build([SHARD_A, SHARD_B_HOT], book)
        with ranked_enrich(shards, details, k=1, scan_limit=8,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((2, 20),))
            self.assertEqual(details.requests, [])
            self.assertEqual(list(rows), [(2, 20, "two")])
        self.assertEqual(details.requests, [2])
        self.assertLessEqual(len(pulls(events)), 8)
        self.assertEqual(points(events), [])

    def test_missing_details_do_not_yield_the_crown(self):
        # Key 2 has no details; the rank must not pass to key 1.
        events, details, shards = build([SHARD_A, SHARD_B_HOT], {1: ["one"]})
        with ranked_enrich(shards, details, k=1, scan_limit=8,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((2, 20),))
            self.assertEqual(list(rows), [(2, 20, None)])
        self.assertEqual(details.requests, [2])


class DetailStreamTest(TestCase):
    """k > 1 with duplicate texts, an empty detail list and laziness."""

    BOOK = {1: ["a", "a", "b"], 3: ["c"]}  # key 2 deliberately empty
    WINNERS = ((1, 18), (2, 9), (3, 1))
    ROWS = [(1, 18, "a"), (1, 18, "a"), (1, 18, "b"),
            (2, 9, None), (3, 1, "c")]

    def test_full_stream_and_request_order(self):
        events, details, shards = build([SHARD_A, SHARD_B], self.BOOK)
        with ranked_enrich(shards, details, k=3, scan_limit=8,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, self.WINNERS)
            self.assertEqual(details.requests, [])
            self.assertEqual(list(rows), self.ROWS)
        self.assertEqual(details.requests, [1, 2, 3])

    def test_requests_are_lazy_and_stop_at_early_close(self):
        events, details, shards = build([SHARD_A, SHARD_B], self.BOOK)
        with ranked_enrich(shards, details, k=3, scan_limit=8,
                           point_limit=0) as (winners, rows):
            self.assertEqual(details.requests, [])
            self.assertEqual(next(rows), (1, 18, "a"))
            self.assertEqual(details.requests, [1])
            self.assertEqual(next(rows), (1, 18, "a"))
            self.assertEqual(details.requests, [1])  # no prefetch of key 2
        # The context exit happened while key 1 was current: nothing more.
        self.assertEqual(details.requests, [1])
        with self.assertRaises(StopIteration):
            next(rows)

    def test_current_detail_iterator_is_closed_on_exit(self):
        closed = []
        requests = []

        def details(key):
            requests.append(key)

            def stream():
                try:
                    yield "first"
                    yield "second"
                finally:
                    closed.append(key)

            return stream()

        _, _, shards = build([SHARD_A, SHARD_B], {})
        with ranked_enrich(shards, details, k=3, scan_limit=8,
                           point_limit=0) as (winners, rows):
            self.assertEqual(next(rows), (1, 18, "first"))
            self.assertEqual(closed, [])
        self.assertEqual(closed, [1])
        self.assertEqual(requests, [1])

    def test_left_join_matches_duplicate_and_miss_semantics(self):
        events, details, shards = build([SHARD_A, SHARD_B], self.BOOK)
        with ranked_enrich(shards, details, k=3, scan_limit=8,
                           point_limit=0) as (winners, rows):
            ranked_rows = list(rows)
        # left_join requires text payloads, so carry the totals as text.
        left = [(key, str(total)) for key, total in self.WINNERS]
        right = [(1, "a"), (1, "a"), (1, "b"), (3, "c")]
        with left_join(iter(left), iter(right)) as joined:
            expected = list(joined)
        self.assertEqual(
            [(key, str(total), text) for key, total, text in ranked_rows],
            expected,
        )

    def test_detail_failure_propagates_and_stops(self):
        requests = []

        def details(key):
            requests.append(key)
            if key == 2:
                raise RuntimeError("detail service down")
            return ["x"]

        _, _, shards = build([SHARD_A, SHARD_B], {})
        with self.assertRaises(RuntimeError):
            with ranked_enrich(shards, details, k=3, scan_limit=8,
                               point_limit=0) as (winners, rows):
                list(rows)
        # The failing key ends the stream; key 3 is never requested.
        self.assertEqual(requests, [1, 2])

    def test_detail_stream_failure_mid_key(self):
        def details(key):
            def stream():
                yield "ok"
                raise RuntimeError("stream broke")
            return stream()

        _, _, shards = build([SHARD_A, SHARD_B], {})
        with ranked_enrich(shards, details, k=1, scan_limit=4,
                           point_limit=0) as (winners, rows):
            self.assertEqual(next(rows), (1, 18, "ok"))
            with self.assertRaises(RuntimeError):
                next(rows)
            with self.assertRaises(StopIteration):
                next(rows)


class RankingSemanticsTest(TestCase):
    def test_no_local_head_is_the_global_winner(self):
        shards_data = [[(1, 5), (3, 4)], [(2, 5), (3, 4)]]
        events, details, shards = build(shards_data, {}, with_point=False)
        with ranked_enrich(shards, details, k=1, scan_limit=4,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((3, 8),))
            self.assertEqual(list(rows), [(3, 8, None)])

    def test_tie_goes_to_the_smaller_key_seen_later(self):
        # Key 1 appears only as the second record of shard 0.
        shards_data = [[(9, 10), (1, 9)], [(1, 10), (9, 9)]]
        events, details, shards = build(shards_data, {}, with_point=False)
        with ranked_enrich(shards, details, k=2, scan_limit=4,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((1, 19), (9, 19)))
        events, details, shards = build(shards_data, {}, with_point=False)
        with ranked_enrich(shards, details, k=1, scan_limit=4,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((1, 19),))

    def test_empty_inputs(self):
        events, details, shards = build([], {7: ["ghost"]})
        with ranked_enrich(shards, details, k=3, scan_limit=0,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ())
            self.assertEqual(list(rows), [])
        self.assertEqual(details.requests, [])

        events, details, shards = build([[], [(7, 5), (9, 1)]], {},
                                        with_point=False)
        with ranked_enrich(shards, details, k=3, scan_limit=2,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((7, 5), (9, 1)))

    def test_fewer_positive_keys_than_k(self):
        shards_data = [[(5, 3), (9, 2)]]
        events, details, shards = build(shards_data, {}, with_point=False)
        with ranked_enrich(shards, details, k=5, scan_limit=2,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((5, 3), (9, 2)))
        # With one unread record left, another positive key could still
        # exist, so the short list cannot be certified.
        events, details, shards = build(shards_data, {}, with_point=False)
        with self.assertRaises(ScoreBudgetExceeded):
            with ranked_enrich(shards, details, k=5, scan_limit=1,
                               point_limit=0):
                pass

    def test_extreme_keys(self):
        shards_data = [[(INT64_MIN, 5), (INT64_MAX, 3)], [(INT64_MAX, 4)]]
        events, details, shards = build(shards_data, {}, with_point=False)
        with ranked_enrich(shards, details, k=2, scan_limit=3,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((INT64_MAX, 7), (INT64_MIN, 5)))

    def test_mixed_point_support(self):
        # Only shard 1 supports point lookups; the winning key is
        # resolved through it after the sequential budget runs out.
        events, details, shards = build([[(5, 10)], [(6, 9), (5, 8)]], {})
        shards[0] = (1, shards[0][1], None)  # shard 0: no point support
        with ranked_enrich(shards, details, k=1, scan_limit=2,
                           point_limit=1) as (winners, rows):
            self.assertEqual(winners, ((5, 18),))
        self.assertEqual(points(events), [("point", 1, 5)])
        check_point_discipline(self, events)

        # The only uncertain key is reachable solely through shard 0,
        # which has no point support: the proof cannot be bought.
        events, details, shards = build([[(5, 10), (6, 9)], [(7, 9)]], {})
        shards[1] = (1, shards[1][1], None)  # shard 1: no point support
        with self.assertRaises(ScoreBudgetExceeded):
            with ranked_enrich(shards, details, k=1, scan_limit=2,
                               point_limit=1):
                pass

    def test_cursor_is_never_pulled_past_declared_size(self):
        # The cursor holds more records than the declared size; the extra
        # record must stay untouched.
        events, details, shards = build([[(1, 5), (2, 4)]], {},
                                        with_point=False)
        shards[0] = (1, shards[0][1], None)
        with ranked_enrich(shards, details, k=1, scan_limit=10,
                           point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((1, 5),))
        self.assertEqual(pulls(events), [("pull", 0, 1)])

    def test_shards_may_be_a_one_shot_iterable(self):
        def shard_stream():
            yield (1, iter([(3, 4)]), None)

        with ranked_enrich(shard_stream(), lambda key: [], k=1,
                           scan_limit=1, point_limit=0) as (winners, rows):
            self.assertEqual(winners, ((3, 4),))

    def test_cursors_are_not_closed_by_the_query(self):
        class Cursor:
            def __init__(self, records):
                self.records = list(records)
                self.closed = False

            def __iter__(self):
                return self

            def __next__(self):
                if not self.records:
                    raise StopIteration
                return self.records.pop(0)

            def close(self):
                self.closed = True

        cursors = [Cursor(SHARD_A), Cursor(SHARD_B)]
        shards = [(4, cursors[0], None), (4, cursors[1], None)]
        with ranked_enrich(shards, lambda key: [], k=1, scan_limit=4,
                           point_limit=0) as (winners, rows):
            list(rows)
        self.assertFalse(cursors[0].closed)
        self.assertFalse(cursors[1].closed)


class ValidationTest(TestCase):
    def base_shards(self):
        return [(1, iter([(1, 5)]), None)]

    def test_invalid_parameters(self):
        good = {"k": 1, "scan_limit": 1, "point_limit": 0}
        bad_values = [
            {"k": 0}, {"k": 33}, {"k": True}, {"k": 1.0}, {"k": "1"},
            {"scan_limit": -1}, {"scan_limit": 200001},
            {"scan_limit": True}, {"scan_limit": 1.5},
            {"point_limit": -1}, {"point_limit": 200001},
            {"point_limit": False},
        ]
        for bad in bad_values:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    with ranked_enrich(self.base_shards(), lambda key: [],
                                       **{**good, **bad}):
                        pass

    def test_invalid_shards(self):
        details = lambda key: []
        call = dict(k=1, scan_limit=10, point_limit=0)
        with self.assertRaises(ValueError):  # too many shards
            with ranked_enrich([(0, iter([]), None)] * 17, details, **call):
                pass
        for size in (True, -1, 200001, "4", 1.0):
            with self.subTest(size=size):
                with self.assertRaises(ValueError):
                    with ranked_enrich([(size, iter([]), None)], details,
                                       **call):
                        pass
        with self.assertRaises(ValueError):  # sizes sum too large
            with ranked_enrich([(100001, iter([]), None),
                                (100001, iter([]), None)], details, **call):
                pass
        with self.assertRaises(ValueError):  # not a triple
            with ranked_enrich([(1, iter([]))], details, **call):
                pass
        with self.assertRaises(ValueError):  # cursor not iterable
            with ranked_enrich([(1, 42, None)], details, **call):
                pass
        with self.assertRaises(ValueError):  # point not callable
            with ranked_enrich([(1, iter([]), 5)], details, **call):
                pass
        with self.assertRaises(ValueError):  # details not callable
            with ranked_enrich(self.base_shards(), 42, **call):
                pass
        with self.assertRaises(ValueError):  # shards not a sequence
            with ranked_enrich(42, details, **call):
                pass

    def test_invalid_records(self):
        details = lambda key: []
        call = dict(k=1, scan_limit=10, point_limit=0)
        bad_cursors = [
            [(1, 5)],                        # cursor ends before size 2
            [(1, 5), (2, 9)],                # score rises
            [(1, 5), (1, 4)],                # duplicate key in shard
            [(1, 0)],                        # score too small
            [(1, 1000001)],                  # score too large
            [(1, True)],                     # boolean score
            [(None, 5)],                     # null key
            [(True, 5)],                     # boolean key
            [(INT64_MAX + 1, 5)],            # key too large
            [(INT64_MIN - 1, 5)],            # key too small
            [(1, 2, 3)],                     # record not a pair
            [7],                             # record not a pair
        ]
        sizes = [2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1]
        for records, size in zip(bad_cursors, sizes):
            with self.subTest(records=records):
                with self.assertRaises(ValueError):
                    with ranked_enrich([(size, iter(records), None)],
                                       details, **call):
                        pass

    def test_upstream_cursor_exception_propagates(self):
        def broken():
            yield (1, 5)
            raise RuntimeError("cursor died")

        with self.assertRaises(RuntimeError):
            with ranked_enrich([(3, broken(), None)], lambda key: [],
                               k=1, scan_limit=10, point_limit=0):
                pass

    def test_point_result_validation(self):
        # The 3/1 scenario forces exactly one point lookup on shard 1.
        for result in (1000001, True, 999):
            with self.subTest(result=result):
                shards = [
                    (4, iter(SHARD_A), None),
                    (4, iter(SHARD_B), lambda key: result),
                ]
                with self.assertRaises(ValueError):
                    with ranked_enrich(shards, lambda key: [], k=1,
                                       scan_limit=3, point_limit=1):
                        pass

    def test_invalid_detail_values(self):
        def make(details):
            return ranked_enrich([(1, iter([(1, 5)]), None)], details,
                                 k=1, scan_limit=1, point_limit=0)

        with self.assertRaises(ValueError):  # text too long
            with make(lambda key: ["x" * 1025]) as (winners, rows):
                list(rows)
        with self.assertRaises(ValueError):  # too many values
            with make(lambda key: ["x"] * 4097) as (winners, rows):
                list(rows)
        with self.assertRaises(ValueError):  # value not a string
            with make(lambda key: [7]) as (winners, rows):
                list(rows)
        with self.assertRaises(ValueError):  # details not iterable
            with make(lambda key: 42) as (winners, rows):
                list(rows)
        with self.assertRaises(ValueError):  # bare string is not a list
            with make(lambda key: "ab") as (winners, rows):
                list(rows)
        # Exactly at the limits is fine.
        with make(lambda key: ["x" * 1024] * 4096) as (winners, rows):
            self.assertEqual(len(list(rows)), 4096)


class FuzzTest(TestCase):
    """Compare against an independent full-aggregation oracle."""

    def oracle(self, shards_data, k):
        totals = {}
        for records in shards_data:
            for key, score in records:
                totals[key] = totals.get(key, 0) + score
        ranked = sorted(
            (-total, key) for key, total in totals.items() if total > 0
        )
        return tuple((key, -total) for total, key in ranked[:k])

    def random_shards(self, rng):
        shards_data = []
        for _ in range(rng.randint(0, 4)):
            size = rng.randint(0, 30)
            keys = rng.sample(range(-50, 51), size)
            scores = sorted((rng.randint(1, 50) for _ in range(size)),
                            reverse=True)
            shards_data.append(list(zip(keys, scores)))
        return shards_data

    def test_full_scan_always_matches_oracle_without_points(self):
        rng = random.Random(20261128)
        for _ in range(150):
            shards_data = self.random_shards(rng)
            k = rng.randint(1, 6)
            total_size = sum(len(records) for records in shards_data)
            events, details, shards = build(shards_data, {},
                                            with_point=False)
            with ranked_enrich(shards, details, k=k,
                               scan_limit=total_size,
                               point_limit=0) as (winners, rows):
                self.assertEqual(winners, self.oracle(shards_data, k))
                self.assertEqual(
                    list(rows),
                    [(key, total, None) for key, total in winners],
                )
            self.assertEqual(points(events), [])

    def test_random_budgets_deliver_only_exact_lists(self):
        rng = random.Random(20260709)
        for _ in range(300):
            shards_data = self.random_shards(rng)
            k = rng.randint(1, 6)
            total_size = sum(len(records) for records in shards_data)
            scan_limit = rng.randint(0, total_size)
            point_limit = rng.randint(0, 4)
            book = {key: [f"t{key}"] for records in shards_data
                    for key, _ in records}
            events, details, shards = build(shards_data, book)
            try:
                with ranked_enrich(shards, details, k=k,
                                   scan_limit=scan_limit,
                                   point_limit=point_limit) as (winners, rows):
                    result = list(rows)
            except ScoreBudgetExceeded:
                self.assertEqual(details.requests, [])
            else:
                # Whatever was delivered must be the exact global list.
                self.assertEqual(winners, self.oracle(shards_data, k))
                expected = []
                for key, total in winners:
                    texts = book.get(key, [])
                    expected.extend(
                        [(key, total, text) for text in texts]
                        or [(key, total, None)]
                    )
                self.assertEqual(result, expected)
                self.assertEqual(details.requests,
                                 [key for key, _ in winners])
            self.assertLessEqual(len(pulls(events)), scan_limit)
            self.assertLessEqual(len(points(events)), point_limit)
            check_point_discipline(self, events)


class DemoTest(TestCase):
    def test_demo(self):
        winners, result = run_ranked()
        self.assertEqual(winners, ((1, 18),))
        self.assertEqual(result, [(1, 18, "alpha"), (1, 18, "beta")])

    def test_demo_shortfall(self):
        self.assertTrue(run_budget_shortfall())


class LimitTest(TestCase):
    def test_full_volume_limit(self):
        # 16 shards x 12500 records = the 200,000 record ceiling.
        rng = random.Random(242)
        shards_data = []
        for _ in range(16):
            keys = rng.sample(range(10 ** 6), 12500)
            scores = sorted((rng.randint(1, 10 ** 6) for _ in range(12500)),
                            reverse=True)
            shards_data.append(list(zip(keys, scores)))
        events, details, shards = build(shards_data, {}, with_point=False)
        with ranked_enrich(shards, details, k=32, scan_limit=200000,
                           point_limit=0) as (winners, rows):
            result = list(rows)
        totals = {}
        for records in shards_data:
            for key, score in records:
                totals[key] = totals.get(key, 0) + score
        expected = tuple(
            (key, -total)
            for total, key in sorted(
                (-total, key) for key, total in totals.items()
            )[:32]
        )
        self.assertEqual(winners, expected)
        self.assertEqual(result,
                         [(key, total, None) for key, total in expected])
        self.assertLessEqual(len(pulls(events)), 200000)
