"""Tests for group_exchange.grouped_distinct and ExchangeBudgetExceeded."""
import io
from unittest import TestCase

from group_exchange import ExchangeBudgetExceeded, grouped_distinct
from rowpack import read_rows, write_pack

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1


# ---------------------------------------------------------------------------
# Source harness: group data is persisted with rowpack.write_pack, and the
# fetch callback really streams the rows back through read_rows instead of
# handing back precomputed counts.
# ---------------------------------------------------------------------------

class PackSources:
    """In-memory rowpack-backed sources that record every fetch."""

    def __init__(self):
        self._packs = {}
        self.requests = []
        self.fail_on = None  # (source, key) pair that must raise

    def add(self, source, key, rows):
        sink = io.BytesIO()
        catalog = write_pack(iter(rows), sink)
        self._packs[(source, key)] = (sink.getvalue(), catalog)

    def fetch(self, source, key, mode):
        self.requests.append((source, key, mode))
        if self.fail_on is not None and (source, key) == self.fail_on:
            raise RuntimeError("source is unreachable")
        pack, catalog = self._packs[(source, key)]
        with read_rows(io.BytesIO(pack), catalog, include_null=True,
                       read_budget=1 << 20, retain_bytes=65536) as reader:
            rows = list(reader)
        if mode == "raw":
            return rows
        if mode != "distinct":
            raise AssertionError(f"unexpected mode {mode!r}")
        seen = set()
        distinct_rows = []
        for row_key, text in rows:
            if text not in seen:
                seen.add(text)
                distinct_rows.append((row_key, text))
        return distinct_rows

    def charges(self, descriptions):
        """Recompute text/summary charges from the actual request record."""
        info = {(s, k): (rows, distinct, cost)
                for s, k, rows, distinct, cost in descriptions}
        texts = 0
        summary = 0
        for source, key, mode in self.requests:
            rows, distinct, cost = info[(source, key)]
            if mode == "raw":
                texts += rows
            else:
                texts += distinct
                summary += cost
        return texts, summary


# The acceptance fixture:
#   A/7: ["甲","x"] repeated five times (10 rows, 2 distinct, cost 3)
#   B/7: ["x","beta","x","x","beta"] (5 rows, 2 distinct, cost 1)
#   A/9: ["","空","","空","空",""] (6 rows, 2 distinct, cost 1)
def acceptance_groups():
    return [
        ("A", 7, 10, 2, 3),
        ("B", 7, 5, 2, 1),
        ("A", 9, 6, 2, 1),
    ]


def acceptance_rows():
    return {
        ("A", 7): [(7, text) for text in ["甲", "x"] * 5],
        ("B", 7): [(7, "x"), (7, "β"), (7, "x"), (7, "x"), (7, "β")],
        ("A", 9): [(9, ""), (9, "空"), (9, ""), (9, "空"), (9, "空"),
                   (9, "")],
    }


def build_acceptance_sources(fail_on=None):
    sources = PackSources()
    for identity, rows in acceptance_rows().items():
        sources.add(identity[0], identity[1], rows)
    sources.fail_on = fail_on
    return sources


class AcceptanceTest(TestCase):
    def test_budget_matrix_without_samples(self):
        # 14/3, 13/3 and 14/2 all complete; 13/2 is refused with no fetch.
        for value_limit, summary_limit in ((14, 3), (13, 3), (14, 2)):
            sources = build_acceptance_sources()
            result = grouped_distinct(
                acceptance_groups(), sources.fetch,
                value_limit=value_limit, summary_limit=summary_limit,
            )
            self.assertEqual(result, {7: 3, 9: 2})
            # Every group requested exactly once.
            self.assertEqual(len(sources.requests), 3)
            identities = [(s, k) for s, k, _ in sources.requests]
            self.assertEqual(sorted(identities),
                             sorted([("A", 7), ("B", 7), ("A", 9)]))
            texts, summary = sources.charges(acceptance_groups())
            self.assertLessEqual(texts, value_limit)
            self.assertLessEqual(summary, summary_limit)

        sources = build_acceptance_sources()
        with self.assertRaises(ExchangeBudgetExceeded):
            grouped_distinct(
                acceptance_groups(), sources.fetch,
                value_limit=13, summary_limit=2,
            )
        self.assertEqual(sources.requests, [])

    def test_charges_and_modes_of_each_feasible_budget(self):
        expected_charges = {
            # (text slots used, summary units used)
            (14, 3): (13, 3),  # B/7 and A/9 raw, A/7 distinct
            (13, 3): (13, 3),
            (14, 2): (14, 2),  # A/7 raw, the others distinct
        }
        for budgets, expected in expected_charges.items():
            sources = build_acceptance_sources()
            grouped_distinct(
                acceptance_groups(), sources.fetch,
                value_limit=budgets[0], summary_limit=budgets[1],
            )
            self.assertEqual(
                sources.charges(acceptance_groups()), expected
            )

    def test_sample_on_b7_then_on_a7_changes_report_modes(self):
        groups = acceptance_groups()

        # Slip on B/7 first.
        sources_b = build_acceptance_sources()
        delivered_b = []
        result_b = grouped_distinct(
            groups, sources_b.fetch,
            value_limit=14, summary_limit=3,
            samples={("B", 7): [1, 2, 3]},
            deliver_samples=lambda payload: delivered_b.append(payload),
        )
        self.assertEqual(result_b, {7: 3, 9: 2})
        modes_b = {(s, k): mode for s, k, mode in sources_b.requests}
        self.assertEqual(modes_b[("B", 7)], "raw")   # sampled group
        self.assertEqual(modes_b[("A", 7)], "distinct")
        self.assertEqual(modes_b[("A", 9)], "raw")
        self.assertEqual(len(sources_b.requests), 3)
        self.assertEqual(len(delivered_b), 1)  # exactly one delivery call
        self.assertEqual(
            delivered_b[0],
            {("B", 7): [(1, "x"), (2, "β"), (3, "x")]},
        )

        # Same groups and budgets, slip moved to A/7.
        sources_a = build_acceptance_sources()
        delivered_a = []
        result_a = grouped_distinct(
            groups, sources_a.fetch,
            value_limit=14, summary_limit=3,
            samples={("A", 7): [1, 2, 3]},
            deliver_samples=lambda payload: delivered_a.append(payload),
        )
        self.assertEqual(result_a, {7: 3, 9: 2})
        modes_a = {(s, k): mode for s, k, mode in sources_a.requests}
        self.assertEqual(modes_a[("A", 7)], "raw")   # sampled group
        self.assertEqual(modes_a[("B", 7)], "distinct")
        self.assertEqual(modes_a[("A", 9)], "distinct")
        self.assertEqual(len(sources_a.requests), 3)
        self.assertEqual(len(delivered_a), 1)
        self.assertEqual(
            delivered_a[0],
            {("A", 7): [(1, "甲"), (2, "x"), (3, "甲")]},
        )

        # The source-side report mode really changed for both sources.
        self.assertNotEqual(modes_b[("A", 7)], modes_a[("A", 7)])
        self.assertNotEqual(modes_b[("B", 7)], modes_a[("B", 7)])

    def test_sampled_group_is_never_fetched_twice_and_slip_is_strict(self):
        sources = build_acceptance_sources()
        delivered = []
        grouped_distinct(
            acceptance_groups(), sources.fetch,
            value_limit=4096, summary_limit=0,  # everything must go raw
            samples={("A", 7): [1, 2, 3], ("B", 7): [4, 5]},
            deliver_samples=lambda payload: delivered.append(payload),
        )
        self.assertTrue(all(mode == "raw"
                            for _, _, mode in sources.requests))
        self.assertEqual(len(sources.requests), 3)
        payload = delivered[0]
        # Only the slip positions are exposed, nothing else.
        self.assertEqual(set(payload), {("A", 7), ("B", 7)})
        self.assertEqual([position for position, _ in payload[("A", 7)]],
                         [1, 2, 3])
        self.assertEqual([position for position, _ in payload[("B", 7)]],
                         [4, 5])
        # Equal texts at two positions are delivered separately.
        sources2 = build_acceptance_sources()
        got = []
        grouped_distinct(
            acceptance_groups(), sources2.fetch,
            value_limit=4096, summary_limit=0,
            samples={("A", 9): [1, 3, 6]},
            deliver_samples=lambda payload: got.append(payload),
        )
        self.assertEqual(
            got[0][("A", 9)],
            [(1, ""), (3, ""), (6, "")],
        )

    def test_fetch_failure_propagates_without_sample_delivery(self):
        sources = build_acceptance_sources(fail_on=("B", 7))
        deliveries = []
        with self.assertRaises(RuntimeError):
            grouped_distinct(
                acceptance_groups(), sources.fetch,
                value_limit=4096, summary_limit=2048,
                samples={("B", 7): [1, 2]},
                deliver_samples=lambda payload: deliveries.append(payload),
            )
        # B/7 carries the slip, so it was requested in raw mode; it was
        # the last request, nothing was delivered and later groups were
        # never requested.
        self.assertEqual(sources.requests,
                         [("A", 7, "distinct"), ("B", 7, "raw")])
        self.assertEqual(deliveries, [])

    def test_deliver_samples_failure_propagates_unchanged_and_once(self):
        sources = build_acceptance_sources()
        calls = []

        def deliver(payload):
            calls.append(payload)
            raise ValueError("audit sink broken")

        with self.assertRaises(ValueError):
            grouped_distinct(
                acceptance_groups(), sources.fetch,
                value_limit=4096, summary_limit=2048,
                samples={("A", 7): [1]},
                deliver_samples=deliver,
            )
        self.assertEqual(len(calls), 1)  # no retry
        self.assertEqual(len(sources.requests), 3)


class EdgeCaseTest(TestCase):
    def test_empty_task_returns_empty_dict_without_fetch_or_delivery(self):
        def fetch(*args):
            raise AssertionError("no fetch allowed on an empty task")

        def deliver(payload):
            raise AssertionError("no delivery on an empty task")

        self.assertEqual(
            grouped_distinct([], fetch, value_limit=0, summary_limit=0),
            {},
        )
        self.assertEqual(
            grouped_distinct([], fetch, value_limit=0, summary_limit=0,
                             samples={}, deliver_samples=deliver),
            {},
        )

    def test_none_key_is_its_own_group(self):
        sources = PackSources()
        sources.add("S", None, [(None, "a"), (None, "a"), (None, "b")])
        sources.add("T", None, [(None, "b"), (None, "c")])
        groups = [("S", None, 3, 2, 1), ("T", None, 2, 2, 1)]
        result = grouped_distinct(
            groups, sources.fetch, value_limit=10, summary_limit=2,
        )
        self.assertEqual(result, {None: 3})

    def test_same_text_across_sources_counts_once(self):
        sources = PackSources()
        sources.add("S", 5, [(5, "x"), (5, "x"), (5, "y")])
        sources.add("T", 5, [(5, "y"), (5, "z")])
        groups = [("S", 5, 3, 2, 1), ("T", 5, 2, 2, 1)]
        result = grouped_distinct(
            groups, sources.fetch, value_limit=10, summary_limit=2,
        )
        self.assertEqual(result, {5: 3})

    def test_modes_can_differ_per_source_for_one_key(self):
        sources = PackSources()
        sources.add("S", 5, [(5, "x")] * 4)
        sources.add("T", 5, [(5, "x")] * 2)
        groups = [("S", 5, 4, 1, 1), ("T", 5, 2, 1, 1)]
        # Only enough summary budget for one distinct report; the other
        # group must go raw, even though they share key 5.
        result = grouped_distinct(
            groups, sources.fetch, value_limit=6, summary_limit=1,
        )
        self.assertEqual(result, {5: 1})
        modes = [mode for _, _, mode in sources.requests]
        self.assertEqual(sorted(modes), ["distinct", "raw"])

    def test_budget_shortfall_raises_before_any_request(self):
        sources = build_acceptance_sources()
        with self.assertRaises(ExchangeBudgetExceeded):
            grouped_distinct(
                acceptance_groups(), sources.fetch,
                value_limit=0, summary_limit=0,
            )
        self.assertEqual(sources.requests, [])
        # Sampling alone can force an infeasible exchange.
        with self.assertRaises(ExchangeBudgetExceeded):
            grouped_distinct(
                acceptance_groups(), sources.fetch,
                value_limit=9, summary_limit=2048,
                samples={("A", 7): [1]},
                deliver_samples=lambda payload: None,
            )
        self.assertEqual(sources.requests, [])

    def test_no_delivery_without_sample_slip(self):
        sources = build_acceptance_sources()

        def deliver(payload):
            raise AssertionError("must not deliver without a slip")

        grouped_distinct(
            acceptance_groups(), sources.fetch,
            value_limit=4096, summary_limit=2048,
            deliver_samples=deliver,
        )

    def test_report_row_count_mismatch_raises_value_error(self):
        groups = [("S", 1, 3, 2, 1)]
        sources = PackSources()
        sources.add("S", 1, [(1, "a"), (1, "b"), (1, "a")])

        def short_fetch(source, key, mode):
            sources.requests.append((source, key, mode))
            return [(1, "a")]  # claims one row, description says three

        with self.assertRaises(ValueError):
            grouped_distinct(groups, short_fetch,
                             value_limit=10, summary_limit=2)
        with self.assertRaises(ValueError):
            grouped_distinct(groups, short_fetch,
                             value_limit=10, summary_limit=0)

    def test_report_key_mismatch_raises_value_error(self):
        groups = [("S", 1, 2, 1, 1)]
        sources = PackSources()
        sources.add("S", 1, [(1, "a"), (1, "a")])

        def wrong_key_fetch(source, key, mode):
            sources.requests.append((source, key, mode))
            return [(2, "a"), (2, "a")]

        with self.assertRaises(ValueError):
            grouped_distinct(groups, wrong_key_fetch,
                             value_limit=10, summary_limit=2)

        def null_mismatch_fetch(source, key, mode):
            sources.requests.append((source, key, mode))
            return [(None, "a"), (None, "a")]

        with self.assertRaises(ValueError):
            grouped_distinct(groups, null_mismatch_fetch,
                             value_limit=10, summary_limit=2)

    def test_report_distinct_count_mismatch_raises_value_error(self):
        groups = [("S", 1, 3, 2, 1)]

        def fetch(source, key, mode):
            return [(1, "a"), (1, "a"), (1, "a")]  # only one distinct text

        with self.assertRaises(ValueError):
            grouped_distinct(groups, fetch, value_limit=10, summary_limit=2)
        with self.assertRaises(ValueError):
            grouped_distinct(groups, fetch, value_limit=10, summary_limit=0)

    def test_malformed_or_oversized_report_raises_value_error(self):
        groups = [("S", 1, 2, 1, 1)]

        def non_sequence_fetch(source, key, mode):
            return 42

        with self.assertRaises(ValueError):
            grouped_distinct(groups, non_sequence_fetch,
                             value_limit=10, summary_limit=2)

        def oversized_fetch(source, key, mode):
            return [(1, "a"), (1, "字" * 400)]  # 1200 UTF-8 bytes

        with self.assertRaises(ValueError):
            grouped_distinct(groups, oversized_fetch,
                             value_limit=10, summary_limit=2)

        def bad_pair_fetch(source, key, mode):
            return [(1, "a"), (1,)]

        with self.assertRaises(ValueError):
            grouped_distinct(groups, bad_pair_fetch,
                             value_limit=10, summary_limit=2)

    def test_bad_arguments_raise_value_error(self):
        good = [("S", 1, 2, 1, 1)]
        sources = PackSources()
        sources.add("S", 1, [(1, "a"), (1, "a")])

        def check(descriptions=good, **kwargs):
            kwargs.setdefault("value_limit", 10)
            kwargs.setdefault("summary_limit", 2)
            with self.assertRaises(ValueError):
                grouped_distinct(descriptions, sources.fetch, **kwargs)

        check(value_limit=True)
        check(value_limit=-1)
        check(value_limit=4097)
        check(summary_limit=False)
        check(summary_limit=2049)
        check(descriptions=[(1, 1, 2, 1, 1)])               # non-str source
        check(descriptions=[("S", "1", 2, 1, 1)])           # str key
        check(descriptions=[("S", True, 2, 1, 1)])          # bool key
        check(descriptions=[("S", INT64_MAX + 1, 2, 1, 1)])
        check(descriptions=[("S", 1, 0, 0, 1)])             # rows below 1
        check(descriptions=[("S", 1, 2, 3, 1)])             # distinct > rows
        check(descriptions=[("S", 1, 2, 1, 0)])             # cost out of range
        check(descriptions=[("S", 1, 2, 1, 33)])
        check(descriptions=[("S", 1, 2, 1, True)])
        check(descriptions=[good[0], good[0]])              # duplicate identity
        # Non-empty slip without a delivery callback.
        check(samples={("S", 1): [1]})
        # Slip for an unknown group.
        check(samples={("X", 1): [1]},
              deliver_samples=lambda payload: None)
        # Bad positions.
        for positions in ([], [0], [3], [1, 1], [True], [1, 2, 3, 4, 5, 6, 7,
                                                          8, 9]):
            check(samples={("S", 1): positions},
                  deliver_samples=lambda payload: None)

    def test_too_many_groups_or_rows_raise_value_error(self):
        many = [(f"S{i}", i, 1, 1, 1) for i in range(65)]
        with self.assertRaises(ValueError):
            grouped_distinct(many, lambda *a: None,
                             value_limit=4096, summary_limit=2048)
        heavy = [("S", 1, 4097, 1, 1)]
        with self.assertRaises(ValueError):
            grouped_distinct(heavy, lambda *a: None,
                             value_limit=4096, summary_limit=2048)
