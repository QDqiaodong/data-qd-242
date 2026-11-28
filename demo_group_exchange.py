"""Minimal group_exchange example: real requests, charges, audit delivery
and what the caller sees when the budgets cannot buy the exchange.

The source data is produced with rowpack.write_pack and consumed through
rowpack.read_rows inside the fetch callback, so the aggregate input is
the actual streamed report rather than precomputed counts.
"""

import io

from group_exchange import ExchangeBudgetExceeded, grouped_distinct
from rowpack import read_rows, write_pack

GROUPS = [
    ("A", 7, 10, 2, 3),
    ("B", 7, 5, 2, 1),
    ("A", 9, 6, 2, 1),
]

ROWS = {
    ("A", 7): [(7, text) for text in ["甲", "x"] * 5],
    ("B", 7): [(7, "x"), (7, "β"), (7, "x"), (7, "x"), (7, "β")],
    ("A", 9): [(9, ""), (9, "空"), (9, ""), (9, "空"), (9, "空"),
               (9, "")],
}


class PackSources:
    """rowpack-backed fetch callback that records every request."""

    def __init__(self):
        self._packs = {}
        self.requests = []
        for (source, key), rows in ROWS.items():
            sink = io.BytesIO()
            catalog = write_pack(iter(rows), sink)
            self._packs[(source, key)] = (sink.getvalue(), catalog)

    def fetch(self, source, key, mode):
        self.requests.append((source, key, mode))
        pack, catalog = self._packs[(source, key)]
        with read_rows(io.BytesIO(pack), catalog, include_null=True,
                       read_budget=1 << 20, retain_bytes=65536) as reader:
            rows = list(reader)
        if mode == "raw":
            return rows
        seen, distinct_rows = set(), []
        for row in rows:
            if row[1] not in seen:
                seen.add(row[1])
                distinct_rows.append(row)
        return distinct_rows

    def charges(self):
        info = {(s, k): (rows, distinct, cost)
                for s, k, rows, distinct, cost in GROUPS}
        texts = summary = 0
        for source, key, mode in self.requests:
            rows, distinct, cost = info[(source, key)]
            if mode == "raw":
                texts += rows
            else:
                texts += distinct
                summary += cost
        return texts, summary


def run_feasible_exchange():
    """14 text slots / 3 summary units complete the three-group exchange."""
    sources = PackSources()
    delivered = []
    result = grouped_distinct(
        GROUPS, sources.fetch,
        value_limit=14, summary_limit=3,
        samples={("B", 7): [1, 2, 3]},
        deliver_samples=lambda payload: delivered.append(payload),
    )
    texts, summary = sources.charges()
    print("feasible exchange")
    print("  requests :", sources.requests)
    print("  charges  :", f"{texts} text slots, {summary} summary units")
    print("  counts   :", result)
    print("  audit    :", delivered[0])


def run_budget_shortfall():
    """13 text slots / 2 summary units cannot cover any full exchange."""
    sources = PackSources()
    try:
        grouped_distinct(
            GROUPS, sources.fetch, value_limit=13, summary_limit=2,
        )
    except ExchangeBudgetExceeded as exc:
        print("short budgets")
        print("  raised   :", type(exc).__name__, "-", exc)
        print("  requests :", sources.requests,
              "(zero requests, nothing paid)")


if __name__ == "__main__":
    run_feasible_exchange()
    run_budget_shortfall()
