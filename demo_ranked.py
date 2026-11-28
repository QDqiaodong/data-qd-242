"""Short ranked_query example: what an exact list needs, and what callers
see when the budgets cannot prove one."""

from ranked_query import ScoreBudgetExceeded, ranked_enrich

SHARD_A = [(1, 10), (3, 1), (5, 1), (7, 1)]
SHARD_B = [(2, 9), (1, 8), (4, 1), (6, 1)]


def _shards():
    return [
        (len(SHARD_A), iter(list(SHARD_A)), None),
        (len(SHARD_B), iter(list(SHARD_B)), None),
    ]


def run_ranked():
    """Four sequential reads prove key 1 is the global number one."""
    requested = []

    def details(key):
        requested.append(key)
        return {1: ["alpha", "beta"]}.get(key, [])

    with ranked_enrich(_shards(), details, k=1, scan_limit=4,
                       point_limit=0) as (winners, rows):
        # The list is exact: key 1 totals 10 + 8 = 18, while any key still
        # hiding in the unread tails can reach at most 1 + 8 = 9, and the
        # partially known keys 2 and 3 can reach at most 10 and 9.
        assert winners == ((1, 18),)
        assert requested == []  # details are requested lazily, per key
        result = list(rows)
    assert result == [(1, 18, "alpha"), (1, 18, "beta")]
    assert requested == [1]
    return winners, result


def run_budget_shortfall():
    """Two reads prove nothing, so the caller gets ScoreBudgetExceeded.

    After reading only the heads (1, 10) and (2, 9), key 1's missing half
    and every unread tail are still unknown: no winner can be certified,
    so entering the context fails instead of delivering a guessed list.
    """
    try:
        with ranked_enrich(_shards(), lambda key: [], k=1,
                           scan_limit=2, point_limit=0):
            raise AssertionError("must not deliver a guessed list")
    except ScoreBudgetExceeded:
        return True


if __name__ == "__main__":
    print("exact winners:", run_ranked())
    print("short budgets fail loudly:", run_budget_shortfall())
