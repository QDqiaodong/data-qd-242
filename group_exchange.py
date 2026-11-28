"""One-shot, budgeted group-aggregate exchange with position-exact sampling.

``grouped_distinct(groups, fetch, *, value_limit, summary_limit,
samples=None, deliver_samples=None)`` performs exactly one exchange over
row groups already sealed at the sources and returns
``{key: distinct_count}``.  A count is the number of distinct text
values of that key across *all* sources; the same text from different
sources counts once, and strings are compared by their exact value with
no normalization.  ``None`` is a group key of its own.

Each group description is
``(source, key, rows, distinct, summary_cost)`` and can be fetched in one
of two modes:

* ``mode="raw"`` returns every original row in source order and costs
  ``rows`` text slots and no summary budget;
* ``mode="distinct"`` returns one row per distinct text (any order) and
  costs ``distinct`` text slots plus ``summary_cost`` summary units.

Sampled groups may only use the raw report, because the audit slip names
1-based positions inside the original ordered row group; a distinct
report has no such positional relationship.  Every group is requested
exactly once.  The whole exchange is planned against the two budgets
before any request is made, so an infeasible exchange raises
:class:`ExchangeBudgetExceeded` with zero fetches and zero sample
deliveries.  Fetch failures propagate unchanged: no partial counts, no
sample delivery, no requests for later groups.
"""

__all__ = ["ExchangeBudgetExceeded", "grouped_distinct"]

_MAX_GROUPS = 64
_MAX_TOTAL_ROWS = 4096
_MAX_VALUE_LIMIT = 4096
_MAX_SUMMARY_LIMIT = 2048
_MAX_SAMPLE_POSITIONS = 8
_KEY_MIN = -(1 << 63)
_KEY_MAX = (1 << 63) - 1
_MAX_TEXT_BYTES = 1024


class ExchangeBudgetExceeded(Exception):
    """No complete exchange fits both budgets and the sampling slip."""


def _is_int(value):
    # ``bool`` is a subclass of ``int`` but is never accepted as a key,
    # size, position or budget argument.
    return type(value) is int


def _valid_key(key):
    return key is None or (
        _is_int(key) and _KEY_MIN <= key <= _KEY_MAX
    )


def _same_key(left, right):
    if left is None or right is None:
        return left is None and right is None
    return left == right


def _validate_budgets(value_limit, summary_limit):
    if not _is_int(value_limit) or not 0 <= value_limit <= _MAX_VALUE_LIMIT:
        raise ValueError(
            f"value_limit must be an integer in [0, {_MAX_VALUE_LIMIT}]"
        )
    if not _is_int(summary_limit) or not 0 <= summary_limit <= _MAX_SUMMARY_LIMIT:
        raise ValueError(
            f"summary_limit must be an integer in [0, {_MAX_SUMMARY_LIMIT}]"
        )


def _validate_groups(groups, fetch):
    if not callable(fetch):
        raise ValueError("fetch must be callable")
    if isinstance(groups, (str, bytes)):
        raise ValueError(
            "groups must be a sequence of "
            "(source, key, rows, distinct, summary_cost) tuples"
        )
    try:
        group_list = list(groups)
    except TypeError as exc:
        raise ValueError(
            "groups must be a sequence of "
            "(source, key, rows, distinct, summary_cost) tuples"
        ) from exc
    if len(group_list) > _MAX_GROUPS:
        raise ValueError(f"at most {_MAX_GROUPS} groups are supported")

    prepared = []
    seen_identities = set()
    total_rows = 0
    for description in group_list:
        try:
            source, key, rows, distinct, summary_cost = description
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "each group must be a "
                "(source, key, rows, distinct, summary_cost) tuple"
            ) from exc
        if not isinstance(source, str):
            raise ValueError("source must be an ASCII string")
        source_bytes = source.encode("ascii", errors="strict") if (
            source.isascii()
        ) else None
        if source_bytes is None or not 1 <= len(source_bytes) <= 64:
            raise ValueError("source must be 1-64 ASCII bytes")
        if not _valid_key(key):
            raise ValueError(
                "key must be a signed 64-bit integer or None (bools are not keys)"
            )
        if not _is_int(rows) or rows < 1:
            raise ValueError("rows must be a positive integer")
        if not _is_int(distinct) or not 1 <= distinct <= rows:
            raise ValueError("distinct must be an integer in [1, rows]")
        if not _is_int(summary_cost) or not 1 <= summary_cost <= 32:
            raise ValueError("summary_cost must be an integer in [1, 32]")
        identity = (source, key)
        if identity in seen_identities:
            raise ValueError(f"duplicate group for (source, key)={identity!r}")
        seen_identities.add(identity)
        total_rows += rows
        prepared.append({
            "source": source,
            "key": key,
            "rows": rows,
            "distinct": distinct,
            "summary_cost": summary_cost,
        })
    if total_rows > _MAX_TOTAL_ROWS:
        raise ValueError(
            f"the groups' rows must sum to at most {_MAX_TOTAL_ROWS}"
        )
    return prepared


def _validate_samples(samples, deliver_samples, prepared):
    identities = {
        (group["source"], group["key"]): group for group in prepared
    }
    if samples is None:
        return {}
    if not hasattr(samples, "items") or not callable(
        getattr(samples, "items", None)
    ):
        raise ValueError("samples must be a mapping keyed by (source, key)")
    if not samples:
        # An empty slip never triggers delivery; deliver_samples is optional.
        return {}
    if not callable(deliver_samples):
        raise ValueError(
            "deliver_samples must be callable when a non-empty sampling "
            "slip is provided"
        )

    slip = {}
    for identity, positions in samples.items():
        if not isinstance(identity, tuple) or len(identity) != 2:
            raise ValueError("sample keys must be (source, key) tuples")
        source, key = identity
        group = identities.get((source, key))
        if group is None:
            raise ValueError(
                f"sample slip names an unknown group {(source, key)!r}"
            )
        if isinstance(positions, (str, bytes)):
            raise ValueError(
                "sample positions must be a sequence of 1-based row numbers"
            )
        try:
            position_list = list(positions)
        except TypeError as exc:
            raise ValueError(
                "sample positions must be a sequence of 1-based row numbers"
            ) from exc
        if not 1 <= len(position_list) <= _MAX_SAMPLE_POSITIONS:
            raise ValueError(
                f"each group carries 1-{_MAX_SAMPLE_POSITIONS} sample positions"
            )
        previous = 0
        checked = []
        for position in position_list:
            if not _is_int(position):
                raise ValueError(
                    "sample positions must be integers (bools are not accepted)"
                )
            if not 1 <= position <= group["rows"]:
                raise ValueError(
                    f"sample position {position} is outside [1, {group['rows']}]"
                )
            if position <= previous:
                raise ValueError("sample positions must be strictly increasing")
            previous = position
            checked.append(position)
        slip[(source, key)] = checked
    return slip


def _plan_modes(prepared, slip, value_limit, summary_limit):
    """Choose raw vs distinct for every group before any fetch.

    Sampled groups are forced to raw.  Every other group starts on
    distinct; flipping one to raw adds ``rows - distinct`` text slots and
    saves ``summary_cost`` summary units.  A 0-1 knapsack over the
    optional flips decides whether the summary limit can be met inside
    the remaining text budget.
    """
    modes = {}
    texts = 0
    summary = 0
    optional = []

    for index, group in enumerate(prepared):
        identity = (group["source"], group["key"])
        if identity in slip:
            # Positional audit evidence only exists in the raw report.
            modes[identity] = "raw"
            texts += group["rows"]
        else:
            modes[identity] = "distinct"
            texts += group["distinct"]
            summary += group["summary_cost"]
            optional.append(index)

    if texts > value_limit:
        # Raw reports are the largest possible per group, so no choice of
        # modes can bring the exchange inside the text budget.
        raise ExchangeBudgetExceeded(
            f"exchange needs at least {texts} text slots but the budget is "
            f"{value_limit}"
        )

    required_savings = summary - summary_limit
    if required_savings <= 0:
        return modes, texts, summary

    # dp[i][s] = minimum extra text slots needed to save at least (capped
    # to) ``s`` summary units using the first ``i`` optional groups.
    infinity = float("inf")
    width = required_savings + 1
    dp = [[infinity] * width for _ in range(len(optional) + 1)]
    dp[0][0] = 0
    for i, index in enumerate(optional, start=1):
        group = prepared[index]
        weight = group["rows"] - group["distinct"]
        value = group["summary_cost"]
        previous = dp[i - 1]
        current = dp[i]
        for saved in range(width):
            current[saved] = previous[saved]
        for saved in range(width):
            if previous[saved] == infinity:
                continue
            new_saved = min(required_savings, saved + value)
            candidate = previous[saved] + weight
            # Strictly better only: ties keep the group on distinct, so
            # the plan is deterministic and raw flips stay minimal.
            if candidate < current[new_saved]:
                current[new_saved] = candidate

    extra_texts = dp[len(optional)][required_savings]
    remaining_texts = value_limit - texts
    if extra_texts == infinity or extra_texts > remaining_texts:
        raise ExchangeBudgetExceeded(
            f"summary budget {summary_limit} cannot cover the required "
            f"{summary} units within the text budget {value_limit}"
        )

    # Reconstruct the chosen flips from the full table.
    saved = required_savings
    for i in range(len(optional), 0, -1):
        if dp[i][saved] != dp[i - 1][saved]:
            index = optional[i - 1]
            group = prepared[index]
            identity = (group["source"], group["key"])
            modes[identity] = "raw"
            saved = max(0, saved - group["summary_cost"])

    final_texts = texts + extra_texts
    final_summary = summary - required_savings
    return modes, final_texts, final_summary


def _validate_message(message, group, mode):
    if isinstance(message, (str, bytes)):
        raise ValueError("fetch must return a sequence of (key, text) rows")
    try:
        rows = list(message)
    except TypeError as exc:
        raise ValueError(
            "fetch must return a sequence of (key, text) rows"
        ) from exc

    expected_count = group["rows"] if mode == "raw" else group["distinct"]
    if len(rows) != expected_count:
        raise ValueError(
            f"{mode} report for {(group['source'], group['key'])!r} carries "
            f"{len(rows)} rows, expected {expected_count}"
        )

    observed_texts = set()
    for row in rows:
        try:
            key, text = row
        except (TypeError, ValueError) as exc:
            raise ValueError("each report row must be a (key, text) pair") from exc
        if not _valid_key(key) or not _same_key(key, group["key"]):
            raise ValueError(
                "report row key does not match the group description"
            )
        if not isinstance(text, str):
            raise ValueError("report text values must be strings")
        try:
            encoded = text.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError("report text must be valid UTF-8") from exc
        if len(encoded) > _MAX_TEXT_BYTES:
            raise ValueError(
                f"report text must encode to at most {_MAX_TEXT_BYTES} bytes"
            )
        observed_texts.add(text)

    if len(observed_texts) != group["distinct"]:
        raise ValueError(
            f"report for {(group['source'], group['key'])!r} contains "
            f"{len(observed_texts)} distinct texts, description declares "
            f"{group['distinct']}"
        )
    return rows


def grouped_distinct(groups, fetch, *, value_limit, summary_limit,
                     samples=None, deliver_samples=None):
    """Run the one-shot grouped distinct-count exchange.

    Returns ``{key: distinct_count}``; an empty task returns ``{}``.
    See the module docstring for the exchange, budget and sampling
    contract.  Bad arguments, descriptions or reports raise
    :class:`ValueError`; an exchange that cannot fit both budgets raises
    :class:`ExchangeBudgetExceeded` before any fetch; fetch and
    ``deliver_samples`` exceptions propagate unchanged.
    """
    _validate_budgets(value_limit, summary_limit)
    prepared = _validate_groups(groups, fetch)
    slip = _validate_samples(samples, deliver_samples, prepared)
    if not prepared:
        return {}

    # Plan the complete exchange first: an infeasible plan must not
    # authorize a single report.
    modes, planned_texts, planned_summary = _plan_modes(
        prepared, slip, value_limit, summary_limit
    )

    distinct_by_key = {}
    sample_delivery = {}
    for group in prepared:
        identity = (group["source"], group["key"])
        mode = modes[identity]
        message = fetch(group["source"], group["key"], mode)
        rows = _validate_message(message, group, mode)

        bucket = distinct_by_key.setdefault(group["key"], set())
        if mode == "raw":
            positions = slip.get(identity)
            if positions is not None:
                wanted = set(positions)
                picked = []
                for ordinal, (_, text) in enumerate(rows, start=1):
                    bucket.add(text)
                    if ordinal in wanted:
                        # Every sampled position is delivered separately,
                        # even when two positions hold the same text.
                        picked.append((ordinal, text))
                sample_delivery[identity] = picked
            else:
                bucket.update(text for _, text in rows)
        else:
            bucket.update(text for _, text in rows)

    if slip:
        # Exactly one delivery call, after every report has been fetched
        # and validated; only sampled positions ever leave the engine.
        delivery = {
            identity: sample_delivery[identity] for identity in slip
        }
        deliver_samples(delivery)

    return {
        key: len(texts) for key, texts in distinct_by_key.items()
    }
