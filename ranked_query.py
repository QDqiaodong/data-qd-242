"""Exact global top-k over sharded score indexes, with lazy detail enrichment.

``ranked_enrich(shards, details, *, k, scan_limit, point_limit)`` is a
context manager.  Entering it returns ``(winners, rows)``:

* ``winners`` is a tuple of ``(key, total_score)`` pairs - the proven
  exact global top ``k`` over all shards, ordered by descending total
  score with ties broken by ascending key.  Only keys with a positive
  total are considered; fewer than ``k`` entries are delivered only when
  no other positive key can exist.
* ``rows`` is a one-shot iterator of ``(key, total_score, text)`` detail
  rows for the winner keys, in winner order.

Each shard is a ``(size, cursor, point)`` triple:

* ``size`` - the exact number of records in the shard (0..200,000; all
  shards together hold at most 200,000 records);
* ``cursor`` - a forward-only, single-pass stream of ``(key, score)``
  records, sorted by descending score inside the shard (ties in any
  order).  Keys are signed 64-bit integers, unique per shard; scores are
  integers in [1, 1,000,000].  The cursor stays owned by the caller and
  is never closed here;
* ``point`` - ``None``, or a callable returning the score of one already
  discovered key on the same snapshot (0 when the key is absent) without
  advancing the cursor.  At most one point lookup per (shard, key).

A key's total score is the sum of its scores over all shards; a shard
without the key contributes zero.  Because every shard score is at least
one, every discovered key has a positive total.

The winner list is delivered only once it is provably exact:

* every winner's total is fully known (each shard was read past the key,
  point-queried for it, or exhausted);
* the sum of the shards' current score bounds - the best total any key
  still hiding in unread cursor tails could reach - is strictly below
  the k-th winner's total; and
* no partially known key can still reach the k-th winner's total, nor
  tie it with a smaller key.

Every pulled record costs one unit of the shared sequential budget and
every ``point`` call one unit of the shared point budget; the budgets
are separate and never converted into each other.  When they cannot buy
the proof, entering the context fails with :class:`ScoreBudgetExceeded`
and the details service is never called - a guessed list is never
delivered.

``details(key)`` is a separate per-key request returning up to 4096 text
values (each at most 1024 UTF-8 bytes).  Only winner keys are requested,
in winner order, when consumption reaches the key - never ahead of it
and never twice for the same key.  A key with several values yields one
row per value in the service's order; a key with none yields a single
``(key, total_score, None)`` row, matching ``hashjoin.left_join``'s
duplicate-hit/miss behaviour.  Detail failures propagate unchanged and
stop the stream.  Leaving the context finishes the result iterator and
closes the current detail iterator (if it has ``close``); after an early
exit the service is not touched again.
"""

from contextlib import contextmanager
from heapq import heappop, heappush

__all__ = ["ScoreBudgetExceeded", "ranked_enrich"]

_MAX_SCORE = 1_000_000
_MAX_SHARDS = 16
_MAX_RECORDS = 200_000
_MAX_K = 32
_MAX_BUDGET = 200_000
_MAX_TEXTS = 4096
_MAX_TEXT_BYTES = 1024
_KEY_MIN = -(1 << 63)
_KEY_MAX = (1 << 63) - 1


class ScoreBudgetExceeded(Exception):
    """The scan/point budgets cannot prove an exact winner list."""


def _is_int(value):
    # ``bool`` is a subclass of ``int`` but is never accepted as a key,
    # score, size or budget here.
    return type(value) is int


class _Shard:
    __slots__ = ("index", "size", "cursor", "point", "pulled", "last_score",
                 "seen")

    def __init__(self, index, size, cursor, point):
        self.index = index
        self.size = size
        self.cursor = cursor
        self.point = point
        self.pulled = 0
        self.last_score = None
        self.seen = set()

    @property
    def exhausted(self):
        return self.pulled >= self.size

    @property
    def bound(self):
        # Upper bound for every record still unread in this shard.
        if self.exhausted:
            return 0
        if self.last_score is None:
            return _MAX_SCORE
        return self.last_score


class _KeyInfo:
    """What is known about one discovered key.

    ``lo`` is the sum of the resolved shard scores; bit ``i`` of ``mask``
    is set while shard ``i`` may still hold an unknown score for the key.
    ``version`` changes whenever ``lo`` does, invalidating heap entries.
    """

    __slots__ = ("lo", "mask", "version")

    def __init__(self, mask):
        self.lo = 0
        self.mask = mask
        self.version = 0


class _Ranking:
    """Threshold-style exact top-k over the shard cursors.

    ``tau`` is the sum of the shard bounds: the best total any key still
    hiding in unread tails could reach.  ``threats`` is a lazy max-heap
    of ``(-hi, key, version)`` for partially known keys, where ``hi`` is
    the key's best possible total; entries are refreshed only when they
    reach the top.  ``pointers`` is a lazy max-heap of ``(-lo, key,
    version)`` used to pick point lookups.  ``exact_best`` is a min-heap
    of the ``k`` best ``(total, -key)`` pairs among fully resolved keys.
    """

    def __init__(self, shards, k, scan_limit, point_limit):
        self.shards = shards
        self.k = k
        self.scan_limit = scan_limit
        self.point_limit = point_limit
        self.scan_used = 0
        self.point_used = 0
        self.known = {}
        self.open_mask = 0
        for index, shard in enumerate(shards):
            if not shard.exhausted:
                self.open_mask |= 1 << index
        self.tau = sum(shard.bound for shard in shards)
        self.exact_count = 0
        self.exact_best = []
        self.threats = []
        self.pointers = []

    # -- derived bounds ---------------------------------------------------

    def _hi(self, info):
        hi = info.lo
        mask = info.mask
        index = 0
        while mask:
            if mask & 1:
                hi += self.shards[index].bound
            mask >>= 1
            index += 1
        return hi

    # -- bookkeeping --------------------------------------------------------

    def _note_key_changed(self, key, info):
        if info.mask:
            heappush(self.threats, (-self._hi(info), key, info.version))
            heappush(self.pointers, (-info.lo, key, info.version))

    def _exact_event(self, key, info):
        self.exact_count += 1
        heappush(self.exact_best, (info.lo, -key))
        if len(self.exact_best) > self.k:
            heappop(self.exact_best)

    # -- reading ------------------------------------------------------------

    def _pull(self, shard):
        # The caller checked the sequential budget; a shard is never
        # pulled past its declared size.
        try:
            record = next(shard.cursor)
        except StopIteration:
            raise ValueError(
                f"shard {shard.index} cursor ended before its declared size"
            ) from None
        self.scan_used += 1
        try:
            key, score = record
        except (TypeError, ValueError):
            raise ValueError(
                "shard cursor records must be (key, score) pairs"
            ) from None
        if not _is_int(key) or not _KEY_MIN <= key <= _KEY_MAX:
            raise ValueError("keys must be signed 64-bit integers")
        if not _is_int(score) or not 1 <= score <= _MAX_SCORE:
            raise ValueError(f"scores must be integers in [1, {_MAX_SCORE}]")
        if key in shard.seen:
            raise ValueError(f"duplicate key {key} in shard {shard.index}")
        if shard.last_score is not None and score > shard.last_score:
            raise ValueError(
                f"shard {shard.index} cursor scores are not non-increasing"
            )

        index = shard.index
        bit = 1 << index
        old_bound = shard.bound

        info = self.known.get(key)
        if info is None:
            info = _KeyInfo(self.open_mask)
            self.known[key] = info
        if info.mask & bit:
            info.lo += score
            info.mask &= ~bit
            info.version += 1
            self._note_key_changed(key, info)
            if not info.mask:
                self._exact_event(key, info)

        shard.pulled += 1
        shard.last_score = score
        shard.seen.add(key)
        if shard.exhausted:
            self.open_mask &= ~bit
            self.tau -= old_bound
            for other_key, other in self.known.items():
                if other.mask & bit:
                    other.mask &= ~bit
                    if not other.mask:
                        self._exact_event(other_key, other)
        else:
            self.tau += score - old_bound

    def _point(self, shard, key, info):
        # The caller checked the point budget and that (shard, key) is
        # pointable: the key was discovered, this shard is unresolved for
        # it, and the pair was never point-queried before.
        result = shard.point(key)
        self.point_used += 1
        if not _is_int(result) or not 0 <= result <= _MAX_SCORE:
            raise ValueError(
                f"point lookups must return integers in [0, {_MAX_SCORE}]"
            )
        if shard.last_score is not None and result > shard.last_score:
            raise ValueError(
                "point lookup contradicts the shard's descending score order"
            )
        info.lo += result
        info.mask &= ~(1 << shard.index)
        info.version += 1
        self._note_key_changed(key, info)
        if not info.mask:
            self._exact_event(key, info)

    # -- delivery proof -----------------------------------------------------

    def _winners(self):
        return tuple(
            (-negkey, total)
            for total, negkey in sorted(self.exact_best, reverse=True)
        )

    def _threatened(self, total_k, key_k):
        # Could some partially known key still reach the k-th slot?  The
        # heap tops are refreshed lazily; once the top entry is fresh it
        # is the true maximum, because every entry's hi only decreases.
        threats = self.threats
        while threats:
            neghi, key, version = threats[0]
            info = self.known[key]
            if not info.mask or version != info.version:
                heappop(threats)
                continue
            hi = self._hi(info)
            if -hi != neghi:
                heappop(threats)
                heappush(threats, (-hi, key, version))
                continue
            break
        # A key threatens iff (hi, -key) > (total_k, -key_k), i.e. iff
        # (-hi, key) < (-total_k, key_k).
        return bool(threats) and threats[0][:2] < (-total_k, key_k)

    def _try_deliver(self):
        if self.exact_count >= self.k:
            total_k, negkey_k = self.exact_best[0]
            if self.tau < total_k and not self._threatened(total_k, -negkey_k):
                return self._winners()
        if not self.open_mask:
            # Nothing is unread anywhere: every discovered key is exact
            # and no undiscovered key can exist.
            return self._winners()
        return None

    # -- progress -----------------------------------------------------------

    def _step(self):
        if self.scan_used < self.scan_limit:
            shard = None
            highest = 0
            for candidate in self.shards:
                bound = candidate.bound
                if bound > highest:
                    shard = candidate
                    highest = bound
            if shard is not None:
                self._pull(shard)
                return True
        if self.point_used < self.point_limit:
            target = self._point_target()
            if target is not None:
                self._point(*target)
                return True
        return False

    def _point_target(self):
        pointers = self.pointers
        while pointers:
            _, key, version = pointers[0]
            info = self.known[key]
            if not info.mask or version != info.version:
                heappop(pointers)
                continue
            shard = self._pointable_shard(info.mask)
            if shard is None:
                # Unresolved shards only disappear, so this key can never
                # become pointable later either.
                heappop(pointers)
                continue
            return shard, key, info
        return None

    def _pointable_shard(self, mask):
        best = None
        highest = 0
        index = 0
        while mask:
            if mask & 1:
                shard = self.shards[index]
                if shard.point is not None and shard.bound > highest:
                    best = shard
                    highest = shard.bound
            mask >>= 1
            index += 1
        return best

    def run(self):
        while True:
            winners = self._try_deliver()
            if winners is not None:
                return winners
            if not self._step():
                raise ScoreBudgetExceeded(
                    f"scan budget {self.scan_used}/{self.scan_limit} and "
                    f"point budget {self.point_used}/{self.point_limit} "
                    f"cannot prove the exact top-{self.k} list"
                )


def _validate(shards, details, k, scan_limit, point_limit):
    if not _is_int(k) or not 1 <= k <= _MAX_K:
        raise ValueError(f"k must be an integer in [1, {_MAX_K}]")
    for label, value in (("scan_limit", scan_limit),
                         ("point_limit", point_limit)):
        if not _is_int(value) or not 0 <= value <= _MAX_BUDGET:
            raise ValueError(
                f"{label} must be an integer in [0, {_MAX_BUDGET}]"
            )
    if not callable(details):
        raise ValueError("details must be callable")
    if isinstance(shards, (str, bytes)):
        raise ValueError("shards must be a sequence of (size, cursor, point)")
    try:
        shard_list = list(shards)
    except TypeError:
        raise ValueError(
            "shards must be a sequence of (size, cursor, point)"
        ) from None
    if len(shard_list) > _MAX_SHARDS:
        raise ValueError(f"at most {_MAX_SHARDS} shards are supported")
    prepared = []
    total = 0
    for index, shard in enumerate(shard_list):
        try:
            size, cursor, point = shard
        except (TypeError, ValueError):
            raise ValueError(
                "each shard must be a (size, cursor, point) triple"
            ) from None
        if not _is_int(size) or not 0 <= size <= _MAX_RECORDS:
            raise ValueError(
                f"shard sizes must be integers in [0, {_MAX_RECORDS}]"
            )
        total += size
        if point is not None and not callable(point):
            raise ValueError("point must be callable or None")
        try:
            iterator = iter(cursor)
        except TypeError:
            raise ValueError("shard cursor must be iterable") from None
        prepared.append(_Shard(index, size, iterator, point))
    if total > _MAX_RECORDS:
        raise ValueError(f"shard sizes must sum to at most {_MAX_RECORDS}")
    return prepared


def _detail_rows(winners, details):
    """One-shot stream of ``(key, total_score, text)`` rows.

    ``details(key)`` is called once per winner, in winner order, only
    when consumption reaches that key.  The iterator returned for the
    current key is closed as soon as the stream moves on, fails or is
    closed itself.
    """
    for key, total in winners:
        texts = details(key)
        if isinstance(texts, (str, bytes)):
            raise ValueError("details must return an iterable of text values")
        try:
            texts = iter(texts)
        except TypeError:
            raise ValueError(
                "details must return an iterable of text values"
            ) from None
        count = 0
        try:
            while True:
                try:
                    text = next(texts)
                except StopIteration:
                    break
                count += 1
                if count > _MAX_TEXTS:
                    raise ValueError(
                        f"details returned more than {_MAX_TEXTS} values "
                        "for one key"
                    )
                if not isinstance(text, str):
                    raise ValueError("details values must be strings")
                try:
                    encoded = text.encode("utf-8")
                except UnicodeEncodeError:
                    raise ValueError(
                        "details values must be valid UTF-8"
                    ) from None
                if len(encoded) > _MAX_TEXT_BYTES:
                    raise ValueError(
                        f"details values must encode to at most "
                        f"{_MAX_TEXT_BYTES} UTF-8 bytes"
                    )
                yield key, total, text
        finally:
            close = getattr(texts, "close", None)
            if close is not None:
                close()
        if count == 0:
            yield key, total, None


@contextmanager
def ranked_enrich(shards, details, *, k, scan_limit, point_limit):
    """Prove the exact global top-``k`` and stream its detail rows.

    Entering runs the ranking against the shard cursors within the given
    budgets and yields ``(winners, rows)``; see the module docstring for
    the exactness contract.  The score cursors stay owned by the caller
    and are never closed here.
    """
    prepared = _validate(shards, details, k, scan_limit, point_limit)
    winners = _Ranking(prepared, k, scan_limit, point_limit).run()
    rows = _detail_rows(winners, details)
    try:
        yield winners, rows
    finally:
        rows.close()
