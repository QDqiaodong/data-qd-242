from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from demo import run
from hashjoin import left_join


class JoinTest(TestCase):
    def test_spill_and_memory_match(self):
        self.assertEqual(run(), [(2, "L", "a"), (2, "L", "b"), (4, "miss", None),
                                 (None, "unknown", None)])

    def test_collisions_negative_keys_and_duplicate_order(self):
        right = [(2, "first"), (-2, "minus"), (2, "second"), (6, "collision")]
        with left_join(iter([(2, "L"), (-2, "M"), (10, "N")]), iter(right),
                       build_rows=2, partitions=2) as rows:
            self.assertEqual(list(rows), [(2, "L", "first"), (2, "L", "second"),
                                          (-2, "M", "minus"), (10, "N", None)])

    def test_early_exit_and_probe_error_clear_files(self):
        with TemporaryDirectory() as tmp:
            for left in ([(1, "ok")], [(True, "bad")]):
                try:
                    with left_join(left, [(1, "A"), (1, "B")], build_rows=1, scratch=tmp) as rows:
                        if left[0][0] is True:
                            with self.assertRaises(ValueError):
                                next(rows)
                        else:
                            self.assertEqual(next(rows), (1, "ok", "A"))
                finally:
                    self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_empty_build_never_reads_scratch(self):
        with left_join([(3, "probe")], [], scratch="/not-consulted") as rows:
            self.assertEqual(list(rows), [(3, "probe", None)])
