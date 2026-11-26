from pathlib import Path
from tempfile import TemporaryDirectory

from hashjoin import left_join


def run():
    left = [(2, "L"), (4, "miss"), (None, "unknown")]
    right = [(2, "a"), (2, "b"), (None, "ignore"), (3, "other")]
    with TemporaryDirectory() as tmp:
        with left_join(iter(left), iter(right), build_rows=1, scratch=tmp) as joined:
            assert len(list(Path(tmp).glob("join-*/build.sqlite"))) == 1
            spilled = list(joined)
        assert not list(Path(tmp).iterdir())
        with left_join(iter(left), iter(right), build_rows=4, scratch=tmp) as joined:
            assert not list(Path(tmp).iterdir())
            memory = list(joined)
    assert memory == spilled
    return spilled


if __name__ == "__main__":
    print("spill matches in-memory:", run())
