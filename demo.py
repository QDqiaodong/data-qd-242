from pathlib import Path
from tempfile import TemporaryDirectory

from hashjoin import left_join
from rowpack import read_rows, write_pack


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


def run_pack():
    """Write a pack with a tiny payload limit, then read a bounded range."""
    import hashlib
    import io

    rows = [(None, "null row"), (1, "one"), (2, "two"), (2, "two again"),
            (7, "seven")]
    sink = io.BytesIO()
    catalog = write_pack(iter(rows), sink, payload_limit=2048)
    pack = sink.getvalue()
    trusted_digest = hashlib.sha256(catalog).hexdigest()

    source = io.BytesIO(pack)
    with read_rows(source, catalog, low=2, high=7, include_null=False,
                   catalog_sha256=trusted_digest,
                   read_budget=65536, retain_bytes=1024) as chosen:
        result = list(chosen)
    assert result == [(2, "two"), (2, "two again"), (7, "seven")]
    assert not source.closed  # the reader never takes over the source stream
    return result


if __name__ == "__main__":
    print("spill matches in-memory:", run())
    print("packed range read:", run_pack())
