"""Left equality join with a bounded build table and disk overflow."""
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory


def _checked(rows):
    for key, data in rows:
        if key is not None and (type(key) is not int or not -(1 << 63) <= key < 1 << 63):
            raise ValueError("expected signed 64-bit integer or None")
        if type(data) is not str:
            raise ValueError("expected text payload")
        yield key, data


def _memory(table, left):
    for key, left_data in left:
        matches = table.get(key) if key is not None else None
        for right_data in matches or (None,):
            yield key, left_data, right_data


def _disk(db, left, buckets):
    for key, left_data in left:
        found = False
        if key is not None:
            with closing(db.execute(
                "SELECT value FROM build WHERE bucket=? AND key=? ORDER BY seq", (key % buckets, key)
            )) as values:
                for (right_data,) in values:
                    found = True
                    yield key, left_data, right_data
        if not found:
            yield key, left_data, None


@contextmanager
def left_join(left, right, *, build_rows=64, partitions=8, scratch=None):
    """Yield join rows in left order and, for duplicates, right order."""
    if type(build_rows) is not int or build_rows < 1:
        raise ValueError("build_rows must be positive")
    if type(partitions) is not int or not 1 <= partitions <= 65536:
        raise ValueError("invalid partition count")
    table = {}
    count = 0
    right = _checked(right)
    for key, data in right:
        if key is None:
            continue
        if count == build_rows:
            break
        table.setdefault(key, []).append(data)
        count += 1
    else:
        with closing(_memory(table, _checked(left))) as rows:
            yield rows
        return

    with TemporaryDirectory(prefix="join-", dir=scratch) as tmp:
        with closing(sqlite3.connect(Path(tmp) / "build.sqlite")) as db:
            db.execute("CREATE TABLE build(seq INTEGER PRIMARY KEY, bucket INTEGER, key INTEGER, value TEXT)")
            db.execute("CREATE INDEX lookup ON build(bucket, key, seq)")

            def entries():
                for old_key, values in table.items():
                    for value in values:
                        yield old_key % partitions, old_key, value
                yield key % partitions, key, data
                for rest_key, value in right:
                    if rest_key is not None:
                        yield rest_key % partitions, rest_key, value

            with db:
                db.executemany("INSERT INTO build(bucket,key,value) VALUES (?,?,?)", entries())
            table.clear()
            with closing(_disk(db, _checked(left), partitions)) as rows:
                yield rows
