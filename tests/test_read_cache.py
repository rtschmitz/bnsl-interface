from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import read_cache


class ReadCacheTests(unittest.TestCase):
    def test_rebuilds_only_when_the_database_changes(self):
        read_cache.clear()
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / 'x.db'
            with sqlite3.connect(db) as c:
                c.execute('CREATE TABLE t (v INTEGER)')
                c.execute('INSERT INTO t VALUES (1)')
            builds = []

            def build():
                builds.append(1)
                with sqlite3.connect(db) as c:
                    return [r[0] for r in c.execute('SELECT v FROM t ORDER BY v')]

            self.assertEqual(read_cache.cached('k', [db], build), [1])
            self.assertEqual(read_cache.cached('k', [db], build), [1])
            self.assertEqual(len(builds), 1)
            # Two quick commits that keep the file the same size are still seen
            # (SQLite's file change counter moves even if the mtime does not).
            with sqlite3.connect(db) as c:
                c.execute('UPDATE t SET v = 2')
            self.assertEqual(read_cache.cached('k', [db], build), [2])
            with sqlite3.connect(db) as c:
                c.execute('UPDATE t SET v = 3')
            self.assertEqual(read_cache.cached('k', [db], build), [3])
            self.assertEqual(len(builds), 3)
            # A read-only connection does not invalidate.
            with sqlite3.connect(db) as c:
                c.execute('SELECT * FROM t').fetchall()
            read_cache.cached('k', [db], build)
            self.assertEqual(len(builds), 3)

    def test_entry_count_is_bounded(self):
        read_cache.clear()
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / 'x.db'
            sqlite3.connect(db).close()
            for i in range(read_cache.MAX_ENTRIES + 5):
                read_cache.cached(('k', i), [db], lambda: i)
            self.assertEqual(len(read_cache._entries), read_cache.MAX_ENTRIES)


if __name__ == '__main__':
    unittest.main()
