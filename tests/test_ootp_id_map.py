import csv
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
# The app modules read their data directory at import time, so run the
# generator in its own process instead of importing it into the test runner.
RUN = """
import json, sys
from pathlib import Path
from ootp_id_map import regenerate
from bnsl_ootp_roster_import import load_id_map
data = Path(sys.argv[1])
s = regenerate(data)
print(json.dumps({'summary': s, 'mapping': load_id_map(data / 'ootp27' / 'bns_ootp_id_map.csv')}))
"""

EXPORT_HEADER = ['id', 'team_id', 'LastName', 'FirstName', 'DayOB', 'MonthOB', 'YearOB', 'ml service',
                 '40 man roster service', 'options used', 'bbref_id', 'bbrefminors_id']


class OotpIdMapTests(unittest.TestCase):
    def test_map_is_keyed_by_live_id_and_excludes_identity_mismatches(self):
        with tempfile.TemporaryDirectory() as tmp:
            data = Path(tmp)
            (data / 'ootp27').mkdir()
            with sqlite3.connect(data / 'roster.db') as c:
                c.execute('CREATE TABLE roster_players (id INTEGER PRIMARY KEY, name TEXT, first_name TEXT, last_name TEXT, '
                          'date_of_birth TEXT, franchise TEXT, roster_status TEXT, ootp_id INTEGER, bbref_id TEXT, bbrefminors_id TEXT)')
                c.executemany('INSERT INTO roster_players VALUES (?,?,?,?,?,?,?,?,NULL,NULL)', [
                    (275, 'Justin Verlander', 'Justin', 'Verlander', '1983-02-20', 'WAS', 'Active', 275),  # verified
                    (4227, 'Luis Torres', 'Luis', 'Torres', '2005-02-24', '', '', 4227),  # same name, other person
                    (9000, 'Max Murphy', 'Max', 'Murphy', '1992-11-17', 'SF', 'Reserve', None),  # no OOTP id
                    (9001, 'Never Imported', 'Never', 'Imported', '2001-01-01', '', '', 777),  # not in export
                ])
            with (data / 'ootp27' / 'mlb_rosters.csv').open('w', newline='') as f:
                w = csv.writer(f)
                w.writerow(['// header comment'])
                w.writerow(EXPORT_HEADER)
                w.writerow([275, 20, 'Verlander', 'Justin', 20, 2, 1983, 0, 0, 0, '', ''])
                w.writerow([4227, 0, 'Torres', 'Luis', 12, 1, 2004, 0, 0, 0, '', ''])
                w.writerow([100039, 0, 'Murphy', 'Max', 17, 11, 1992, 0, 0, 0, '', ''])
            env = dict(os.environ, BNSL_DATA_DIR=str(data))
            out = subprocess.run([sys.executable, '-c', RUN, str(data)], cwd=ROOT, env=env,
                                 capture_output=True, text=True, check=True)
            result = json.loads(out.stdout.strip().splitlines()[-1])
            summary, mapping = result['summary'], result['mapping']
            self.assertEqual(mapping, {'275': '275', '9001': '777'})
            self.assertEqual([e['bns_id'] for e in summary['identity_mismatch']], ['4227'])
            self.assertEqual((summary['verified'], summary['not_in_export'], summary['rostered_without_ootp_id']), (1, 1, 1))
            review = list(csv.DictReader((data / 'ootp27' / 'ootp_id_review.csv').open()))
            murphy = next(r for r in review if r['name'] == 'Max Murphy')
            self.assertIn('100039', murphy['export_candidates'])
            self.assertNotIn('9000', mapping)
            placeholder = next(r for r in csv.DictReader((data / 'ootp27' / 'bns_ootp_id_map.csv').open()) if r['bns_id'] == '9000')
            self.assertEqual((placeholder['ootp_id'], placeholder['match_code']), ('', 'PENDING_OOTP_ID'))
            self.assertEqual(murphy['issue'], 'PENDING_OOTP_ID')


if __name__ == '__main__':
    unittest.main()
