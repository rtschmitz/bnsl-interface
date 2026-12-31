import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

class MigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix='bnsl-test-')
        cls.root = Path(cls.tmp.name)
        cls.source = cls.root / 'source'
        cls.target = cls.root / 'live'
        cls.run_build(cls.root / 'missing', cls.source, preview=True)
        # Synthetic 2026 runtime fixtures with history that must survive the rollover.
        (cls.source / 'season.json').unlink()
        (cls.source / 'inputs' / 'trades.txt').write_text('2026-07-01: Old trade\nFrom ARI to ATL: 2027 1.ARI\n')
        with sqlite3.connect(cls.source / 'admin.db') as c:
            c.execute("INSERT INTO admin_log(created_at,action,actor,summary,payload_json) VALUES ('2026-10-01','trade','admin','Old transaction','{}')")
        with sqlite3.connect(cls.source / 'fa.db') as c:
            c.execute("INSERT INTO bids(player_id,team,years,has_option,aav_m,bid_value_m,created_at,status) VALUES (275,'WAS',1,0,6,6,'2026-01-01','SIGNED')")
        with sqlite3.connect(cls.source / 'draft.db') as c:
            c.execute("INSERT INTO players(id,name) VALUES (77777,'Archived prospect')")
            c.execute("INSERT INTO draft_order(round,pick,team,player_id,drafted_at,label) VALUES (1,1,'Texas Rangers',77777,'2026-07-27T09:00:00','1.01')")
            c.execute("INSERT OR REPLACE INTO app_meta(key,value) VALUES ('current_draft_year','2026')")
        with sqlite3.connect(cls.source / 'draft_stock.db') as c:
            c.execute("UPDATE draft_pick_stock SET current_owner_abbr='ATL' WHERE pick_year=2027 AND pick_round=1 AND original_team_abbr='ARI'")
            c.execute("INSERT INTO draft_pick_stock(pick_year,pick_round,original_team_abbr,current_owner_abbr) VALUES (2026,1,'ARI','ARI')")
            c.execute("INSERT INTO finance_payments(source_type,created_at,effective_date,payer_team_abbr,receiver_team_abbr,amount) VALUES ('trade','2026-01-01','2026-01-01','ARI','ATL',1000000)")
            c.execute("CREATE TABLE IF NOT EXISTS scheduled_payments (id INTEGER PRIMARY KEY AUTOINCREMENT, season INTEGER NOT NULL, source_type TEXT NOT NULL, payer_team_abbr TEXT NOT NULL, receiver_team_abbr TEXT NOT NULL, amount REAL NOT NULL, description TEXT, created_at TEXT NOT NULL)")
            c.executemany("INSERT INTO scheduled_payments(season,source_type,payer_team_abbr,receiver_team_abbr,amount,description,created_at) VALUES (?,?,?,?,?,?,'2026-12-29')",
                          [(2027,'retained_salary','TEX','MIN',20000000,'2027 retained salary'), (2028,'retained_salary','TEX','MIN',15000000,'2028 retained salary')])
        cls.dumps = {p.name: cls.dump(p) for p in cls.source.glob('*.db')}
        shutil.copytree(cls.source, cls.target)
        cls.rollover = cls.run_rollover(cls.target)
        os.environ['BNSL_DATA_DIR'] = str(cls.target)
        for key in ('BNSL_DB_DIR','FA_DB_PATH','DRAFT_DB_PATH','DB_PATH','BNSL_MIGRATION_BUILD'):
            os.environ.pop(key, None)
        from app import create_app
        cls.app = create_app()
        cls.app.testing = True
        cls.client = cls.app.test_client()

    WORKBOOKS = ['--workbook', str(ROOT / 'BNSL_2026-27_Migration_v1_4.xlsx'), '--arbitration', str(ROOT / 'BNSL_2027_Arb_v4.xlsx')]

    @staticmethod
    def dump(path):
        with sqlite3.connect(path) as c:
            return [line for line in c.iterdump()]

    @classmethod
    def run_build(cls, source, output, preview=False):
        cmd = [sys.executable, str(ROOT / 'season_build.py'), '--source', str(source), '--output', str(output), *cls.WORKBOOKS]
        if preview:
            cmd.append('--preview')
        result = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
        if result.returncode:
            raise AssertionError(result.stdout + result.stderr)

    @classmethod
    def run_rollover(cls, data_dir, check=True):
        cmd = [sys.executable, str(ROOT / 'season_rollover.py'), '--data-dir', str(data_dir), *cls.WORKBOOKS]
        result = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
        if check and result.returncode:
            raise AssertionError(result.stdout + result.stderr)
        return result

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_archive_and_backup_hold_the_completed_season(self):
        archive = self.target / 'archives' / '2026'
        backup = next((self.target / 'backups').glob('pre_rollover_2026_to_2027_*'))
        for name, dump in self.dumps.items():
            self.assertEqual(dump, self.dump(archive / name), name)
            self.assertEqual(dump, self.dump(backup / name), name)
        self.assertIn('Old trade', (archive / 'trades.txt').read_text())
        self.assertEqual((self.target / 'inputs' / 'trades.txt').read_text(), '')
        self.assertEqual(json.loads((archive / 'manifest.json').read_text())['next_season'], 2027)
        self.assertEqual(len(json.loads((archive / 'financials.json').read_text())['teams']), 30)
        season = json.loads((self.target / 'season.json').read_text())
        self.assertEqual((season['season'], season['ready']), (2027, True))
        self.assertFalse(list(self.target.glob('.rollover_staging_*')))

    def test_season_values_come_from_workbook(self):
        from fa_app import min_aav_millions
        from roster_app import ROOKIE_MINIMUM_SALARY
        self.assertAlmostEqual(min_aav_millions(1, False), 0.795)
        self.assertEqual(ROOKIE_MINIMUM_SALARY, 713000)

    def test_all_workbook_finances_and_rosters(self):
        from migration_workbook import read_workbook
        w = read_workbook(ROOT / 'BNSL_2026-27_Migration_v1_4.xlsx')
        summary = {r['abbr']: r for r in self.client.get('/financials/api/summary').json['teams']}
        self.assertEqual(len(summary), 30)
        for expected in w['franchise_expenses']:
            if expected.get('code') not in summary:
                continue
            actual = summary[expected['code']]
            for key, field in [('revenue','2027 Revenue'),('hard_cap','Hard Cap'),('expenses','Salary Outlays'),('surplus','Surplus'),('cap_space','Cap Space')]:
                paid = actual['payments'] if key in ('surplus', 'cap_space') else 0
                self.assertAlmostEqual(actual[key] - paid, float(expected[field]), places=2)
            self.assertEqual(actual['payments'], {'TEX': -20000000.0, 'MIN': 20000000.0}.get(expected['code'], 0))
        free = {int(p['id']) for p in w['free_agent']}
        with sqlite3.connect(self.target / 'roster.db') as c:
            c.row_factory = sqlite3.Row
            actual = {r['id']: r for r in c.execute('SELECT * FROM roster_players')}
        self.assertEqual(len(actual), 3277)
        for p in w['rostered']:
            row = actual[int(p['id'])]
            self.assertAlmostEqual(row['service_time'], float(p['service_time']))
            self.assertAlmostEqual(row['service_time_2026'], float(p['service_time_2026']))
            if row['id'] in free:
                self.assertEqual((row['franchise'],row['salary'],row['signed']), ('',0,0))
            else:
                self.assertEqual(row['franchise'], p['franchise'])
                self.assertEqual(row['roster_status'], p['status'])
                self.assertEqual(row['salary'], float(p['salary']))
        self.assertEqual(actual[1592]['name'], 'Christian Walker')

    def test_every_expired_2026_contract_is_unrostered(self):
        from migration_workbook import read_workbook
        w = read_workbook(ROOT/'BNSL_2026-27_Migration_v1_4.xlsx')
        expired = [p for p in w['rostered'] if p['contract_type'] in ('FA','X') and p['contract_expires'] and int(float(p['contract_expires']))<=2026]
        self.assertEqual(len(expired),157)
        with sqlite3.connect(self.target/'roster.db') as c:
            for player in expired:
                self.assertEqual(c.execute('SELECT franchise,affiliate_team,roster_status,active_roster,signed,salary,contract_expires FROM roster_players WHERE id=?',(int(player['id']),)).fetchone(), ('','','',0,0,0,''))
        with sqlite3.connect(self.target/'fa.db') as c:
            for player in expired:
                self.assertEqual(c.execute('SELECT is_roster_unrostered FROM free_agents WHERE roster_player_id=?',(int(player['id']),)).fetchone(),(1,))

    def test_expiry_boundaries(self):
        from roster_app import compute_expiry, fa_class_from_contract_parts
        for ctype in ('R','A'):
            for service, expiry in [(0,2032),(1,2031),(2.5,2030),(3,2029),(5,2027),(5.999,2027),(6,2026)]:
                row = {'franchise':'ARI','contract_type':ctype,'service_time':service}
                self.assertEqual(compute_expiry(row), str(expiry))
                self.assertEqual(fa_class_from_contract_parts(ctype,None,None,None,0,service),str(expiry+1))
        self.assertEqual(compute_expiry({'franchise':'ARI','contract_type':'FA','contract_expires':'2027'}),'2027')
        self.assertEqual(compute_expiry({'franchise':'ARI','contract_type':'FA','contract_expires':None}),'')
        self.assertEqual(compute_expiry({'franchise':'','contract_type':'FA','contract_expires':'2026'}),'')

    def test_roster_expiry_filter_and_label(self):
        page = self.client.get('/roster/').get_data(as_text=True)
        self.assertIn('data-sort-key="expires">Expires</th>',page)
        self.assertNotIn('<th>FA Class</th>',page)
        response = self.client.get('/roster/api/players?expires=2027')
        self.assertEqual(response.status_code,200)
        players = response.json['players']
        self.assertTrue(players)
        self.assertTrue(all(p['expires']=='2027' for p in players))

    def test_new_logs_payments_and_drafts_empty(self):
        with sqlite3.connect(self.target / 'draft_stock.db') as c:
            self.assertEqual(c.execute('SELECT payer_team_abbr,receiver_team_abbr,amount,effective_date FROM finance_payments').fetchall(), [('TEX','MIN',20000000.0,'2027-01-01')])
            self.assertEqual(c.execute('SELECT season,amount FROM scheduled_payments').fetchall(), [(2028, 15000000.0)])
        # Rule V order is seeded from the reverse of the 2026 finish (TEX had the worst record).
        with sqlite3.connect(self.target / 'rulev.db') as c:
            self.assertEqual(c.execute('SELECT COUNT(*), MAX(round) FROM rulev_order').fetchone(), (90, 3))
            self.assertEqual(c.execute('SELECT team FROM rulev_order WHERE round=1 AND pick=1').fetchone()[0], 'Texas Rangers')
        season = json.loads((self.target / 'season.json').read_text())
        self.assertEqual((season['finishing_order'][-1], len(set(season['finishing_order']))), ('TEX', 30))
        for db, table in [('admin','admin_log'),('fa','bids'),('draft','draft_order'),('roster','waiver_entries')]:
            with sqlite3.connect(self.target / (db+'.db')) as c:
                self.assertEqual(c.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0],0)

    def test_archives_are_browsable_and_admin_protected(self):
        self.assertIn('/history/2026/fa', self.client.get('/history/').get_data(as_text=True))
        self.assertEqual(self.client.get('/history/2026/admin').status_code,403)
        self.assertIn('SIGNED',self.client.get('/history/2026/fa?view=bids').get_data(as_text=True))
        self.assertIn('Archived prospect',self.client.get('/history/2026/draft').get_data(as_text=True))
        self.assertIn('Archived prospect',self.client.get('/draft/archive?year=2026').get_data(as_text=True))
        self.assertIn('Old trade',self.client.get('/history/2026/trades?team=ATL').get_data(as_text=True))
        self.assertIn('2026-01-01',self.client.get('/history/2026/payments').get_data(as_text=True))
        csv_text = self.client.get('/history/2026/rosters?format=csv').get_data(as_text=True)
        self.assertTrue(csv_text.startswith('Team,Player'))
        from admin_app import ADMIN_SESSION_KEY
        with self.client.session_transaction() as session:
            session[ADMIN_SESSION_KEY] = True
        response = self.client.get('/history/2026/admin?format=csv')
        self.assertIn('Old transaction',response.get_data(as_text=True))
        with self.client.session_transaction() as session:
            session.clear()
        self.assertEqual(self.client.post('/history/2026/fa').status_code,405)
        self.assertEqual(self.client.get('/history/2026/watchlist').status_code,404)
        self.assertEqual(self.client.get('/history/2019/').status_code,404)

    def test_future_pick_ownership_and_refresh(self):
        from trades_app import refresh_from_log
        with self.app.app_context():
            refresh_from_log()
            refresh_from_log()
        with sqlite3.connect(self.target / 'draft_stock.db') as c:
            self.assertEqual(c.execute("SELECT current_owner_abbr FROM draft_pick_stock WHERE pick_year=2027 AND pick_round=1 AND original_team_abbr='ARI'").fetchone(), ('ATL',))
            self.assertEqual(c.execute('SELECT MIN(pick_year), MAX(pick_year), COUNT(*) FROM draft_pick_stock').fetchone(), (2027, 2029, 3 * 12 * 30))
            self.assertEqual(c.execute('SELECT COUNT(*) FROM trade_events').fetchone()[0], 0)
        # This season's manual trade log is replayed on top of last season's ownership.
        log = self.target / 'inputs' / 'trades.txt'
        try:
            log.write_text('2027-01-05: New trade\nFrom ATL to BOS: 2027 1.ARI\n')
            with self.app.app_context():
                stats = refresh_from_log()
            self.assertEqual(stats['events'], 1)
            self.assertFalse([w for w in stats['warnings'] if 'mismatch' in w])
            with sqlite3.connect(self.target / 'draft_stock.db') as c:
                self.assertEqual(c.execute("SELECT current_owner_abbr FROM draft_pick_stock WHERE pick_year=2027 AND pick_round=1 AND original_team_abbr='ARI'").fetchone(), ('BOS',))
        finally:
            log.write_text('')
            with self.app.app_context():
                refresh_from_log()

    def test_current_year_pick_trades_allowed_before_draft_order_exists(self):
        from trades_app import _prepare_live_draft_pick_updates
        item = {'asset_type': 'pick', 'pick_year': 2027, 'pick_round': 1, 'original_team_abbr': 'ARI', 'receiving_team_abbr': 'BOS'}
        with self.app.app_context():
            _, year, updates = _prepare_live_draft_pick_updates([item])
        self.assertEqual((year, updates), (2027, []))

    def test_restart_does_not_replay_old_transactions(self):
        from app import create_app
        with sqlite3.connect(self.target / 'roster.db') as c:
            before = c.execute('SELECT id,franchise,salary,contract_expires FROM roster_players ORDER BY id').fetchall()
        create_app()
        with sqlite3.connect(self.target / 'roster.db') as c:
            self.assertEqual(before,c.execute('SELECT id,franchise,salary,contract_expires FROM roster_players ORDER BY id').fetchall())

    def test_ltc_offers_cover_all_arbitration_players(self):
        from contract_actions import ltc_terms
        from migration_workbook import read_workbook
        offers = read_workbook(ROOT/'BNSL_2027_Arb_v4.xlsx', {'LTC Offers':8})['LTC Offers']
        with sqlite3.connect(self.target/'roster.db') as c:
            c.row_factory = sqlite3.Row
            players = {r['id']:r for r in c.execute("SELECT * FROM roster_players WHERE contract_type='A'")}
        self.assertEqual(len(players),213)
        seen = set()
        for offer in offers:
            if not offer.get('BNSL ID'):
                continue
            pid = int(offer['BNSL ID'])
            terms = ltc_terms(players[pid])
            expected = {int(y):int(offer[y]) for y in ('2','3','4','5','6') if offer.get(y) not in ('','-',None)}
            self.assertEqual({t['years']:t['salary'] for t in terms},expected)
            self.assertEqual(max(expected),10-int(offer['Arb stage']))
            seen.add(pid)
        self.assertEqual(seen,set(players))

    def test_ltc_acceptance_and_stale_confirmations(self):
        from financials_app import compute_financial_rows
        from contract_actions import ltc_terms
        with sqlite3.connect(self.target/'roster.db') as c:
            c.row_factory = sqlite3.Row
            original = dict(c.execute("SELECT * FROM roster_players WHERE contract_type='A' AND service_time>=5 LIMIT 1").fetchone())
        pid = original['id']
        fields = list(original)
        try:
            with self.client.session_transaction() as session:
                session['roster_authed_team'] = 'ARI' if original['franchise']!='ARI' else 'ATL'
            self.assertEqual(self.client.post('/roster/api/player_action_quote',json={'id':pid,'action':'accept_ltc','years':2}).status_code,403)
            with self.client.session_transaction() as session:
                session['roster_authed_team'] = original['franchise']
            self.assertEqual(self.client.post('/roster/api/player_action_quote',json={'id':pid,'action':'accept_ltc','years':6}).status_code,409)
            payload = {'id':pid,'action':'accept_ltc','years':3}
            self.assertEqual(self.client.post('/roster/api/player_action',json=payload).status_code,409)
            quote = self.client.post('/roster/api/player_action_quote',json=payload).json
            term = next(t for t in ltc_terms(original) if t['years']==3)
            for text in (original['name'],f"${term['salary']:,.0f}",f"${term['total']:,.0f}",'2027','2029','No team option'):
                self.assertIn(text,quote['message'])
            payload['confirmation'] = quote['confirmation']
            # A change after the dialogue must require another confirmation.
            with sqlite3.connect(self.target/'roster.db') as c:
                c.execute('UPDATE roster_players SET salary=salary+1 WHERE id=?',(pid,))
            self.assertEqual(self.client.post('/roster/api/player_action',json=payload).status_code,409)
            with sqlite3.connect(self.target/'roster.db') as c:
                c.execute("UPDATE roster_players SET salary=?, arbitration_decision='tendered' WHERE id=?",(original['salary'],pid))
            # Already-tendered arbitration players may still select an LTC.
            quote = self.client.post('/roster/api/player_action_quote',json=payload).json
            payload['confirmation'] = quote['confirmation']
            tampered = dict(payload,years=4)
            self.assertEqual(self.client.post('/roster/api/player_action',json=tampered).status_code,409)
            with self.app.app_context():
                before = compute_financial_rows(original['franchise'])[0]
            with patch('roster_app.notify_roster_transaction'):
                response = self.client.post('/roster/api/player_action',json=payload)
            self.assertEqual(response.status_code,200)
            with sqlite3.connect(self.target/'roster.db') as c:
                row = c.execute('SELECT contract_type,salary,contract_length,contract_initial_season,contract_expires,contract_option,arbitration_decision FROM roster_players WHERE id=?',(pid,)).fetchone()
            self.assertEqual(row,('X',term['salary'],3,2027,'2029',0,'ltc'))
            with self.app.app_context():
                after = compute_financial_rows(original['franchise'])[0]
            self.assertEqual(after['expenses']-before['expenses'],term['salary']-original['salary'])
            self.assertEqual(after['cap_space']-before['cap_space'],original['salary']-term['salary'])
            self.assertEqual(self.client.post('/roster/api/player_action',json=payload).status_code,409)
            with sqlite3.connect(self.target/'admin.db') as c:
                self.assertEqual(c.execute("SELECT actor FROM admin_log WHERE action='accept_ltc'").fetchone()[0],original['franchise'])
        finally:
            with sqlite3.connect(self.target/'roster.db') as c:
                c.execute('UPDATE roster_players SET '+','.join('"'+k+'"=?' for k in fields)+' WHERE id=?', [original[k] for k in fields]+[pid])
            with sqlite3.connect(self.target/'admin.db') as c:
                c.execute('DELETE FROM admin_log')
            with self.client.session_transaction() as session:
                session.clear()

    def test_decline_confirmations_include_exact_buyout_and_release(self):
        from contract_actions import confirmation_details
        with sqlite3.connect(self.target/'roster.db') as c:
            c.row_factory = sqlite3.Row
            option = c.execute("SELECT * FROM roster_players WHERE contract_option=1 AND contract_expires='2027' AND franchise<>'' LIMIT 1").fetchone()
            arb = c.execute("SELECT * FROM roster_players WHERE contract_type='A' LIMIT 1").fetchone()
        message = confirmation_details(option,'decline_option')['message']
        self.assertIn(f"${option['salary']*.1:,.2f}",message)
        self.assertIn('free agency',message)
        message = confirmation_details(arb,'decline_arbitration')['message']
        self.assertIn(f"${arb['salary']:,.0f}",message)
        self.assertIn('no waiver or buyout',message)

    def test_manager_option_and_arbitration_decisions(self):
        from financials_app import compute_financial_rows
        with sqlite3.connect(self.target / 'roster.db') as c:
            c.row_factory = sqlite3.Row
            option = dict(c.execute("SELECT * FROM roster_players WHERE contract_type='FA' AND contract_option=1 AND contract_expires='2027' AND franchise<>'' LIMIT 1").fetchone())
            arb = dict(c.execute("SELECT * FROM roster_players WHERE contract_type='A' AND franchise<>'' LIMIT 1").fetchone())
        for row, action, flag, decision in [(option,'exercise_option','can_exercise_option','option_decision'), (arb,'tender_arbitration','can_tender_arbitration','arbitration_decision')]:
            self.assertFalse(row[decision])
            try:
                with self.client.session_transaction() as session:
                    session['roster_authed_team'] = 'BOS' if row['franchise'] != 'BOS' else 'ARI'
                response = self.client.post('/roster/api/player_action',json={'id':row['id'],'action':action})
                self.assertEqual(response.status_code,403)
                with self.client.session_transaction() as session:
                    session['roster_authed_team'] = row['franchise']
                visible = self.client.get('/roster/api/players',query_string={'search':row['name']}).json['players']
                player = next(p for p in visible if p['id']==row['id'])
                self.assertTrue(player[flag])
                with self.app.app_context():
                    before = compute_financial_rows(row['franchise'])[0]
                quote = self.client.post('/roster/api/player_action_quote',json={'id':row['id'],'action':action})
                self.assertEqual(quote.status_code,200)
                self.assertIn(f"${row['salary']:,.0f}",quote.json['message'])
                with patch('roster_app.notify_roster_transaction'):
                    response = self.client.post('/roster/api/player_action',json={'id':row['id'],'action':action,'confirmation':quote.json['confirmation']})
                self.assertEqual(response.status_code,200)
                with self.app.app_context():
                    self.assertEqual(before,compute_financial_rows(row['franchise'])[0])
                with sqlite3.connect(self.target / 'roster.db') as c:
                    self.assertTrue(c.execute(f'SELECT {decision} FROM roster_players WHERE id=?',(row['id'],)).fetchone()[0])
            finally:
                with sqlite3.connect(self.target / 'roster.db') as c:
                    c.execute('UPDATE roster_players SET contract_option=?, option_decision=NULL, option_decision_at=NULL, arbitration_decision=NULL, arbitration_decision_at=NULL WHERE id=?',(row['contract_option'],row['id']))
                with self.client.session_transaction() as session:
                    session.clear()
                with sqlite3.connect(self.target / 'admin.db') as c:
                    c.execute('DELETE FROM admin_log')

    def test_export_contract_year_matches_financial_season(self):
        from bnsl_ootp_roster_import import PlayerIdentity, contract_years_to_set_for_bns, CURRENT_YEAR
        self.assertEqual(CURRENT_YEAR,2027)
        for expiry, years in [('2027',1),('2028',2),('2026',0),('',0)]:
            player = PlayerIdentity(0, {'franchise':'ARI','roster_status':'Active','contract_type':'FA','contract_expires':expiry})
            self.assertEqual(contract_years_to_set_for_bns(player,2027)[0],years)

    def test_pages_render(self):
        for url in ('/','/roster/','/financials/','/fa/','/fa/history','/draft/','/draft/archive','/draft/pick-stock','/rulev/','/trades/','/waivers/','/admin/','/history/'):
            self.assertEqual(self.client.get(url).status_code,200,url)
        for section in ('draft','rulev','fa','trades','waivers','payments','financials','rosters'):
            self.assertEqual(self.client.get(f'/history/2026/{section}').status_code,200,section)
        self.assertIn('2027 SEASON', self.client.get('/').get_data(as_text=True))

    def test_release_guarantee_posted_only_when_unclaimed(self):
        from waivers_app import release_guarantee, process_due_waivers
        # 2026 examples: Flores ($5M through 2026) and Naughton ($2.5M through 2027), both cut in 2026.
        self.assertEqual(release_guarantee('FA', 5_000_000, '2026', 0, season=2026)[0], 5_000_000)
        self.assertEqual(release_guarantee('FA', 2_500_000, '2027', 0, season=2026)[0], 5_000_000)
        self.assertEqual(release_guarantee('X', 10_000_000, '2029', 1, season=2027), (21_000_000, '$10,000,000 x 2 seasons (2027-2028) + 10% buyout of 2029 team option ($1,000,000)'))
        self.assertEqual(release_guarantee('R', 713_000, '', 0)[0], 0)
        with sqlite3.connect(self.target / 'roster.db') as c:
            c.row_factory = sqlite3.Row
            where = "contract_type IN ('FA','X') AND contract_option=0 AND CAST(contract_expires AS INTEGER) >= 2028"
            team = c.execute(f"SELECT franchise FROM roster_players WHERE {where} AND franchise<>'' GROUP BY franchise HAVING COUNT(*) >= 2 ORDER BY franchise LIMIT 1").fetchone()[0]
            players = [dict(r) for r in c.execute(f"SELECT * FROM roster_players WHERE {where} AND franchise=? ORDER BY id LIMIT 2", (team,))]
            claimer = 'BOS' if team != 'BOS' else 'ARI'
        self.assertEqual(len(players), 2)
        unclaimed, claimed = players
        fields = list(unclaimed)
        try:
            with self.client.session_transaction() as session:
                session['roster_authed_team'] = team
            listed = {p['id']: p for p in self.client.get('/roster/api/players', query_string={'team': team, 'page_size': 250}).json['players']}
            years = int(unclaimed['contract_expires']) - 2027 + 1
            self.assertEqual(listed[unclaimed['id']]['release_guarantee'][0], unclaimed['salary'] * years)
            with patch('roster_app.notify_roster_transaction'):
                for p in players:
                    self.assertEqual(self.client.post('/roster/api/player_action', json={'id': p['id'], 'action': 'release'}).status_code, 200)
            with sqlite3.connect(self.target / 'roster.db') as c:
                waiver_id = c.execute('SELECT id FROM waiver_entries WHERE player_id=?', (claimed['id'],)).fetchone()[0]
                c.execute("INSERT INTO waiver_claims(waiver_id, team_abbr, claimed_at, status, claim_priority) VALUES (?, ?, '2027-01-01T00:00:00+00:00', 'pending', 1)", (waiver_id, claimer))
                c.execute("UPDATE waiver_entries SET run_at='2000-01-01T00:00:00+00:00' WHERE status='active'")
            with self.app.app_context(), patch('waivers_app.notify_waiver_claimed', create=True):
                self.assertEqual(process_due_waivers()['unclaimed'], 1)
            with sqlite3.connect(self.target / 'draft_stock.db') as c:
                rows = c.execute("SELECT payer_team_abbr, receiver_team_abbr, amount, source_type FROM finance_payments WHERE source_type IN ('release_guarantee','waiver_claim') ORDER BY source_type").fetchall()
            self.assertEqual(rows, [(team, 'BNSL', unclaimed['salary'] * years, 'release_guarantee'), (claimer, team, 50000.0, 'waiver_claim')])
        finally:
            with sqlite3.connect(self.target / 'roster.db') as c:
                for p in players:
                    c.execute('UPDATE roster_players SET ' + ','.join('"'+k+'"=?' for k in fields) + ' WHERE id=?', [p[k] for k in fields] + [p['id']])
                c.execute('DELETE FROM waiver_claims'); c.execute('DELETE FROM waiver_entries')
            with sqlite3.connect(self.target / 'draft_stock.db') as c:
                c.execute("DELETE FROM finance_payments WHERE source_type IN ('release_guarantee','waiver_claim')")
            with sqlite3.connect(self.target / 'admin.db') as c:
                c.execute('DELETE FROM admin_log')
            with self.client.session_transaction() as session:
                session.clear()

    def test_calendar_admin_edit_and_display(self):
        self.assertIn('No events yet', self.client.get('/calendar/').get_data(as_text=True))
        self.assertEqual(self.client.post('/calendar/save', data={'lines': '2099-01-01 | X'}).status_code, 403)
        from admin_app import ADMIN_SESSION_KEY
        with self.client.session_transaction() as session:
            session[ADMIN_SESSION_KEY] = True
        lines = '2099-02-06 23:59 | Final waivers | Before Rule 5 ! Set in Admin\n~2099-01-28 | Meetings close\nTBA | Open FA'
        try:
            self.client.post('/calendar/save', data={'title': 'Test Calendar', 'lines': lines})
            page = self.client.get('/calendar/').get_data(as_text=True)
            for text in ('Test Calendar', 'Fri, Feb 6, 11:59 PM ET', '~Wed, Jan 28', 'Interface: Set in Admin', 'Open FA', 'Up next'):
                self.assertIn(text, page)
            self.assertIn('Meetings close', self.client.get('/').get_data(as_text=True))
            self.assertIn('error=', self.client.post('/calendar/save', data={'lines': 'Feb 6 | bad'}).headers['Location'])
        finally:
            (self.target / 'calendar.json').unlink(missing_ok=True)
            with self.client.session_transaction() as session:
                session.clear()

    def test_rerun_is_refused_and_changes_nothing(self):
        before = {p.name: self.dump(p) for p in self.target.glob('*.db')}
        result = self.run_rollover(self.target, check=False)
        self.assertNotEqual(result.returncode,0)
        self.assertIn('Workbook is for 2026', result.stdout + result.stderr)
        self.assertEqual(before, {p.name: self.dump(p) for p in self.target.glob('*.db')})

if __name__ == '__main__':
    unittest.main()
