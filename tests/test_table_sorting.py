"""Column sorts for the paginated Roster and Free Agency tables run on the server
over every matching player, so page 1 holds the top rows of the whole list."""
from pathlib import Path
import os
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def apps():
    # Imported lazily: other test modules point BNSL_DATA_DIR at their own
    # data before the app modules are first imported.
    os.environ.setdefault('BNSL_DATA_DIR', tempfile.mkdtemp(prefix='bnsl-sort-test-'))
    import fa_app
    import roster_app
    return roster_app, fa_app


def roster_row(pid, name, ovr=None, franchise='MIA', salary=1_000_000.0, **extra):
    row = dict(id=pid, name=name, position='P', franchise=franchise, date_of_birth='2000-01-01',
               bats='R', throws='R', roster_status='Active', rulev_status=0, contract_type='R',
               service_time=1.0, salary=salary, contract_option=0, options_remaining=3,
               ovr=ovr, pot=None, fa_class='', contract_expires='', contract_initial_season=None,
               contract_length=None, previous_service_time=None, service_time_2025=None)
    row['def'] = None
    row.update(extra)
    return row


class RosterSortTests(unittest.TestCase):
    def test_sorts_numbers_with_blanks_last_both_ways(self):
        rows = [roster_row(1, 'Avery', 40), roster_row(2, 'Blake', None), roster_row(3, 'Casey', 70),
                roster_row(4, 'Drew', 55), roster_row(5, 'Emery', 70)]
        asc = apps()[0].sort_roster_rows(rows, 'ovr', 'asc', {})
        desc = apps()[0].sort_roster_rows(rows, 'ovr', 'desc', {})
        self.assertEqual([r['name'] for r in asc], ['Avery', 'Drew', 'Casey', 'Emery', 'Blake'])
        # Ties keep the incoming (name) order; the blank stays last.
        self.assertEqual([r['name'] for r in desc], ['Casey', 'Emery', 'Drew', 'Avery', 'Blake'])

    def test_expiry_comes_from_the_computed_map(self):
        rows = [roster_row(1, 'Avery'), roster_row(2, 'Blake'), roster_row(3, 'Casey', franchise='')]
        out = apps()[0].sort_roster_rows(rows, 'expires', 'desc', {1: '2028', 2: '2031'})
        self.assertEqual([r['name'] for r in out], ['Blake', 'Avery', 'Casey'])

    def test_unknown_column_leaves_order_alone(self):
        rows = [roster_row(2, 'Blake', 1), roster_row(1, 'Avery', 2)]
        self.assertEqual(apps()[0].sort_roster_rows(rows, 'nope', 'desc', {}), rows)


class FreeAgentSortTests(unittest.TestCase):
    def test_sorts_ratings_and_bid_values_with_blanks_last(self):
        players = [
            dict(id=1, name='Avery', ovr='45', pot='-', current_bid_value_m=None),
            dict(id=2, name='Blake', ovr='', pot='60', current_bid_value_m=3.5),
            dict(id=3, name='Casey', ovr='62', pot='50', current_bid_value_m=1.25),
        ]
        self.assertEqual([p['name'] for p in apps()[1].sort_free_agents(players, 'ovr', 'desc')],
                         ['Casey', 'Avery', 'Blake'])
        self.assertEqual([p['name'] for p in apps()[1].sort_free_agents(players, 'pot', 'asc')],
                         ['Casey', 'Blake', 'Avery'])
        self.assertEqual([p['name'] for p in apps()[1].sort_free_agents(players, 'value', 'desc')],
                         ['Blake', 'Casey', 'Avery'])


if __name__ == '__main__':
    unittest.main()
