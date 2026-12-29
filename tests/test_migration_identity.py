import unittest
from migration_identity import reconcile

class IdentityTests(unittest.TestCase):
    def test_reused_id_preserves_correct_ratings_and_relocates_old_player(self):
        old = {1: {'id':1,'name':'Old Player','date_of_birth':'2000-01-01','mlbam_id':100,'ovr':40},
               9: {'id':9,'name':'New Player','date_of_birth':'2001-02-03','mlbam_id':200,'ovr':70}}
        players = {1:{'id':'1','name':'New Player','date_of_birth':'03-02-01','mlbam_id':'200'}}
        rows, audit = reconcile(old,players)
        self.assertEqual(rows[1]['ovr'],70)
        self.assertNotIn(9,rows)
        self.assertEqual(rows[10]['name'],'Old Player')
        self.assertEqual(len(audit),2)

    def test_duplicate_identity_combines_draft_metadata_and_ratings(self):
        old = {1:{'id':1,'name':'Player','date_of_birth':'2000-01-01','mlbam_id':100,'ovr':None,'draft_player_id':10},
               2:{'id':2,'name':'Player','date_of_birth':'2000-01-01','mlbam_id':100,'ovr':50,'draft_player_id':None}}
        rows, _ = reconcile(old,{3:dict(old[1],id=3)})
        self.assertEqual(set(rows),{3})
        self.assertEqual((rows[3]['ovr'],rows[3]['draft_player_id']),(50,10))

    def test_same_id_different_person_does_not_inherit_metadata(self):
        old={1:{'id':1,'name':'Old Player','date_of_birth':'2000-01-01','mlbam_id':100,'ovr':40}}
        rows,_=reconcile(old,{1:{'id':1,'name':'New Player','date_of_birth':'2001-01-01','mlbam_id':200}})
        self.assertNotIn(1,rows)
        self.assertEqual(rows[2]['name'],'Old Player')
