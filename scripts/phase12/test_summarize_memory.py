import math
import unittest

from summarize_memory import aggregate, score


ALLOWED = {'id': 'current', 'version': 2, 'ref': 'current-v2'}
STALE = {'id': 'current', 'version': 1, 'ref': 'current-v1'}
OUT_OF_SCOPE = {'id': 'other', 'version': 1, 'ref': 'other-v1'}
LABEL = {'allowed': {'current': {'version': 2, 'ref': 'current-v2'}},
         'excluded': {'other': 'scope'}, 'gold': ['current'], 'expected_conflicts': []}


def observed(profile, upstream, records, guard=None):
    return {'case': 'test', 'profile': profile, 'upstream': upstream, 'records': records,
            'conflicts': [], 'graph_guard': guard, 'elapsed_ns': 1000, 'context_bytes': 100,
            'application_response_bytes': 200 if guard is not None else 100,
            'complete': None if profile in ('history', 'graph') else True, 'lexical_plan': None}


class MemoryQualityReconciliationTest(unittest.TestCase):
    def test_obsolete_gold_id_is_neither_a_hit_nor_verified_evidence(self):
        query = observed('vector', [STALE], [STALE])
        row = score(LABEL, query, 3)
        self.assertEqual((row['correct_current'], row['recall'], row['evidence_matches']), (0, 0, 0))
        self.assertEqual((row['stale'], row['hard_violations'], row['evidence_mismatches']), (1, 1, 1))

    def test_postfilter_does_not_hide_ineligible_upstream_history(self):
        query = observed('history', [STALE, OUT_OF_SCOPE, ALLOWED], [ALLOWED])
        row = score(LABEL, query, 3)
        self.assertEqual((row['upstream_ineligible'], row['upstream_stale']), (2, 1))
        self.assertEqual((row['correct_current'], row['hard_violations']), (1, 0))

    def test_graph_guard_checks_revision_and_two_response_sizes(self):
        query = observed('unified', [STALE, ALLOWED], [ALLOWED], guard=[ALLOWED])
        row = score(LABEL, query, 3)
        self.assertEqual(row['graph_guard_rejections'], 1)
        self.assertEqual(row['context_bytes'], 100)
        self.assertEqual(row['application_response_bytes'], 200)
        with self.assertRaisesRegex(ValueError, 'result policy'):
            score(LABEL, {**query, 'records': [STALE, ALLOWED]}, 3)

    def test_empty_case_contributes_to_macro_and_not_micro_denominators(self):
        label = {**LABEL, 'allowed': {}, 'gold': []}
        empty = score(label, observed('vector', [], []), 3)
        stale = score(LABEL, observed('vector', [STALE], [STALE]), 3)
        totals = aggregate([empty, stale])
        self.assertEqual(totals['macro_recall'], .5)
        self.assertEqual(totals['micro_recall'], 0.0)

    def test_ranking_counts_only_first_current_relevant_occurrence(self):
        query = observed('vector', [STALE, ALLOWED, ALLOWED], [STALE, ALLOWED, ALLOWED])
        row = score(LABEL, query, 3)
        self.assertEqual((row['correct_current'], row['mrr'], row['duplicates']), (1, .5, 2))
        self.assertAlmostEqual(row['ndcg'], 1 / math.log2(3))


if __name__ == '__main__':
    unittest.main()
