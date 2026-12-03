import unittest

from hybrid import combine


def ranking(entries):
    return [{'chunk_id': chunk, 'score': score} for chunk, score in entries]


class FusionReplayTest(unittest.TestCase):
    def setUp(self):
        self.vector = ranking([('v', 1.0), ('shared', 0.9), ('last', 0.5)])
        self.text = ranking([('t', 3.0), ('shared', 1.2)])

    def fuse(self, fusion, window, text_weight=1.0):
        return combine(self.vector, self.text, {
            'fusion': fusion, 'rank_window': window, 'text_weight': text_weight,
        })

    def test_rrf_adds_only_ranks_in_the_window(self):
        self.assertEqual(self.fuse('rrf', 3), ['shared', 't', 'v', 'last'])
        self.assertEqual(self.fuse('rrf', 1), ['t', 'v'])
        self.assertEqual(self.fuse('rrf', 1, 0.5), ['v', 't'])

    def test_normalization_bounds_are_per_window(self):
        self.assertEqual(self.fuse('normalized', 3), ['t', 'v', 'shared', 'last'])
        self.assertEqual(self.fuse('normalized', 2, 0.5), ['v', 't', 'shared'])
        self.assertEqual(self.fuse('normalized', 1, 2.0), ['t', 'v'])


if __name__ == '__main__':
    unittest.main()
