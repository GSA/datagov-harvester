import unittest

from shapely.geometry import Polygon


class TestBoundingBoxes(unittest.TestCase):
    def test_envelope_has_expected_bounds(self):
        original = Polygon([(0, 0), (4, 0), (3, 2), (1, 3), (0, 0)])
        original_wkt = original.wkt

        bbox = original.envelope

        self.assertTrue(bbox.is_valid)
        self.assertEqual(bbox.bounds, (0, 0, 4, 3))
        self.assertEqual(len(bbox.exterior.coords), 5)
        self.assertEqual(original.wkt, original_wkt)
        self.assertNotEqual(original.wkt, bbox.wkt)


if __name__ == "__main__":
    unittest.main()
