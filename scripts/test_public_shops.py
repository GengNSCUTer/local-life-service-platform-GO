import tempfile
import unittest
from pathlib import Path

if __package__:
    from .public_shops import build, convert, seed_sql
else:
    from public_shops import build, convert, seed_sql


class TestPublicShops(unittest.TestCase):
    def setUp(self):
        self.tags = {"name": "示例餐厅 O'Neill", "addr:street": "测试路", "addr:housenumber": "8"}
        self.point = (42, 121.48, 31.23, self.tags)

    def test_selection_and_sql(self):
        result = convert([self.point, (43, 121.48, 31.28, self.tags)])
        self.assertEqual(result["imported"], 1)
        self.assertEqual(result["excluded"], {"outside_window": 1})
        self.assertEqual(result["shops"][0]["address"], "上海市测试路8号")
        self.assertTrue(result["shops"][0]["city_from_window"])
        sql = seed_sql(result["shops"])
        self.assertNotIn("O'Neill", sql)
        self.assertIn("DATABASE() = 'hmdp_public_shops'", sql)
        self.assertEqual(sql.count("WHERE @empty_shop_fixture"), 2)
        self.assertNotIn("DELETE", sql)

    def test_incomplete_or_conflicting(self):
        for key, value in [("addr:city", "其他城市"), ("addr:housenumber", ""),
                           ("addr:street", "Road"), ("name", "")]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                convert([(*self.point[:3], {**self.tags, key: value})])

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            convert([self.point, self.point])
        with self.assertRaises(ValueError):
            convert([self.point, (43, *self.point[1:])])

    def test_invalid_coordinates(self):
        for x, y in [(31.23, 121.48), (float("nan"), 31.23), (121.48, True)]:
            with self.assertRaises(ValueError):
                convert([(42, x, y, self.tags)])

    def test_untrusted_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "shanghai.osm.pbf"
            path.write_text("invalid")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                build(path, path.parent)
            self.assertFalse((path.parent / "shops.sql").exists())


if __name__ == "__main__":
    unittest.main()
