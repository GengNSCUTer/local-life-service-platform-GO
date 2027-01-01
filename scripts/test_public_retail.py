import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

if __package__:
    from .public_retail import checked_file, day_metrics
else:
    from public_retail import checked_file, day_metrics


class RetailTest(unittest.TestCase):
    def test_indicators(self):
        rows = [dict(product_id=1, sale_amount=1.011, discount=0.8, stock_hour6_22_cnt=2),
                dict(product_id=2, sale_amount=2.123, discount=1, stock_hour6_22_cnt=0)]
        self.assertEqual(day_metrics("2024-06-30", rows),
                         dict(date="2024-06-30", skus=2, salesMilli=3134, stockoutSkus=1,
                              stockoutHours=2, discountedSkus=1, discountBps=9000))
        for invalid in [[], rows + rows, [dict(rows[0], stock_hour6_22_cnt=17)]]:
            with self.assertRaises(ValueError):
                day_metrics("2024-06-30", invalid)

    def test_refuse_tampered_parquet(self):
        with TemporaryDirectory() as folder:
            (Path(folder) / "eval.parquet").write_bytes(b"tampered")
            with self.assertRaises(ValueError):
                checked_file(Path(folder), "eval")
