import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import merchant_sqlbot as tool

HEADER = ",".join(tool.COLUMNS)
ROW = "2024-02-29,-9007199254740991,1,-2,12,8,2,6666,1666"
SAMPLE = f"{HEADER}\r\n{ROW}\r\n2024-03-02,200,0,2,12,8,2,6666,1666\r\n"


class Checks(unittest.TestCase):
    def test_csv(self):
        records = tool.validate(SAMPLE.encode())
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["net_cents"], -(2**53 - 1))
        for invalid in [SAMPLE.replace("net_cents", "net_yuan"),
                        SAMPLE.replace("2024-02-29", "2024-02-30"),
                        SAMPLE.replace("2024-03-02", "2024-03-08"),
                        SAMPLE.replace("2024-03-02", "2024-02-29"),
                        SAMPLE.replace("1666", "16.66"),
                        SAMPLE.replace("1666", "1667"),
                        SAMPLE.replace("200,", "=1,"),
                        SAMPLE.replace("9007199254740991", "9007199254740992")]:
            with self.assertRaises(ValueError):
                tool.validate(invalid.encode())

    def test_unverified_module_is_not_loaded(self):
        with tempfile.TemporaryDirectory() as directory:
            module = Path(directory) / tool.READER
            module.parent.mkdir(parents=True)
            module.write_text("raise AssertionError('must not execute')", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "SQLBot"):
                tool.load_reader(Path(directory))

    def test_failure_is_redacted(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sensitive.csv"
            path.write_text(SAMPLE.replace("200,", "confidential,"), encoding="utf-8")
            result = subprocess.run(
                [sys.executable, "-I", tool.__file__, "--sqlbot-root", directory, str(path)],
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("sensitive", result.stderr)
            self.assertNotIn("confidential", result.stderr)

    @unittest.skipUnless(os.getenv("SQLBOT_ROOT"), "set SQLBOT_ROOT to the pinned checkout")
    def test_original_sqlbot_reader(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "metrics.csv"
            path.write_bytes(SAMPLE.encode())
            self.assertEqual(tool.check(Path(os.environ["SQLBOT_ROOT"]), path), 2)


if __name__ == "__main__":
    unittest.main()
