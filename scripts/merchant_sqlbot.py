"""Offline check of a merchant CSV with a pinned external SQLBot reader."""

import argparse
import csv
from datetime import date
from hashlib import sha256
from io import StringIO
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from types import ModuleType

# dataease/SQLBot at df51643e774d49c5d1c08e6f9e6cea7951c52be7.
READER = "backend/apps/datasource/utils/excel.py"
DIGEST = "9171a226c3420e855c7408a38ee3e30a4961e5d960e015f70147870b1da9ca9e"
COLUMNS = ["date", "net_cents", "refunds", "net_redemptions", "claimed_users",
           "paid_users", "redeemed_users", "pay_bps", "redeem_bps"]


def load_reader(root):
    # Execute exactly the bytes verified, without adding the checkout to sys.path.
    with (root / READER).open("rb") as stream:
        source = stream.read(65536)
    if sha256(source).hexdigest() != DIGEST:
        raise ValueError("SQLBot 读取模块版本或文件内容不符")
    reader = ModuleType("sqlbot_excel")
    exec(compile(source, READER, "exec"), reader.__dict__)
    return reader


def validate(raw):
    rows = list(csv.reader(StringIO(raw.decode("utf-8"), newline=""), strict=True))
    if not 2 <= len(rows) <= 9 or rows[0] != COLUMNS:
        raise ValueError("表头或行数不符")
    records = []
    for row in rows[1:]:
        if len(row) != len(COLUMNS):
            raise ValueError("列数不符")
        day = date.fromisoformat(row[0])
        if day.year < 1000 or day.isoformat() != row[0] or (
            records and (row[0] <= records[-1]["date"] or
                         (day - date.fromisoformat(records[0]["date"])).days > 7)
        ):
            raise ValueError("日期或顺序不符")
        if any(not re.fullmatch(r"0|-?[1-9][0-9]{0,15}", v) for v in row[1:]):
            raise ValueError("需要十进制整数")
        numbers = list(map(int, row[1:]))
        if any(abs(n) >= 2**53 for n in numbers):
            raise ValueError("超出安全整数范围")
        _, refunds, _, claimed, paid, redeemed, pay, redeem = numbers
        if (refunds < 0 or claimed < 10 or not 0 <= redeemed <= paid <= claimed or
                pay != paid * 10000 // claimed or redeem != redeemed * 10000 // claimed):
            raise ValueError("人数、笔数或万分比不符")
        records.append(dict(zip(COLUMNS, [row[0], *numbers])))
    return records


def check(root, file):
    with file.open("rb") as stream:
        raw = stream.read(4097)
    if len(raw) > 4096:
        raise ValueError("文件过大")
    records = validate(raw)
    reader = load_reader(root)
    mapping = {name: "int" for name in COLUMNS}
    mapping["date"] = "string"
    # Let both upstream functions read the same validated snapshot. Only a
    # private local path reaches pandas, never a user-supplied URL or filename.
    with TemporaryDirectory() as folder:
        path = Path(folder) / "metrics.csv"
        path.write_bytes(raw)
        sheet, = reader.parse_excel_preview(str(path))
        expected = [{"fieldName": k, "fieldType": v} for k, v in mapping.items()]
        if (sheet["fields"] != expected or sheet["rows"] != len(records) or
                sheet["data"] != records):
            raise ValueError("预览不一致")
        mapping["date"] = "datetime"
        frame = reader.read_import_dataframe(str(path), sheet["sheetName"], mapping)
        if str(frame["date"].dtype) != "datetime64[ns]":
            raise ValueError("日期类型不符")
        frame["date"] = frame["date"].dt.strftime("%Y-%m-%d")
        if (list(frame.columns) != COLUMNS or
                any(str(frame[k].dtype) != "Int64" for k in COLUMNS[1:]) or
                frame.to_dict(orient="records") != records):
            raise ValueError("读取不一致")
    return len(records)


def main():
    parser = argparse.ArgumentParser(description="本机核对 SQLBot 的单店 CSV 预览与读取结果")
    parser.add_argument("--sqlbot-root", type=Path, required=True, help="固定版本的 SQLBot 源码目录")
    parser.add_argument("csv", type=Path)
    args = parser.parse_args()
    try:
        count = check(args.sqlbot_root, args.csv)
    except Exception:
        print("预检失败，请检查 SQLBot 版本、pandas 依赖和导出文件。", file=sys.stderr)
        return 1
    print(f"预检通过，SQLBot 预览与本地读取一致，共 {count} 日、八项指标。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
