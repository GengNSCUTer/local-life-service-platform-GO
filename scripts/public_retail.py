"""Offline aggregation of the pinned Dingdong FreshRetailNet-50K release."""
import argparse
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
from pathlib import Path
import sys

REVISION = "c374e85975c82816c495acfa904cc55ab14a47d3"
SOURCE = f"https://huggingface.co/datasets/Dingdong-Inc/FreshRetailNet-50K/tree/{REVISION}"
FILES = {
    "train": "6706832db892bbae4969c19d87e07975d2543d2ba7d7d4756360654785de5a3d",
    "eval": "1b118840664280c6b88bffc84c80ee1f54c05d911e354b7599e5da10995e960e",
}
LAST = date(2024, 7, 2)
COLS = ["city_id", "store_id", "product_id", "dt", "sale_amount", "stock_hour6_22_cnt", "discount"]


def checked_file(folder, name):
    path = folder / f"{name}.parquet"
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != FILES[name]:
            raise ValueError("checksum mismatch")
    return path


def day_metrics(day, rows):
    n = len(rows)
    if not n or len({r["product_id"] for r in rows}) != n:
        raise ValueError("missing or repeated SKU")
    hours = [r["stock_hour6_22_cnt"] for r in rows]
    sales = [Decimal(str(r["sale_amount"])) for r in rows]
    prices = [Decimal(str(r["discount"])) for r in rows]
    if (any(h < 0 or h > 16 for h in hours) or any(v < 0 for v in sales)
            or any(v < 0 or v > Decimal("1.088") for v in prices)):
        raise ValueError("unexpected sample")
    # Quantize only after aggregating all observations in a day.
    def rounded(value):
        return int(value.to_integral_value(rounding=ROUND_HALF_UP))
    return dict(date=day, skus=n, salesMilli=rounded(sum(sales) * 1000),
                stockoutSkus=sum(h > 0 for h in hours), stockoutHours=sum(hours),
                discountedSkus=sum(v < 1 for v in prices),
                discountBps=rounded(sum(prices) * 10000 / n))


def aggregate(folder, store_id=None, end=LAST):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    if end < date(2024, 4, 4) or end > LAST or store_id is not None and not 0 <= store_id < 898:
        raise ValueError("outside dataset")
    dates = [(end - timedelta(days=i)).isoformat() for i in reversed(range(8))]
    tables = []
    stats = {"files": FILES, "pyarrow": pa.__version__}
    for name in FILES:
        table = pq.ParquetFile(checked_file(folder, name)).read(columns=COLS)
        stats[name] = {"rows": len(table), **pc.min_max(table["dt"]).as_py()}
        if any(table[k].null_count for k in COLS):
            raise ValueError("unexpected null")
        tables.append(table)
    all_rows = pa.concat_tables(tables)
    stats.update(rows=len(all_rows), cities=pc.count_distinct(all_rows["city_id"]).as_py(),
                 stores=pc.count_distinct(all_rows["store_id"]).as_py(),
                 products=pc.count_distinct(all_rows["product_id"]).as_py())
    window = all_rows.filter(pc.is_in(all_rows["dt"], value_set=pa.array(dates)))
    # Pick the broadest sample without ranking by sales or stockout outcomes.
    stats["autoSelected"] = store_id is None
    if store_id is None:
        ranked = window.group_by("store_id").aggregate([("product_id", "count_distinct")])
        ranked = ranked.sort_by([("product_id_count_distinct", "descending"), ("store_id", "ascending")])
        store_id = ranked["store_id"][0].as_py()
    sample = window.filter(pc.equal(window["store_id"], store_id))
    products = set(sample["product_id"].to_pylist())
    stats.update(storeId=store_id, sampleRows=len(sample), sampleProducts=len(products))
    days = []
    for day in dates:
        rows = sample.filter(pc.equal(sample["dt"], day))
        if set(rows["product_id"].to_pylist()) != products:
            raise ValueError("incomplete panel")
        days.append(day_metrics(day, rows.to_pylist()))
    return {"revision": REVISION, "days": days}, stats


def report(data, stats):
    selection = "样本商品种类最多的单店，并列时取编码最小者" if stats["autoSelected"] else "用户指定的匿名门店"
    lines = [
        "# 叮咚买菜公开数据 · 八日门店观察",
        "",
        f"来源为叮咚买菜 [FreshRetailNet-50K]({SOURCE})，"
        "[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)。"
        "本报告将店品日记录汇总为匿名门店日指标，未还原店名、城市、收入或订单。",
        "",
        f"使用 PyArrow {stats['pyarrow']} 读取训练集 {stats['train']['rows']:,} 行和评估集 "
        f"{stats['eval']['rows']:,} 行，共 {stats['rows']:,} 行，覆盖 {stats['cities']} 城、"
        f"{stats['stores']} 店、{stats['products']} 种商品。"
        f"选取 {data['days'][0]['date']} 至 {data['days'][-1]['date']} {selection}。"
        f"原始店品日共 {stats['sampleRows']:,} 行，每天 {stats['sampleProducts']} 种商品，"
        "检查日期连续、店品日唯一、每日商品集合完整。样本不代表全店或全国。",
        "",
        "销量指数是归一化销量之和，不等于件数、金额或未受缺货影响的需求。"
        "缺货商品数统计当日 06:00–22:00 有缺货的商品，商品小时可在不同商品间累加。"
        "折扣商品取 discount 小于 1 的商品，平均折扣率按样本商品等权计算，"
        "100% 表示不打折。未用平台活动标记推断单品促销。",
        "",
        "| 日期 | 销量指数 | 缺货商品数 | 缺货商品小时 | 折扣商品数 | 平均折扣率 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for d in data["days"]:
        lines.append(f"| {d['date']} | {d['salesMilli']/1000:.3f} | {d['stockoutSkus']} | "
                     f"{d['stockoutHours']} | {d['discountedSkus']} | {d['discountBps']/100:.2f}% |")
    lines.extend(["", "打开同目录 merchant-public.html，尝试“近三天销量怎么样？”和“哪天最高？”。"
                  "问答、图表和 CSV 均在浏览器本地完成。"])
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description="校验并汇总叮咚买菜 FreshRetailNet-50K 官方文件")
    parser.add_argument("folder", type=Path, help="train.parquet 和 eval.parquet 所在目录")
    parser.add_argument("--store-id", type=int, help="匿名门店编码，默认优先覆盖更多商品")
    parser.add_argument("--end", type=date.fromisoformat, default=LAST, help="截止日 YYYY-MM-DD")
    parser.add_argument("--output", type=Path, help="汇总文件输出目录")
    args = parser.parse_args()
    folder = args.output or args.folder
    try:
        data, stats = aggregate(args.folder, args.store_id, args.end)
        folder.mkdir(parents=True, exist_ok=True)
        for name, value in (("retail.json", data), ("stats.json", stats)):
            (folder / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
        (folder / "report.md").write_text(report(data, stats), encoding="utf-8")
    except ImportError:
        sys.exit("需要 PyArrow，请检查 Python 环境。")
    except (OSError, ValueError):
        sys.exit("导入失败，请核对官方文件版本、完整性和目录权限。")
    print(f"已核对 {stats['rows']} 行，生成单店八日聚合和数据报告。")


if __name__ == "__main__":
    main()
