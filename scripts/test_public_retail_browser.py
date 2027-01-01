"""Smoke test both the default and alternate single-store HTML offline."""
import csv
import json
import os
from pathlib import Path
import sys


def run(folder):
    from playwright.sync_api import sync_playwright

    days = json.loads((folder / "retail.json").read_text())["days"]
    with sync_playwright() as pw:
        browser = pw.chromium.launch(executable_path=os.getenv("MERCHANT_DESK_CHROMIUM") or pw.chromium.executable_path,
                                     args=["--disable-background-networking"])
        for width in (1280, 768, 375, 320):
            page = browser.new_page(viewport={"width": width, "height": 900},
                                    offline=True, service_workers="block")
            page.set_default_timeout(4000)
            errors = []
            page.on("pageerror", lambda _: errors.append("script"))
            page.on("request", lambda r: errors.append("network") if r.url.startswith("http") else None)
            page.goto((folder / "merchant-public.html").resolve().as_uri())
            assert "CC BY 4.0" in page.locator("#retailInfo").inner_text()
            assert days[0]["date"] in page.locator("#sample").inner_text()
            assert f"{days[-1]['salesMilli']/1000:.3f}" in page.locator("#cards").inner_text()
            assert page.locator("#chart circle").count() == 8

            def ask(question, expected):
                page.locator("#query").fill(question)
                page.locator("#send").click()
                reply = page.locator(".response").last.inner_text()
                assert expected in reply, (question, reply)
                print(width, question, reply)

            ask("近三天销量怎么样？", f"{days[-3]['salesMilli']/1000:.3f}")
            high = max(days[-3:], key=lambda x: x["salesMilli"])
            ask("哪天最高？", high["date"][5:].replace("-", "/"))
            ask("那折扣呢？", f"{max(d['discountBps'] for d in days[-3:])/100:.2f}%")
            ask("哪天缺货最严重？", f"{max(d['stockoutHours'] for d in days)} 商品小时")
            ask("平均折扣是多少？", f"{sum(d['discountBps'] for d in days)/800:.2f}%")
            assert page.evaluate("Array.from(document.querySelectorAll('#chart text')).every(t => t.getBBox().x >= 0)")
            if width == 1280:
                page.evaluate("window.scrollTo(0,0)")
                page.screenshot(path=folder / "desktop.png", full_page=True)
            ask("昨天销量多少？", f"{days[-2]['salesMilli']/1000:.3f}")
            ask("那缺货呢？", f"{days[-2]['stockoutHours']} 商品小时")
            assert days[-2]["date"] in page.locator(".reply").last.inner_text()
            page.fill("#query", "未提交的问题")
            page.click("#clear")
            assert not page.input_value("#query") and not page.locator(".response").count()
            for q in ("净收款多少？", "卖了多少钱？", "营收", "一共卖了多少件？", "讲个笑话"):
                ask(q, "不能查询")
            ask("核销率呢？", "不能查询")
            for q in ("两周销量", "三天前销量", "6月30日销量", "上周销量", "前天缺货", "近三日销量", "本月销量", "销量环比", "销量同比"):
                ask(q, "日期选择器")
            assert page.is_disabled("#nextDay")
            page.locator("#chart rect").last.press("Enter")
            assert page.locator(".response").count()
            page.keyboard.press("ArrowLeft")
            page.keyboard.press("Enter")
            assert page.input_value("#day") == days[-2]["date"]
            assert page.locator("#chart rect:focus").count()
            assert not page.locator(".response").count()
            page.click("#prevDay")
            assert page.input_value("#day") == days[-3]["date"]
            page.locator("#day").select_option(days[0]["date"])
            assert page.is_disabled("#prevDay")
            assert page.locator(".response").count() == 0
            ask("销量是多少？", f"{days[0]['salesMilli']/1000:.3f}")
            ask("缺货有多少种？", f"{days[0]['stockoutSkus']} 种")
            ask("近七天销量", "超出样本")
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
            with page.expect_download() as download:
                page.locator("#download").click()
            output = folder / "freshretail.csv"
            download.value.save_as(output)
            with output.open(encoding="utf-8", newline="") as stream:
                rows = list(csv.DictReader(stream))
            assert len(rows) == 8
            for row, day in zip(rows, days):
                assert row == dict(date=day["date"], sample_skus=str(day["skus"]),
                                   sales_index=f"{day['salesMilli']/1000:.3f}",
                                   stockout_skus=str(day["stockoutSkus"]),
                                   stockout_sku_hours=str(day["stockoutHours"]),
                                   discounted_skus=str(day["discountedSkus"]),
                                   discount_pct=f"{day['discountBps']/100:.2f}")
            assert not errors
            page.close()
        browser.close()


if __name__ == "__main__":
    run(Path(sys.argv[1]))
