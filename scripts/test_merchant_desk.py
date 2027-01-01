"""工作台离线及模拟同源问答回归。直接运行需要本地 Playwright、Chromium 和 Go 依赖缓存。

MERCHANT_DESK_HTML 可指定现有的合成演示页，跳过 Go 生成步骤。
MERCHANT_DESK_CHROMIUM 可指定本机 Chromium 可执行文件。
"""

import csv
import json
from datetime import date, timedelta
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ["date", "net_cents", "refunds", "net_redemptions", "claimed_users",
           "paid_users", "redeemed_users", "pay_bps", "redeem_bps"]


def missing(message):
    if __name__ == "__main__":
        raise RuntimeError(message)
    raise unittest.SkipTest(message)


class MerchantDesk(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            missing("需要本机 Python Playwright，未运行浏览器回归")
        pw = sync_playwright().start()
        cls.addClassCleanup(pw.stop)
        chromium = os.environ.get("MERCHANT_DESK_CHROMIUM")
        if not chromium:
            chromium = next((p for p in [pw.chromium.executable_path,
                                         shutil.which("chromium"), shutil.which("chromium-browser"),
                                         shutil.which("google-chrome")] if p and os.access(p, os.X_OK)), None)
        if not chromium or not os.access(chromium, os.X_OK):
            missing("未找到 Chromium，请设置 MERCHANT_DESK_CHROMIUM")
        work = tempfile.TemporaryDirectory(prefix="merchant-desk-")
        cls.addClassCleanup(work.cleanup)
        cls.directory = Path(work.name)
        if path := os.environ.get("MERCHANT_DESK_HTML"):
            html = Path(path).resolve(strict=True)
        else:
            if not shutil.which("go"):
                missing("需要本地 Go 工具链和依赖缓存，或设置 MERCHANT_DESK_HTML")
            html = cls.directory / "demo.html"
            env = dict(os.environ, GOPROXY="off", GONOPROXY="none", GOTOOLCHAIN="local",
                       GOFLAGS="-buildvcs=false")
            subprocess.run(["go", "run", "./cmd/merchant-brief", "-html", str(html)],
                           cwd=ROOT, env=env, check=True, timeout=180, stdout=subprocess.DEVNULL)
        cls.url = html.as_uri()
        cls.browser = pw.chromium.launch(headless=True, executable_path=chromium,
                                         args=["--disable-background-networking",
                                               "--host-resolver-rules=MAP * ~NOTFOUND"])
        cls.addClassCleanup(cls.browser.close)

    def open_desk(self, width, mobile):
        context = self.browser.new_context(viewport={"width": width, "height": 850},
                                           is_mobile=mobile, has_touch=mobile, offline=True,
                                           service_workers="block", accept_downloads=True)
        self.addCleanup(context.close)
        errors = []
        context.on("request", lambda req: errors.append("网络请求")
                   if req.url.startswith(("http:", "https:", "ws:", "wss:")) else None)
        page = context.new_page()
        page.set_default_timeout(5000)
        page.on("pageerror", lambda err: errors.append(str(err)))
        page.on("websocket", lambda ws: errors.append("WebSocket"))
        page.on("console", lambda msg: errors.append(msg.text) if msg.type == "error" else None)
        self.addCleanup(self.assertEqual, errors, [])
        page.goto(self.url, wait_until="networkidle")
        policy = page.locator('meta[http-equiv="Content-Security-Policy"]').get_attribute("content")
        self.assertIn("connect-src 'none'", policy)
        self.assertEqual(page.locator('input[type="password"]').count(), 0)
        self.assertIn("合成", page.locator("body").inner_text())
        self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
        return page

    def export(self, page):
        with page.expect_download() as download:
            page.get_by_role("button", name="导出 CSV").click()
        path = self.directory / "metrics.csv"
        download.value.save_as(path)
        with path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            self.assertEqual(reader.fieldnames, COLUMNS)
            rows = list(reader)
        self.assertEqual(len(rows), 8)
        start = date.fromisoformat(rows[0]["date"])
        for i, row in enumerate(rows):
            self.assertEqual(row["date"], (start + timedelta(days=i)).isoformat())
            self.assertEqual(set(row), set(COLUMNS))
            for key in COLUMNS[1:]:
                self.assertRegex(row[key], r"^-?[0-9]+$")
            for rate, users in [("pay_bps", "paid_users"), ("redeem_bps", "redeemed_users")]:
                self.assertEqual(int(row[rate]), int(row[users]) * 10000 // int(row["claimed_users"]))
        return rows

    def test_desktop(self):
        page = self.open_desk(1360, False)
        rows = self.export(page)
        cash = page.get_by_role("button", name=re.compile(r"^净收款\s"))
        now = int(rows[-1]["net_cents"])
        self.assertIn(f"{now / 100:,.2f}", cash.inner_text())
        for name, previous in [("较上周同日", rows[0]), ("较前日", rows[-2])]:
            button = page.get_by_role("button", name=name)
            button.click()
            self.assertEqual(button.get_attribute("aria-pressed"), "true")
            before = int(previous["net_cents"])
            self.assertIn(f"{abs(now-before) / before:.1%}", cash.inner_text())

        def ask(question):
            page.get_by_label("经营问题").fill(question)
            page.get_by_role("button", name="提问", exact=True).click()
            return page.locator("#answer").inner_text()

        def short(row):
            return row["date"][5:].replace("-", "/")

        self.assertIn(short(rows[-2]), ask("净收款比昨天如何？"))
        follow = ask("那上周呢？")
        self.assertIn(short(rows[0]), follow)
        self.assertIn("净收款", follow)
        amounts = [int(row["net_cents"]) for row in rows]
        self.assertIn(f"{amounts[-2] / 100:,.2f}", ask("昨天一共净收了多少钱？"))
        self.assertIn("不提供", ask("昨天付款金额多少？"))
        peak = ask("哪天净收款最高？")
        self.assertIn(f"{max(amounts) / 100:,.2f}", peak)
        for row, amount in zip(rows, amounts):
            if amount == max(amounts):
                self.assertIn(short(row), peak)
        self.assertIn(f"{sum(amounts) / 100:,.2f}", ask("八天累计净收款是多少？"))
        for question in ["八天累计领取人数", "八天累计付款率"]:
            refusal = ask(question)
            self.assertIn("不能跨日相加", refusal)
            self.assertNotRegex(refusal, r"[0-9%]")

        page.get_by_label("趋势指标").select_option("refunds")
        point = page.get_by_role("button", name=re.compile("^" + rows[-2]["date"]))
        self.assertIn(rows[-2]["refunds"] + " 笔", point.get_attribute("aria-label"))
        point.click()
        self.assertEqual(page.get_by_label("查看经营日").input_value(), rows[-2]["date"])
        self.assertEqual(page.locator("#answer").inner_text(), "")
        self.assertNotIn(short(rows[-2]), ask("那上周呢？"))
        self.assertIn(short(rows[-2]), ask("付款率比昨天如何？"))
        ask('<svg id="unexpected-markup"></svg>净收款')
        self.assertEqual(page.locator("#unexpected-markup").count(), 0)

    def test_navigation_keyboard_and_window(self):
        page = self.open_desk(320, True)
        for width in (320, 768, 1280):
            page.set_viewport_size(dict(width=width, height=812))
            page.click('nav a[href="#overview"]')
            page.wait_for_selector('nav a[aria-current][href="#overview"]')
            self.assertGreaterEqual(page.locator("#overview").bounding_box()["y"],
                                    page.locator("header").bounding_box()["height"])
            page.click('nav a[href="#chat"]')
            page.wait_for_selector('nav a[aria-current][href="#chat"]')
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
        self.assertTrue(page.is_disabled("#nextDay"))
        page.fill("#query", "净收款")
        page.press("#query", "Enter")
        self.assertTrue(page.locator("#query:focus").count())
        button = page.locator("#cards button").nth(1)
        button.press("Enter")
        self.assertEqual(button.get_attribute("aria-pressed"), "true")
        self.assertTrue(button.evaluate("e => e===document.activeElement"))
        point = page.locator("#chart rect").last
        point.press("Enter")
        self.assertIn("净收款", page.inner_text("#conversation"))
        point.press("ArrowLeft")
        self.assertIn("06/14", page.inner_text("#hover"))
        page.keyboard.press("Enter")
        self.assertEqual(page.input_value("#day"), "2026-06-14")
        self.assertTrue(page.locator('#chart rect[aria-pressed="true"]:focus').count())
        self.assertEqual(page.inner_text("#conversation"), "")
        page.fill("#query", "最近八天净收款")
        page.press("#query", "Enter")
        self.assertIn("历史不足八天", page.inner_text("#answer"))
        page.click("#nextDay")
        self.assertTrue(page.is_disabled("#nextDay"))
        self.assertEqual(page.inner_text("#conversation"), "")

    def test_conversation(self):
        page = self.open_desk(1280, False)

        def ask(question):
            page.fill("#query", question)
            page.click("#send")
            return page.inner_text("#answer")

        self.assertIn("近三天", ask("最近三天净收款怎么样？"))
        self.assertIn("06/13", ask("其中哪一天最多？"))
        self.assertIn("7 笔", ask("那退款呢？"))
        self.assertIn("06/14", ask("昨天付款率是多少？"))
        compare = ask("跟上周比呢？")
        self.assertIn("06/15", compare)
        self.assertIn("06/08", compare)
        self.assertIn("个百分点", compare)
        self.assertIn("48 人", ask("领券后哪个环节差距更大，建议查什么？"))
        self.assertIn("领取人数", ask("核销率怎么算？"))
        self.assertEqual(page.locator("#conversation article").count(), 7)
        for text in ["手机号码", "交易明细", "查张三的订单", "哪些人付了款", "成本为六元"]:
            ask(text)
            self.assertNotIn(text, page.inner_text("#conversation"))
            self.assertIn("未记录", page.inner_text("#chatStatus"))
        page.click("#clear")
        self.assertEqual(page.inner_text("#conversation"), "")
        self.assertNotIn("06/13", ask("哪天最高？"))

    def test_mock_transport(self):
        # Render the actual two HTTP handlers in a throwaway Go overlay.
        # Browser requests are intercepted before reaching the network.
        if not shutil.which("go"):
            self.skipTest("模拟网关测试需要 Go")
        fixture = self.directory / "mock_test.go"
        fixture.write_text(r'''package merchantdesk
import ("net/http";"net/http/httptest";"os";"testing")
func TestRenderFixture(t *testing.T){
    for name,h:=range map[string]http.HandlerFunc{"gateway":Handler(),"demo":ChatHandler()}{
        w:=httptest.NewRecorder()
        h(w,httptest.NewRequest("GET","/",nil))
        if err:=os.WriteFile(os.Getenv("DESK_FIXTURE")+"/"+name,w.Body.Bytes(),0600);err!=nil{t.Fatal(err)}
    }
}''', encoding="utf-8")
        overlay = self.directory / "overlay.json"
        virtual = ROOT / "internal/merchantdesk/render_fixture_test.go"
        overlay.write_text(json.dumps({"Replace": {str(virtual): str(fixture)}}))
        subprocess.run(["go", "test", "-count=1", "-overlay=" + str(overlay),
                        "-run=^TestRenderFixture$", "./internal/merchantdesk"],
                       cwd=ROOT, check=True, timeout=180,
                       env=dict(os.environ, DESK_FIXTURE=str(self.directory),
                                GOPROXY="off", GONOPROXY="none", GOTOOLCHAIN="local",
                                GOFLAGS="-buildvcs=false"))
        page = self.browser.new_page(service_workers="block")
        self.addCleanup(page.context.close)
        page.set_default_timeout(5000)
        errors, calls, pending = [], [], []
        self.addCleanup(self.assertEqual, errors, [])
        page.on("pageerror", lambda e: errors.append(str(e)))
        gateway = "https://shop.invalid/merchant/assistant"
        demo = "http://127.0.0.1:9999/"
        session = "a" * 43
        result = dict(metric="net_cents", operation="max", period="last3")
        status = 200

        def intercept(route):
            req = route.request
            if req.url in (demo, gateway):
                path = self.directory / ("demo" if req.url == demo else "gateway")
                return route.fulfill(content_type="text/html", body=path.read_text())
            if req.url.endswith("/analysis"):
                pending.append(route)
                return
            if req.url.endswith("/analysis/history?date=2026-06-15"):
                values = [10000, 7, 12, 120, 78, 30, 6500, 2500]
                if "/shops/9/" in req.url:
                    values = [2**53 - 1, 7, 2**53 - 1, 10**15, 65*10**13, 25*10**13, 6500, 2500]
                facts = [dict(key=k, value=v) for k, v in zip(COLUMNS[1:], values)]
                days = [dict(date="2026-06-%02d" % n, fallback="", facts=facts)
                        for n in range(8, 16)]
                if "/shops/9/" in req.url:
                    days[-2]["facts"] = [dict(facts[0], value=2**53 - 2), *facts[1:]]
                return route.fulfill(json=dict(success=True, data=dict(
                    shopId=int(req.url.split("/")[-3]), date="2026-06-15", simulated=True, days=days,
                    cutoff="2026-06-16T08:00:00+08:00")))
            self.assertIn(req.url, (demo + "question", "https://shop.invalid/merchant/shops/7/analysis/question",
                                   "https://shop.invalid/merchant/shops/8/analysis/question"))
            self.assertEqual(req.method, "POST")
            self.assertEqual(req.headers["authorization"], "Bearer " + (session if req.url.startswith(demo) else "dummy"))
            calls.append(req.post_data_json)
            if status == 0:
                pending.append(route)
                return
            return route.fulfill(status=status, json=dict(success=status == 200, data=result))

        page.route("**/*", intercept)
        page.goto(demo + "#session=" + session, wait_until="networkidle")
        self.assertEqual(page.url, demo)
        self.assertEqual(page.locator("#token").count(), 0)

        def submit(q):
            page.fill("#query", q)
            page.click("#send")

        submit("最近三天净收款怎么样")
        self.assertEqual(calls, [])
        page.check("#ai")
        submit("手机号码")
        self.assertEqual(calls, [])
        submit("哪天最高")
        page.wait_for_selector("#conversation :text('DeepSeek 理解')")
        self.assertEqual(calls, [dict(question="哪天最高", previous=dict(result, operation="trend"))])
        self.assertIn("06/13", page.inner_text("#answer"))
        status = 429
        submit("那退款呢")
        page.wait_for_selector("#conversation :text('已用本地规则')")
        self.assertIn("7 笔", page.inner_text("#answer"))
        status = 400
        submit("净核销")
        page.wait_for_selector("#chatStatus:has-text('未加入记录')")
        self.assertNotIn("净核销", page.inner_text("#conversation"))
        status = 0
        for reset in ("#cancel", "#clear", "#day"):
            before = page.inner_text("#conversation")
            page.check("#ai")
            with page.expect_request("**/question"):
                submit("净收款")
            if reset == "#day":
                page.select_option(reset, index=2)
            else:
                page.click(reset)
            pending.pop().fulfill(json=dict(success=True, data=result))
            page.wait_for_function("!document.getElementById('query').readOnly")
            if reset == "#cancel":
                self.assertEqual(page.inner_text("#conversation"), before)
            else:
                self.assertEqual(page.inner_text("#conversation"), "")
                self.assertFalse(page.is_checked("#ai"))

        page.goto(gateway, wait_until="networkidle")
        self.assertFalse(page.is_visible("#ai"))
        def connect(shop_id):
            page.click("#open")
            page.fill("#shopid", shop_id)
            page.fill("#end", "2026-06-15")
            page.fill("#token", "dummy")
            page.click("#auth .primary")
            page.wait_for_selector("#ai")

        connect("7")
        submit("昨天净收款多少")
        self.assertIn("100.00", page.inner_text("#answer"))
        page.check("#ai")
        with page.expect_request("**/question"):
            submit("哪天最高")
        connect("8")
        pending.pop().fulfill(json=dict(success=True, data=result))
        self.assertEqual(page.inner_text("#conversation"), "")
        self.assertFalse(page.is_checked("#ai"))

        # A late failure for a previous selection must not clear the new view.
        with page.expect_request("**/analysis"):
            page.click("#analyze")
        page.select_option("#day", index=1)
        page.select_option("#day", index=7)
        with page.expect_response("**/analysis"):
            pending.pop().fulfill(status=503, json=dict(success=False))
        submit("昨天净收款多少")
        self.assertIn("100.00", page.inner_text("#answer"))
        page.check("#ai")
        status = 403
        submit("净收款")
        page.wait_for_selector("#notice:has-text('请重新连接')")
        self.assertEqual(page.inner_text("#conversation"), "")
        self.assertEqual(page.input_value("#token"), "")
        self.assertTrue(page.is_disabled("#download"))

        page.set_viewport_size(dict(width=320, height=812))
        connect("9")
        self.assertIn("90,071,992,547,409.91", page.inner_text("#cards"))
        self.assertIn("↑ <0.1%", page.inner_text("#cards"))
        self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
        self.assertTrue(page.evaluate("Array.from(document.querySelectorAll('#chart text')).every(t => t.getBBox().x >= 0)"))
        page.click("#disconnect")
        self.assertNotIn("90,071,992,547,409.91", page.inner_text("#cards"))

    def test_mobile(self):
        page = self.open_desk(375, True)
        page.locator("#examples button").first.tap()
        self.assertIn("近三天", page.inner_text("#answer"))
        page.locator("#examples button").first.tap()
        self.assertIn("06/13", page.inner_text("#answer"))
        page.get_by_role("button", name=re.compile(r"^核销率\s")).tap()
        self.assertEqual(page.get_by_label("趋势指标").input_value(), "redeem_bps")
        page.get_by_role("button", name="较上周同日").tap()
        for field, value in [("单券售价", "50"), ("单券成本", "30"), ("平台费率", "10"),
                             ("固定成本", "100"), ("目标利润率", "20")]:
            page.get_by_label(re.compile("^" + field)).fill(value)
        results = page.locator("#results")
        # 扣费后向下取整。4286 分仅剩 857 分利润，未达 20%。
        for text in ["15.00", "33.34", "7 张", "42.87"]:
            self.assertIn(text, results.inner_text())
        page.get_by_label(re.compile("^平台费率")).fill("100")
        self.assertIn("不可达", results.inner_text())
        self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
