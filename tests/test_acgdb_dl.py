"""acgdb.de 目录串行下载（acgdb_dl.py / /acg）的单元测试。

覆盖：解析纯函数（URL/路径规范化、命令子命令两形、标签、落盘路径）、
acgdb_tasks 表状态机（TaskDomain v27）、Cloudflare cookie 存取与
CDP 清关编排、OpenList API（分页列目录/递归展开/错误面）、Range 续传
下载 + 大小/hash 对账、worker 串行流程与命令入口。不联网；HTTP 用
本机临时 server / mock，DB 落在进程级临时目录，退出回收。

运行方式（项目根目录）：
    .venv/bin/python -m unittest tests.test_acgdb_dl -v
"""
import asyncio
import atexit
import hashlib
import httpx
import json
import os
import shutil
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

_TMP = tempfile.mkdtemp(prefix="tg_userbot_acgdb_test_")
atexit.register(shutil.rmtree, _TMP, ignore_errors=True)
os.environ["TG_SAVE_FOLDER"] = _TMP

from tg_userbot import acgdb_dl  # noqa: E402
from tg_userbot import config  # noqa: E402
from tg_userbot import runtime_db  # noqa: E402


# ============================================================
# 解析纯函数
# ============================================================
class ParseAcgdbRefTest(unittest.TestCase):
    def test_url_forms(self):
        for raw in (
                "https://acgdb.de/3D/avharu/2026/2026-06",
                "https://acgdb.de/3D/avharu/2026/2026-06/",
                "http://www.acgdb.de/3D/avharu/2026/2026-06/?x=1#frag",
                "acgdb.de/3D/avharu/2026/2026-06",
                "/3D/avharu/2026/2026-06",
                "  https://acgdb.de/3D/avharu/2026/2026-06  "):
            self.assertEqual(acgdb_dl.parse_acgdb_ref(raw),
                             "/3D/avharu/2026/2026-06", raw)

    def test_percent_decoded(self):
        self.assertEqual(
            acgdb_dl.parse_acgdb_ref(
                "https://acgdb.de/3D/2026/Asuna%20Karin%20Rabbit%20Hole"),
            "/3D/2026/Asuna Karin Rabbit Hole")

    def test_rejects(self):
        for bad in ("", None, "https://example.com/3D/x", "https://acgdb.de/",
                    "https://acgdb.de", "/", "/a/../b",
                    "https://acgdb.de/a/../b", "just words", "/a/%2e%2e/b"):
            self.assertIsNone(acgdb_dl.parse_acgdb_ref(bad), bad)


class IsAcgCommandTest(unittest.TestCase):
    def test_matches(self):
        for ok in ("/acg", "/acg ", "/acg https://acgdb.de/3D/x",
                   "/acg_retry 5", "/acg retry all", "/ACG stop",
                   "/acg_login"):
            self.assertTrue(acgdb_dl.is_acg_command(ok), ok)

    def test_rejects(self):
        for bad in ("/acgfoo", "/acgx", "/asmr", "/bili"):
            self.assertFalse(acgdb_dl.is_acg_command(bad), bad)


class ParseAcgCommandTest(unittest.TestCase):
    def test_status_forms(self):
        self.assertEqual(acgdb_dl.parse_acg_command("/acg"), ("status", None))
        self.assertEqual(acgdb_dl.parse_acg_command("/acg   "),
                         ("status", None))

    def test_space_and_underscore_equivalent(self):
        for space, under, want in (
                ("/acg stop", "/acg_stop", ("stop", None)),
                ("/acg start", "/acg_start", ("start", None)),
                ("/acg login", "/acg_login", ("login", None)),
                ("/acg retry all", "/acg_retry all", ("retry", "all")),
                ("/acg retry 5", "/acg_retry 5", ("retry", "5")),
                ("/acg del 5", "/acg_del 5", ("del", "5")),
                ("/acg parallel", "/acg_parallel", ("parallel", None)),
                ("/acg parallel 3", "/acg_parallel 3", ("parallel", "3"))):
            self.assertEqual(acgdb_dl.parse_acg_command(space), want, space)
            self.assertEqual(acgdb_dl.parse_acg_command(under), want, under)

    def test_enqueue(self):
        self.assertEqual(
            acgdb_dl.parse_acg_command(
                "/acg https://acgdb.de/3D/avharu/2026/2026-06"),
            ("enqueue", "https://acgdb.de/3D/avharu/2026/2026-06"))


class PathHelpersTest(unittest.TestCase):
    def test_label_for(self):
        self.assertEqual(
            acgdb_dl.label_for("/3D/avharu/2026/2026-06"),
            "3D/avharu/2026/2026-06")

    def test_dest_dir_sanitized(self):
        with mock.patch.object(config, "ACGDB_LOCAL_DIR", "/tmp/acg-test"):
            d = acgdb_dl.dest_dir_for("/3D/a:b/2026-06")
        self.assertEqual(d, "/tmp/acg-test/3D/a_b/2026-06")

    def test_rel_path_sanitized(self):
        self.assertEqual(
            acgdb_dl.rel_parts_for("Asuna Karin/第1集:01.mp4"),
            ["Asuna Karin", "第1集_01.mp4"])


# ============================================================
# acgdb_tasks 表（TaskDomain）
# ============================================================
class _AcgdbDbTestCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="acgdb_db_", dir=_TMP)
        self.path = os.path.join(self.dir, "tg_userbot.db")
        self._p = mock.patch.object(config, "RUNTIME_DB_FILE", self.path)
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        acgdb_dl._PAUSED["paused"] = False
        acgdb_dl._WORKER.running = {}
        acgdb_dl._WORKER._stop = False
        acgdb_dl._WORKER._stop_flag = False

    def enqueue(self, path="/3D/avharu/2026/2026-06", **kw):
        return acgdb_dl.runtime_db.ACGDB_TASKS.enqueue(
            path, label=kw.get("label", acgdb_dl.label_for(path)))


class AcgdbDbTest(_AcgdbDbTestCase):
    def test_enqueue_dedupes_and_claim_lease(self):
        self.assertTrue(self.enqueue())
        self.assertFalse(self.enqueue())
        d = runtime_db.ACGDB_TASKS
        task = d.claim_next(now=1000)
        self.assertEqual(task["path"], "/3D/avharu/2026/2026-06")
        self.assertEqual(task["status"], "PROCESSING")
        self.assertGreater(task["lease_until"], 1000)
        self.assertIsNone(d.claim_next(now=1000))

    def test_update_complete_and_delete(self):
        self.enqueue()
        d = runtime_db.ACGDB_TASKS
        d.update("/3D/avharu/2026/2026-06", total_files=3, size_bytes=300)
        d.claim_next(now=1000)
        d.update("/3D/avharu/2026/2026-06", done_files=2)
        got = d.get("/3D/avharu/2026/2026-06")
        self.assertEqual((got["total_files"], got["done_files"],
                          got["size_bytes"]), (3, 2, 300))
        d.complete("/3D/avharu/2026/2026-06", total_files=3, done_files=3)
        got = d.get("/3D/avharu/2026/2026-06")
        self.assertEqual(got["status"], "DONE")
        self.assertIsNone(got["error"])
        d.delete(got["id"])
        self.assertIsNone(d.get("/3D/avharu/2026/2026-06"))

    def test_fail_backoff_to_failed_then_retry(self):
        self.enqueue()
        d = runtime_db.ACGDB_TASKS
        st = d.fail("/3D/avharu/2026/2026-06", "网络", max_attempts=2,
                    delay_seconds=60, now=1000)
        self.assertEqual(st, "PENDING")
        self.assertIsNone(d.claim_next(now=1000))
        self.assertIsNotNone(d.claim_next(now=1061))
        st = d.fail("/3D/avharu/2026/2026-06", "网络", max_attempts=2,
                    delay_seconds=60, now=2000)
        self.assertEqual(st, "FAILED")
        self.assertEqual(d.retry("/3D/avharu/2026/2026-06"), 1)
        self.assertEqual(d.claim_next(now=2000)["attempts"], 0)

    def test_retry_by_id_release_and_recover(self):
        self.enqueue("/a")
        self.enqueue("/b")
        d = runtime_db.ACGDB_TASKS
        d.claim_next(now=1000)
        row = d.get("/b")
        b_id = row["id"]
        d.fail("/b", "err", max_attempts=1, now=1000)
        self.assertEqual(d.retry_by_id(b_id), 1)
        self.assertEqual(d.get("/b")["status"], "PENDING")
        row = d.claim_next(now=1000)
        self.assertEqual(row["path"], "/b")
        self.assertTrue(d.release("/b", now=1000))
        self.assertEqual(d.get("/b")["status"], "PENDING")
        self.assertIsNotNone(d.claim_next(now=1000))
        # /a（首轮领取）/ b（重领）都在 PROCESSING：过期恢复全部放回
        self.assertEqual(d.recover_expired(now=99999), 2)
        self.assertEqual(d.get("/b")["status"], "PENDING")
        self.assertEqual(d.get("/a")["status"], "PENDING")

    def test_renew_lease(self):
        self.enqueue()
        d = runtime_db.ACGDB_TASKS
        self.assertFalse(d.renew_lease("/3D/avharu/2026/2026-06", now=1))
        d.claim_next(now=1000)
        self.assertTrue(d.renew_lease("/3D/avharu/2026/2026-06", now=2000))
        self.assertGreaterEqual(
            d.get("/3D/avharu/2026/2026-06")["lease_until"], 2900)

    def test_schema_v27_recorded(self):
        row = runtime_db._read(lambda c: runtime_db._execute(
            c, "SELECT value FROM schema_meta WHERE key='schema_version'"
        ).fetchone(), "查版本")
        self.assertGreaterEqual(int(row["value"]), 27)
        self.assertEqual(int(row["value"]),
                         int(config.RUNTIME_DB_SCHEMA_VERSION))




# ============================================================
# Cloudflare cookie 存取 / 挑战页判定
# ============================================================
class CfCookieTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="acgdb_cookie_", dir=_TMP)
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.path = os.path.join(self.dir, "acgdb_session.json")
        self._p = mock.patch.object(config, "ACGDB_SESSION_FILE", self.path)
        self._p.start()
        self.addCleanup(self._p.stop)

    def test_save_and_load_roundtrip_mode_600(self):
        acgdb_dl.save_cf_cookie("CFTOKEN123", saved_at=1234)
        self.assertEqual(acgdb_dl.load_cf_cookie(), "CFTOKEN123")
        with open(self.path, encoding="utf-8") as f:
            data = json.load(f)
        self.assertEqual(data["cookie"], "CFTOKEN123")
        self.assertEqual(data["saved_at"], 1234)
        self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o600)

    def test_save_and_load_ua(self):
        acgdb_dl.save_cf_cookie("CFTOKEN123", saved_at=1234,
                                ua="UA-Chrome-159")
        self.assertEqual(acgdb_dl.load_cf_cookie(), "CFTOKEN123")
        self.assertEqual(acgdb_dl.load_cf_ua(), "UA-Chrome-159")
        acgdb_dl.save_cf_cookie("CFTOKEN123", saved_at=1234)
        self.assertIsNone(acgdb_dl.load_cf_ua())

    def test_load_missing_or_corrupt_returns_none(self):
        self.assertIsNone(acgdb_dl.load_cf_cookie())
        with open(self.path, "w", encoding="utf-8") as f:
            f.write("{not-json")
        self.assertIsNone(acgdb_dl.load_cf_cookie())
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump({"cookie": ""}, f)
        self.assertIsNone(acgdb_dl.load_cf_cookie())

    def test_extract_cf_cookie_filters_domain(self):
        cookies = [
            {"name": "cf_clearance", "domain": ".other.com", "value": "X"},
            {"name": "_ga", "domain": ".acgdb.de", "value": "Y"},
            {"name": "cf_clearance", "domain": ".acgdb.de", "value": "OK"},
        ]
        self.assertEqual(acgdb_dl.extract_cf_cookie(cookies), "OK")
        self.assertIsNone(acgdb_dl.extract_cf_cookie(cookies[:2]))
        self.assertIsNone(acgdb_dl.extract_cf_cookie(None))

    def test_challenge_page_detection(self):
        self.assertTrue(acgdb_dl.is_cf_challenge("Just a moment...", ""))
        self.assertTrue(acgdb_dl.is_cf_challenge("请稍候…", ""))
        self.assertTrue(acgdb_dl.is_cf_challenge(
            "acgdb.de", "正在进行安全验证 请验证您是真人"))
        self.assertFalse(acgdb_dl.is_cf_challenge(
            "2026-06 | ACG Database", "Asuna Karin Rabbit Hole"))


# ============================================================
# OpenList API（mock httpx，不联网）
# ============================================================
class _FakeResp:
    def __init__(self, status_code=200, json_data=None, text=None,
                 headers=None):
        self.status_code = status_code
        self._json = json_data
        self._text = (text if text is not None
                      else json.dumps(json_data if json_data is not None
                                      else {}))
        self.headers = headers or {"content-type": "application/json"}

    @property
    def text(self):
        return self._text

    def json(self):
        if self._json is None:
            raise ValueError("not json")
        return self._json


class _FakeHttpxClient:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
        self.init_kwargs = None
        self.got_kwargs = None

    def factory(self, **kwargs):
        self.init_kwargs = kwargs
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def post(self, url, json=None, **kw):
        self.calls.append((url, json, kw))
        r = self.responses.pop(0)
        if isinstance(r, BaseException):
            raise r
        return r


class ApiPostTest(unittest.TestCase):
    def test_success_pins_proxy_and_sends_cookie(self):
        fake = _FakeHttpxClient([_FakeResp(json_data={
            "code": 200, "message": "success", "data": {"content": [1]}})])
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory):
            data = acgdb_dl.api_post_blocking(
                "/api/fs/list", {"path": "/x", "password": ""},
                referer_path="/x", cookie="CFTOKEN")
        self.assertEqual(data, {"content": [1]})
        self.assertEqual(fake.init_kwargs.get("proxy"), config.ACGDB_PROXY)
        self.assertIs(fake.init_kwargs.get("trust_env"), False)
        self.assertEqual(
            fake.init_kwargs["headers"]["Cookie"], "cf_clearance=CFTOKEN")
        self.assertIn(config.ACGDB_BASE, fake.init_kwargs["headers"]["Referer"])
        self.assertEqual(fake.calls[0][0],
                         config.ACGDB_BASE + "/api/fs/list")
        self.assertEqual(fake.calls[0][1]["path"], "/x")

    def test_non_ascii_referer_path_is_percent_encoded(self):
        """2026-12-22 实发：2026-05 目录含日文/中文路径（Napoleon 前後腰振り…），
        把原始非 ASCII 路径塞进 Referer 头 → httpx 构造 headers 时
        UnicodeEncodeError（ascii codec），任务连续退避失败。Referer
        必须 percent-encode 成 ASCII。"""
        fake = _FakeHttpxClient([_FakeResp(json_data={
            "code": 200, "message": "success", "data": {}})])
        path = ("/3D/avharu/2026/2026-05/"
                "Napoleon 前後腰振りBass Knight/"
                "ファイル 1.mp4")
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory):
            acgdb_dl.api_post_blocking(
                "/api/fs/get", {"path": path}, referer_path=path,
                cookie="C")
        ref = fake.init_kwargs["headers"]["Referer"]
        ref.encode("ascii")   # 必须是 ASCII，否则 httpx 直接 UnicodeEncodeError
        self.assertIn("Napoleon%20", ref)
        self.assertIn("%E5%89%8D%E5%BE%8C", ref)
        self.assertNotIn("前後", ref)
        # 中文目录名/空格同样编码
        h = acgdb_dl._api_headers("/a b/中文.mp4", None)
        h["Referer"].encode("ascii")
        self.assertIn("a%20b", h["Referer"])
        self.assertTrue(h["Referer"].startswith("https://acgdb.de/"))

    def test_uses_saved_browser_ua_from_session_file(self):
        """cf_clearance 绑定浏览器 UA：API 请求必须用取 cookie 时的
        Chrome UA（配置默认值会随 Chrome 更新过期）。"""
        self_dir = tempfile.mkdtemp(prefix="acgdb_ua_", dir=_TMP)
        self.addCleanup(shutil.rmtree, self_dir, ignore_errors=True)
        sp = os.path.join(self_dir, "session.json")
        with mock.patch.object(config, "ACGDB_SESSION_FILE", sp):
            acgdb_dl.save_cf_cookie("C", ua="Mozilla/5.0 Chrome/159.0.0.0")
            fake = _FakeHttpxClient([_FakeResp(json_data={
                "code": 200, "message": "success", "data": {}})])
            with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory):
                acgdb_dl.api_post_blocking("/api/fs/list", {}, cookie="C")
        self.assertEqual(fake.init_kwargs["headers"]["User-Agent"],
                         "Mozilla/5.0 Chrome/159.0.0.0")
        self.assertEqual(fake.init_kwargs["headers"]["Cookie"],
                         "cf_clearance=C")

    def test_transient_disconnect_retries_and_succeeds(self):
        """2026-12-23 实发：fs/get 偶发 RemoteProtocolError: Server
        disconnected without sending a response.；单次网络抖动不应让整个
        目录任务失败，api_post 内部应退避重试。"""
        fake = _FakeHttpxClient([
            httpx.RemoteProtocolError(
                "Server disconnected without sending a response."),
            _FakeResp(json_data={"code": 200, "message": "success",
                                 "data": {"raw_url": "https://x"}})])
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory), \
             mock.patch.object(acgdb_dl, "_API_RETRY_SLEEP", 0):
            data = acgdb_dl.api_post_blocking("/api/fs/get", {}, cookie="C")
        self.assertEqual(data, {"raw_url": "https://x"})
        self.assertEqual(len(fake.calls), 2)

    def test_transient_disconnect_exhausted_raises_runtime(self):
        fake = _FakeHttpxClient([
            httpx.RemoteProtocolError("Server disconnected"),
            httpx.RemoteProtocolError("Server disconnected")])
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory), \
             mock.patch.object(acgdb_dl, "_API_RETRY_SLEEP", 0), \
             mock.patch.object(config, "ACGDB_API_RETRY", 2):
            with self.assertRaises(RuntimeError) as cm:
                acgdb_dl.api_post_blocking("/api/fs/get", {}, cookie="C")
        self.assertIn("API 请求失败", str(cm.exception))
        self.assertIn("RemoteProtocolError", str(cm.exception))
        self.assertEqual(len(fake.calls), 2)

    def test_403_html_is_not_retried(self):
        fake = _FakeHttpxClient([_FakeResp(
            status_code=403, text="<title>Just a moment...</title>",
            headers={"content-type": "text/html"})])
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory), \
             mock.patch.object(acgdb_dl, "_API_RETRY_SLEEP", 0):
            with self.assertRaises(acgdb_dl.CfBlockedError):
                acgdb_dl.api_post_blocking("/api/fs/list", {}, cookie="C")
        self.assertEqual(len(fake.calls), 1)

    def test_403_html_raises_cf_blocked(self):
        fake = _FakeHttpxClient([_FakeResp(
            status_code=403, text="<!DOCTYPE html><title>Just a moment...</title>",
            headers={"content-type": "text/html"})])
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory):
            with self.assertRaises(acgdb_dl.CfBlockedError):
                acgdb_dl.api_post_blocking("/api/fs/list", {}, cookie="C")

    def test_200_html_raises_cf_blocked(self):
        fake = _FakeHttpxClient([_FakeResp(
            status_code=200, text="<html>请稍候… 安全验证</html>",
            headers={"content-type": "text/html"})])
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory):
            with self.assertRaises(acgdb_dl.CfBlockedError):
                acgdb_dl.api_post_blocking("/api/fs/list", {}, cookie="C")

    def test_business_error_raises_api_error(self):
        fake = _FakeHttpxClient([_FakeResp(json_data={
            "code": 404, "message": "object not found", "data": None})])
        with mock.patch.object(acgdb_dl.httpx, "Client", fake.factory):
            with self.assertRaises(acgdb_dl.ApiError) as cm:
                acgdb_dl.api_post_blocking("/api/fs/list", {}, cookie="C")
        self.assertIn("object not found", str(cm.exception))


class ListTreeTest(unittest.TestCase):
    def test_recursive_pagination_and_hashes(self):
        # 根 3 个目录，per_page=2 → 必须翻两页；子目录递归；文件带 hash
        pages = {
            ("/root", 1): {"total": 3, "content": [
                {"name": "A", "is_dir": True, "size": 0},
                {"name": "B", "is_dir": True, "size": 0}]},
            ("/root", 2): {"total": 3, "content": [
                {"name": "C", "is_dir": True, "size": 0}]},
            ("/root/A", 1): {"total": 2, "content": [
                {"name": "f1.mp4", "is_dir": False, "size": 100,
                 "hash_info": {"sha256": "aa", "md5": "bb"}},
                {"name": "sub", "is_dir": True, "size": 0}]},
            ("/root/A/sub", 1): {"total": 1, "content": [
                {"name": "f2.mp4", "is_dir": False, "size": 50,
                 "hash_info": {}}]},
            ("/root/B", 1): {"total": 1, "content": [
                {"name": "f3.mp4", "is_dir": False, "size": 70}]},
            ("/root/C", 1): {"total": 1, "content": [
                {"name": "f4.mp4", "is_dir": False, "size": 30}]},
        }
        seen = []

        def fake_api(endpoint, payload, referer_path="/", cookie=None):
            self.assertEqual(endpoint, "/api/fs/list")
            key = (payload["path"], payload["page"])
            seen.append(key)
            return pages[key]

        with mock.patch.object(config, "ACGDB_PAGE_SIZE", 2), \
             mock.patch.object(acgdb_dl, "api_post_blocking",
                               side_effect=fake_api):
            files = acgdb_dl.list_tree_blocking("/root")
        self.assertEqual([f["path"] for f in files], [
            "/root/A/f1.mp4", "/root/A/sub/f2.mp4",
            "/root/B/f3.mp4", "/root/C/f4.mp4"])
        self.assertEqual([f["size"] for f in files], [100, 50, 70, 30])
        self.assertEqual(files[0]["hash_info"], {"sha256": "aa", "md5": "bb"})
        self.assertIn(("/root", 2), seen)
        self.assertIn(("/root/A/sub", 1), seen)

    def test_empty_dir_returns_empty(self):
        with mock.patch.object(acgdb_dl, "api_post_blocking",
                               return_value={"total": 0, "content": []}):
            self.assertEqual(acgdb_dl.list_tree_blocking("/empty"), [])

    def test_get_raw_url_blocking(self):
        calls = []

        def fake_api(endpoint, payload, referer_path="/", cookie=None):
            calls.append((endpoint, payload))
            return {"raw_url": "https://proxy.acgdb.de/x?sign=v2",
                    "hash_info": {"sha256": "abc"}}

        with mock.patch.object(acgdb_dl, "api_post_blocking",
                               side_effect=fake_api):
            raw, hi = acgdb_dl.get_raw_url_blocking("/root/a.mp4")
        self.assertEqual(raw, "https://proxy.acgdb.de/x?sign=v2")
        self.assertEqual(hi, {"sha256": "abc"})
        self.assertEqual(calls[0][0], "/api/fs/get")
        self.assertEqual(calls[0][1]["path"], "/root/a.mp4")

    def test_get_raw_url_missing_raises(self):
        with mock.patch.object(acgdb_dl, "api_post_blocking",
                               return_value={"is_dir": True}):
            with self.assertRaises(acgdb_dl.ApiError):
                acgdb_dl.get_raw_url_blocking("/root/dir")


# ============================================================
# 下载：Range 续传 / 流速看门狗 / 签名失效 / 大小与 hash 对账
# ============================================================
class _RangeHandler(BaseHTTPRequestHandler):
    DATA = bytes(range(256)) * 4096  # 1 MiB（>512KB 分块，断连前已落盘）
    ranges = []
    stall_mode = {"on": False}
    drop_first = {"armed": False, "dropped": False, "ranges": []}
    flaky = {"remaining": 0, "hits": 0}
    ratelimit = {"remaining": 0, "hits": 0, "retry_after": None}

    def log_message(self, *a):
        pass

    def do_GET(self):
        if self.path == "/sign-expired":
            body = b"Invalid sign: ip mismatch"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/forbidden":
            self.send_response(403)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            return
        if self.path == "/notfound":
            self.send_response(404)
            self.end_headers()
            return
        if self.path == "/data":
            rng = self.headers.get("Range")
            type(self).ranges.append(rng)
            self._send_data(rng)
            return
        if self.path == "/ratelimit":
            st = type(self).ratelimit
            st["hits"] += 1
            if st["remaining"] > 0:
                st["remaining"] -= 1
                self.send_response(429)
                if st.get("retry_after") is not None:
                    self.send_header("Retry-After", str(st["retry_after"]))
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self._send_data(self.headers.get("Range"))
            return
        if self.path == "/flaky403":
            st = type(self).flaky
            st["hits"] += 1
            if st["remaining"] > 0:
                st["remaining"] -= 1
                self.send_response(403)
                self.send_header("Content-Type", "application/octet-stream")
                self.end_headers()
                return
            rng = self.headers.get("Range")
            type(self).ranges.append(rng)
            self._send_data(rng)
            return
        if self.path == "/drop":
            # 模拟代理/远端中途掐断：首次响应声明完整 Content-Length，
            # 只写 500 字节就断连接（httpx 抛 RemoteProtocolError）。
            rng = self.headers.get("Range")
            st = type(self).drop_first
            st["ranges"].append(rng)
            if st["armed"] and not st["dropped"] and not rng:
                st["dropped"] = True
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(self.DATA)))
                self.end_headers()
                self.wfile.write(self.DATA[:700000])
                self.wfile.flush()
                self.close_connection = True
                try:
                    self.connection.close()
                except OSError:
                    pass
                return
            self._send_data(rng)
            return
        self.send_response(404)
        self.end_headers()

    def _send_data(self, rng):
        if rng and rng.startswith("bytes="):
            start = int(rng[6:].split("-")[0])
            if start >= len(self.DATA):
                self.send_response(416)
                self.end_headers()
                return
            chunk = self.DATA[start:]
            self.send_response(206)
            self.send_header(
                "Content-Range",
                f"bytes {start}-{len(self.DATA) - 1}/{len(self.DATA)}")
        else:
            chunk = self.DATA
            self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(chunk)))
        self.end_headers()
        self.wfile.write(chunk)


class DownloadTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _RangeHandler.ranges = []
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), _RangeHandler)
        cls.base = f"http://127.0.0.1:{cls.srv.server_address[1]}"
        cls.th = threading.Thread(target=cls.srv.serve_forever, daemon=True)
        cls.th.start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="acgdb_dl_", dir=_TMP)
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self._p = mock.patch.object(config, "ACGDB_PROXY", "")
        self._p.start()
        self.addCleanup(self._p.stop)
        _RangeHandler.ranges = []
        _RangeHandler.drop_first = {"armed": False, "dropped": False,
                                    "ranges": []}
        _RangeHandler.flaky = {"remaining": 0, "hits": 0}
        _RangeHandler.ratelimit = {"remaining": 0, "hits": 0,
                                   "retry_after": None}

    def test_download_once_full_then_resume(self):
        part = os.path.join(self.dir, "a.part")
        acgdb_dl._download_once(self.base + "/data", part)
        with open(part, "rb") as f:
            self.assertEqual(f.read(), _RangeHandler.DATA)
        # 截断 100 字节模拟中断 → 再跑必须带 Range 续传且补齐
        with open(part, "r+b") as f:
            f.truncate(100)
        seen = []
        acgdb_dl._download_once(self.base + "/data", part,
                                on_position=lambda pos: seen.append(pos))
        with open(part, "rb") as f:
            self.assertEqual(f.read(), _RangeHandler.DATA)
        self.assertIn("bytes=100-", _RangeHandler.ranges)
        # on_position 报「文件当前已写到的绝对位置」（续传从 2048 收尾）
        self.assertEqual(seen[-1], len(_RangeHandler.DATA))

    def test_download_once_invalid_sign_raises_specific_error(self):
        part = os.path.join(self.dir, "b.part")
        with self.assertRaises(acgdb_dl.SignExpiredError):
            acgdb_dl._download_once(self.base + "/sign-expired", part)
        # 403 是 CDN 节点偶发空 body 拒绝（690666.xyz），不是签名失效
        # （Invalid sign 是 200 text/html）——不能当 SignExpired 触发重取签名
        with self.assertRaises(acgdb_dl.DownloadRejectedError) as cm403:
            acgdb_dl._download_once(self.base + "/forbidden", part)
        self.assertNotIsInstance(cm403.exception, acgdb_dl.SignExpiredError)
        with self.assertRaises(RuntimeError) as cm:
            acgdb_dl._download_once(self.base + "/notfound", part)
        self.assertNotIsInstance(cm.exception, acgdb_dl.SignExpiredError)

    def test_hash_helpers(self):
        data = _RangeHandler.DATA
        p = os.path.join(self.dir, "h.bin")
        with open(p, "wb") as f:
            f.write(data)
        sha = hashlib.sha256(data).hexdigest()
        md5 = hashlib.md5(data).hexdigest()
        self.assertEqual(acgdb_dl.pick_hash({"md5": md5, "sha256": sha}),
                         ("sha256", sha))
        self.assertEqual(acgdb_dl.pick_hash({"md5": md5}), ("md5", md5))
        self.assertIsNone(acgdb_dl.pick_hash({}))
        self.assertIsNone(acgdb_dl.pick_hash({"md5": "not-a-hash"}))
        acgdb_dl.verify_hash_or_raise(p, {"sha256": sha})
        with self.assertRaises(acgdb_dl.HashMismatchError):
            acgdb_dl.verify_hash_or_raise(p, {"sha256": "0" * 64})
        self.assertFalse(os.path.exists(p), "hash 不符应删掉坏文件")

    def test_download_file_blocking_verify_and_rename(self):
        dest = os.path.join(self.dir, "v", "a.mp4")
        sha = hashlib.sha256(_RangeHandler.DATA).hexdigest()
        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/data", {"sha256": sha})):
            size = acgdb_dl.download_file_blocking(
                "/root/a.mp4", dest, len(_RangeHandler.DATA),
                {"sha256": sha}, on_position=lambda p: None)
        self.assertEqual(size, len(_RangeHandler.DATA))
        with open(dest, "rb") as f:
            self.assertEqual(f.read(), _RangeHandler.DATA)
        self.assertFalse(os.path.exists(dest + ".part"))

    def test_download_file_blocking_sign_refresh(self):
        dest = os.path.join(self.dir, "s", "a.mp4")
        calls = []

        def fake_get(path, cookie=None):
            calls.append(path)
            url = (self.base + "/sign-expired" if len(calls) == 1
                   else self.base + "/data")
            return url, {}

        with mock.patch.object(acgdb_dl, "get_raw_url_blocking",
                               side_effect=fake_get), \
             mock.patch.object(acgdb_dl, "_SIGN_RETRY_SLEEP", 0):
            size = acgdb_dl.download_file_blocking(
                "/root/a.mp4", dest, len(_RangeHandler.DATA), {},
                on_position=lambda p: None)
        self.assertEqual(size, len(_RangeHandler.DATA))
        self.assertEqual(len(calls), 2, "签名失效应重新 fs/get 一次")
        self.assertTrue(os.path.isfile(dest))

    def test_download_file_blocking_transient_drop_resumes_with_range(self):
        """2026-12-22 实发：下载 300MB 文件时代理/远端中途掐断连接
        （RemoteProtocolError: peer closed connection...），此前直接算任务
        失败、5 次后整任务 FAILED（2026-03 目录反复失败）。应在单文件内
        自动重试并从 .part 断点 Range 续传。"""
        dest = os.path.join(self.dir, "drop", "a.mp4")
        _RangeHandler.drop_first = {"armed": True, "dropped": False,
                                    "ranges": []}
        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/drop", {})), \
             mock.patch.object(acgdb_dl, "_FILE_RETRY_SLEEP", 0), \
             mock.patch.object(acgdb_dl, "_SIGN_RETRY_SLEEP", 0):
            size = acgdb_dl.download_file_blocking(
                "/root/a.mp4", dest, len(_RangeHandler.DATA), {},
                on_position=lambda p: None)
        self.assertEqual(size, len(_RangeHandler.DATA))
        with open(dest, "rb") as f:
            self.assertEqual(f.read(), _RangeHandler.DATA)
        self.assertFalse(os.path.exists(dest + ".part"))
        st = _RangeHandler.drop_first
        self.assertTrue(st["dropped"])
        self.assertEqual(len(st["ranges"]), 2, "断连后必须自动重试一次")
        self.assertIsNone(st["ranges"][0])
        self.assertTrue((st["ranges"][1] or "").startswith("bytes="),
                        st["ranges"])
        self.assertGreater(int(st["ranges"][1][6:].split("-")[0]), 0)

    def test_download_file_blocking_transient_zero_progress_limit(self):
        """连续无进展的瞬时错误不能无限重试：达到上限抛给任务层。"""
        import httpx
        dest = os.path.join(self.dir, "lim", "a.mp4")

        def boom(*a, **k):
            raise httpx.RemoteProtocolError("peer closed connection")

        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/data", {})), \
             mock.patch.object(acgdb_dl, "_download_once", side_effect=boom), \
             mock.patch.object(acgdb_dl, "_FILE_RETRY_SLEEP", 0), \
             mock.patch.object(config, "ACGDB_FILE_RETRY_LIMIT", 3), \
             mock.patch.object(acgdb_dl, "get_raw_url_blocking",
                               return_value=(self.base + "/data", {})) as get:
            with self.assertRaises(Exception):
                acgdb_dl.download_file_blocking(
                    "/root/a.mp4", dest, 2048, {},
                    on_position=lambda p: None)
        self.assertLessEqual(get.call_count, 2)

    def test_download_file_blocking_403_retries_same_url_then_succeeds(self):
        """2026-12-22 实测：最终 CDN 节点 690666.xyz 约 1/5 概率返回
        HTTP 403 空 body（server: cloudflare，非签名失效）。应保留同一
        签名直链按瞬时错误自动重试，不该重取签名或刷新清关 cookie。"""
        dest = os.path.join(self.dir, "flaky", "a.mp4")
        _RangeHandler.flaky = {"remaining": 2, "hits": 0}
        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/flaky403", {})) as get, \
             mock.patch.object(acgdb_dl, "_FILE_RETRY_SLEEP", 0), \
             mock.patch.object(acgdb_dl, "_SIGN_RETRY_SLEEP", 0):
            size = acgdb_dl.download_file_blocking(
                "/root/a.mp4", dest, len(_RangeHandler.DATA), {},
                on_position=lambda p: None)
        self.assertEqual(size, len(_RangeHandler.DATA))
        with open(dest, "rb") as f:
            self.assertEqual(f.read(), _RangeHandler.DATA)
        self.assertEqual(get.call_count, 1, "403 不应触发重取签名")
        self.assertEqual(_RangeHandler.flaky["hits"], 3)

    def test_download_once_429_raises_rate_limited_with_retry_after(self):
        _RangeHandler.ratelimit = {"remaining": 1, "hits": 0,
                                   "retry_after": 7}
        part = os.path.join(self.dir, "rl.part")
        with self.assertRaises(acgdb_dl.RateLimitedError) as cm:
            acgdb_dl._download_once(self.base + "/ratelimit", part)
        self.assertEqual(cm.exception.retry_after, 7.0)

    def test_download_file_blocking_429_retries_and_succeeds(self):
        """CDN 临时 429 限流：单文件内自动退避重试（同签名直链），不失败任务。"""
        _RangeHandler.ratelimit = {"remaining": 2, "hits": 0,
                                   "retry_after": 0}
        dest = os.path.join(self.dir, "rl", "a.mp4")
        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/ratelimit", {})) as get, \
             mock.patch.object(acgdb_dl, "_RATE_LIMIT_BASE_SLEEP", 0):
            size = acgdb_dl.download_file_blocking(
                "/root/a.mp4", dest, len(_RangeHandler.DATA), {},
                on_position=lambda p: None)
        self.assertEqual(size, len(_RangeHandler.DATA))
        with open(dest, "rb") as f:
            self.assertEqual(f.read(), _RangeHandler.DATA)
        self.assertEqual(_RangeHandler.ratelimit["hits"], 3)
        self.assertEqual(get.call_count, 1)

    def test_download_file_blocking_429_limit_fails(self):
        import httpx
        dest = os.path.join(self.dir, "rllim", "a.mp4")

        def boom(*a, **k):
            raise acgdb_dl.RateLimitedError("下载被限流（HTTP 429）")

        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/data", {})), \
             mock.patch.object(acgdb_dl, "_download_once", side_effect=boom) as dl, \
             mock.patch.object(acgdb_dl, "_RATE_LIMIT_BASE_SLEEP", 0), \
             mock.patch.object(config, "ACGDB_RATE_LIMIT_RETRY", 2):
            with self.assertRaises(RuntimeError) as cm:
                acgdb_dl.download_file_blocking(
                    "/root/a.mp4", dest, 2048, {},
                    on_position=lambda p: None)
        self.assertIn("限流", str(cm.exception))
        self.assertEqual(dl.call_count, 2)

    def test_download_file_blocking_hash_mismatch_removes_part(self):
        dest = os.path.join(self.dir, "m", "a.mp4")
        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/data", {"sha256": "0" * 64})):
            with self.assertRaises(acgdb_dl.HashMismatchError):
                acgdb_dl.download_file_blocking(
                    "/root/a.mp4", dest, len(_RangeHandler.DATA),
                    {"sha256": "0" * 64}, on_position=lambda p: None)
        self.assertFalse(os.path.exists(dest))
        self.assertFalse(os.path.exists(dest + ".part"))

    def test_download_file_blocking_size_mismatch_removes_part(self):
        dest = os.path.join(self.dir, "z", "a.mp4")
        with mock.patch.object(
                acgdb_dl, "get_raw_url_blocking",
                return_value=(self.base + "/data", {})):
            with self.assertRaises(RuntimeError) as cm:
                acgdb_dl.download_file_blocking(
                    "/root/a.mp4", dest, 999999, {},
                    on_position=lambda p: None)
        self.assertIn("大小不符", str(cm.exception))
        self.assertFalse(os.path.exists(dest + ".part"))


# ============================================================
# Chrome Agent CDP 清关（Turnstile 点了之后取 cf_clearance）
# ============================================================
class _FakeCDP:
    clicked = False
    clicked_events = []
    clicked_at = None
    closed = False
    closed_tab = None
    instances = []
    js_point_null = False
    UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
          "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 "
          "Safari/537.36")

    def __init__(self, ws_url):
        self.ws_url = ws_url
        self.commands = []
        _FakeCDP.instances.append(self)

    async def connect(self):
        pass

    async def close(self):
        _FakeCDP.closed = True

    async def open_tab(self, url):
        return "TARGET1"

    async def close_tab(self, tid):
        _FakeCDP.closed_tab = tid

    async def command(self, method, params=None, timeout=30, session_id=None):
        params = params or {}
        self.commands.append((method, params, session_id))
        if method == "Target.attachToTarget":
            return {"sessionId": "S1"}
        if method == "Runtime.evaluate":
            expr = params.get("expression", "")
            if "location.href" in expr:
                if _FakeCDP.clicked:
                    val = {"t": "2026-06 | ACG Database",
                           "u": "https://acgdb.de/3D/x", "b": ""}
                else:
                    val = {"t": "请稍候…", "u": "https://acgdb.de/3D/x",
                           "b": "正在进行安全验证 请验证您是真人"}
                return {"result": {"value": json.dumps(val,
                                                       ensure_ascii=False)}}
            if "navigator.userAgent" in expr:
                return {"result": {"value": _FakeCDP.UA}}
            if "turnstile" in expr.lower() or "checkbox" in expr.lower():
                if _FakeCDP.js_point_null:
                    return {"result": {"value": "null"}}
                return {"result": {"value": json.dumps(
                    {"x": 35, "y": 343, "w": 24, "h": 24, "k": "checkbox"})}}
            return {"result": {"value": "null"}}
        if method == "DOM.getDocument":
            iframe = {"nodeName": "IFRAME", "backendNodeId": 13,
                      "attributes": [
                          "src", "https://challenges.cloudflare.com/x",
                          "id", "cf-chl-widget-abc"]}
            return {"root": {"nodeName": "#document", "children": [
                {"nodeName": "DIV", "shadowRoots": [
                    {"nodeName": "#shadow-root", "children": [iframe]}]}]}}
        if method == "DOM.getBoxModel":
            return {"model": {"content": [152, 280, 452, 280, 452, 345,
                                          152, 345]}}
        if method == "Input.dispatchMouseEvent":
            _FakeCDP.clicked_events.append(params.get("type"))
            if params.get("type") == "mousePressed":
                _FakeCDP.clicked_at = (params.get("x"), params.get("y"))
            if params.get("type") == "mouseReleased":
                _FakeCDP.clicked = True
            return {}
        if method in ("Storage.getCookies", "Network.getAllCookies"):
            return {"cookies": [
                {"name": "cf_clearance", "domain": ".other.com",
                 "value": "OTHER"},
                {"name": "cf_clearance", "domain": ".acgdb.de",
                 "value": "CFTOKEN"}]}
        return {}


class CfRefreshCdpTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="acgdb_cf_", dir=_TMP)
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.path = os.path.join(self.dir, "session.json")
        self._p1 = mock.patch.object(config, "ACGDB_SESSION_FILE", self.path)
        self._p1.start()
        self.addCleanup(self._p1.stop)
        self._p2 = mock.patch.object(acgdb_dl, "_CF_POLL_SECONDS", 0.01)
        self._p2.start()
        self.addCleanup(self._p2.stop)
        self._p3 = mock.patch.object(acgdb_dl, "_CF_CLICK_GAP_SECONDS", 0.0)
        self._p3.start()
        self.addCleanup(self._p3.stop)
        _FakeCDP.clicked = False
        _FakeCDP.clicked_events = []
        _FakeCDP.clicked_at = None
        _FakeCDP.closed = False
        _FakeCDP.closed_tab = None
        _FakeCDP.instances = []
        _FakeCDP.js_point_null = False

    def _run_refresh(self):
        async def run():
            with mock.patch.object(
                    acgdb_dl, "_launch_temp_cf_chrome",
                    return_value=(None, 9229, None)), \
                 mock.patch.object(acgdb_dl, "wait_for_cdp",
                                   new=mock.AsyncMock(return_value="ws://x")), \
                 mock.patch.object(acgdb_dl, "ChromeCDPClient", _FakeCDP):
                return await acgdb_dl.refresh_cf_cookie_async(timeout=5)
        return asyncio.run(run())

    def test_solves_turnstile_click_and_saves_cookie(self):
        tok = self._run_refresh()
        self.assertEqual(tok, "CFTOKEN")
        self.assertEqual(acgdb_dl.load_cf_cookie(), "CFTOKEN")
        self.assertEqual(acgdb_dl.load_cf_ua(), _FakeCDP.UA)
        self.assertTrue(_FakeCDP.clicked, "必须真实点了 Turnstile 复选框")
        self.assertIn("mousePressed", _FakeCDP.clicked_events)
        self.assertIn("mouseReleased", _FakeCDP.clicked_events)
        self.assertEqual(_FakeCDP.closed_tab, "TARGET1")
        self.assertTrue(_FakeCDP.closed)

    def test_dom_fallback_when_widget_in_closed_shadow(self):
        """Turnstile 组件在 closed shadow root 里：JS querySelector 看不到，
        必须走 CDP DOM pierce + getBoxModel 定位 iframe 再点。"""
        _FakeCDP.js_point_null = True

        tok = self._run_refresh()
        self.assertEqual(tok, "CFTOKEN")
        self.assertTrue(_FakeCDP.clicked)
        x, y = _FakeCDP.clicked_at
        self.assertAlmostEqual(x, 172.0, delta=2)
        self.assertAlmostEqual(y, 312.5, delta=2)

    def test_brings_tab_to_front_before_click(self):
        """2026-12-22 实发：Target.createTarget 开的是后台 tab，不激活/提到
        前台时 Input.dispatchMouseEvent 点不动 Turnstile 复选框（页面一直
        停在安全验证 → 刷新 cookie 超时报「Turnstile 未自动通过」）。
        必须先 Target.activateTarget + Page.bringToFront 再导航/点击。"""
        tok = self._run_refresh()
        self.assertEqual(tok, "CFTOKEN")
        methods = [m for m, _, _ in _FakeCDP.instances[0].commands]
        self.assertIn("Target.activateTarget", methods)
        self.assertIn("Page.bringToFront", methods)
        self.assertLess(methods.index("Target.activateTarget"),
                        methods.index("Page.navigate"))
        self.assertLess(methods.index("Page.bringToFront"),
                        methods.index("Input.dispatchMouseEvent"))

    def test_temp_chrome_not_ready_raises(self):
        async def run():
            with mock.patch.object(
                    acgdb_dl, "_launch_temp_cf_chrome",
                    return_value=(None, 9229, None)), \
                 mock.patch.object(acgdb_dl, "wait_for_cdp",
                                   new=mock.AsyncMock(return_value=None)):
                await acgdb_dl.refresh_cf_cookie_async(timeout=5)
        with self.assertRaises(RuntimeError) as cm:
            asyncio.run(run())
        self.assertIn("Chrome", str(cm.exception))




# ============================================================
# run_acgdb（串行逐文件）+ worker（SerialTaskWorker）+ 命令入口
# ============================================================
ROOT = "/3D/avharu/2026/2026-06"


class RunAcgdbTest(_AcgdbDbTestCase):
    def setUp(self):
        super().setUp()
        self.dest_root = os.path.join(self.dir, "v1", "acgdb")
        self._p1 = mock.patch.object(config, "ACGDB_LOCAL_DIR",
                                     self.dest_root)
        self._p1.start()
        self.addCleanup(self._p1.stop)
        self._p2 = mock.patch.object(config, "ACGDB_THROTTLE_SECONDS", 0)
        self._p2.start()
        self.addCleanup(self._p2.stop)
        self.cfg_path = os.path.join(self.dir, "acgdb_config.json")
        self._p3 = mock.patch.object(config, "ACGDB_CONFIG_FILE",
                                     self.cfg_path)
        self._p3.start()
        self.addCleanup(self._p3.stop)
        self._p4 = mock.patch.object(acgdb_dl, "_SCHED_POLL_SECONDS", 0.02)
        self._p4.start()
        self.addCleanup(self._p4.stop)

    def write_cfg(self, n):
        with open(self.cfg_path, "w", encoding="utf-8") as f:
            json.dump({"parallel": n}, f)

    def test_serial_download_skip_existing_and_progress(self):
        self.write_cfg(1)
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label=acgdb_dl.label_for(ROOT))
        files = [
            {"path": ROOT + "/A/f1.mp4", "size": 10,
             "hash_info": {"sha256": "aa"}},
            {"path": ROOT + "/A/sub/f2.mp4", "size": 20, "hash_info": {}},
            {"path": ROOT + "/B/f3.mp4", "size": 30, "hash_info": {}},
        ]
        calls = []
        # 预置 f2 已就位（同尺寸）→ 必须跳过不重下
        existing = os.path.join(self.dest_root, "3D", "avharu", "2026",
                                "2026-06", "A", "sub", "f2.mp4")
        os.makedirs(os.path.dirname(existing), exist_ok=True)
        with open(existing, "wb") as f:
            f.write(b"y" * 20)

        def fake_dl(file_path, dest, expected_size, hash_info=None,
                    on_position=None, cookie=None):
            calls.append((file_path, dest, expected_size, hash_info))
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as f:
                f.write(b"x" * expected_size)
            if on_position:
                on_position(expected_size)
            return expected_size

        running = {}
        with mock.patch.object(acgdb_dl, "list_tree_blocking",
                               return_value=files), \
             mock.patch.object(acgdb_dl, "download_file_blocking",
                               side_effect=fake_dl):
            out = acgdb_dl.run_acgdb(ROOT, running)
        self.assertEqual([c[0] for c in calls],
                         [ROOT + "/A/f1.mp4", ROOT + "/B/f3.mp4"])
        f1_dest = os.path.join(self.dest_root, "3D", "avharu", "2026",
                               "2026-06", "A", "f1.mp4")
        self.assertTrue(os.path.isfile(f1_dest))
        self.assertEqual(calls[0][1], f1_dest)
        self.assertEqual(calls[0][2], 10)
        self.assertEqual(calls[0][3], {"sha256": "aa"})
        self.assertEqual(out["files"], 3)
        self.assertEqual(out["total"], 3)
        self.assertEqual(out["size"], 60)
        self.assertEqual(out["skipped"], 1)
        self.assertEqual(out["dest_dir"],
                         os.path.join(self.dest_root, "3D", "avharu",
                                      "2026", "2026-06"))
        self.assertEqual(running["pct"], 100.0)
        self.assertEqual(running["total"], 3)
        self.assertEqual(running["index"], 3)
        row = runtime_db.ACGDB_TASKS.get(ROOT)
        self.assertEqual(row["total_files"], 3)
        self.assertEqual(row["done_files"], 3)
        self.assertEqual(row["size_bytes"], 60)

    def test_empty_dir_raises(self):
        with mock.patch.object(acgdb_dl, "list_tree_blocking",
                               return_value=[]):
            with self.assertRaises(RuntimeError) as cm:
                acgdb_dl.run_acgdb(ROOT, {})
        self.assertIn("目录为空", str(cm.exception))

    def test_progress_callback_updates_running_pct(self):
        files = [{"path": ROOT + "/f.mp4", "size": 100, "hash_info": {}}]
        seen = []

        def fake_dl(file_path, dest, expected_size, hash_info=None,
                    on_position=None, cookie=None):
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as f:
                f.write(b"z" * expected_size)
            if on_position:
                on_position(25)
                seen.append(running["pct"])
                on_position(100)
                seen.append(running["pct"])
            return expected_size

        running = {}
        with mock.patch.object(acgdb_dl, "list_tree_blocking",
                               return_value=files), \
             mock.patch.object(acgdb_dl, "download_file_blocking",
                               side_effect=fake_dl):
            acgdb_dl.run_acgdb(ROOT, running)
        self.assertEqual(seen, [25.0, 100.0])

    def test_default_parallel_two_streams_and_pool_name(self):
        """默认并行 2 路：目录内两个文件同时在下载线程池跑；不会超过 2。"""
        self.assertFalse(os.path.exists(self.cfg_path))
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label=acgdb_dl.label_for(ROOT))
        files = [{"path": ROOT + f"/f{i}.mp4", "size": 10, "hash_info": {}}
                 for i in range(1, 5)]
        lock = threading.Lock()
        active = {"n": 0, "max": 0}
        threads = []
        barrier = threading.Barrier(2, timeout=5)

        def fake_dl(file_path, dest, expected_size, hash_info=None,
                    on_position=None, cookie=None):
            threads.append(threading.current_thread().name)
            with lock:
                active["n"] += 1
                active["max"] = max(active["max"], active["n"])
            try:
                barrier.wait()   # 第 1、2 个必须同时在跑；单线程会超时失败
            finally:
                pass
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as f:
                f.write(b"x" * expected_size)
            if on_position:
                on_position(expected_size)
            with lock:
                active["n"] -= 1
            return expected_size

        running = {}
        with mock.patch.object(acgdb_dl, "list_tree_blocking",
                               return_value=files), \
             mock.patch.object(acgdb_dl, "download_file_blocking",
                               side_effect=fake_dl):
            out = acgdb_dl.run_acgdb(ROOT, running)
        self.assertEqual(out["files"], 4)
        self.assertEqual(active["max"], 2)
        self.assertEqual(running["pct"], 100.0)
        self.assertEqual(running["active"], [])
        self.assertEqual(running["parallel"], 2)
        self.assertTrue(any(t.startswith("acgdb-file") for t in threads),
                        threads)
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["done_files"], 4)

    def test_parallel_config_changes_live(self):
        """运行中改 acgdb_config.json：调大立即多开；调小不打断在途、
        等在途降到新值以下才继续派发。"""
        self.write_cfg(1)
        files = [{"path": ROOT + f"/f{i}.mp4", "size": 10, "hash_info": {}}
                 for i in range(1, 5)]
        lock = threading.Lock()
        started = []
        finished = []
        gates = {1: threading.Event(), 2: threading.Event()}
        active = {"n": 0, "max": 0}

        def fake_dl(file_path, dest, expected_size, hash_info=None,
                    on_position=None, cookie=None):
            idx = int(os.path.basename(file_path).split("f")[1].split(".")[0])
            with lock:
                started.append(idx)
                active["n"] += 1
                active["max"] = max(active["max"], active["n"])
            if idx in gates:
                gates[idx].wait(5)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as f:
                f.write(b"x" * expected_size)
            if on_position:
                on_position(expected_size)
            with lock:
                active["n"] -= 1
                finished.append(idx)
            return expected_size

        running = {}
        result = {}

        def worker():
            with mock.patch.object(acgdb_dl, "list_tree_blocking",
                                   return_value=files), \
                 mock.patch.object(acgdb_dl, "download_file_blocking",
                                   side_effect=fake_dl):
                result["out"] = acgdb_dl.run_acgdb(ROOT, running)

        t = threading.Thread(target=worker, daemon=True)
        with mock.patch.object(acgdb_dl, "list_tree_blocking",
                               return_value=files), \
             mock.patch.object(acgdb_dl, "download_file_blocking",
                               side_effect=fake_dl):
            t.start()
            deadline = time.time() + 3
            while time.time() < deadline:
                with lock:
                    if started:
                        break
                time.sleep(0.01)
            with lock:
                self.assertEqual(started, [1])
            # 调大到 2：第二个文件应立即启动
            self.write_cfg(2)
            deadline = time.time() + 3
            while time.time() < deadline:
                with lock:
                    if 2 in started:
                        break
                time.sleep(0.01)
            with lock:
                self.assertEqual(sorted(started), [1, 2])
            self.assertTrue(running.get("active"), "running 应带并行文件列表")
            self.assertEqual(len(running["active"]), 2)
            self.assertEqual({a["file"] for a in running["active"]},
                             {"f1.mp4", "f2.mp4"})
            # 调小回 1：放掉 f1 后 f2 仍在跑，f3 不得启动
            self.write_cfg(1)
            gates[1].set()
            deadline = time.time() + 3
            while time.time() < deadline:
                with lock:
                    if 1 in finished:
                        break
                time.sleep(0.01)
            time.sleep(0.15)
            with lock:
                self.assertNotIn(3, started)
                self.assertLessEqual(active["max"], 2)
            gates[2].set()
            t.join(timeout=5)
        self.assertFalse(t.is_alive(), "并行下载线程未结束")
        self.assertEqual(result["out"]["files"], 4)
        with lock:
            self.assertEqual(sorted(finished), [1, 2, 3, 4])
            self.assertLessEqual(active["max"], 2)


class AcgdbWorkerTest(_AcgdbDbTestCase):
    def test_worker_hooks(self):
        from tg_userbot.task_worker import SerialTaskWorker
        w = acgdb_dl._AcgdbWorker()
        self.assertIsInstance(w, SerialTaskWorker)
        self.assertGreater(w.recover_seconds, 0)
        self.assertIn("acgdb", w.startup_banner())
        self.assertTrue(acgdb_dl._PAUSED["paused"] is False)
        w_claimed = runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        self.assertTrue(w_claimed)
        task = w.claim()
        self.assertEqual(task["path"], ROOT)
        self.assertTrue(w.renew_lease(task))
        self.assertTrue(w.release(task))
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"], "PENDING")

    def test_cancel_via_framework_releases_task(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")

        async def drive():
            gate = asyncio.Event()

            async def slow(task):
                await gate.wait()

            w = acgdb_dl._AcgdbWorker()
            w.process = slow
            with mock.patch.object(acgdb_dl.logger, "info"):
                runner = asyncio.ensure_future(w.run())
                await asyncio.sleep(0.05)
                self.assertIsNotNone(w._current)
                runner.cancel()
                try:
                    await runner
                except asyncio.CancelledError:
                    pass
        asyncio.run(drive())
        after = runtime_db.ACGDB_TASKS.get(ROOT)
        self.assertEqual(after["status"], "PENDING")
        self.assertIsNone(after["lease_until"])

    def test_process_success_updates_db_and_notifies(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        task = runtime_db.ACGDB_TASKS.claim_next()
        result = {"files": 3, "total": 3, "size": 60, "skipped": 0,
                  "dest_dir": "/tmp/dest", "label": "L"}
        w = acgdb_dl._AcgdbWorker()
        notify = mock.AsyncMock()
        with mock.patch.object(acgdb_dl, "run_acgdb", return_value=result), \
             mock.patch("tg_userbot.notify.notify_user", notify), \
             mock.patch("tg_userbot.history.append_history"):
            asyncio.run(w.process(task))
        row = runtime_db.ACGDB_TASKS.get(ROOT)
        self.assertEqual(row["status"], "DONE")
        self.assertEqual(row["total_files"], 3)
        self.assertEqual(row["done_files"], 3)
        self.assertEqual(row["size_bytes"], 60)
        self.assertEqual(w.running, {})
        notify.assert_awaited_once()
        self.assertIn("acgdb 下载完成", notify.call_args.args[0])
        self.assertIn("/tmp/dest", notify.call_args.args[0])

    def test_process_cf_blocked_refreshes_and_retries(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        task = runtime_db.ACGDB_TASKS.claim_next()
        result = {"files": 1, "total": 1, "size": 5, "skipped": 0,
                  "dest_dir": "/tmp/dest", "label": "L"}
        w = acgdb_dl._AcgdbWorker()
        refresh = mock.AsyncMock(return_value="NEWTOK")
        with mock.patch.object(
                acgdb_dl, "run_acgdb",
                side_effect=[acgdb_dl.CfBlockedError("HTTP 403"), result]
        ) as run, \
             mock.patch.object(acgdb_dl, "refresh_cf_cookie_async", refresh), \
             mock.patch("tg_userbot.notify.notify_user", mock.AsyncMock()), \
             mock.patch("tg_userbot.history.append_history"):
            asyncio.run(w.process(task))
        self.assertEqual(run.call_count, 2)
        refresh.assert_awaited_once()
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"], "DONE")

    def test_process_failure_final_notifies_with_retry_hint(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        task = runtime_db.ACGDB_TASKS.claim_next()
        w = acgdb_dl._AcgdbWorker()
        notify = mock.AsyncMock()
        with mock.patch.object(acgdb_dl, "run_acgdb",
                               side_effect=RuntimeError("boom")), \
             mock.patch.object(config, "ACGDB_MAX_ATTEMPTS", 1), \
             mock.patch("tg_userbot.notify.notify_user", notify):
            asyncio.run(w.process(task))
        row = runtime_db.ACGDB_TASKS.get(ROOT)
        self.assertEqual(row["status"], "FAILED")
        self.assertIn("boom", row["error"])
        notify.assert_awaited_once()
        self.assertIn("失败", notify.call_args.args[0])
        self.assertIn("/acg retry", notify.call_args.args[0])
        self.assertEqual(w.running, {})

    def test_is_transient_task_error(self):
        for msg in (
                "RuntimeError: 下载反复中断（连续 6 次无进展）：ConnectError: "
                "[SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred",
                "RuntimeError: API 请求失败：ConnectError: [Errno 54] "
                "Connection reset by peer",
                "RuntimeError: 下载被限流（HTTP 429，连续 6 次）",
                "RuntimeError: Cloudflare 验证未通过（Turnstile 未自动通过）",
                "RuntimeError: 下载 HTTP 503"):
            self.assertTrue(acgdb_dl.is_transient_task_error(msg), msg)
        for msg in ("RuntimeError: boom", "HashMismatchError: md5 校验失败",
                    "RuntimeError: 大小不符：1 ≠ 2",
                    "RuntimeError: 文件不存在（HTTP 404）"):
            self.assertFalse(acgdb_dl.is_transient_task_error(msg), msg)

    def test_process_transient_error_retries_without_failing(self):
        """瞬时网络故障（SSL EOF/ConnectError 等）即使任务级 attempts
        到达普通上限也不转 FAILED（长退避继续重试，避免整目录被一次
        网络抖动打停）。"""
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        task = runtime_db.ACGDB_TASKS.claim_next()
        w = acgdb_dl._AcgdbWorker()
        notify = mock.AsyncMock()
        err = RuntimeError(
            "API 请求失败：ConnectError: [SSL: UNEXPECTED_EOF_WHILE_READING] "
            "EOF occurred in violation of protocol (_ssl.c:1010)")
        with mock.patch.object(acgdb_dl, "run_acgdb", side_effect=err), \
             mock.patch.object(config, "ACGDB_MAX_ATTEMPTS", 1), \
             mock.patch("tg_userbot.notify.notify_user", notify):
            asyncio.run(w.process(task))
        row = runtime_db.ACGDB_TASKS.get(ROOT)
        self.assertEqual(row["status"], "PENDING")
        self.assertEqual(row["attempts"], 1)
        self.assertIsNotNone(row["next_retry_at"])
        self.assertIn("ConnectError", row["error"])
        notify.assert_not_awaited()

    def test_process_failure_retry_no_final_notify(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        task = runtime_db.ACGDB_TASKS.claim_next()
        w = acgdb_dl._AcgdbWorker()
        notify = mock.AsyncMock()
        with mock.patch.object(acgdb_dl, "run_acgdb",
                               side_effect=RuntimeError("boom")), \
             mock.patch.object(config, "ACGDB_MAX_ATTEMPTS", 5), \
             mock.patch("tg_userbot.notify.notify_user", notify):
            asyncio.run(w.process(task))
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"],
                         "PENDING")
        notify.assert_not_awaited()

    def test_process_cancelled_releases_task(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        task = runtime_db.ACGDB_TASKS.claim_next()
        w = acgdb_dl._AcgdbWorker()

        gate = threading.Event()

        def slow(*a, **k):
            gate.wait(5)
            return {}

        with mock.patch.object(acgdb_dl, "run_acgdb", side_effect=slow):
            async def go():
                t = asyncio.ensure_future(w.process(task))
                await asyncio.sleep(0.05)
                t.cancel()
                try:
                    await t
                except asyncio.CancelledError:
                    pass
                finally:
                    gate.set()
            asyncio.run(go())
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"],
                         "PENDING")

    def test_failed_transient_task_auto_requeued(self):
        """即使任务已是 FAILED，只要错误是瞬时网络/风控类，启动恢复/
        周期恢复要自动重投（网络恢复后无需人工干预）。"""
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        runtime_db.ACGDB_TASKS.claim_next()
        runtime_db.ACGDB_TASKS.fail(
            ROOT, "RuntimeError: API 请求失败：ConnectError: [SSL: "
            "UNEXPECTED_EOF_WHILE_READING] EOF occurred", max_attempts=1)
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"],
                         "FAILED")
        w = acgdb_dl._AcgdbWorker()
        w.recover_startup()
        row = runtime_db.ACGDB_TASKS.get(ROOT)
        self.assertEqual(row["status"], "PENDING")
        self.assertEqual(row["attempts"], 0)
        self.assertIsNone(row["next_retry_at"])

    def test_failed_permanent_task_not_requeued(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        runtime_db.ACGDB_TASKS.claim_next()
        runtime_db.ACGDB_TASKS.fail(
            ROOT, "HashMismatchError: sha256 校验失败：abc ≠ def",
            max_attempts=1)
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"],
                         "FAILED")
        w = acgdb_dl._AcgdbWorker()
        w.recover_periodic()
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"],
                         "FAILED")

    def test_download_runs_in_dedicated_executor(self):
        """下载线程必须走专用线程池（不走默认池，也不在事件循环线程跑）。"""
        self._enqueue(ROOT)
        task = runtime_db.ACGDB_TASKS.claim_next()
        result = {"files": 1, "total": 1, "size": 5, "skipped": 0,
                  "dest_dir": "/tmp/d", "label": "L"}
        w = acgdb_dl._AcgdbWorker()
        main_tid = threading.get_ident()
        seen = {}

        def fake_run(path, running=None):
            seen["tid"] = threading.get_ident()
            seen["prefix"] = threading.current_thread().name
            return result

        with mock.patch.object(acgdb_dl.asyncio, "to_thread",
                               side_effect=RuntimeError("默认池已死")), \
             mock.patch.object(acgdb_dl, "run_acgdb",
                               side_effect=fake_run) as run, \
             mock.patch("tg_userbot.notify.notify_user", mock.AsyncMock()), \
             mock.patch("tg_userbot.history.append_history"):
            asyncio.run(w.process(task))
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"], "DONE")
        run.assert_called_once()
        self.assertNotEqual(seen["tid"], main_tid)
        self.assertTrue(seen["prefix"].startswith("acgdb-dl"))

    def _enqueue(self, path):
        return runtime_db.ACGDB_TASKS.enqueue(path,
                                              label=acgdb_dl.label_for(path))


class AcgdbCommandTest(_AcgdbDbTestCase):
    def _reply(self, cmd):
        return asyncio.run(acgdb_dl.command_reply(cmd))

    def test_enqueue_dedupe_and_status(self):
        url = "https://acgdb.de" + ROOT
        out = self._reply("/acg " + url)
        self.assertIn("已入队", out)
        self.assertIn(ROOT.lstrip("/"), out)
        row = runtime_db.ACGDB_TASKS.get(ROOT)
        self.assertEqual(row["status"], "PENDING")
        self.assertEqual(row["label"], ROOT.lstrip("/"))
        self.assertIn("已在队列", self._reply("/acg " + url))
        st = self._reply("/acg")
        self.assertIn("acgdb", st)
        self.assertIn(ROOT.lstrip("/"), st)
        self.assertIn("/acg retry", st)

    def test_invalid_arg_returns_usage(self):
        out = self._reply("/acg not-a-url-at-all")
        self.assertIn("认不出", out)
        self.assertEqual(runtime_db.ACGDB_TASKS.list(), [])

    def test_stop_start_pause(self):
        self.assertIn("已暂停", self._reply("/acg stop"))
        self.assertTrue(acgdb_dl._PAUSED["paused"])
        self.assertIn("已恢复", self._reply("/acg start"))
        self.assertFalse(acgdb_dl._PAUSED["paused"])

    def test_retry_del(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        rid = runtime_db.ACGDB_TASKS.get(ROOT)["id"]
        runtime_db.ACGDB_TASKS.fail(ROOT, "err", max_attempts=1)
        out = self._reply(f"/acg retry {rid}")
        self.assertIn("已重投", out)
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"],
                         "PENDING")
        runtime_db.ACGDB_TASKS.fail(ROOT, "err", max_attempts=1)
        out = self._reply("/acg retry all")
        self.assertIn("已重投", out)
        self.assertEqual(runtime_db.ACGDB_TASKS.get(ROOT)["status"],
                         "PENDING")
        out = self._reply(f"/acg del {rid}")
        self.assertIn("已移除", out)
        self.assertIsNone(runtime_db.ACGDB_TASKS.get(ROOT))
        self.assertIn("用法", self._reply("/acg retry x"))
        self.assertIn("用法", self._reply("/acg del x"))

    def test_parallel_command_persists_and_validates(self):
        cfg = os.path.join(self.dir, "acgdb_config.json")
        with mock.patch.object(config, "ACGDB_CONFIG_FILE", cfg):
            self.assertEqual(acgdb_dl.get_parallel(), 2)  # 默认 2 路
            out = self._reply("/acg parallel")
            self.assertIn("2", out)
            self.assertIn("/acg parallel", out)
            out = self._reply("/acg parallel 3")
            self.assertIn("已设置为 3", out)
            self.assertEqual(acgdb_dl.get_parallel(), 3)
            with open(cfg, encoding="utf-8") as f:
                self.assertEqual(json.load(f)["parallel"], 3)
            self.assertIn("❌", self._reply("/acg parallel 0"))
            self.assertIn("❌", self._reply("/acg parallel 7"))
            self.assertIn("用法", self._reply("/acg parallel abc"))
            self.assertEqual(acgdb_dl.get_parallel(), 3)
            # 直接改文件也立即被读到（实时生效的底层）
            with open(cfg, "w", encoding="utf-8") as f:
                json.dump({"parallel": 5}, f)
            self.assertEqual(acgdb_dl.get_parallel(), 5)

    def test_status_text_shows_parallel_active_files(self):
        saved = dict(acgdb_dl._WORKER.running)
        acgdb_dl._WORKER.running = {
            "label": "3D/avharu/2025/2025-07-NS", "pct": 50.0,
            "index": 43, "done_files": 43, "total": 75,
            "file": "a.mp4", "parallel": 2,
            "active": [
                {"index": 44, "file": "a.mp4", "cur_bytes": 50,
                 "file_size": 100, "file_path": "/x/a.mp4"},
                {"index": 45, "file": "b.mp4", "cur_bytes": 0,
                 "file_size": 100, "file_path": "/x/b.mp4"}]}
        try:
            st = acgdb_dl.status_text()
        finally:
            acgdb_dl._WORKER.running = saved
        self.assertIn("并行 2 路", st)
        self.assertIn("43/75", st)
        self.assertIn("a.mp4", st)
        self.assertIn("b.mp4", st)
        self.assertIn("/acg parallel", st)

    def test_login_refreshes_cookie(self):
        with mock.patch.object(acgdb_dl, "refresh_cf_cookie_async",
                               new=mock.AsyncMock(return_value="TOK")):
            out = self._reply("/acg login")
        self.assertIn("已刷新", out)
        with mock.patch.object(
                acgdb_dl, "refresh_cf_cookie_async",
                new=mock.AsyncMock(side_effect=RuntimeError("Chrome Agent 未运行"))):
            out = self._reply("/acg login")
        self.assertIn("❌", out)
        self.assertIn("Chrome Agent", out)

    def test_running_list_and_pending_list(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        pend = acgdb_dl.acgdb_pending_list()
        self.assertEqual(len(pend), 1)
        self.assertEqual(pend[0]["path"], ROOT)
        saved = dict(acgdb_dl._WORKER.running)
        acgdb_dl._WORKER.running = {"label": "L", "pct": 5.0,
                                    "index": 1, "total": 2, "file": "a.mp4"}
        try:
            self.assertEqual(acgdb_dl.running_list(), [
                {"label": "L", "pct": 5.0, "index": 1, "total": 2,
                 "file": "a.mp4"}])
        finally:
            acgdb_dl._WORKER.running = saved




# ============================================================
# 接线：command_registry / commands.py / app.py
# ============================================================
class CommandWiringTest(unittest.TestCase):
    class _Ev:
        def __init__(self):
            self.replies = []

        async def reply(self, text, **kw):
            self.replies.append(text)

    def test_registry_and_canonical(self):
        from tg_userbot import command_registry, commands
        reg = {c.name: c for c in command_registry.ALL}
        self.assertIn("acg", reg)
        self.assertTrue(reg["acg"].android_block)
        self.assertTrue(command_registry.android_blocked("acg"))
        self.assertTrue(command_registry.android_blocked("acg_retry"))
        self.assertIn("acg", config.REGISTERED_COMMAND_NAMES)
        self.assertEqual(commands._canonical_command("/acg retry 3"),
                         "/acg_retry 3")
        self.assertEqual(commands._canonical_command("/acg del 3"),
                         "/acg_del 3")
        self.assertEqual(commands._canonical_command("/acg stop"),
                         "/acg_stop")
        self.assertEqual(commands._canonical_command("/acg login"),
                         "/acg_login")
        self.assertEqual(commands._canonical_command("/acg parallel 3"),
                         "/acg_parallel 3")

    def test_handle_command_dispatches(self):
        from tg_userbot import commands
        ev = self._Ev()
        with mock.patch.object(
                commands.acgdb_dl, "command_reply",
                new=mock.AsyncMock(return_value="acg-reply")) as cr:
            ok = asyncio.run(commands.handle_command(
                ev, "/acg https://acgdb.de/3D/avharu/2026/2026-06"))
        self.assertTrue(ok)
        self.assertEqual(cr.call_args.args[0],
                         "/acg https://acgdb.de/3D/avharu/2026/2026-06")
        self.assertTrue(any("acg-reply" in r for r in ev.replies))

    def test_android_blocks_acg(self):
        from tg_userbot import commands
        ev = self._Ev()
        with mock.patch.object(commands.config, "IS_ANDROID", True):
            ok = asyncio.run(commands.handle_command(
                ev, "/acg https://acgdb.de/3D/x"))
        self.assertTrue(ok)
        self.assertIn("Android", ev.replies[0])
        self.assertIn("/acg", ev.replies[0])

    def test_help_lists_acg(self):
        from tg_userbot import commands
        self.assertIn("/acg ", commands._help_text())

    def test_app_wiring_starts_worker_and_releases(self):
        from tg_userbot import app
        import inspect
        src = inspect.getsource(app)
        self.assertIn("acgdb_dl.acgdb_worker_loop", src)
        self.assertIn("acgdb_dl.release_inflight", src)
        self.assertTrue(hasattr(app, "acgdb_dl"))




# ============================================================
# API / 面板 / health 接入
# ============================================================
class AcgdbApiTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.dir = tempfile.mkdtemp(prefix="acgdb_api_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "tg.db"))
        self._p.start()
        runtime_db.close_db()
        self.assertTrue(runtime_db.init_db())
        self._p2 = mock.patch.object(config, "API_TOKEN", "")
        self._p2.start()
        self._p3 = mock.patch.object(config, "API_ENABLED", False)
        self._p3.start()
        from tg_userbot import state
        self._saved_lock = state.QUEUE_LOCK
        state.QUEUE_LOCK = asyncio.Lock()
        self._saved_running = dict(acgdb_dl._WORKER.running)

    async def asyncTearDown(self):
        from tg_userbot import state
        acgdb_dl._WORKER.running = self._saved_running
        state.QUEUE_LOCK = self._saved_lock
        for p in (self._p, self._p2, self._p3):
            p.stop()
        runtime_db.close_db()
        shutil.rmtree(self.dir, ignore_errors=True)

    async def _client(self):
        from aiohttp.test_utils import TestClient, TestServer
        from tg_userbot import api_server
        client = TestClient(TestServer(api_server.make_app()))
        await client.start_server()
        return client

    async def test_build_status_includes_acgdb(self):
        from tg_userbot import api_server
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        acgdb_dl._WORKER.running = {"label": "L", "path": ROOT,
                                    "pct": 12.5, "index": 1, "total": 2,
                                    "file": "a.mp4"}
        with mock.patch.object(api_server.stats, "load_events",
                               side_effect=AssertionError), \
             mock.patch("tg_userbot.runtime_db.events_since",
                        return_value=[]):
            d = api_server.build_status()
        acg = d.get("acgdb") or {}
        self.assertEqual(len(acg.get("running") or []), 1)
        self.assertEqual(acg["running"][0]["label"], "L")
        self.assertEqual(acg.get("label"), "L")
        self.assertEqual(len(acg.get("pending") or []), 1)
        self.assertEqual(acg["pending"][0]["path"], ROOT)

    async def test_queues_detail_and_problems(self):
        from tg_userbot import command_registry
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        rid = runtime_db.ACGDB_TASKS.get(ROOT)["id"]
        runtime_db.ACGDB_TASKS.fail(ROOT, "boom", max_attempts=1)
        client = await self._client()
        try:
            resp = await client.get("/api/queues")
            data = await resp.json()
            self.assertTrue(data["ok"])
            by_name = {q["name"]: q for q in data["queues"]}
            self.assertIn("acgdb", by_name)
            self.assertEqual(by_name["acgdb"]["failed"], 1)
            probs = [p for p in data.get("problems", [])
                     if p.get("where") == "acgdb"]
            self.assertEqual(len(probs), 1)
            self.assertEqual(probs[0]["label"], "L")
            self.assertEqual(probs[0]["hint"],
                             f"/acg retry {rid}｜/acg del {rid}")
            reg = {c.name for c in command_registry.ALL}
            self.assertIn("acg", reg)
            resp2 = await client.get("/api/queue_detail?domain=acgdb")
            d2 = await resp2.json()
            self.assertTrue(d2.get("ok"), d2)
            self.assertEqual(d2["name"], "acgdb")
            self.assertEqual(len(d2["failed"]), 1)
            self.assertIn(f"/acg retry {rid}", d2["failed"][0]["hint"])
            for bucket in ("running", "pending", "failed", "done"):
                self.assertIn(bucket, d2)
        finally:
            await client.close()

    async def test_queues_aggregate_lists_acgdb(self):
        from aiohttp.test_utils import TestClient, TestServer
        from tg_userbot import api_server
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        async with TestClient(TestServer(api_server.make_app())) as client:
            resp = await client.get("/api/queues")
            data = await resp.json()
        names = [q["name"] for q in data["queues"]]
        self.assertIn("acgdb", names)


class AcgdbDashboardGuardTest(unittest.TestCase):
    def test_dashboard_renders_acgdb_and_queue_domain(self):
        html = open(os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "tg_userbot", "api_dashboard.html"), encoding="utf-8").read()
        self.assertIn("d.acgdb", html, "面板未渲染 acgdb 在途进度")
        self.assertIn("🗂 acgdb", html)
        self.assertIn('["acgdb", "🗂", "acgdb"]', html,
                      "队列页渠道列表缺 acgdb")
        self.assertIn("runCmdDirect('/acg stop')".replace("'", "\\'"), html)
        self.assertIn("runCmdDirect('/acg retry all')".replace("'", "\\'"), html)
        self.assertIn("r.active", html, "面板未渲染并行下载文件列表")
        self.assertIn("并行", html)


class AcgdbHealthTest(_AcgdbDbTestCase):
    def test_queue_health_counts_and_now(self):
        runtime_db.ACGDB_TASKS.enqueue(ROOT, label="L")
        snap = runtime_db.queue_health_counts()
        self.assertIn("acgdb", snap)
        self.assertEqual(snap["acgdb"]["counts"].get("PENDING"), 1)
        self.assertEqual(snap["acgdb"]["due"], 1)
        from tg_userbot import health
        acgdb_dl._WORKER.running = {"label": "L", "path": ROOT,
                                    "index": 1, "total": 2, "pct": 50.0,
                                    "file": "a.mp4"}
        try:
            with mock.patch.object(health.state, "ACTIVE_DOWNLOADS", {}):
                text = health.render_now()
        finally:
            acgdb_dl._WORKER.running = {}
        self.assertIn("acgdb", text)
        self.assertIn("第 1/2 个", text)


if __name__ == "__main__":
    unittest.main()
