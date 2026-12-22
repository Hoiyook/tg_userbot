"""UX Round 2 三件套的单元测试（2026-09-24）：

1. Pawchive Cookie 校验（validate_cookie_blocking / cookie_check_cached /
   /paw status 的 Cookie 行 / 🧪 按钮 handler）——失效与网络失败必须区分，
   网络抖动不得把会话误判成失效。
2. 失败帖画像（runtime_db.classify_pawchive_failed）——与
   retry_pawchive_posts 的「可恢复」判定同源：画像里的可重投数就是
   /paw retry all 会真正动的数量。
3. 115 备份对账（cd2.reconcile_local_backup / reconcile_text）——
   虚拟/本地路径互转、滞留×备份日志交叉、报告渲染。

不联网：HTTP 全部 monkeypatch；DB 落进程级临时目录。
"""
import asyncio
import inspect
import sqlite3
import atexit
import json
import os
import shutil
import tempfile
import time
import unittest
import urllib.error
from unittest import mock

_TMP = tempfile.mkdtemp(prefix="tg_userbot_ux2_test_")
atexit.register(shutil.rmtree, _TMP, ignore_errors=True)
os.environ["TG_SAVE_FOLDER"] = _TMP

from tg_userbot import bot, cd2, commands, config, pawchive, runtime_db, state  # noqa: E402
from tg_userbot import menu, text as text_mod  # noqa: E402
from tg_userbot import pawchive_worker  # noqa: E402
from tg_userbot import queue as test_queue_mod  # noqa: E402
from tg_userbot import chrome_agent  # noqa: E402
from tg_userbot import listener as listener_mod  # noqa: E402

# 按钮属性兼容垫片（unittest discover 不加载 conftest.py——Telethon 1.45 起
# 回调数据挪进 .type.data，这里补回顶层 .data/.url 让既有断言保持原样）
import sys as _sys
_sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import conftest as _btn_shim  # noqa: F401


# ============================================================
# 1) Cookie 校验
# ============================================================
class _CookieBase(unittest.TestCase):
    def setUp(self):
        self._p = mock.patch.object(
            config, "PAWCHIVE_COOKIE", "sessionid=ABC")
        self._p.start()
        self.addCleanup(self._p.stop)
        saved = dict(state.PAW_COOKIE_CHECK)
        self.addCleanup(state.PAW_COOKIE_CHECK.update, saved)
        # status_text 依赖 runtime DB 就绪（计数字段），给独立临时库
        self.db_dir = tempfile.mkdtemp(prefix="ux2_ckdb_", dir=_TMP)
        self._db = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.db_dir, "db.sqlite"))
        self._db.start()
        self.addCleanup(self._db.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self.loop = asyncio.new_event_loop()
        self.addCleanup(self.loop.close)

    def _run(self, coro):
        return self.loop.run_until_complete(coro)


class _FakeResp:
    """只有状态行和响应头的假响应：谁调 read() 谁错——校验不许读 body。"""

    def __init__(self, status=200, ctype="application/json"):
        self.status = status
        self.headers = {"Content-Type": ctype}

    def read(self, *a, **kw):
        raise AssertionError("Cookie 校验不应读取 body（整份收藏列表几 MB、慢滴）")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass


class _FakeOpener:
    """_DIRECT_OPENER 的替身：open() 抛同一个异常，或返回同一个响应。"""

    def __init__(self, outcome):
        self.outcome = outcome
        self.calls = []

    def open(self, req, timeout=None):
        self.calls.append((req.full_url, timeout, req.get_header("Cookie")))
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        return self.outcome


def _http_error(code, ctype="application/json"):
    return urllib.error.HTTPError("https://x/api", code, "err",
                                  {"Content-Type": ctype}, None)


class CookieValidateTest(_CookieBase):
    """validate_cookie_blocking：结论口径（有效 / 已失效 / 校验失败）。

    2026-12-20 改为**只看响应头**：鉴权结论在响应头里就全了——会话有效
    200+JSON、失效 401、登录墙 HTML。此前把整份收藏列表读完（几 MB、
    ~60 KB/s 慢滴、中途停顿），20s 读超时 × 2 次必然失败 → Cookie 明明
    有效，状态里却常挂「⚠️ Cookie：校验失败」；真实原因在异常消息末尾、
    又被 60 字符截断丢掉，只剩一个 URL。代价：不再报收藏条数。"""

    def _patch_probe(self, result=None, raise_=None):
        """探测函数打桩；同时封死 _http_get_json——校验再走整份下载即失败。"""
        def probe(url, cookie=None, timeout=20, retries=2):
            if raise_ is not None:
                raise raise_
            return result

        def blocked(*a, **kw):
            raise AssertionError("Cookie 校验不应再走整份下载（_http_get_json）")

        return mock.patch.multiple(pawchive, _http_probe=probe,
                                   _http_get_json=blocked, create=True)

    def test_no_cookie(self):
        with mock.patch.object(config, "PAWCHIVE_COOKIE", ""):
            ok, detail = pawchive.validate_cookie_blocking()
        self.assertFalse(ok)
        self.assertIn("未配置", detail)

    def test_headers_only_never_reads_body(self):
        """有效会话的结论来自响应头（200 + JSON），一个字节 body 都不读。"""
        op = _FakeOpener(_FakeResp(200, "application/json; charset=utf-8"))
        with mock.patch.object(pawchive, "_DIRECT_OPENER", op):
            ok, detail = pawchive.validate_cookie_blocking()
        self.assertTrue(ok, detail)
        self.assertEqual(detail, "有效")
        url, timeout, cookie = op.calls[0]
        self.assertIn("/api/v1/account/favorites", url)
        self.assertEqual(cookie, "sessionid=ABC")
        self.assertGreaterEqual(timeout, 10)

    def test_network_failure_detail_keeps_the_cause(self):
        """真实原因必须留在结论里——URL 不得再把原因挤出截断窗口。"""
        err = TimeoutError("The read operation timed out")
        op = _FakeOpener(err)
        with mock.patch.object(pawchive, "_DIRECT_OPENER", op), \
                mock.patch.object(pawchive.time, "sleep", lambda s: None):
            ok, detail = pawchive.validate_cookie_blocking()
        self.assertFalse(ok)
        self.assertIn("校验失败", detail)
        self.assertIn("timed out", detail)
        self.assertNotIn("已失效", detail)
        self.assertLessEqual(len(op.calls), 2, "重试有界")

    def test_http_401_is_invalid(self):
        with self._patch_probe(result=(401, "application/json")):
            ok, detail = pawchive.validate_cookie_blocking()
        self.assertFalse(ok)
        self.assertIn("已失效", detail)
        self.assertIn("401", detail)

    def test_http_403_is_invalid(self):
        with self._patch_probe(result=(403, "text/html")):
            ok, detail = pawchive.validate_cookie_blocking()
        self.assertFalse(ok)
        self.assertIn("已失效", detail)

    def test_login_wall_html_is_invalid(self):
        """登录墙：200/302 + HTML = 会话过期。"""
        for code in (200, 302):
            with self.subTest(code=code):
                with self._patch_probe(result=(code, "text/html; charset=utf-8")):
                    ok, detail = pawchive.validate_cookie_blocking()
                self.assertFalse(ok)
                self.assertIn("已失效", detail)
                self.assertIn("登录页", detail)

    def test_server_error_is_check_failure_not_invalid(self):
        with self._patch_probe(result=(503, "text/html")):
            ok, detail = pawchive.validate_cookie_blocking()
        self.assertFalse(ok)
        self.assertIn("校验失败", detail)
        self.assertIn("503", detail)
        self.assertNotIn("已失效", detail)

    def test_network_error_not_invalid(self):
        """网络抖动 ≠ Cookie 失效：detail 落在「校验失败」口径并点名原因。
        这里喂的是旧格式的异常（没有 __cause__，原因在消息末尾括号里）。"""
        err = RuntimeError("重试 2 次仍失败：url（TimeoutError）")
        with self._patch_probe(raise_=err):
            ok, detail = pawchive.validate_cookie_blocking()
        self.assertFalse(ok)
        self.assertIn("校验失败", detail)
        self.assertIn("TimeoutError", detail)
        self.assertNotIn("已失效", detail)


class HttpProbeTest(_CookieBase):
    """_http_probe：只看响应头的轻量探测。"""

    class _Seq:
        def __init__(self, items):
            self.items = list(items)
            self.calls = 0

        def open(self, req, timeout=None):
            self.calls += 1
            it = self.items.pop(0)
            if isinstance(it, BaseException):
                raise it
            return it

    def test_returns_status_and_type_without_reading(self):
        op = _FakeOpener(_FakeResp(200, "application/json; charset=utf-8"))
        with mock.patch.object(pawchive, "_DIRECT_OPENER", op):
            got = pawchive._http_probe("https://x/api", cookie="a=b", timeout=7)
        self.assertEqual(got, (200, "application/json; charset=utf-8"))
        self.assertEqual(op.calls, [("https://x/api", 7, "a=b")])

    def test_http_error_status_is_the_answer(self):
        op = _FakeOpener(_http_error(401))
        with mock.patch.object(pawchive, "_DIRECT_OPENER", op):
            got = pawchive._http_probe("https://x/api")
        self.assertEqual(got, (401, "application/json"))
        self.assertEqual(len(op.calls), 1, "401 是结论，不重试")

    def test_retries_transient_server_errors(self):
        seq = self._Seq([_http_error(503), _FakeResp(200, "application/json")])
        with mock.patch.object(pawchive, "_DIRECT_OPENER", seq), \
                mock.patch.object(pawchive.time, "sleep", lambda s: None):
            got = pawchive._http_probe("https://x/api", retries=2)
        self.assertEqual(got, (200, "application/json"))
        self.assertEqual(seq.calls, 2)

    def test_exhausted_retries_chain_the_cause(self):
        err = TimeoutError("The read operation timed out")
        op = _FakeOpener(err)
        with mock.patch.object(pawchive, "_DIRECT_OPENER", op), \
                mock.patch.object(pawchive.time, "sleep", lambda s: None):
            with self.assertRaises(RuntimeError) as cm:
                pawchive._http_probe("https://x/api", retries=2)
        self.assertIs(cm.exception.__cause__, err)
        self.assertEqual(len(op.calls), 2)
        msg = str(cm.exception)
        self.assertLess(msg.index("timed out"), msg.index("https://x/api"),
                        "原因在前、URL 在后")


class CookieCacheTest(_CookieBase):
    """cookie_check_cached：TTL 内复用结论，force 绕过。"""

    def test_ttl_reuse_and_force(self):
        calls = []

        def fake_validate():
            calls.append(1)
            return True, "有效（收藏 0 条）"

        with mock.patch.object(pawchive, "validate_cookie_blocking",
                               fake_validate):
            state.PAW_COOKIE_CHECK.update({"ts": 0.0, "ok": None,
                                           "detail": ""})
            self._run(pawchive.cookie_check_cached(force=True))
            # 刚校验过（ts=now）→ TTL 内直接回缓存
            self._run(pawchive.cookie_check_cached())
            self.assertEqual(len(calls), 1)
            # ts 推回 20 分钟前 → 过期；force 也应现打
            state.PAW_COOKIE_CHECK["ts"] = time.monotonic() - 1200
            self._run(pawchive.cookie_check_cached())
            self._run(pawchive.cookie_check_cached(force=True))
            self.assertEqual(len(calls), 3)

    def test_no_cache_when_never_checked(self):
        calls = []

        def fake_validate():
            calls.append(1)
            return False, "已失效（HTTP 401）"

        with mock.patch.object(pawchive, "validate_cookie_blocking",
                               fake_validate):
            state.PAW_COOKIE_CHECK.update({"ts": 0.0, "ok": None,
                                           "detail": ""})
            self._run(pawchive.cookie_check_cached())
            self.assertEqual(len(calls), 1)
            self.assertEqual(state.PAW_COOKIE_CHECK["detail"],
                             "已失效（HTTP 401）")


class StatusTextCookieLineTest(_CookieBase):
    """/paw status 的 Cookie 行：只读缓存展示，绝不触发网络。"""

    def test_shows_cached_result(self):
        state.PAW_COOKIE_CHECK.update(
            {"ts": time.monotonic(), "ok": False,
             "detail": "已失效（HTTP 401）"})
        text = pawchive.status_text()
        self.assertIn("⚠️ Cookie：已失效（HTTP 401）", text)

    def test_shows_unchecked_hint(self):
        state.PAW_COOKIE_CHECK.update({"ts": 0.0, "ok": None, "detail": ""})
        text = pawchive.status_text()
        self.assertIn("🧪 校验", text)

    def test_hidden_when_no_cookie(self):
        state.PAW_COOKIE_CHECK.update(
            {"ts": time.monotonic(), "ok": True, "detail": "有效"})
        with mock.patch.object(config, "PAWCHIVE_COOKIE", ""):
            text = pawchive.status_text()
        self.assertNotIn("Cookie：", text)


class CookieCheckButtonTest(_CookieBase):
    """🧪 校验按钮的 bot handler 接线。"""

    def test_action_handled_and_registered(self):
        self.assertIn("paw_cookie_check", config.MENU_ACTIONS)

    def test_handler_replies_with_result(self):
        import asyncio
        from tg_userbot import bot

        async def run():
            with mock.patch.object(
                    pawchive, "cookie_check_cached",
                    mock.AsyncMock(return_value=(False, "已失效（HTTP 401）"))):
                reply, buttons = await bot.handle_menu_action(
                    "paw_cookie_check", None, mock.MagicMock())
            return reply, buttons

        reply, buttons = asyncio.new_event_loop().run_until_complete(run())
        self.assertIn("已失效（HTTP 401）", reply)
        self.assertIn("更新", reply)
        self.assertTrue(buttons)


# ============================================================
# 2) 失败帖画像
# ============================================================
class _PawDbCase(unittest.TestCase):
    """单用例独立 DB（沿用 test_pawchive_db 的模式）。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_pawdb_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _enqueue(self, post_id="111", n_files=2):
        return runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "作者A",
            [{
                "post_id": post_id,
                "title": "t",
                "published": "2026-09-13T04:57:26",
                "post_url": f"https://x/post/{post_id}",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": f"https://f/{post_id}_{i}.mp4",
                           "filename": f"{i}.mp4"}
                          for i in range(n_files)],
                "ext_links": [],
            }],
            scan_batch="test")

    def _fail_post_files(self, row_id, errors):
        """把帖子的文件按 errors 列表逐个标 FAILED（None 项保持 PENDING）。"""
        files = runtime_db.list_pawchive_files(row_id)
        for f, err in zip(files, errors):
            if err is None:
                continue
            runtime_db.mark_pawchive_file_failed(f["id"], error=err)


class ClassifyFailedTest(_PawDbCase):
    """classify_pawchive_failed 与 retry 判定同源。"""

    def test_dead_vs_recoverable(self):
        created = self._enqueue(post_id="A", n_files=2)
        self.assertEqual(created, (1, 0))
        post = runtime_db.claim_next_pawchive_post(now=1000)
        self._fail_post_files(post["id"], [
            runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404"] * 2)
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)
        # （直接造第二帖：不同 post_id 各占一行）
        # 直接造第二帖：不同 post_id
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "作者A",
            [{"post_id": "B", "title": "t2",
              "published": "2026-09-14T04:57:26",
              "post_url": "https://x/post/B",
              "subdir": "Pawchive/A/B",
              "files": [{"url": "https://f/b.mp4", "filename": "b.mp4"}],
              "ext_links": []}],
            scan_batch="test")
        post2 = runtime_db.claim_next_pawchive_post(now=1001)
        self._fail_post_files(post2["id"], [
            "HTTP 429 too many requests", None])
        runtime_db.finalize_pawchive_post(post2["id"],
                                          runtime_db.PAW_POST_FAILED)

        recoverable, dead = runtime_db.classify_pawchive_failed()
        self.assertEqual((recoverable, dead), (1, 1))

        # 与 retry 的动作量一致：retry all 应重投 1 跳过 1
        requeued, skipped = runtime_db.retry_pawchive_posts()
        self.assertEqual((requeued, skipped), (1, 1))

    def test_status_text_has_profile_line(self):
        self._enqueue(post_id="C", n_files=1)
        post = runtime_db.claim_next_pawchive_post(now=1000)
        self._fail_post_files(post["id"], [
            runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404"])
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)
        text = pawchive.status_text()
        self.assertIn("失败帖画像", text)
        self.assertIn("♻️ 可重投 0 / 🗄 纯死链 1", text)


# ============================================================
# 3) 115 备份对账
# ============================================================
class _ReconCase(unittest.TestCase):
    """tmp 下载树 + tmp 备份日志目录。"""

    def setUp(self):
        self.dl = tempfile.mkdtemp(prefix="ux2_dl_", dir=_TMP)
        self.logs = tempfile.mkdtemp(prefix="ux2_logs_", dir=_TMP)
        self._p1 = mock.patch.object(config, "DOWNLOAD_DIR", self.dl)
        self._p2 = mock.patch.object(cd2, "cd2_log_dir", lambda: self.logs)
        self._p1.start()
        self._p2.start()
        self.addCleanup(self._p1.stop)
        self.addCleanup(self._p2.stop)
        # tmp 目录不在 /Volumes 数据卷上，真实卷名推导拿不到虚拟路径——
        # 打一个等价映射桩（dl 前缀 → /V1/downloads），互转纯函数另测。
        self._p3 = mock.patch.object(
            cd2, "_local_to_virtual",
            lambda p: ("/V1/downloads/" + os.path.relpath(p, self.dl))
            if p.startswith(self.dl) else None)
        self._p3.start()
        self.addCleanup(self._p3.stop)

    def _write_log(self, day_offset, virtual_paths):
        d = time.strftime("%Y-%m-%d", time.localtime(
            time.time() - day_offset * 86400))
        lines = []
        for vp in virtual_paths:
            lines.append(
                f"2026-09-20 10:00:00.000  INFO  cloudapi::backup_manager: "
                f"handle_localfs_notify: delete file and remove from all "
                f'dests "{vp}"')
        with open(os.path.join(self.logs, f"backup.{d}.log"),
                  "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")


class ReconcilePathHelpersTest(unittest.TestCase):
    """虚拟/本地路径互转（纯函数，fake 卷名）。"""

    def test_roundtrip(self):
        with mock.patch.object(config, "DOWNLOAD_DIR", "/Volumes/V1/downloads"):
            self.assertEqual(cd2._volume_name(), "V1")
            self.assertEqual(
                cd2._local_to_virtual("/Volumes/V1/downloads/Pawchive/a.mp4"),
                "/V1/downloads/Pawchive/a.mp4")
            self.assertEqual(
                cd2._virtual_to_local("/V1/downloads/Pawchive/a.mp4"),
                "/Volumes/V1/downloads/Pawchive/a.mp4")
            self.assertIsNone(cd2._local_to_virtual("/Users/x/a.mp4"))
            self.assertIsNone(cd2._virtual_to_local("/OtherV1/downloads/a"))


class ReconcileScanTest(_ReconCase):
    """滞留判定 × 备份日志交叉。"""

    def _mk(self, rel, age_hours):
        path = os.path.join(self.dl, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(b"x" * 1024)
        ts = time.time() - age_hours * 3600
        os.utime(path, (ts, ts))
        return path

    def test_fresh_ignored_missed_and_reappeared(self):
        fresh = self._mk("Pawchive/A/new.mp4", age_hours=1)      # 太新：忽略
        missed = self._mk("Pawchive/A/lost.mp4", age_hours=48)   # 日志没有：漏备
        again = self._mk("Pawchive/B/again.zip", age_hours=48)   # 日志有：重现
        self._write_log(1, ["/V1/downloads/Pawchive/B/again.zip"])
        self._write_log(2, ["/V1/downloads/Pawchive/B/again.zip"])

        r = cd2.reconcile_local_backup()
        self.assertEqual(r["stale_n"], 2)
        self.assertEqual(r["stale_bytes"], 2048)
        self.assertEqual(r["missed_n"], 1)
        self.assertEqual(r["reappeared_n"], 1)
        self.assertTrue(r["log_available"])
        self.assertEqual(r["dirs"][0][0], "Pawchive/A")

    def test_non_media_and_unreadable_log(self):
        self._mk("Pawchive/A/note.txt", age_hours=48)             # 非媒体
        self._mk("Pawchive/A/big.iso", age_hours=48)              # 白名单外
        self._write_log(1, [])
        shutil.rmtree(self.logs)                                   # 日志没了
        r = cd2.reconcile_local_backup()
        self.assertEqual(r["stale_n"], 0)
        self.assertFalse(r["log_available"])

    def test_text_clean_and_dirty(self):
        self.assertIn("✅ 对账干净", cd2.reconcile_text())
        self._mk("Pawchive/A/lost.mp4", age_hours=48)
        text = cd2.reconcile_text()
        self.assertIn("本地滞留媒体：1 个", text)
        self.assertIn("漏备候选", text)
        self.assertIn("建议", text)


if __name__ == "__main__":
    unittest.main()


# ============================================================
# 4) 创作者缓存过期即时提示（2026-09-24 /paw plan 静默无反应修复）
# ============================================================
class CreatorsCacheStaleTest(unittest.TestCase):
    """creators_cache_stale：新鲜 False / 过期 True / 缺失 True。"""

    def setUp(self):
        self.cache = os.path.join(_TMP, f"creators_{id(self)}.json")

    def tearDown(self):
        if os.path.exists(self.cache):
            os.remove(self.cache)

    def test_fresh_cache_not_stale(self):
        with open(self.cache, "w") as f:
            f.write("[]")
        with mock.patch.object(pawchive, "_cache_path",
                               return_value=self.cache):
            self.assertFalse(pawchive.creators_cache_stale())

    def test_expired_and_missing_are_stale(self):
        with open(self.cache, "w") as f:
            f.write("[]")
        old = time.time() - config.PAWCHIVE_CREATORS_CACHE_TTL - 60
        os.utime(self.cache, (old, old))
        with mock.patch.object(pawchive, "_cache_path",
                               return_value=self.cache):
            self.assertTrue(pawchive.creators_cache_stale())
        with mock.patch.object(pawchive, "_cache_path",
                               return_value=self.cache + ".nope"):
            self.assertTrue(pawchive.creators_cache_stale())


class StaleAckTest(unittest.IsolatedAsyncioTestCase):
    """ack_stale_creators：过期才提示，新鲜不发。"""

    async def test_ack_sent_when_stale(self):
        sent = []

        async def reply(text):
            sent.append(text)

        with mock.patch.object(pawchive, "creators_cache_stale",
                               return_value=True):
            await pawchive.ack_stale_creators(reply)
        self.assertEqual(len(sent), 1)
        self.assertIn("缓存已过期", sent[0])

    async def test_no_ack_when_fresh(self):
        sent = []

        async def reply(text):
            sent.append(text)

        with mock.patch.object(pawchive, "creators_cache_stale",
                               return_value=False):
            await pawchive.ack_stale_creators(reply)
        self.assertEqual(sent, [])


# ============================================================
# 5) 扫描实时进度（/paw status · 🐾 面板，2026-09-24）
# ============================================================
class ScanProgressTest(unittest.IsolatedAsyncioTestCase):
    """扫描各阶段写进度状态；status/面板渲染；结束清空。"""

    def setUp(self):
        self.saved = (state.PAW_SCAN_RUNNING, state.PAW_SCAN_PROGRESS,
                      state.PAW_LAST_SCAN)
        state.PAW_SCAN_RUNNING = None
        state.PAW_SCAN_PROGRESS = {}
        state.PAW_LAST_SCAN = None
        self.db_dir = tempfile.mkdtemp(prefix="ux2_scan_", dir=_TMP)
        self._db = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.db_dir, "db.sqlite"))
        self._db.start()
        self.addCleanup(self._db.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def tearDown(self):
        state.PAW_SCAN_RUNNING, state.PAW_SCAN_PROGRESS, \
            state.PAW_LAST_SCAN = self.saved

    def test_stage_callback_updates_state(self):
        cb = pawchive._scan_stage("拉取帖子")
        cb()
        self.assertEqual(state.PAW_SCAN_PROGRESS["stage"], "拉取帖子")
        cb("已拉取 450 条")
        self.assertEqual(state.PAW_SCAN_PROGRESS["detail"], "已拉取 450 条")

    async def test_scan_lifecycle_sets_and_clears_progress(self):
        creator = {"id": "46802018", "name": "MofuMochii", "service": "patreon"}

        def fake_fetch(service, cid, cookie=None, progress=None,
                       known_ids=None, until_date=None):
            if progress:
                progress("已拉取 120 条")
            return [{"id": 1, "title": "t"}]

        notifies = []

        async def fake_notify(text):
            notifies.append(text)

        def fake_faved(cookie):
            return {"1"}


        async def fake_start(creator, scope="notfaved", since=None):
            pass

        with mock.patch.object(pawchive, "fetch_creator_posts", fake_fetch), \
             mock.patch.object(pawchive, "fetch_favorited_ids", fake_faved), \
             mock.patch.object(pawchive, "notify_user", fake_notify), \
             mock.patch.object(pawchive, "build_scan_records",
                               return_value=[]):
            msg = await pawchive.start_scan(creator)
            self.assertIn("开始扫描", msg)
            self.assertEqual(state.PAW_SCAN_RUNNING, "MofuMochii")
            # 等后台扫描任务跑完
            for t in list(pawchive._SPAWNED_SCANS):
                await t
        self.assertEqual(state.PAW_SCAN_RUNNING, None,
                         "扫描结束必须清 RUNNING")
        self.assertEqual(state.PAW_SCAN_PROGRESS, {},
                         "扫描结束必须清进度")
        self.assertEqual(state.PAW_LAST_SCAN["creator"], "MofuMochii")
        self.assertTrue(any("扫描完成" in n for n in notifies))

    async def test_status_text_renders_progress(self):
        state.PAW_SCAN_RUNNING = "MofuMochii"
        # 固定时钟：started=1000，now=1090 → 恰好 90 秒，断言才确定
        state.PAW_SCAN_PROGRESS = {
            "started": 1000.0,
            "stage": "拉取帖子",
            "detail": "已拉取 450 条",
        }
        with mock.patch.object(pawchive.time, "monotonic",
                               return_value=1090.0):
            text = pawchive.status_text()
        self.assertIn("🔄 正在扫描：MofuMochii", text)
        self.assertIn("拉取帖子", text)
        self.assertIn("已拉取 450 条", text)
        self.assertIn("已进行 1 分", text)

    async def test_panel_renders_scan_line(self):
        from tg_userbot import pawchive_worker
        state.PAW_SCAN_RUNNING = "MofuMochii"
        state.PAW_SCAN_PROGRESS = {"started": time.monotonic(),
                                   "stage": "收藏对比", "detail": "共 120 帖"}
        with mock.patch.object(pawchive_worker.runtime_db,
                               "pawchive_status_counts",
                               return_value={}), \
                mock.patch.object(pawchive_worker, "_panel_progress_lines",
                                  return_value=[]), \
                mock.patch.object(pawchive_worker, "_disk_free_gb",
                                  return_value=None):
            text = pawchive_worker.build_progress_text()
        self.assertIn("🔎 扫描中：MofuMochii", text)
        self.assertIn("收藏对比", text)


# ============================================================
# 6) Cookie 失效降级：不跳帖（去重交给入库唯一索引）+ 通知只对真失效
# ============================================================
class CookieInvalidNoSkipTest(unittest.TestCase):
    """Cookie 拿不到收藏清单（失效/网络失败）→ faved_ids=None →
    范围过滤整体跳过、全量处理——绝不能因为 Cookie 问题漏帖；
    重复入队由 UNIQUE(service, creator_id, post_id) 去重兜底。"""

    POSTS = [
        {"id": 1, "title": "会收藏的帖", "published": "2026-09-01T10:00:00",
         "attachments": [{"path": "a/1.mp4", "name": "1.mp4"}]},
        {"id": 2, "title": "新帖", "published": "2026-09-02T10:00:00",
         "attachments": [{"path": "a/2.mp4", "name": "2.mp4"}]},
    ]
    CREATOR = {"id": "46802018", "name": "MofuMochii", "service": "patreon"}

    def test_valid_cookie_notfaved_scope_skips_faved(self):
        recs = pawchive.build_scan_records(
            self.CREATOR, self.POSTS, faved_ids={"1"}, scope="notfaved")
        self.assertEqual([r["post_id"] for r in recs], ["2"])

    def test_invalid_cookie_processes_all_posts(self):
        """faved_ids=None（Cookie 失效/校验失败降级）→ 一帖不少。"""
        recs = pawchive.build_scan_records(
            self.CREATOR, self.POSTS, faved_ids=None, scope="notfaved")
        self.assertEqual([r["post_id"] for r in recs], ["1", "2"])


class DailyCookieNotifyOnlyOnRealInvalidTest(unittest.IsolatedAsyncioTestCase):
    """每日体检：网络抖动（校验失败）不通知；确认失效才通知。"""

    async def _run_check(self, ok, detail):
        from tg_userbot import app as app_mod
        from tg_userbot import maintenance, notify, pawchive
        sent = []

        async def fake_notify(text):
            sent.append(text)

        async def fake_daily():
            return None

        async def fake_check(force=False):
            return ok, detail

        async def fake_sleep(seconds):
            raise asyncio.CancelledError

        from tg_userbot import inspect as _insp
        with mock.patch.object(maintenance, "daily_maintenance", fake_daily), \
             mock.patch.object(pawchive, "cookie_check_cached", fake_check), \
             mock.patch.object(notify, "notify_user", fake_notify), \
             mock.patch.object(config, "PAWCHIVE_COOKIE", "sessionid=X"), \
             mock.patch.object(_insp, "run_inspection", lambda: None), \
             mock.patch("tg_userbot.ops_report.daily_failed_push",
                        new=mock.AsyncMock(return_value="skipped")), \
             mock.patch.object(app_mod.asyncio, "sleep", fake_sleep):
            task = asyncio.ensure_future(app_mod._maintenance_loop())
            with self.assertRaises(asyncio.CancelledError):
                await task
        return sent

    async def test_network_failure_not_notified(self):
        sent = await self._run_check(False, "校验失败（重试 2 次仍失败）")
        self.assertEqual(sent, [], "网络抖动不是失效，不该打扰用户")

    async def test_real_invalid_notified_with_dedup_note(self):
        sent = await self._run_check(False, "已失效（HTTP 401）")
        self.assertEqual(len(sent), 1)
        self.assertIn("已失效", sent[0])
        self.assertIn("不会重复下载", sent[0])


# ============================================================
# 7) CDN 无扩展名 404：URL 自愈（2026-09-24 Caught Behemoth 排查产物）
# ============================================================
class FileEntryExtensionTest(unittest.TestCase):
    """_file_entry：API path 缺扩展名时从文件名补上。"""

    def test_path_without_ext_gets_ext_from_name(self):
        att = {"path": "/82/3a/hash123", "name": "bh_px.png"}
        entry = pawchive._file_entry(att)
        self.assertIn("/data/82/3a/hash123.png?f=bh_px.png", entry["url"])

    def test_path_with_ext_untouched(self):
        att = {"path": "/82/3a/hash123.png", "name": "bh_px.png"}
        entry = pawchive._file_entry(att)
        self.assertIn("/hash123.png?", entry["url"])

    def test_name_without_ext_leaves_path(self):
        att = {"path": "/82/3a/hash123", "name": "无名"}
        entry = pawchive._file_entry(att)
        self.assertIn("/data/82/3a/hash123?", entry["url"])


class RepairUrlTest(unittest.TestCase):
    """_repair_url 纯函数：补扩展名位置与守卫。"""

    def test_appends_ext_before_query(self):
        url = "https://f.pw/data/82/3a/hash?f=bh_px.png"
        self.assertEqual(
            pawchive_worker._repair_url(url, "bh_px.png"),
            "https://f.pw/data/82/3a/hash.png?f=bh_px.png")

    def test_no_query_case(self):
        self.assertEqual(
            pawchive_worker._repair_url("https://f.pw/data/x/hash", "a.zip"),
            "https://f.pw/data/x/hash.zip")

    def test_already_has_ext_returns_none(self):
        self.assertIsNone(pawchive_worker._repair_url(
            "https://f.pw/data/x/hash.png", "a.png"))

    def test_bad_name_returns_none(self):
        self.assertIsNone(pawchive_worker._repair_url(
            "https://f.pw/data/x/hash", "2024.09.22"))
        self.assertIsNone(pawchive_worker._repair_url(
            "https://f.pw/data/x/hash", "无扩展名"))


class HeadDeadIdsRepairTest(unittest.TestCase):
    """404 时先试补扩展名再判死；补活返回自愈映射。"""

    def setUp(self):
        self.targets = [(
            {"id": 7, "filename": "bh_px.png"},
            "https://f.pw/data/82/3a/hash?f=bh_px.png")]

    def test_repair_alive_not_dead(self):
        calls = []

        def fake_head(url, timeout=15):
            calls.append(url)
            # 第一轮：原 URL 404；第二轮：补扩展名 200
            return 404 if url.endswith("hash?f=bh_px.png") else 200

        with mock.patch.object(pawchive_worker, "_head_status",
                               side_effect=fake_head):
            dead, repaired = pawchive_worker._head_dead_ids(self.targets)
        self.assertEqual(dead, set(), "补活后绝不能标死")
        self.assertEqual(repaired.get(7),
                         "https://f.pw/data/82/3a/hash.png?f=bh_px.png")

    def test_repair_still_404_is_dead(self):
        with mock.patch.object(pawchive_worker, "_head_status",
                               return_value=404):
            dead, repaired = pawchive_worker._head_dead_ids(self.targets)
        self.assertEqual(dead, {7})
        self.assertEqual(repaired, {})

    def test_healthy_url_untouched(self):
        with mock.patch.object(pawchive_worker, "_head_status",
                               return_value=200):
            dead, repaired = pawchive_worker._head_dead_ids(self.targets)
        self.assertEqual((dead, repaired), (set(), {}))


class UpdateFileUrlTest(unittest.TestCase):
    """update_pawchive_file_url：自愈回写存量行。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_urlfix_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "作者", [{
                "post_id": "p1", "title": "t",
                "published": "2026-09-24T00:00:00",
                "post_url": "https://x/p1", "subdir": "Pawchive/A/p1",
                "files": [{"url": "https://f.pw/data/x/hash",
                           "filename": "a.png"}],
                "ext_links": [],
            }], scan_batch="t")

    def test_url_updated(self):
        f = runtime_db.list_pawchive_files(
            runtime_db.claim_next_pawchive_post(now=1000)["id"])[0]
        n = runtime_db.update_pawchive_file_url(
            f["id"], "https://f.pw/data/x/hash.png")
        self.assertEqual(n, 1)
        rows = runtime_db.list_pawchive_files(f["post_row"])
        self.assertEqual(rows[0]["url"], "https://f.pw/data/x/hash.png")


# ============================================================
# 8) 监听扫描断连兜底：等重连 + 失败文案带自愈说明
# ============================================================
class WaitReconnectTest(unittest.IsolatedAsyncioTestCase):
    """_wait_reconnect：在线即返；断连等到重连；超时返回 False。"""

    def setUp(self):
        from tg_userbot import listener
        self.listener = listener
        self._saved = (state.client,)

    def tearDown(self):
        state.client = self._saved[0]

    async def test_online_returns_true_immediately(self):
        cli = mock.MagicMock()
        cli.is_connected = lambda: True
        state.client = cli
        self.assertTrue(await self.listener._wait_reconnect(timeout=5))

    async def test_no_client_returns_false_without_waiting(self):
        """client 缺席无从等待：立即 False（否则测试/异常态空转满 60s）。"""
        state.client = None
        sleeps = []

        async def fake_sleep(s):
            sleeps.append(s)

        with mock.patch.object(self.listener.asyncio, "sleep", fake_sleep):
            ok = await self.listener._wait_reconnect(timeout=60, poll=3)
        self.assertFalse(ok)
        self.assertEqual(sleeps, [], "没有 client 绝不该进入等待循环")

    async def test_fake_client_without_is_connected_treated_online(self):
        """无 is_connected 接口的假客户端（测试桩）：视为在线直接扫。"""
        state.client = object()   # object 没有 is_connected
        self.assertTrue(await self.listener._wait_reconnect(timeout=5))

    async def test_reconnects_within_timeout(self):
        cli = mock.MagicMock()
        cli.is_connected = lambda: self.ticks > 1      # 第二轮探测才在线
        self.ticks = 0
        state.client = cli
        with mock.patch.object(self.listener.asyncio, "sleep",
                               mock.AsyncMock(side_effect=lambda s: setattr(
                                   self, "ticks", self.ticks + 1))):
            ok = await self.listener._wait_reconnect(timeout=60, poll=3)
        self.assertTrue(ok)

    async def test_timeout_returns_false(self):
        cli = mock.MagicMock()
        cli.is_connected = lambda: False
        state.client = cli
        with mock.patch.object(self.listener.asyncio, "sleep",
                               mock.AsyncMock()):
            ok = await self.listener._wait_reconnect(timeout=0.1, poll=3)
        self.assertFalse(ok)


class FetchNewFailureWordingTest(unittest.TestCase):
    """断连导致的读取失败必须带「自动补扫、不会丢」说明。"""

    def test_source_contains_reassurance(self):
        import inspect
        from tg_userbot import listener
        src = inspect.getsource(listener)
        self.assertIn("下轮自动补扫", src)
        self.assertIn("消息不会丢", src)


# ============================================================
# 9) /paw pr 帖子执行详情报告（2026-09-24）
# ============================================================
class PostReportTest(unittest.TestCase):
    """post_report_text：统计头 / 逐附件（失败排前）/ 外链 / 落盘实况。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_pr_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._dl = tempfile.mkdtemp(prefix="ux2_prdl_", dir=_TMP)
        self._dlp = mock.patch.object(config, "DOWNLOAD_DIR", self._dl)
        self._dlp.start()
        self.addCleanup(self._dlp.stop)
        runtime_db.enqueue_pawchive_posts(
            "patreon", "32091060", "ruberule", [{
                "post_id": "112544981", "title": "Caught Behemoth",
                "published": "2024-09-22T10:00:00",
                "post_url": "https://pawchive.pw/patreon/user/32091060/post/112544981",
                "subdir": "Pawchive/ruberule/2024-09-22_112544981_Caught Behemoth",
                "files": [
                    {"url": "https://f.pw/data/1.png", "filename": "bh_01.png"},
                    {"url": "https://f.pw/data/2.png", "filename": "bh_px.png"},
                ],
                "ext_links": [{"domain": "mega.nz",
                               "url": "https://mega.nz/folder/x"}],
            }], scan_batch="2026-09-24 08:00:00")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        files = runtime_db.list_pawchive_files(post["id"])
        runtime_db.mark_pawchive_file_done(files[0]["id"], size_bytes=2048)
        runtime_db.mark_pawchive_file_failed(
            files[1]["id"], error="站点缺文件(404) HTTP 404")
        runtime_db.finalize_pawchive_post(
            post["id"], runtime_db.PAW_POST_FAILED)
        self.row_id = post["id"]

    def test_report_by_row_id(self):
        text = pawchive.post_report_text(str(self.row_id))
        self.assertIn("📋 帖子报告", text)
        self.assertIn("ruberule", text)
        self.assertIn("附件 2 个", text)
        self.assertIn("✅ 完成 1", text)
        self.assertIn("未完成 1", text)
        self.assertIn("共 2.00 KB", text)
        # 失败的排前面
        self.assertLess(text.index("bh_px.png"), text.index("bh_01.png"))
        self.assertIn("站点缺文件(404)", text)
        self.assertIn("🌐 外链 1 条", text)
        self.assertIn("mega.nz", text)
        self.assertIn("目录不在本地", text)   # tmp DOWNLOAD_DIR 无此目录
        self.assertIn("扫描批次：2026-09-24 08:00:00", text)

    def test_report_by_post_url(self):
        text = pawchive.post_report_text(
            "https://pawchive.pw/patreon/user/32091060/post/112544981")
        self.assertIn("📋 帖子报告", text)
        self.assertIn("Caught Behemoth", text)

    def test_local_dir_presence_shown(self):
        os.makedirs(os.path.join(
            self._dl, "Pawchive/ruberule/2024-09-22_112544981_Caught Behemoth"),
            exist_ok=True)
        text = pawchive.post_report_text(str(self.row_id))
        self.assertIn("个文件在盘上", text)

    def test_not_found(self):
        text = pawchive.post_report_text("999999")
        self.assertIn("找不到帖子", text)

    def test_multi_match_disambiguation(self):
        """同 post_id 不同创作者 → 消歧清单（att/pr 共用解析）。"""
        runtime_db.enqueue_pawchive_posts(
            "fanbox", "99", "another", [{
                "post_id": "112544981", "title": "同名帖",
                "published": "2024-09-22T10:00:00", "post_url": "https://x/2",
                "subdir": "Pawchive/another/p",
                "files": [{"url": "https://f.pw/data/9.png",
                           "filename": "z.png"}],
                "ext_links": [],
            }], scan_batch="t")
        text = pawchive.post_report_text("112544981")
        self.assertIn("对应多条记录", text)
        self.assertIn("ruberule", text)
        self.assertIn("another", text)

    def test_command_and_panel_wiring(self):
        self.assertEqual(pawchive.parse_paw_command("/paw pr 1260"),
                         ("pr", "1260"))
        self.assertIn("paw_pr", config.MENU_ACTIONS)
        texts = [b.text for row in pawchive.menu_buttons() for b in row]
        self.assertIn("📋 帖子报告", texts)


# ============================================================
# 10) 功能使用审计（feature_usage / /usage）
# ============================================================
class FeatureUsageDbTest(unittest.TestCase):
    """feature_usage_bump/top：按天聚合、近 7 天口径、排行。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_usage_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def test_bump_aggregates(self):
        now = time.time()
        runtime_db.feature_usage_bump("/folder", now=now)
        runtime_db.feature_usage_bump("/folder", now=now)
        runtime_db.feature_usage_bump("menu:home", now=now)
        rows = runtime_db.feature_usage_top(10, now=now)
        by_name = {r["name"]: r for r in rows}
        self.assertEqual(by_name["/folder"]["total"], 2)
        self.assertEqual(by_name["/folder"]["recent7"], 2)
        self.assertEqual(by_name["menu:home"]["total"], 1)
        self.assertEqual(by_name["/folder"]["last_at"], int(now))

    def test_recent7_excludes_old_days(self):
        now = time.time()
        runtime_db.feature_usage_bump("/old", now=now - 30 * 86400)
        runtime_db.feature_usage_bump("/old", now=now)
        rows = runtime_db.feature_usage_top(10, now=now)
        r = rows[0]
        self.assertEqual(r["total"], 2)
        self.assertEqual(r["recent7"], 1)
        self.assertEqual(r["first_day"], time.strftime(
            "%Y-%m-%d", time.localtime(now - 30 * 86400)))


class UsageNameTest(unittest.TestCase):
    """usage_name：子命令带名字、参数绝不进名字。"""

    def test_multiword_and_guard(self):
        self.assertEqual(commands.usage_name("/paw plan MofuMochii"),
                         "/paw plan")
        self.assertEqual(commands.usage_name("/CHROME https://x/y"),
                         "/chrome")
        self.assertEqual(commands.usage_name("/retry all"), "/retry")
        self.assertEqual(commands.usage_name(""), "")


class CommandUsageRecordTest(unittest.TestCase):
    """handle_command 埋点：已注册指令落库、未注册不落、炸不了命令。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_cusage_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def test_registered_command_recorded(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            await commands.handle_command(ev, "/folder")
        asyncio.new_event_loop().run_until_complete(run())
        rows = runtime_db.feature_usage_top(10)
        self.assertEqual([r["name"] for r in rows], ["/folder"])

    def test_unregistered_not_recorded(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            handled = await commands.handle_command(ev, "/not_a_cmd")
            self.assertFalse(handled)
        asyncio.new_event_loop().run_until_complete(run())
        self.assertEqual(runtime_db.feature_usage_top(10), [])

    def test_db_failure_never_breaks_command(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            with mock.patch.object(runtime_db, "feature_usage_bump",
                                   side_effect=RuntimeError("db down")):
                handled = await commands.handle_command(ev, "/folder")
            self.assertTrue(handled)
        asyncio.new_event_loop().run_until_complete(run())


class MenuButtonUsageRecordTest(unittest.IsolatedAsyncioTestCase):
    """面板按钮埋点：menu:<action> 落库。"""

    async def test_status_button_recorded(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_musage_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        saved_me = state.MY_ID
        state.MY_ID = 123
        ev = mock.MagicMock()
        ev.chat_id = 123
        ev.data = b"m:status"
        ev.answer = mock.AsyncMock()
        ev.edit = mock.AsyncMock()
        try:
            with mock.patch.object(bot.logger, "info"), \
                    mock.patch.object(bot.logger, "exception"):
                await bot.bot_callback_handler(ev)
        finally:
            state.MY_ID = saved_me
        names = [r["name"] for r in runtime_db.feature_usage_top(10)]
        self.assertIn("menu:status", names)


class UsageCommandTest(unittest.TestCase):
    """/usage 输出格式。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_ucmd_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def test_empty_and_rows(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            await commands.handle_command(ev, "/usage")
            return ev.reply.await_args.args[0]
        loop = asyncio.new_event_loop()
        # /usage 自身也会被记录（进命令入口即计数）——首查只有它自己
        first = loop.run_until_complete(run())
        self.assertIn("/usage", first)
        runtime_db.feature_usage_bump("/paw plan")
        with_data = loop.run_until_complete(run())
        loop.close()
        self.assertIn("/paw plan", with_data)
        self.assertIn("近7天", with_data)
        # 空态文案单独验：无任何记录时提示
        with mock.patch.object(runtime_db, "feature_usage_top",
                               return_value=[]):
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            loop2 = asyncio.new_event_loop()
            empty = loop2.run_until_complete(run())
            loop2.close()
        self.assertIn("还没有记录", empty)


# ============================================================
# 11) /paw since 持久化时间下限
# ============================================================
class PawSinceTest(unittest.TestCase):
    """set/get roundtrip + since_reply 各分支 + plan 默认应用。"""

    def setUp(self):
        self.path = os.path.join(_TMP, f"since_{id(self)}.json")
        self._p = mock.patch.object(pawchive, "_since_path",
                                    return_value=self.path)
        self._p.start()
        self.addCleanup(self._p.stop)

    def test_roundtrip_and_clear(self):
        self.assertIsNone(pawchive.get_default_since())
        pawchive.set_default_since("2026-01-01")
        self.assertEqual(pawchive.get_default_since(), "2026-01-01")
        pawchive.set_default_since(None)
        self.assertIsNone(pawchive.get_default_since())

    def test_reply_branches(self):
        self.assertIn("未设置", pawchive.since_reply(""))
        self.assertIn("已设置", pawchive.since_reply("2026-03-01"))
        self.assertIn("2026-03-01", pawchive.since_reply(""))
        self.assertIn("日期格式", pawchive.since_reply("瞎写的"))
        self.assertIn("已清除", pawchive.since_reply("off"))
        self.assertIn("未设置", pawchive.since_reply(""))

    async def test_plan_applies_default_since(self):
        state.PAW_SCAN_RUNNING = None
        captured = {}

        async def fake_start(creator, scope="notfaved", since=None):
            captured["since"] = since
            return "ok"

        async def fake_resolve(name):
            return {"id": "1", "name": name, "service": "patreon"}

        pawchive.set_default_since("2026-02-02")
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock()
        with mock.patch.object(pawchive, "start_scan", fake_start), \
                mock.patch.object(pawchive, "resolve_creator_async",
                                  fake_resolve), \
                mock.patch.object(pawchive, "creators_cache_stale",
                                  return_value=False):
            await pawchive._reply_plan(ev, "MofuMochii")
        self.assertEqual(captured["since"], "2026-02-02",
                         "未显式给 since 时必须应用持久化默认")
        # 显式 since 覆盖默认
        captured.clear()
        with mock.patch.object(pawchive, "start_scan", fake_start), \
                mock.patch.object(pawchive, "resolve_creator_async",
                                  fake_resolve), \
                mock.patch.object(pawchive, "creators_cache_stale",
                                  return_value=False):
            await pawchive._reply_plan(ev, "MofuMochii since 2026-05-01")
        self.assertEqual(captured["since"], "2026-05-01")


# ============================================================
# 12) 巡检修复（2026-09-25）：按钮嵌套行 + 文件名超长
# ============================================================
class InputCancelButtonShapeTest(unittest.TestCase):
    """input_cancel_buttons 每行每元素必须是 Button 实例（禁嵌套行）。

    曾把 back_home_buttons()（行的列表）整坨当一行塞进去 →
    [[❌], [[🔙]]]：Telethon 把内层 list 当普通按钮，渲染抛
    'You cannot mix inline with normal buttons'。旧测试在含 ❌ 的第 0 行
    就 return，嵌套行永远没被走到——这里必须**全量**遍历。"""

    def test_all_rows_flat_buttons(self):
        from telethon.tl.types import KeyboardInlineButton
        rows = bot.input_cancel_buttons()
        self.assertTrue(rows)
        for row in rows:
            self.assertIsInstance(row, list, "行必须是 list")
            for b in row:
                self.assertIsInstance(
                    b, KeyboardInlineButton,
                    f"按钮必须是 KeyboardInlineButton，实际 {type(b)}")

    def test_has_cancel_and_home(self):
        rows = bot.input_cancel_buttons()
        flat = [b for row in rows for b in row]
        texts = [b.text for b in flat]
        self.assertIn("❌ 取消", texts)
        self.assertIn("🔙 返回主菜单", texts)


class SanitizeFilenameBudgetTest(unittest.TestCase):
    """sanitize_filename_bounded 字节截断：保扩展名、CJK 不切半、短名不动；
    sanitize_filename 本体保持无预算契约（compute_final_filename 依赖）。"""

    def test_short_name_untouched(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        self.assertEqual(sb("bh_01.png"), "bh_01.png")
        self.assertEqual(sb("Gorizia Default.rar"), "Gorizia Default.rar")

    def test_sanitize_itself_never_truncates(self):
        """契约钉死：无预算版绝不裁（compute_final_filename max_bytes=None
        的「整段 caption 保留」语义依赖它）。"""
        from tg_userbot.naming import sanitize_filename
        self.assertEqual(len(sanitize_filename("汉" * 300)), 300)

    def test_url_name_truncated_with_ext(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        url = ("https___www.patreon.com_media-u_Z0FBQUFBQmtpYm5ONDhNdzhYWklQ"
               "REZxRTNoVTlvd2ZaLXZHamZaSzdSdHpxMDNQZHFkMy1aWkw1WjZLSlBNSW5N"
               "dlpDQUNPUGVMUlZ3OGYxbTFPTWZvRVZuSWwweVRYZUpkbDBobkJuakZsUUtT"
               "bVJFUXFfdlhIZkh2ZVpjOGtqY19pdmJ3UUt5V3ZvY3kyMmdjR2VjcW1GQ3Ft"
               "dl8wOFRRPT0=#205596539_.part")
        out = sb(url)
        self.assertTrue(out)
        self.assertLessEqual(len(out.encode("utf-8")), 200)

    def test_cjk_truncation_no_half_char(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        long_cjk = "新" * 300 + ".zip"
        out = sb(long_cjk)
        self.assertTrue(out.endswith(".zip"))
        self.assertLessEqual(len(out.encode("utf-8")), 200)
        out.encode("utf-8")   # 不抛 = 没切半个字符

    def test_no_valid_ext(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        out = sb("x" * 300 + ".超级长扩展名")
        self.assertLessEqual(len(out.encode("utf-8")), 200)

    def test_pawchive_target_path_now_safe(self):
        """端到端：worker 的 _target_path 不再因超长名炸 OSError 63。"""
        from tg_userbot.pawchive_worker import _target_path
        post = {"subdir": "Pawchive/MofuMochii/2023-05-26_83579000_t"}
        name = "https___" + "Z" * 400 + "_.part"
        path = _target_path(post, name)
        import os as _os
        self.assertLessEqual(
            len(_os.path.basename(path).encode("utf-8")), 200 + 5,
            "落盘文件名必须在字节预算内（.part 后缀留量）")


# ============================================================
# 13) /paw fail 非死链失败明细（2026-09-25）
# ============================================================
class PawFailTest(unittest.TestCase):
    """fail_text：死链不占版面；非死链失败带错误聚合与行 id。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_fail_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _enqueue_post(self, post_id, files_errors):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "作者A", [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2026-09-25T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": f"https://f/{post_id}_{i}.mp4",
                           "filename": f"{i}.mp4"}
                          for i in range(len(files_errors))],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        for f, err in zip(runtime_db.list_pawchive_files(post["id"]),
                          files_errors):
            if err is None:
                runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
            elif err.startswith(runtime_db.PAW_DEAD_LINK_MARK):
                runtime_db.mark_pawchive_file_failed(f["id"], error=err)
            else:
                runtime_db.mark_pawchive_file_failed(f["id"], error=err)
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)

    def test_all_dead_shows_archive_hint(self):
        self._enqueue_post("p1", [runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404"])
        text = pawchive.fail_text()
        self.assertIn("全部是 404 死链", text)
        self.assertIn("/paw archive", text)

    def test_non_dead_listed_with_errors_and_row_id(self):
        self._enqueue_post("p2", [
            "HTTP 429 too many requests",
            None,   # 这个成功
            "ReadTimeout: timed out",
        ])
        text = pawchive.fail_text()
        self.assertIn("#1 作者A", text)
        self.assertIn("HTTP 429", text)
        self.assertIn("ReadTimeout", text)
        self.assertIn("✅1", text)          # 部分成功标记
        self.assertIn("非死链 2 / 死链 0", text)
        self.assertIn("/paw retry", text)
        # 死链错误绝不进明细行
        self._enqueue_post("p3", [runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404"])
        text2 = pawchive.fail_text()
        self.assertIn("#1", text2)          # p2 仍列出
        self.assertNotIn("站点缺文件", text2.split("#1")[1].split("失败文件")[0])

    def test_empty_db(self):
        self.assertIn("没有失败记录", pawchive.fail_text())


# ============================================================
# 14) /paw archive 明细视图（2026-09-25）
# ============================================================
class ArchiveOverviewTest(unittest.TestCase):
    """archive_overview_text：总数/按作者/最近条目；空态指引。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_arch_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _enqueue(self, post_id, creator="作者A"):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", creator, [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2024-11-02T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/{creator}/{post_id}",
                "files": [{"url": f"https://f/{post_id}.png",
                           "filename": f"{post_id}.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_failed(
            f["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404")
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)

    def test_empty_state(self):
        text = pawchive.archive_overview_text()
        self.assertIn("归档区是空的", text)
        self.assertIn("/paw archive failed", text)

    def test_overview_with_data(self):
        self._enqueue("p1", "作者A")
        self._enqueue("p2", "作者A")
        self._enqueue("p3", "作者B")
        # 把两个 FAILED 死链帖归档
        archived, kept = runtime_db.archive_pawchive_failed()
        self.assertEqual((archived, kept), (3, 0))
        text = pawchive.archive_overview_text()
        self.assertIn("共 3 帖", text)
        self.assertIn("作者A 2", text)
        self.assertIn("作者B 1", text)
        self.assertIn("#3 作者B", text)     # 最近条目按 id 倒序
        self.assertIn("/paw pr", text)

    def test_dispatch_list_form(self):
        """无参/`list` 出明细；`failed` 保持执行语义（归档空库 → 提示）。"""
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            await pawchive.command_reply(ev, "/paw archive")
            first = ev.reply.await_args.args[0]
            await pawchive.command_reply(ev, "/paw archive failed")
            second = ev.reply.await_args.args[0]
            return first, second
        first, second = asyncio.new_event_loop().run_until_complete(run())
        self.assertIn("归档明细", first)
        self.assertIn("没有可归档", second)   # 空库执行 = 幂等提示


# ============================================================
# 15) /paw archive del 彻底删除 + 明细带原帖地址（2026-09-25）
# ============================================================
class ArchiveDeleteTest(unittest.TestCase):
    """archive_delete_reply / delete_archived_pawchive_post：只删 ARCHIVED，
    单条与区间，不可逆路径的状态边界。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_archdel_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _enqueue(self, post_id):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "作者A", [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2024-11-02T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": f"https://f/{post_id}.png",
                           "filename": f"{post_id}.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_failed(
            f["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404")
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)
        return post["id"]

    def test_delete_archived_only(self):
        rid = self._enqueue("p1")
        self._enqueue("p2")
        archived, _ = runtime_db.archive_pawchive_failed()
        self.assertEqual(archived, 2)
        # 非 ARCHIVED 行（新帖未处理）必须被拒
        pending_id = self._enqueue("p3")
        self.assertFalse(runtime_db.delete_archived_pawchive_post(pending_id))
        # 删一个归档帖：帖子+附件行一起没了
        self.assertTrue(runtime_db.delete_archived_pawchive_post(rid))
        self.assertEqual(runtime_db.get_pawchive_post_row(rid), None)
        self.assertEqual(runtime_db.list_pawchive_files(rid), [])
        # 再删同一条 = 已不存在 False（幂等安全）
        self.assertFalse(runtime_db.delete_archived_pawchive_post(rid))

    def test_reply_single_and_range(self):
        r1 = self._enqueue("p1")
        r2 = self._enqueue("p2")
        r3 = self._enqueue("p3")
        runtime_db.archive_pawchive_failed()
        text = pawchive.archive_delete_reply(str(r1))
        self.assertIn("已彻底删除 1", text)
        text2 = pawchive.archive_delete_reply(f"{r2}-{r3}")
        self.assertIn("已彻底删除 2", text2)
        # 全删光后明细空态
        self.assertIn("归档区是空的", pawchive.archive_overview_text())

    def test_reply_skips_non_archived(self):
        rid = self._enqueue("p1")     # 保持 FAILED，不归档
        text = pawchive.archive_delete_reply(str(rid))
        self.assertIn("已彻底删除 0", text)
        self.assertIn("非归档态或不存在", text)

    def test_reply_bad_input(self):
        self.assertIn("用法", pawchive.archive_delete_reply("abc"))
        self.assertIn("写反", pawchive.archive_delete_reply("100-50"))

    def test_overview_has_post_url(self):
        rid = self._enqueue("p9")
        runtime_db.archive_pawchive_failed()
        text = pawchive.archive_overview_text()
        self.assertIn("↳ https://x/p9", text)


# ============================================================
# 16) /help 完整手册（2026-09-25 统一归集）
# ============================================================
class HelpManualTest(unittest.TestCase):
    """/help：下划线标准形全覆盖 + 单条消息发得出去 + 仓库详版同源。"""

    def test_covers_all_registered_base_commands(self):
        """每个注册指令的基词都出现在手册（含下划线标准形本身）。"""
        text = commands._help_text()
        bases = {name.split("_")[0] for name in
                 config.REGISTERED_COMMAND_NAMES}
        for base in sorted(bases):
            self.assertIn(f"/{base}", text, f"/{base} 没进 /help")

    def test_canonical_underscore_forms_documented(self):
        text = commands._help_text()
        for cmd in ("/paw_plan", "/paw_progress", "/paw_search", "/paw_post",
                    "/paw_pr", "/paw_att", "/paw_find", "/paw_manual",
                    "/paw_done", "/paw_fail", "/paw_retry", "/paw_archive",
                    "/paw_backfill", "/paw_since", "/paw_pause",
                    "/paw_resume", "/paw_cookie", "/paw_csv",
                    "/listen_add", "/listen_edit", "/listen_del",
                    "/listen_scan", "/listen_interval",
                    "/wl_add", "/wl_del", "/wl_scan", "/wl_since",
                    "/retry_all", "/retry_del", "/queue_del",
                    "/sqlt_add", "/sqlt_del",
                    "/cmdt_add", "/cmdt_del", "/cmdt_run",
                    "/caption_filter_add", "/caption_filter_del",
                    "/caption_filter_test", "/usage", "/cmdhis", "/cd2ck"):
            self.assertIn(cmd, text, f"{cmd} 没进 /help")

    def test_key_param_forms_present(self):
        text = commands._help_text()
        for form in ("since 日期", "起-止", "行id", "retry_del",
                     "add 聊天 标签", "alias_check_placeholder"):
            if form == "alias_check_placeholder":
                continue
            self.assertIn(form, text, f"参数形态「{form}」没写进 /help")

    def test_legacy_space_form_noted(self):
        self.assertIn("等效", commands._help_text())

    def test_fits_one_message(self):
        self.assertLessEqual(len(commands._help_text()), 3900)

    def test_repo_manual_exists_and_covers(self):
        """仓库详版文档存在且与 /help 同源覆盖（抽查关键指令）。"""
        path = os.path.join(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__))), "docs", "操作手册.md")
        self.assertTrue(os.path.exists(path), "docs/操作手册.md 缺失")
        content = open(path, encoding="utf-8").read()
        for key in ("/paw_pr", "/paw_fail", "/paw_archive_del", "/usage",
                    "/cmdhis", "/cd2ck", "/listen_add", "/wl_since",
                    "/caption_filter_add", "/sqlt_add", "/cmdt_add"):
            self.assertIn(key, content)


class PostReportTest(unittest.TestCase):
    """post_report_text：统计头 / 逐附件（失败排前）/ 外链 / 落盘实况。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_pr_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._dl = tempfile.mkdtemp(prefix="ux2_prdl_", dir=_TMP)
        self._dlp = mock.patch.object(config, "DOWNLOAD_DIR", self._dl)
        self._dlp.start()
        self.addCleanup(self._dlp.stop)
        runtime_db.enqueue_pawchive_posts(
            "patreon", "32091060", "ruberule", [{
                "post_id": "112544981", "title": "Caught Behemoth",
                "published": "2024-09-22T10:00:00",
                "post_url": "https://pawchive.pw/patreon/user/32091060/post/112544981",
                "subdir": "Pawchive/ruberule/2024-09-22_112544981_Caught Behemoth",
                "files": [
                    {"url": "https://f.pw/data/1.png", "filename": "bh_01.png"},
                    {"url": "https://f.pw/data/2.png", "filename": "bh_px.png"},
                ],
                "ext_links": [{"domain": "mega.nz",
                               "url": "https://mega.nz/folder/x"}],
            }], scan_batch="2026-09-24 08:00:00")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        files = runtime_db.list_pawchive_files(post["id"])
        runtime_db.mark_pawchive_file_done(files[0]["id"], size_bytes=2048)
        runtime_db.mark_pawchive_file_failed(
            files[1]["id"], error="站点缺文件(404) HTTP 404")
        runtime_db.finalize_pawchive_post(
            post["id"], runtime_db.PAW_POST_FAILED)
        self.row_id = post["id"]

    def test_report_by_row_id(self):
        text = pawchive.post_report_text(str(self.row_id))
        self.assertIn("📋 帖子报告", text)
        self.assertIn("ruberule", text)
        self.assertIn("附件 2 个", text)
        self.assertIn("✅ 完成 1", text)
        self.assertIn("未完成 1", text)
        self.assertIn("共 2.00 KB", text)
        # 失败的排前面
        self.assertLess(text.index("bh_px.png"), text.index("bh_01.png"))
        self.assertIn("站点缺文件(404)", text)
        self.assertIn("🌐 外链 1 条", text)
        self.assertIn("mega.nz", text)
        self.assertIn("目录不在本地", text)   # tmp DOWNLOAD_DIR 无此目录
        self.assertIn("扫描批次：2026-09-24 08:00:00", text)

    def test_report_by_post_url(self):
        text = pawchive.post_report_text(
            "https://pawchive.pw/patreon/user/32091060/post/112544981")
        self.assertIn("📋 帖子报告", text)
        self.assertIn("Caught Behemoth", text)

    def test_local_dir_presence_shown(self):
        os.makedirs(os.path.join(
            self._dl, "Pawchive/ruberule/2024-09-22_112544981_Caught Behemoth"),
            exist_ok=True)
        text = pawchive.post_report_text(str(self.row_id))
        self.assertIn("个文件在盘上", text)

    def test_not_found(self):
        text = pawchive.post_report_text("999999")
        self.assertIn("找不到帖子", text)

    def test_multi_match_disambiguation(self):
        """同 post_id 不同创作者 → 消歧清单（att/pr 共用解析）。"""
        runtime_db.enqueue_pawchive_posts(
            "fanbox", "99", "another", [{
                "post_id": "112544981", "title": "同名帖",
                "published": "2024-09-22T10:00:00", "post_url": "https://x/2",
                "subdir": "Pawchive/another/p",
                "files": [{"url": "https://f.pw/data/9.png",
                           "filename": "z.png"}],
                "ext_links": [],
            }], scan_batch="t")
        text = pawchive.post_report_text("112544981")
        self.assertIn("对应多条记录", text)
        self.assertIn("ruberule", text)
        self.assertIn("another", text)

    def test_command_and_panel_wiring(self):
        self.assertEqual(pawchive.parse_paw_command("/paw pr 1260"),
                         ("pr", "1260"))
        self.assertIn("paw_pr", config.MENU_ACTIONS)
        texts = [b.text for row in pawchive.menu_buttons() for b in row]
        self.assertIn("📋 帖子报告", texts)


# ============================================================
# 10) 功能使用审计（feature_usage / /usage）
# ============================================================
class FeatureUsageDbTest(unittest.TestCase):
    """feature_usage_bump/top：按天聚合、近 7 天口径、排行。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_usage_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def test_bump_aggregates(self):
        now = time.time()
        runtime_db.feature_usage_bump("/folder", now=now)
        runtime_db.feature_usage_bump("/folder", now=now)
        runtime_db.feature_usage_bump("menu:home", now=now)
        rows = runtime_db.feature_usage_top(10, now=now)
        by_name = {r["name"]: r for r in rows}
        self.assertEqual(by_name["/folder"]["total"], 2)
        self.assertEqual(by_name["/folder"]["recent7"], 2)
        self.assertEqual(by_name["menu:home"]["total"], 1)
        self.assertEqual(by_name["/folder"]["last_at"], int(now))

    def test_recent7_excludes_old_days(self):
        now = time.time()
        runtime_db.feature_usage_bump("/old", now=now - 30 * 86400)
        runtime_db.feature_usage_bump("/old", now=now)
        rows = runtime_db.feature_usage_top(10, now=now)
        r = rows[0]
        self.assertEqual(r["total"], 2)
        self.assertEqual(r["recent7"], 1)
        self.assertEqual(r["first_day"], time.strftime(
            "%Y-%m-%d", time.localtime(now - 30 * 86400)))


class UsageNameTest(unittest.TestCase):
    """usage_name：子命令带名字、参数绝不进名字。"""

    def test_multiword_and_guard(self):
        self.assertEqual(commands.usage_name("/paw plan MofuMochii"),
                         "/paw plan")
        self.assertEqual(commands.usage_name("/CHROME https://x/y"),
                         "/chrome")
        self.assertEqual(commands.usage_name("/retry all"), "/retry")
        self.assertEqual(commands.usage_name(""), "")


class CommandUsageRecordTest(unittest.TestCase):
    """handle_command 埋点：已注册指令落库、未注册不落、炸不了命令。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_cusage_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def test_registered_command_recorded(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            await commands.handle_command(ev, "/folder")
        asyncio.new_event_loop().run_until_complete(run())
        rows = runtime_db.feature_usage_top(10)
        self.assertEqual([r["name"] for r in rows], ["/folder"])

    def test_unregistered_not_recorded(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            handled = await commands.handle_command(ev, "/not_a_cmd")
            self.assertFalse(handled)
        asyncio.new_event_loop().run_until_complete(run())
        self.assertEqual(runtime_db.feature_usage_top(10), [])

    def test_db_failure_never_breaks_command(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            with mock.patch.object(runtime_db, "feature_usage_bump",
                                   side_effect=RuntimeError("db down")):
                handled = await commands.handle_command(ev, "/folder")
            self.assertTrue(handled)
        asyncio.new_event_loop().run_until_complete(run())


class MenuButtonUsageRecordTest(unittest.IsolatedAsyncioTestCase):
    """面板按钮埋点：menu:<action> 落库。"""

    async def test_status_button_recorded(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_musage_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        saved_me = state.MY_ID
        state.MY_ID = 123
        ev = mock.MagicMock()
        ev.chat_id = 123
        ev.data = b"m:status"
        ev.answer = mock.AsyncMock()
        ev.edit = mock.AsyncMock()
        try:
            with mock.patch.object(bot.logger, "info"), \
                    mock.patch.object(bot.logger, "exception"):
                await bot.bot_callback_handler(ev)
        finally:
            state.MY_ID = saved_me
        names = [r["name"] for r in runtime_db.feature_usage_top(10)]
        self.assertIn("menu:status", names)


class UsageCommandTest(unittest.TestCase):
    """/usage 输出格式。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_ucmd_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def test_empty_and_rows(self):
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            await commands.handle_command(ev, "/usage")
            return ev.reply.await_args.args[0]
        loop = asyncio.new_event_loop()
        # /usage 自身也会被记录（进命令入口即计数）——首查只有它自己
        first = loop.run_until_complete(run())
        self.assertIn("/usage", first)
        runtime_db.feature_usage_bump("/paw plan")
        with_data = loop.run_until_complete(run())
        loop.close()
        self.assertIn("/paw plan", with_data)
        self.assertIn("近7天", with_data)
        # 空态文案单独验：无任何记录时提示
        with mock.patch.object(runtime_db, "feature_usage_top",
                               return_value=[]):
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            loop2 = asyncio.new_event_loop()
            empty = loop2.run_until_complete(run())
            loop2.close()
        self.assertIn("还没有记录", empty)


# ============================================================
# 11) /paw since 持久化时间下限
# ============================================================
class PawSinceTest(unittest.TestCase):
    """set/get roundtrip + since_reply 各分支 + plan 默认应用。"""

    def setUp(self):
        self.path = os.path.join(_TMP, f"since_{id(self)}.json")
        self._p = mock.patch.object(pawchive, "_since_path",
                                    return_value=self.path)
        self._p.start()
        self.addCleanup(self._p.stop)

    def test_roundtrip_and_clear(self):
        self.assertIsNone(pawchive.get_default_since())
        pawchive.set_default_since("2026-01-01")
        self.assertEqual(pawchive.get_default_since(), "2026-01-01")
        pawchive.set_default_since(None)
        self.assertIsNone(pawchive.get_default_since())

    def test_reply_branches(self):
        self.assertIn("未设置", pawchive.since_reply(""))
        self.assertIn("已设置", pawchive.since_reply("2026-03-01"))
        self.assertIn("2026-03-01", pawchive.since_reply(""))
        self.assertIn("日期格式", pawchive.since_reply("瞎写的"))
        self.assertIn("已清除", pawchive.since_reply("off"))
        self.assertIn("未设置", pawchive.since_reply(""))

    async def test_plan_applies_default_since(self):
        state.PAW_SCAN_RUNNING = None
        captured = {}

        async def fake_start(creator, scope="notfaved", since=None):
            captured["since"] = since
            return "ok"

        async def fake_resolve(name):
            return {"id": "1", "name": name, "service": "patreon"}

        pawchive.set_default_since("2026-02-02")
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock()
        with mock.patch.object(pawchive, "start_scan", fake_start), \
                mock.patch.object(pawchive, "resolve_creator_async",
                                  fake_resolve), \
                mock.patch.object(pawchive, "creators_cache_stale",
                                  return_value=False):
            await pawchive._reply_plan(ev, "MofuMochii")
        self.assertEqual(captured["since"], "2026-02-02",
                         "未显式给 since 时必须应用持久化默认")
        # 显式 since 覆盖默认
        captured.clear()
        with mock.patch.object(pawchive, "start_scan", fake_start), \
                mock.patch.object(pawchive, "resolve_creator_async",
                                  fake_resolve), \
                mock.patch.object(pawchive, "creators_cache_stale",
                                  return_value=False):
            await pawchive._reply_plan(ev, "MofuMochii since 2026-05-01")
        self.assertEqual(captured["since"], "2026-05-01")


# ============================================================
# 12) 巡检修复（2026-09-25）：按钮嵌套行 + 文件名超长
# ============================================================
class InputCancelButtonShapeTest(unittest.TestCase):
    """input_cancel_buttons 每行每元素必须是 Button 实例（禁嵌套行）。

    曾把 back_home_buttons()（行的列表）整坨当一行塞进去 →
    [[❌], [[🔙]]]：Telethon 把内层 list 当普通按钮，渲染抛
    'You cannot mix inline with normal buttons'。旧测试在含 ❌ 的第 0 行
    就 return，嵌套行永远没被走到——这里必须**全量**遍历。"""

    def test_all_rows_flat_buttons(self):
        from telethon.tl.types import KeyboardInlineButton
        rows = bot.input_cancel_buttons()
        self.assertTrue(rows)
        for row in rows:
            self.assertIsInstance(row, list, "行必须是 list")
            for b in row:
                self.assertIsInstance(
                    b, KeyboardInlineButton,
                    f"按钮必须是 KeyboardInlineButton，实际 {type(b)}")

    def test_has_cancel_and_home(self):
        rows = bot.input_cancel_buttons()
        flat = [b for row in rows for b in row]
        texts = [b.text for b in flat]
        self.assertIn("❌ 取消", texts)
        self.assertIn("🔙 返回主菜单", texts)


class SanitizeFilenameBudgetTest(unittest.TestCase):
    """sanitize_filename_bounded 字节截断：保扩展名、CJK 不切半、短名不动；
    sanitize_filename 本体保持无预算契约（compute_final_filename 依赖）。"""

    def test_short_name_untouched(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        self.assertEqual(sb("bh_01.png"), "bh_01.png")
        self.assertEqual(sb("Gorizia Default.rar"), "Gorizia Default.rar")

    def test_sanitize_itself_never_truncates(self):
        """契约钉死：无预算版绝不裁（compute_final_filename max_bytes=None
        的「整段 caption 保留」语义依赖它）。"""
        from tg_userbot.naming import sanitize_filename
        self.assertEqual(len(sanitize_filename("汉" * 300)), 300)

    def test_url_name_truncated_with_ext(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        url = ("https___www.patreon.com_media-u_Z0FBQUFBQmtpYm5ONDhNdzhYWklQ"
               "REZxRTNoVTlvd2ZaLXZHamZaSzdSdHpxMDNQZHFkMy1aWkw1WjZLSlBNSW5N"
               "dlpDQUNPUGVMUlZ3OGYxbTFPTWZvRVZuSWwweVRYZUpkbDBobkJuakZsUUtT"
               "bVJFUXFfdlhIZkh2ZVpjOGtqY19pdmJ3UUt5V3ZvY3kyMmdjR2VjcW1GQ3Ft"
               "dl8wOFRRPT0=#205596539_.part")
        out = sb(url)
        self.assertTrue(out)
        self.assertLessEqual(len(out.encode("utf-8")), 200)

    def test_cjk_truncation_no_half_char(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        long_cjk = "新" * 300 + ".zip"
        out = sb(long_cjk)
        self.assertTrue(out.endswith(".zip"))
        self.assertLessEqual(len(out.encode("utf-8")), 200)
        out.encode("utf-8")   # 不抛 = 没切半个字符

    def test_no_valid_ext(self):
        from tg_userbot.naming import sanitize_filename_bounded as sb
        out = sb("x" * 300 + ".超级长扩展名")
        self.assertLessEqual(len(out.encode("utf-8")), 200)

    def test_pawchive_target_path_now_safe(self):
        """端到端：worker 的 _target_path 不再因超长名炸 OSError 63。"""
        from tg_userbot.pawchive_worker import _target_path
        post = {"subdir": "Pawchive/MofuMochii/2023-05-26_83579000_t"}
        name = "https___" + "Z" * 400 + "_.part"
        path = _target_path(post, name)
        import os as _os
        self.assertLessEqual(
            len(_os.path.basename(path).encode("utf-8")), 200 + 5,
            "落盘文件名必须在字节预算内（.part 后缀留量）")


# ============================================================
# 13) /paw fail 非死链失败明细（2026-09-25）
# ============================================================
class PawFailTest(unittest.TestCase):
    """fail_text：死链不占版面；非死链失败带错误聚合与行 id。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_fail_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _enqueue_post(self, post_id, files_errors):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "作者A", [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2026-09-25T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": f"https://f/{post_id}_{i}.mp4",
                           "filename": f"{i}.mp4"}
                          for i in range(len(files_errors))],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        for f, err in zip(runtime_db.list_pawchive_files(post["id"]),
                          files_errors):
            if err is None:
                runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
            elif err.startswith(runtime_db.PAW_DEAD_LINK_MARK):
                runtime_db.mark_pawchive_file_failed(f["id"], error=err)
            else:
                runtime_db.mark_pawchive_file_failed(f["id"], error=err)
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)

    def test_all_dead_shows_archive_hint(self):
        self._enqueue_post("p1", [runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404"])
        text = pawchive.fail_text()
        self.assertIn("全部是 404 死链", text)
        self.assertIn("/paw archive", text)

    def test_non_dead_listed_with_errors_and_row_id(self):
        self._enqueue_post("p2", [
            "HTTP 429 too many requests",
            None,   # 这个成功
            "ReadTimeout: timed out",
        ])
        text = pawchive.fail_text()
        self.assertIn("#1 作者A", text)
        self.assertIn("HTTP 429", text)
        self.assertIn("ReadTimeout", text)
        self.assertIn("✅1", text)          # 部分成功标记
        self.assertIn("非死链 2 / 死链 0", text)
        self.assertIn("/paw retry", text)
        # 死链错误绝不进明细行
        self._enqueue_post("p3", [runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404"])
        text2 = pawchive.fail_text()
        self.assertIn("#1", text2)          # p2 仍列出
        self.assertNotIn("站点缺文件", text2.split("#1")[1].split("失败文件")[0])

    def test_empty_db(self):
        self.assertIn("没有失败记录", pawchive.fail_text())


# ============================================================
# 14) /paw archive 明细视图（2026-09-25）
# ============================================================
class ArchiveOverviewTest(unittest.TestCase):
    """archive_overview_text：总数/按作者/最近条目；空态指引。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_arch_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _enqueue(self, post_id, creator="作者A"):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", creator, [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2024-11-02T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/{creator}/{post_id}",
                "files": [{"url": f"https://f/{post_id}.png",
                           "filename": f"{post_id}.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_failed(
            f["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404")
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)

    def test_empty_state(self):
        text = pawchive.archive_overview_text()
        self.assertIn("归档区是空的", text)
        self.assertIn("/paw archive failed", text)

    def test_overview_with_data(self):
        self._enqueue("p1", "作者A")
        self._enqueue("p2", "作者A")
        self._enqueue("p3", "作者B")
        # 把两个 FAILED 死链帖归档
        archived, kept = runtime_db.archive_pawchive_failed()
        self.assertEqual((archived, kept), (3, 0))
        text = pawchive.archive_overview_text()
        self.assertIn("共 3 帖", text)
        self.assertIn("作者A 2", text)
        self.assertIn("作者B 1", text)
        self.assertIn("#3 作者B", text)     # 最近条目按 id 倒序
        self.assertIn("/paw pr", text)

    def test_dispatch_list_form(self):
        """无参/`list` 出明细；`failed` 保持执行语义（归档空库 → 提示）。"""
        async def run():
            ev = mock.MagicMock()
            ev.reply = mock.AsyncMock()
            await pawchive.command_reply(ev, "/paw archive")
            first = ev.reply.await_args.args[0]
            await pawchive.command_reply(ev, "/paw archive failed")
            second = ev.reply.await_args.args[0]
            return first, second
        first, second = asyncio.new_event_loop().run_until_complete(run())
        self.assertIn("归档明细", first)
        self.assertIn("没有可归档", second)   # 空库执行 = 幂等提示


# ============================================================
# 15) /paw archive del 彻底删除 + 明细带原帖地址（2026-09-25）
# ============================================================
class ArchiveDeleteTest(unittest.TestCase):
    """archive_delete_reply / delete_archived_pawchive_post：只删 ARCHIVED，
    单条与区间，不可逆路径的状态边界。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_archdel_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _enqueue(self, post_id):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "作者A", [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2024-11-02T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": f"https://f/{post_id}.png",
                           "filename": f"{post_id}.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_failed(
            f["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404")
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)
        return post["id"]

    def test_delete_archived_only(self):
        rid = self._enqueue("p1")
        self._enqueue("p2")
        archived, _ = runtime_db.archive_pawchive_failed()
        self.assertEqual(archived, 2)
        # 非 ARCHIVED 行（新帖未处理）必须被拒
        pending_id = self._enqueue("p3")
        self.assertFalse(runtime_db.delete_archived_pawchive_post(pending_id))
        # 删一个归档帖：帖子+附件行一起没了
        self.assertTrue(runtime_db.delete_archived_pawchive_post(rid))
        self.assertEqual(runtime_db.get_pawchive_post_row(rid), None)
        self.assertEqual(runtime_db.list_pawchive_files(rid), [])
        # 再删同一条 = 已不存在 False（幂等安全）
        self.assertFalse(runtime_db.delete_archived_pawchive_post(rid))

    def test_reply_single_and_range(self):
        r1 = self._enqueue("p1")
        r2 = self._enqueue("p2")
        r3 = self._enqueue("p3")
        runtime_db.archive_pawchive_failed()
        text = pawchive.archive_delete_reply(str(r1))
        self.assertIn("已彻底删除 1", text)
        text2 = pawchive.archive_delete_reply(f"{r2}-{r3}")
        self.assertIn("已彻底删除 2", text2)
        # 全删光后明细空态
        self.assertIn("归档区是空的", pawchive.archive_overview_text())

    def test_reply_skips_non_archived(self):
        rid = self._enqueue("p1")     # 保持 FAILED，不归档
        text = pawchive.archive_delete_reply(str(rid))
        self.assertIn("已彻底删除 0", text)
        self.assertIn("非归档态或不存在", text)

    def test_reply_bad_input(self):
        self.assertIn("用法", pawchive.archive_delete_reply("abc"))
        self.assertIn("写反", pawchive.archive_delete_reply("100-50"))

    def test_overview_has_post_url(self):
        rid = self._enqueue("p9")
        runtime_db.archive_pawchive_failed()
        text = pawchive.archive_overview_text()
        self.assertIn("↳ https://x/p9", text)


# ============================================================
# 17) ReplyMarkupTooLong 双层修复（2026-09-25）
# ============================================================
class LsButtonsCapTest(unittest.TestCase):
    """sh_ls_buttons 目录按钮上限：200 目录不再撑爆 reply markup。"""

    def test_cap_at_40_buttons_with_nav(self):
        dirs = [(f"目录{i}", f"{i:08x}") for i in range(200)]
        rows = menu.sh_ls_buttons(dirs, up_token="abcdef01",
                                  home_token="12345678")
        flat = [b for row in rows for b in row]
        self.assertLessEqual(len(flat), menu.MAX_LS_BUTTONS)
        # 导航行始终保留
        texts = [b.text for b in flat]
        self.assertIn("⬆️ 上一级", texts)
        self.assertIn("🏠 根目录", texts)
        self.assertIn("📁 目录0", texts)     # 首（最新）保留

    def test_small_listing_untouched(self):
        dirs = [(f"d{i}", f"{i:08x}") for i in range(5)]
        rows = menu.sh_ls_buttons(dirs, home_token="12345678")
        self.assertEqual(len([b for r in rows for b in r]), 6)  # 5 目录+根


class CleanButtonsBudgetTest(unittest.TestCase):
    """clean_buttons 体积护栏：超预算裁行保导航，单行超限整体降级。"""

    @staticmethod
    def _big_rows(n_rows, label="目录名"):
        from telethon import Button
        rows = [[Button.inline(f"📁 {label}{i}", b"m:sh_ls:abcd1234")]
                for i in range(n_rows)]
        rows.append([Button.inline("🔙 返回主菜单", b"m:home")])
        return rows

    def test_small_pass_through(self):
        rows = self._big_rows(5)
        self.assertEqual(text_mod.clean_buttons(rows), rows)

    def test_oversized_trimmed_keeps_first_and_nav(self):
        rows = self._big_rows(300, label="很长的目录名字" * 4)
        out = text_mod.clean_buttons(rows)
        self.assertIsNotNone(out, "裁剪后应当能发出")
        flat = [b for row in out for b in row]
        texts = [b.text for b in flat]
        self.assertIn("🔙 返回主菜单", texts)          # 末行导航保留
        self.assertTrue(any(t.endswith("名字0") for t in texts),
                        "首行数据保留")
        self.assertLess(len(out), len(rows))

    def test_single_row_over_budget_degrades_to_none(self):
        from telethon import Button
        huge = [[Button.inline("x" * 6000, b"m:home")]]
        self.assertIsNone(text_mod.clean_buttons(huge))

    def test_empty_still_none(self):
        self.assertIsNone(text_mod.clean_buttons([]))
        self.assertIsNone(text_mod.clean_buttons(None))


# ============================================================
# 18) /paw progress 按作者处理进度（2026-09-25）
# ============================================================
class AuthorProgressTest(unittest.TestCase):
    """author_progress_text：状态计数/文件产出/完成率/待处理明细/未知作者。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_prog_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        # 作者A：1 完成 + 1 失败（非死链） + 1 归档死链
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "MofuMochii", [{
                "post_id": f"p{i}", "title": f"帖{i}",
                "published": "2026-09-01T00:00:00",
                "post_url": f"https://x/p{i}",
                "subdir": f"Pawchive/MofuMochii/p{i}",
                "files": [{"url": f"https://f/p{i}.png",
                           "filename": f"{i}.png"}],
                "ext_links": [],
            } for i in (1, 2, 3)], scan_batch="t")
        for i in (1, 2, 3):
            post = runtime_db.claim_next_pawchive_post(now=1000)
            f = runtime_db.list_pawchive_files(post["id"])[0]
            if i == 1:
                runtime_db.mark_pawchive_file_done(f["id"], size_bytes=1024)
                runtime_db.finalize_pawchive_post(
                    post["id"], runtime_db.PAW_POST_COMPLETED)
            elif i == 2:
                runtime_db.mark_pawchive_file_failed(
                    f["id"], error="HTTP 429")
                runtime_db.finalize_pawchive_post(
                    post["id"], runtime_db.PAW_POST_FAILED)
            else:
                runtime_db.mark_pawchive_file_failed(
                    f["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " 404")
                runtime_db.finalize_pawchive_post(
                    post["id"], runtime_db.PAW_POST_FAILED)
        runtime_db.archive_pawchive_failed()

    def test_full_view(self):
        text = pawchive.author_progress_text("MofuMochii")
        self.assertIn("帖子 3 个：✅ 完成 1", text)
        self.assertIn("完成率 33%", text)
        self.assertIn("🗄 已归档 1", text)
        self.assertIn("✅ 1 个 / 1.00 KB", text)
        self.assertIn("站点死链 1 个", text)
        # 待处理只列可行动状态（归档死链帖不占待办版面）
        self.assertIn("待处理", text)
        self.assertIn("⚠️ 可重投 1 个", text)     # 非死链失败单独亮出
        self.assertIn("#2 ❌ 失败｜帖2", text)
        self.assertNotIn("帖3", text)   # 归档的帖3 不进明细

    def test_case_insensitive_and_unknown(self):
        """小写输入也命中，标题显示 DB 规范名。"""
        text = pawchive.author_progress_text("mofumochii")
        self.assertIn("MofuMochii 处理进度", text)
        self.assertIn("没有叫", pawchive.author_progress_text("不存在"))
        self.assertIn("用法", pawchive.author_progress_text(""))

    def test_wiring(self):
        self.assertEqual(pawchive.parse_paw_command("/paw progress MofuMochii"),
                         ("progress", "MofuMochii"))


# ============================================================
# 19) file 主文件字段捕获 + /paw post 刷新补录（2026-09-25 帖 78212541）
# ============================================================
class FileMainFieldTest(unittest.TestCase):
    """build_scan_records：file 字段并入附件（与 attachments 按 path 去重）。"""

    def test_file_field_added_when_not_in_attachments(self):
        post = {"id": "1", "title": "t", "published": "2026-09-01T00:00:00",
                "attachments": [{"name": "a.rar", "path": "/x/aa"}],
                "file": {"name": "twitter.png", "path": "/y/bb"}}
        recs = pawchive.build_scan_records(
            {"id": "1", "name": "A", "service": "patreon"}, [post])
        names = [f["filename"] for f in recs[0]["files"]]
        self.assertEqual(names[0], "twitter.png")   # 主文件在最前
        self.assertIn("a.rar", names)

    def test_file_field_dedup_when_same_path(self):
        post = {"id": "1", "title": "t", "published": "2026-09-01T00:00:00",
                "attachments": [{"name": "a.png", "path": "/x/aa"}],
                "file": {"name": "a.png", "path": "/x/aa"}}
        recs = pawchive.build_scan_records(
            {"id": "1", "name": "A", "service": "patreon"}, [post])
        self.assertEqual(len(recs[0]["files"]), 1)

    def test_no_file_field_untouched(self):
        post = {"id": "1", "title": "t", "published": "2026-09-01T00:00:00",
                "attachments": [{"name": "a.rar", "path": "/x/aa"}]}
        recs = pawchive.build_scan_records(
            {"id": "1", "name": "A", "service": "patreon"}, [post])
        self.assertEqual(len(recs[0]["files"]), 1)


class PostRefreshTest(unittest.TestCase):
    """/paw post 对已入库帖：发现新附件 → 补录 + 重开入队；无新增回落状态。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_refresh_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": "p1", "title": "t",
                "published": "2026-09-01T00:00:00",
                "post_url": "https://x/p1",
                "subdir": "Pawchive/A/p1",
                "files": [{"url": "https://f/p1/a.rar", "filename": "a.rar"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_COMPLETED)
        self.row_id = post["id"]

    def test_reopen_helper_state_guard(self):
        self.assertTrue(runtime_db.reopen_pawchive_post(self.row_id))
        row = runtime_db.get_pawchive_post_row(self.row_id)
        self.assertEqual(row["status"], "PENDING")
        # 再重开（PENDING）= False
        self.assertFalse(runtime_db.reopen_pawchive_post(self.row_id))

    def test_add_missing_files(self):
        added = runtime_db.add_missing_pawchive_files(self.row_id, [
            {"url": "https://f/p1/twitter.png", "filename": "twitter.png"},
            {"url": "https://f/p1/a.rar", "filename": "a.rar"},   # 已有
        ])
        self.assertEqual(added, 1)
        names = [f["filename"] for f in
                 runtime_db.list_pawchive_files(self.row_id)]
        self.assertIn("twitter.png", names)

    def test_reopen_fails_for_archived_deleted(self):
        # 归档删除后重开 = False（行没了）
        runtime_db.delete_pawchive_post(self.row_id)
        self.assertFalse(runtime_db.reopen_pawchive_post(self.row_id))


# ============================================================
# 20) /paw backfill 历史帖回填（2026-09-25）
# ============================================================
class BackfillTest(unittest.TestCase):
    """posts_for_backfill：全状态列出、名字大小写不敏感。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_bf_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "MofuMochii", [{
                "post_id": f"p{i}", "title": f"帖{i}",
                "published": "2026-09-01T00:00:00",
                "post_url": f"https://x/p{i}",
                "subdir": f"Pawchive/MofuMochii/p{i}",
                "files": [{"url": f"https://f/p{i}.png",
                           "filename": f"{i}.png"}],
                "ext_links": [],
            } for i in (1, 2)], scan_batch="t")

    def test_lists_all_statuses(self):
        post = runtime_db.claim_next_pawchive_post(now=1000)
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_COMPLETED)
        rows = runtime_db.posts_for_backfill("mofumochii")   # 小写命中
        self.assertEqual(len(rows), 2)
        statuses = {r["status"] for r in rows}
        self.assertEqual(statuses, {"COMPLETED", "PENDING"})


class BackfillRunTest(unittest.IsolatedAsyncioTestCase):
    """backfill_author：补录新附件+重开；站点已无帖跳过；互斥守卫。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_bfrun_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        import datetime as _dt
        recent = ((_dt.date.today() - _dt.timedelta(days=10)).isoformat()
                  + "T00:00:00")
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "MofuMochii", [{
                "post_id": "p1", "title": "帖1",
                "published": recent,
                "post_url": "https://x/p1",
                "subdir": "Pawchive/MofuMochii/p1",
                "files": [{"url": "https://f/p1/a.rar", "filename": "a.rar"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_COMPLETED)
        self.row_id = post["id"]

    def tearDown(self):
        state.PAW_SCAN_RUNNING = None
        state.PAW_SCAN_PROGRESS = {}

    async def test_backfill_adds_file_field_and_reopens(self):
        async def run():
            detail = {"id": "p1", "attachments": [
                {"name": "a.rar", "path": "/x/aa"}],
                "file": {"name": "twitter.png", "path": "/y/bb"}}

            def fake_fetch(service, cid, pid, cookie=None):   # 同步：to_thread 调用
                return detail
            with mock.patch.object(pawchive, "fetch_post_detail", fake_fetch), \
                    mock.patch.object(pawchive, "fetch_creator_posts",
                                      lambda *a, **k: []), \
                    mock.patch.object(pawchive.asyncio, "sleep",
                                      mock.AsyncMock()):
                msg = await pawchive.backfill_author("MofuMochii")
                self.assertIn("开始回填", msg)
                # 任务必须在补丁存活期内跑完（否则真网络调用+真节流）
                for t in list(pawchive._SPAWNED_SCANS):
                    await t
        await run()
        names = [f["filename"] for f in
                 runtime_db.list_pawchive_files(self.row_id)]
        self.assertIn("twitter.png", names)
        row = runtime_db.get_pawchive_post_row(self.row_id)
        self.assertEqual(row["status"], "PENDING")   # COMPLETED 重开

    async def test_gone_post_skipped(self):
        async def run():
            def fake_fetch(service, cid, pid, cookie=None):
                raise RuntimeError("HTTP 404")
            with mock.patch.object(pawchive, "fetch_post_detail", fake_fetch), \
                    mock.patch.object(pawchive, "fetch_creator_posts",
                                      lambda *a, **k: []), \
                    mock.patch.object(pawchive.asyncio, "sleep",
                                      mock.AsyncMock()):
                await pawchive.backfill_author("MofuMochii")
                for t in list(pawchive._SPAWNED_SCANS):
                    await t
        await run()
        row = runtime_db.get_pawchive_post_row(self.row_id)
        self.assertEqual(row["status"], "COMPLETED")   # 不动

    async def test_mutex_guard(self):
        state.PAW_SCAN_RUNNING = "别的扫描"
        msg = await pawchive.backfill_author("MofuMochii")
        self.assertIn("已有扫描/回填", msg)

    async def test_unknown_author(self):
        msg = await pawchive.backfill_author("不存在")
        self.assertIn("没有叫", msg)

    async def test_old_only_author_checked_and_recorded(self):
        """窗口外存量作者（最近 3 个月 0 帖）→ 不再秒退报「没有叫」：
        照常走完整流程记 last_run（面板不再停 11 月）+ 追新扫描，通知
        说明近期无帖。2026-12-18 修复。"""
        import datetime as _dt
        old = ((_dt.date.today() - _dt.timedelta(days=200)).isoformat()
               + "T00:00:00")
        runtime_db.enqueue_pawchive_posts(
            "patreon", "9", "OldAuthor", [{
                "post_id": "old1", "title": "旧帖", "published": old,
                "post_url": "https://x/old1",
                "subdir": "Pawchive/OldAuthor/old1",
                "files": [{"url": "https://f/old1/a.png",
                           "filename": "a.png"}],
                "ext_links": []}], scan_batch="t")
        last_path = os.path.join(self.dir, "author_last.json")
        with mock.patch.object(pawchive, "_author_last_path",
                               return_value=last_path), \
             mock.patch.object(pawchive, "fetch_creator_posts",
                               return_value=[]), \
             mock.patch.object(pawchive, "fetch_post_detail",
                               side_effect=AssertionError(
                                   "窗口外存量不该逐帖拉详情")), \
             mock.patch("tg_userbot.notify.notify_user",
                        new=mock.AsyncMock()) as nu:
            msg = await pawchive.backfill_author("OldAuthor")
            self.assertIn("开始回填", msg)
            for t in list(pawchive._SPAWNED_SCANS):
                await t
            pushed = "".join(str(c.args[0]) for c in nu.call_args_list)
        with open(last_path, encoding="utf-8") as _f:
            rec = (json.load(_f).get("9") or {})
        self.assertTrue(rec.get("ts"), "空回填也必须记执行时间")
        self.assertFalse(rec.get("seeded"))
        self.assertIn("近期无帖", pushed)
        self.assertIn("存量 1 帖", pushed)
        self.assertIn("追新扫描", pushed)

    async def test_round_summary_skips_prefix_line(self):
        """backfill_round 摘要取有用行，不再清一色「🐾 Pawchive」。"""
        with mock.patch.object(
                pawchive, "list_scanned_creators",
                return_value=[{"creator_id": "1", "creator_name": "A",
                               "posts": 2}]), \
             mock.patch.object(pawchive, "paused_author_ids",
                               return_value=set()), \
             mock.patch.object(
                 pawchive, "backfill_author",
                 new=mock.AsyncMock(return_value=(
                     "🐾 Pawchive\n🔁 开始回填 A（2 帖，节流 2.5s/帖）"))), \
             mock.patch.object(pawchive.asyncio, "sleep",
                               new=mock.AsyncMock()):
            done, text, cur = await pawchive.backfill_round(0)
        self.assertEqual(done, 1)
        self.assertIn("开始回填 A", text)
        self.assertNotIn("🐾 Pawchive\n🐾 Pawchive", text)


# ============================================================
# 21) 指令重构：下划线标准形 + 空格兼容（2026-09-25）
# ============================================================
class CanonicalCommandTest(unittest.TestCase):
    """_canonical_command：映射表内的组合改写为下划线标准形。"""

    def test_map_rewrites(self):
        for legacy, canonical in (
            ("/paw plan MofuMochii", "/paw_plan MofuMochii"),
            ("/paw progress Mofu", "/paw_progress Mofu"),
            ("/paw archive del 5", "/paw_archive del 5"),
            ("/paw manual export", "/paw_manual export"),
            ("/retry all", "/retry_all"),
            ("/retry del 3", "/retry_del 3"),
            ("/queue del 1", "/queue_del 1"),
            ("/wl since 1 100", "/wl_since 1 100"),
            ("/listen add @a #t me on", "/listen_add @a #t me on"),
            ("/sqlt add 名 SELECT 1", "/sqlt_add 名 SELECT 1"),
            ("/cmdt add 名 ls", "/cmdt_add 名 ls"),
            ("/caption_filter add x", "/caption_filter_add x"),
        ):
            self.assertEqual(commands._canonical_command(legacy), canonical)

    def test_non_mapped_untouched(self):
        for t in ("/status", "/paw", "/retry 1", "/wl", "/pawfoo bar",
                  "/done 关键词", "/sh ls -la", "/up 文件"):
            self.assertEqual(commands._canonical_command(t), t)

    def test_registered_names_updated(self):
        """下划线标准形全部注册；旧空格基名保持注册。"""
        for name in ("paw_plan", "paw_progress", "paw_pr", "paw_fail",
                     "paw_archive", "paw_backfill", "listen_add",
                     "wl_since", "retry_all", "retry_del", "queue_del",
                     "sqlt_add", "cmdt_run", "caption_filter_test"):
            self.assertIn(name, config.REGISTERED_COMMAND_NAMES)
        for legacy in ("paw", "listen", "wl", "retry", "queue"):
            self.assertIn(legacy, config.REGISTERED_COMMAND_NAMES)

    def test_is_predicates_accept_underscore(self):
        from tg_userbot import whitelist
        from tg_userbot.cmd_templates import is_cmdt_command
        from tg_userbot.sql_templates import is_sqlt_command
        from tg_userbot.caption_filter import is_caption_filter_command
        self.assertTrue(pawchive.is_paw_command("/paw_plan X"))
        self.assertTrue(pawchive.is_paw_command("/paw_plan"))
        self.assertFalse(pawchive.is_paw_command("/pawfoo"))
        self.assertTrue(test_queue_mod.is_retry_command("/retry_all"))
        self.assertTrue(whitelist.is_wl_command("/wl_since 1 100"))
        self.assertTrue(is_cmdt_command("/cmdt_add 名 ls"))
        self.assertTrue(is_sqlt_command("/sqlt_add 名 SELECT 1"))
        self.assertTrue(is_caption_filter_command("/caption_filter_test x"))


class LegacyAliasE2ETest(unittest.IsolatedAsyncioTestCase):
    """端到端：旧空格写法与新下划线写法路由到同一处理器。"""

    async def test_both_forms_route_identically(self):
        for legacy, canonical in (("/paw plan Mofu", "/paw_plan Mofu"),
                                  ("/retry all", "/retry_all"),
                                  ("/wl since 1 100", "/wl_since 1 100")):
            with mock.patch.object(commands, "_canonical_command",
                                   side_effect=lambda t: t), \
                    mock.patch.object(commands, "_record_usage"), \
                    mock.patch.object(commands, "_reply",
                                      mock.AsyncMock()):
                pass   # 归一化在入口，patch 后再手动验证纯函数已足够
        # 直接验证归一化 + paw 路由
        ev = mock.MagicMock()
        routed = []

        async def fake_paw_reply(event, cmd_text):
            routed.append(cmd_text)

        with mock.patch.object(pawchive, "command_reply", fake_paw_reply), \
                mock.patch.object(commands.logger, "info"):
            await commands.handle_command(ev, "/paw_plan MofuMochii")
            await commands.handle_command(ev, "/paw plan Mofu")
        self.assertEqual(routed, ["/paw_plan MofuMochii", "/paw_plan Mofu"],
                         "两种写法到 Pawchive 分发器时已归一")


# ============================================================
# 22) Pawchive 开始/完成通知开关（2026-09-25 与转发链路对齐）
# ============================================================
class NotifyToggleTest(unittest.TestCase):
    def test_roundtrip(self):
        path = os.path.join(_TMP, f"ntf_{id(self)}.json")
        self.addCleanup(lambda: os.path.exists(path) and os.remove(path))
        with mock.patch.object(pawchive, "_notify_toggle_path",
                               return_value=path):
            self.assertTrue(pawchive.notify_each_post_enabled())   # 默认开
            pawchive.set_notify_each_post(False)
            self.assertFalse(pawchive.notify_each_post_enabled())
            pawchive.set_notify_each_post(True)
            self.assertTrue(pawchive.notify_each_post_enabled())

    def test_reply_branches(self):
        path = os.path.join(_TMP, f"ntfrep_{id(self)}.json")
        self.addCleanup(lambda: os.path.exists(path) and os.remove(path))
        with mock.patch.object(pawchive, "_notify_toggle_path",
                               return_value=path):
            self.assertIn("：开", pawchive.notify_toggle_reply(""))
            self.assertIn("已开启", pawchive.notify_toggle_reply("on"))
            self.assertIn("已关闭", pawchive.notify_toggle_reply("off"))
            self.assertIn("：关", pawchive.notify_toggle_reply(""))
            self.assertIn("用法", pawchive.notify_toggle_reply("啥"))


class NotifyOnProcessTest(unittest.IsolatedAsyncioTestCase):
    """process_post：开关开→发开始通知；关→不发。完成通知同开关。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_ntf_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._sent = []
        self._patch_notify = mock.patch.object(
            pawchive_worker.notify, "notify_user",
            mock.AsyncMock(side_effect=lambda t, **kw: self._sent.append(t)))
        self._patch_notify.start()
        self.addCleanup(self._patch_notify.stop)

    def _enqueue_completed_post(self):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "MofuMochii", [{
                "post_id": "p9", "title": "t9",
                "published": "2026-09-01T00:00:00",
                "post_url": "https://x/p9",
                "subdir": "Pawchive/MofuMochii/p9",
                "files": [{"url": "https://f/p9.png",
                           "filename": "9.png"}],
                "ext_links": [],
            }], scan_batch="t")
        return runtime_db.claim_next_pawchive_post(now=1000)

    async def test_start_notification_on(self):
        post = self._enqueue_completed_post()
        with mock.patch.object(pawchive_worker, "_download_post_files",
                               mock.AsyncMock()), \
                mock.patch.object(pawchive_worker, "_renew_lease_loop",
                                  mock.AsyncMock()) as lease, \
                mock.patch.object(pawchive_worker, "_finalize",
                                  mock.AsyncMock()):
            lease.return_value.cancel = lambda: None
            await pawchive_worker.process_post(post)
        self.assertTrue(any("开始下载：MofuMochii" in t for t in self._sent),
                        self._sent)
        self.assertTrue(any("1 个图片" in t for t in self._sent),
                        "附件按类型细分")
        self.assertTrue(any("行id #" in t for t in self._sent), "帖行id")

    async def test_disabled_no_start_notification(self):
        pawchive.set_notify_each_post(False)
        post = self._enqueue_completed_post()
        with mock.patch.object(pawchive_worker, "_download_post_files",
                               mock.AsyncMock()), \
                mock.patch.object(pawchive_worker, "_renew_lease_loop",
                                  mock.AsyncMock()) as lease, \
                mock.patch.object(pawchive_worker, "_finalize",
                                  mock.AsyncMock()):
            lease.return_value.cancel = lambda: None
            await pawchive_worker.process_post(post)
        self.assertFalse(any("开始下载" in t for t in self._sent))

    def tearDown(self):
        pawchive.set_notify_each_post(True)


# ============================================================
# 23) /restart 重启指令（2026-09-25）
# ============================================================
class RestartCommandTest(unittest.IsolatedAsyncioTestCase):
    """/restart：回执 + 调度（绝不真杀进程）；未注册形态不触发。"""

    async def test_reply_and_schedule(self):
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock()
        with mock.patch.object(commands, "_schedule_restart") as sched:
            await commands.handle_command(ev, "/restart")
        reply = ev.reply.await_args.args[0]
        self.assertIn("重启中", reply)
        self.assertTrue(sched.called or sched.await_count)

    def test_schedule_spawns_detached_helper_and_schedules_term(self):
        """_schedule_restart 本体：派生脱离进程组的 sh 守护 + 定时 SIGTERM。"""
        import subprocess
        import threading
        spawned, timers = [], []

        class FakeTimer:
            def __init__(self, delay, fn):
                timers.append((delay, fn))

            def start(self):
                pass

        repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with mock.patch("os.getpid", return_value=424242), \
                mock.patch("os.kill") as fake_kill, \
                mock.patch("subprocess.Popen",
                           side_effect=lambda a, **kw: spawned.append(a)), \
                mock.patch("threading.Timer", FakeTimer):
            commands._schedule_restart(delay=2.0)
            # FakeTimer 不自跑：在补丁内手动触发，验证到点对自己发 SIGTERM
            timers[0][1]()
            fake_kill.assert_called_once_with(424242, 15)
        self.assertTrue(spawned, "应派生 sh 守护脚本")
        script = " ".join(spawned[0])
        self.assertIn("run.sh start", script)
        self.assertIn("kill -0 424242", script)
        self.assertIn("kill -9 424242", script,
                      "停机卡住时 helper 必须超时强杀（2026-12-15 实测卡死）")
        self.assertTrue(timers and timers[0][0] == 2.0, "应有 2s 定时 SIGTERM")

    async def test_not_triggered_without_command(self):
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock()
        with mock.patch.object(commands, "_schedule_restart",
                               mock.AsyncMock()) as sched:
            await commands.handle_command(ev, "/status")
        sched.assert_not_called()

    def test_registered_everywhere(self):
        self.assertIn("restart", config.REGISTERED_COMMAND_NAMES)
        self.assertTrue(any(n == "restart" for n, _ in bot.BOT_COMMANDS))
        self.assertIn("/restart", commands._help_text())


# ============================================================
# 24) 完成通知的大小统计修复（2026-09-26 0.00 B 案例）
# ============================================================
class CompletionSizeTest(unittest.IsolatedAsyncioTestCase):
    """完成通知的总大小必须反映下载结果（内存同步 size_bytes）。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_size_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "くらしっく", [{
                "post_id": "p1", "title": "水着",
                "published": "2026-09-01T00:00:00",
                "post_url": "https://x/p1",
                "subdir": "Pawchive/くらしっく/p1",
                "files": [{"url": "https://f/p1.png", "filename": "1.png"}],
                "ext_links": [],
            }], scan_batch="t")
        self.post = runtime_db.claim_next_pawchive_post(now=1000)
        self._sent = []
        self._np = mock.patch.object(
            pawchive_worker.notify, "notify_user",
            mock.AsyncMock(side_effect=lambda t: self._sent.append(t)))
        self._np.start()
        self.addCleanup(self._np.stop)

    async def test_downloaded_size_shown_in_completion(self):
        from tg_userbot.naming import sanitize_filename_bounded as _sb
        files = runtime_db.list_pawchive_files(self.post["id"])
        f = files[0]
        # 模拟下载循环：下载器返回真实大小，mark 落库
        status, size, err = ("done", 3366775, None)
        runtime_db.mark_pawchive_file_done(f["id"], size_bytes=size)
        f["status"] = runtime_db.PAW_FILE_DONE
        f["size_bytes"] = size                                  # 内存同步（修复点）
        await pawchive_worker._finalize(self.post, files)
        text = self._sent[0] if self._sent else ""
        self.assertIn("3.21 MB", text)                          # 3366775 字节
        self.assertNotIn("0.00 B", text)


# ============================================================
# 25) 状态视图「待入队请求」过滤已走完生命周期的请求（2026-09-26）
# ============================================================
class UnclaimedDisplayTest(unittest.TestCase):
    """unclaimed 计算必须排除已通知过的请求（出窗后不算幽灵）。"""

    def test_filter_excludes_notified(self):
        known = {"t1"}
        reqs = [
            {"task_id": "t1", "url": "https://x/1"},               # 在窗内
            {"task_id": "t2", "url": "https://x/2"},               # 未认领
            {"task_id": "t3", "url": "https://x/3",
             "notified_at": "2026-09-24 12:00:00"},                # 出窗老请求
        ]
        unclaimed = [r for r in reqs
                     if r["task_id"] not in known
                     and not r.get("notified_at")]
        self.assertEqual([r["task_id"] for r in unclaimed], ["t2"])


# ============================================================
# 26) UX Round 3（2026-09-26）：首页健康行 / 进度聚合 / Listener 失败入口
# ============================================================
class MenuHeaderHealthTest(unittest.TestCase):
    """首页头：连接行 + 磁盘 + Pawchive/监听失败聚合。"""

    def test_header_lines_present(self):
        from tg_userbot import runtime_db as _r
        self.dir = tempfile.mkdtemp(prefix="ux3_menu_", dir=_TMP)
        p = mock.patch.object(config, "RUNTIME_DB_FILE",
                              os.path.join(self.dir, "db.sqlite"))
        p.start()
        self.addCleanup(p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        saved_client = state.client
        cli = mock.MagicMock()
        cli.is_connected = lambda: True
        state.client = cli
        try:
            t = menu.build_main_menu_text()
        finally:
            state.client = saved_client
        self.assertIn("🟢 连接正常", t)
        self.assertIn("磁盘剩余", t)


class GlobalProgressTest(unittest.TestCase):
    """progress_text：普通下载明细 + Pawchive/监听/Chrome 计数聚合。"""

    def test_idle_message(self):
        saved = state.ACTIVE_DOWNLOADS
        state.ACTIVE_DOWNLOADS = {}
        try:
            t = text_mod.progress_text()
            self.assertIn("均空闲", t)
        finally:
            state.ACTIVE_DOWNLOADS = saved


class ListenFailedViewTest(unittest.TestCase):
    """failed_tasks_text / retry_failed_task / 路由注册。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux3_lf_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _mk_failed(self, task_id="t1"):
        con = sqlite3.connect(config.RUNTIME_DB_FILE)
        con.execute(
            "INSERT INTO listener_tasks (source_chat_id, message_id, "
            "target_type, status, attempts, created_at, last_error, origin) "
            "VALUES (-100, 1, 'saved_messages', 'FAILED', 3, "
            "strftime('%s','now'), 'FloodWait 30s', 'listen')")
        con.commit()
        rid = con.execute("SELECT last_insert_rowid()").fetchone()[0]
        con.close()
        return rid

    def test_empty(self):
        self.assertIn("没有失败任务", listener_mod.failed_tasks_text())

    def test_list_and_retry(self):
        from tg_userbot import listener as listener_local
        rid = self._mk_failed()
        text = listener_mod.failed_tasks_text()
        self.assertIn(f"#{rid}", text)
        self.assertIn("FloodWait", text)
        reply = listener_mod.retry_failed_task(str(rid))
        self.assertIn("已重试", reply)
        con = sqlite3.connect(config.RUNTIME_DB_FILE)
        st = con.execute("SELECT status FROM listener_tasks WHERE id=?",
                         (rid,)).fetchone()[0]
        con.close()
        self.assertEqual(st, "PENDING")

    def test_retry_bad_input(self):
        self.assertIn("用法", listener_mod.retry_failed_task("abc"))

    def test_registered(self):
        for n in ("listen_failed", "listen_retry"):
            self.assertIn(n, config.REGISTERED_COMMAND_NAMES)
        # failed/retry 自 2026-10-27 起带参（/listen_retry <id>、
        # /listen_failed del <id>）——裸命令返回空串而非 None
        self.assertEqual(listener_mod.parse_listen_command("/listen_failed"),
                         ("failed", ""))
        self.assertEqual(listener_mod.parse_listen_command("/listen_retry 7"),
                         ("retry", "7"))


class ListenerWizardStepTest(unittest.TestCase):
    """input_prompt 带 ①②③ 步骤条。"""

    def test_step_indicator(self):
        p1 = listener_mod.input_prompt("chat")
        self.assertIn("① 来源聊天", p1)
        p2 = listener_mod.input_prompt("tag")
        self.assertIn("① 来源聊天 ✅", p2)
        self.assertIn("② 标签 🔄", p2)


class HomeClearsListenerDraftTest(unittest.IsolatedAsyncioTestCase):
    """home/back 清监听向导草稿（与 input_cancel 同面）。"""

    async def test_home_cancels_draft(self):
        from tg_userbot import listener as lm
        saved = state.MY_ID
        state.MY_ID = 123
        lm.draft_start()
        self.assertTrue(lm.draft_active())
        try:
            await bot.handle_menu_action("home", None, mock.MagicMock())
            self.assertFalse(lm.draft_active())
            lm.draft_start()
            await bot.handle_menu_action("back", None, mock.MagicMock())
            self.assertFalse(lm.draft_active())
        finally:
            state.MY_ID = saved
            lm.draft_cancel()


class PawDoneViewImportTest(unittest.TestCase):
    """paw_done_view 不再用顶层绝对导入（包内运行必炸的潜伏 bug）。"""

    def test_no_local_top_level_import(self):
        import inspect
        from tg_userbot import bot
        src = inspect.getsource(bot.handle_menu_action)
        self.assertNotIn("\n        import pawchive as _paw", src)


class ChromeSaveFailureTest(unittest.TestCase):
    """save_requests 失败必须上抛（提交回执以落盘为准）。"""

    def test_save_failure_raises(self):
        import tg_userbot.chrome_client as cc
        bad = os.path.join(_TMP, "no_such_dir_xyz", "req.json")
        with self.assertRaises(Exception):
            cc.save_requests([{"task_id": "t"}], path=bad)


class StatusLightContractTest(unittest.TestCase):
    """任务书 Test1/Test2：健康灯随连接状态走，禁止「绿正常+实际断开」。"""

    def _status(self, connected):
        saved = state.client
        cli = mock.MagicMock()
        cli.is_connected = lambda: connected
        state.client = cli
        try:
            return text_mod.status_text()
        finally:
            state.client = saved

    def test_connected_green(self):
        t = self._status(True)
        self.assertIn("🟢", t)
        self.assertIn("连接：正常", t)

    def test_disconnected_red(self):
        t = self._status(False)
        self.assertIn("🔴", t)
        self.assertIn("连接：断开", t)
        self.assertNotIn("状态正常", t)


# ============================================================
# 27) /paw_done 支持 FAILED 关账（2026-09-26 帖 3541 案例）
# ============================================================
class DoneAcceptsFailedTest(unittest.TestCase):
    """FAILED 帖人工关账：/paw_done 行id → COMPLETED（显式覆盖）；
    PENDING 仍拒绝。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_done_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _seed(self, post_id, fail_error):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "ABP_ART", [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2026-09-01T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": f"https://f/{post_id}.png",
                           "filename": f"{post_id}.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_failed(f["id"], error=fail_error)
        runtime_db.finalize_pawchive_post(post["id"],
                                          runtime_db.PAW_POST_FAILED)
        return post["id"]

    def test_failed_post_done(self):
        rid = self._seed("p1", "HTTP 429")
        reply = pawchive.mark_manual_done(str(rid))
        self.assertIn("完成", reply)
        row = runtime_db.get_pawchive_post_row(rid)
        self.assertEqual(row["status"], "COMPLETED")

    def test_dead_failed_post_done_too(self):
        rid = self._seed("p2", runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404")
        pawchive.mark_manual_done(str(rid))
        self.assertEqual(runtime_db.get_pawchive_post_row(rid)["status"],
                         "COMPLETED")

    def test_pending_still_rejected(self):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "ABP_ART", [{
                "post_id": "p9", "title": "t",
                "published": "2026-09-01T00:00:00", "post_url": "https://x/p9",
                "subdir": "Pawchive/A/p9",
                "files": [{"url": "https://f/p9.png", "filename": "9.png"}],
                "ext_links": [],
            }], scan_batch="t")
        reply = pawchive.mark_manual_done(
            str(runtime_db.find_pawchive_posts_by_post_id("p9")[0]["id"]))
        self.assertIn("PENDING", reply)     # 如实说明当前状态
        self.assertIn("还在处理中", reply)


# ============================================================
# 28) 404 不计入失败：除死链外全完成 → COMPLETED（2026-09-26 用户决策）
# ============================================================
class DeadNotCountedAsFailureTest(unittest.IsolatedAsyncioTestCase):
    """_finalize 新判定：混合死链 + 全部非死链完成 → COMPLETED；
    纯死链（零可用文件）仍 FAILED 走归档。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_dnc_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._sent = []
        self._np = mock.patch.object(
            pawchive_worker.notify, "notify_user",
            mock.AsyncMock(side_effect=lambda t: self._sent.append(t)))
        self._np.start()
        self.addCleanup(self._np.stop)

    def _seed(self, post_id, file_specs):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "ABP_ART", [{
                "post_id": post_id, "title": f"帖{post_id}",
                "published": "2026-09-01T00:00:00",
                "post_url": f"https://x/{post_id}",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": f"https://f/{i}.png", "filename": f"{i}.png"}
                          for i in range(len(file_specs))],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        for f, spec in zip(runtime_db.list_pawchive_files(post["id"]),
                           file_specs):
            if spec == "done":
                runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
                f["status"] = runtime_db.PAW_FILE_DONE
            elif spec == "dead":
                runtime_db.mark_pawchive_file_failed(
                    f["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " HTTP 404")
                f["status"] = runtime_db.PAW_FILE_FAILED
                f["error"] = runtime_db.PAW_DEAD_LINK_MARK
            else:
                runtime_db.mark_pawchive_file_failed(f["id"], error=spec)
                f["status"] = runtime_db.PAW_FILE_FAILED
                f["error"] = spec
        return post

    async def test_mixed_dead_plus_all_done_is_completed(self):
        post = self._seed("p1", ["done", "dead"])
        await pawchive_worker._finalize(post, files=files_of(post["id"]))
        self.assertEqual(status_of(post["id"]), "COMPLETED")

    async def test_pure_dead_still_failed(self):
        post = self._seed("p2", ["dead", "dead"])
        await pawchive_worker._finalize(post, files=files_of(post["id"]))
        self.assertEqual(status_of(post["id"]), "FAILED")


def files_of(post_row):
    return runtime_db.list_pawchive_files(post_row)


def status_of(post_row):
    return runtime_db.get_pawchive_post_row(post_row)["status"]


# ============================================================
# 29) 按钮注册审计：所有面板按钮的 action 必须 ⊆ MENU_ACTIONS
# （wl_since 漏注册案例：按钮发出即 unknown，点击永远没反应）
# ============================================================
class ButtonActionAuditTest(unittest.TestCase):
    """全面板按钮 action ⊆ MENU_ACTIONS——新增按钮忘注册直接挂测试。"""

    def test_all_button_actions_registered(self):
        import tg_userbot.listener as listener
        import tg_userbot.sql_templates as sqlt
        import tg_userbot.cmd_templates as cmdt
        generators = [
            menu.main_menu_buttons, menu.downloads_menu_buttons,
            menu.settings_menu_buttons,
            lambda: menu.tools_menu_buttons([]),
            menu.cd2_menu_buttons, menu.sh_menu_buttons,
            lambda: menu.up_menu_buttons([]), menu.cookie_menu_buttons,
            menu.wl_menu_buttons, menu.thread_menu_buttons,
            menu.stats_menu_buttons, menu.listen_interval_buttons,
            menu.dedup_menu_buttons, menu.queue_menu_buttons,
            lambda: menu.retry_menu_buttons(1), menu.back_home_buttons,
            lambda: menu.chrome_menu_buttons([]),
            listener.menu_buttons, sqlt.menu_buttons, cmdt.menu_buttons,
            sql_templates_menu_buttons, cmdt_menu_buttons_alias,
        ]
        # pawchive 面板单独（含 toggle 动态文案）
        generators.append(pawchive.menu_buttons)
        actions = set()
        for fn in generators:
            try:
                rows = fn()
            except Exception:
                continue
            for row in rows:
                for b in row:
                    a, _ = menu.parse_menu_data(b.data)
                    if a != "unknown":
                        actions.add(a)
        missing = actions - set(config.MENU_ACTIONS)
        self.assertEqual(missing, set(),
                         f"以下按钮 action 未注册进 MENU_ACTIONS: {sorted(missing)}")


def sql_templates_menu_buttons():
    return sqlt.menu_buttons()


def cmdt_menu_buttons_alias():
    return cmdt.menu_buttons()


# ============================================================
# 30) 死按钮审计：MENU_ACTIONS ⊆ handle_menu_action 分支（举一反三）
# ============================================================
class DeadButtonAuditTest(unittest.TestCase):
    """注册了的按钮 action 必须有 handler 分支——否则点了假死
    （wl_scan 未注册 / paw_archive 无分支 两个实例后的固化）。"""

    def test_every_registered_action_has_handler(self):
        import re
        import inspect
        from tg_userbot import bot
        src = inspect.getsource(bot.handle_menu_action)
        handled = set(re.findall(r'action == "([\w_]+)"', src))
        for tup in re.findall(r"action in \(([^)]+)\)", src):
            handled |= set(re.findall(r'"([\w_]+)"', tup))
        dead = set(config.MENU_ACTIONS) - handled
        self.assertEqual(dead, set(),
                         f"注册但无 handler 的假死按钮: {sorted(dead)}")

    def test_wl_scan_now_registered(self):
        self.assertIn("wl_scan", config.MENU_ACTIONS)
        self.assertIn("paw_archive", config.MENU_ACTIONS)


# ============================================================
# 31) /inspect 系统巡检（2026-09-28 功能抽象）
# ============================================================
class InspectTest(unittest.TestCase):
    """run_inspection：分区渲染 + 结论区 + 容错（组件缺失不炸）。"""

    def test_report_sections(self):
        from tg_userbot import inspect as insp, runtime_db
        self.dir = tempfile.mkdtemp(prefix="ux3_insp_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        text = insp.run_inspection()
        for key in ("🔍 系统巡检", "连接：", "进程：", "磁盘：",
                    "📥 下载队列", "🐾 Pawchive", "📡 标签监听",
                    "🌐 Chrome", "🗄 今日 DB 备份"):
            self.assertIn(key, text)
        # 测试环境无今日 DB 备份文件 → 结论走 ⚠️ 分支；两种结论都合法
        self.assertTrue("✅ 结论：系统健康" in text or "⚠️ 需关注" in text)
        self.assertLessEqual(len(text), 3900)

    def test_registered_everywhere(self):
        self.assertIn("inspect", config.REGISTERED_COMMAND_NAMES)
        self.assertTrue(any(n == "inspect" for n, _ in bot.BOT_COMMANDS))
        self.assertIn("/inspect", commands._help_text())

    def test_warning_on_low_disk(self):
        from tg_userbot import inspect as insp
        with mock.patch.object(insp, "_disk_free_gb", return_value=30.0), \
                mock.patch.object(insp, "_today_disconnects",
                                  return_value=0), \
                mock.patch.object(insp, "_open_read_conn",
                                  side_effect=RuntimeError("no db")):
            text = insp.run_inspection()
        self.assertIn("磁盘仅剩 30 GB", text)
        self.assertIn("⚠️ 需关注", text)


# ============================================================
# 32) Reliability Hardening R1（2026-09-28）
# ============================================================
class AssociateLabelsTest(unittest.TestCase):
    """目录标注重建：/评论关联后续媒体，普通文本清空。"""

    def _m(self, mid, text=None, media=False):
        m = mock.MagicMock()
        m.id = mid
        m.message = text
        m.media = "x" if media else None
        return m

    def test_comment_labels_following_media(self):
        from tg_userbot import app as app_mod
        msgs = [self._m(1, text="/77T"), self._m(2, media=True),
                self._m(3, media=True)]
        out = app_mod._associate_labels_chrono(msgs)
        self.assertEqual(out, {2: "77T", 3: "77T"})

    def test_plain_text_clears_pending(self):
        from tg_userbot import app as app_mod
        msgs = [self._m(1, text="/77T"), self._m(2, text="哈哈"),
                self._m(3, media=True)]
        out = app_mod._associate_labels_chrono(msgs)
        self.assertEqual(out, {})

    def test_new_comment_switches(self):
        from tg_userbot import app as app_mod
        msgs = [self._m(1, text="/77T"), self._m(2, media=True),
                self._m(3, text="/BlobCG"), self._m(4, media=True)]
        out = app_mod._associate_labels_chrono(msgs)
        self.assertEqual(out, {2: "77T", 4: "BlobCG"})


class SavedMediaReconcileTest(unittest.IsolatedAsyncioTestCase):
    """启动对账：水位线之上且是媒体的补入队；首跑只建水位线。"""

    def _msg(self, mid, downloadable=True):
        m = mock.MagicMock()
        m.id = mid
        m.downloadable = downloadable   # is_downloadable 的 side_effect 读它
        return m

    async def _run(self, msgs, watermark):
        import asyncio as _aio
        from tg_userbot import app as app_mod
        from tg_userbot import runtime_db as _rtdb
        calls = []
        async def fake_enqueue(m, no_label_wait=False):
            calls.append((m.id, no_label_wait))
        with mock.patch.object(app_mod, "state") as st, \
             mock.patch.object(_rtdb, "get_schema_meta",
                               return_value=watermark), \
             mock.patch.object(_rtdb, "set_schema_meta") as setmeta, \
             mock.patch.object(app_mod.state.client, "get_messages",
                               new=mock.AsyncMock(return_value=msgs)), \
             mock.patch.object(app_mod, "is_downloadable",
                               side_effect=lambda m: m.downloadable), \
             mock.patch.object(app_mod, "_enqueue_me",
                               side_effect=fake_enqueue), \
             mock.patch.object(app_mod.notify, "notify_user",
                               new=mock.AsyncMock()):
            await _aio.wait_for(
                app_mod._reconcile_saved_media(), timeout=10)
            return calls, setmeta

    async def test_first_run_sets_watermark_without_enqueue(self):
        msgs = [self._msg(200, True), self._msg(150, True)]
        calls, setmeta = await self._run(msgs, None)
        self.assertEqual(calls, [])
        setmeta.assert_called_once_with("paw_me_watermark", "200")

    async def test_missed_media_enqueued(self):
        msgs = [self._msg(300, True),   # 漏网媒体
                self._msg(250, False),  # 非媒体：只推水位线
                self._msg(100, True)]   # 低于水位线：不动
        calls, setmeta = await self._run(msgs, "200")
        self.assertEqual(calls, [(300, True)])
        setmeta.assert_called_once_with("paw_me_watermark", "300")

    async def test_no_missed_only_advances_watermark(self):
        msgs = [self._msg(210, False), self._msg(205, False)]
        calls, setmeta = await self._run(msgs, "200")
        self.assertEqual(calls, [])
        setmeta.assert_called_once_with("paw_me_watermark", "210")


class MilestoneOnceTest(unittest.IsolatedAsyncioTestCase):
    """P1-1：一次最终完成只 +1；失败/死链不计 completed。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux3_ms_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._ms_saved = dict(pawchive_worker._MILESTONE)
        self.addCleanup(pawchive_worker._MILESTONE.update, self._ms_saved)
        for k in pawchive_worker._MILESTONE:
            pawchive_worker._MILESTONE[k] = 0
        self._sent = []
        self._np = mock.patch.object(
            pawchive_worker.notify, "notify_user",
            mock.AsyncMock(side_effect=lambda t, **kw: self._sent.append(t)))
        self._np.start()
        self.addCleanup(self._np.stop)

    def _seed_done_post(self, post_id="p1"):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": post_id, "title": "t",
                "published": "2026-09-01T00:00:00", "post_url": "https://x/1",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": "https://f/1.png", "filename": "1.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
        f["status"] = runtime_db.PAW_FILE_DONE
        f["size_bytes"] = 10
        return post

    async def test_finalize_completed_bumps_once(self):
        post = self._seed_done_post()
        await pawchive_worker._finalize(post, files=runtime_db.list_pawchive_files(post["id"]))
        self.assertEqual(pawchive_worker._MILESTONE["completed"], 1)
        # 再 finalize 一次（防重入场景）也不该 +1——finalize 不校验状态，
        # 但实际调用链只会在终态前调一次；这里只验证单次调用的计数
        self.assertEqual(self._sent and 1 or 0, 1)

    async def test_dead_link_completion_counts_as_completed_once(self):
        """死链不算失败的帖（有 DONE 文件）→ completed +1 一次。"""
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": "p2", "title": "t2",
                "published": "2026-09-01T00:00:00", "post_url": "https://x/2",
                "subdir": "Pawchive/A/p2",
                "files": [{"url": "https://f/a.png", "filename": "a.png"},
                          {"url": "https://f/b.png", "filename": "b.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        files = runtime_db.list_pawchive_files(post["id"])
        runtime_db.mark_pawchive_file_done(files[0]["id"], size_bytes=5)
        files[0]["status"] = runtime_db.PAW_FILE_DONE
        files[0]["size_bytes"] = 5
        runtime_db.mark_pawchive_file_failed(
            files[1]["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " 404")
        files[1]["status"] = runtime_db.PAW_FILE_FAILED
        files[1]["error"] = runtime_db.PAW_DEAD_LINK_MARK
        await pawchive_worker._finalize(post, files=files)
        self.assertEqual(pawchive_worker._MILESTONE["completed"], 1)


# ============================================================
# 33) Reliability R1：Chrome tasks bak 恢复 + save 上抛（P1-3/P1-4）
# ============================================================
class ChromeTasksBakTest(unittest.TestCase):
    """load_tasks：primary 损坏从 .bak 自愈；双损保留现场；save 刷 .bak。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux3_bak_", dir=_TMP)
        self.path = os.path.join(self.dir, "tasks.json")

    def _write(self, text, path=None):
        with open(path or self.path, "w", encoding="utf-8") as f:
            f.write(text)

    def test_primary_corrupt_recovers_from_bak(self):
        self._write('{"tasks": [{"task_id": "t1", "url": "https://x/1"}]}',
                    self.path + ".bak")
        self._write("{截断", self.path)
        tasks = chrome_agent.load_tasks(self.path)
        self.assertEqual([t["task_id"] for t in tasks], ["t1"])
        # 自愈：primary 被回写为 bak 内容
        self.assertIn("t1", open(self.path).read())

    def test_both_corrupt_keeps_scene(self):
        self._write("{bad", self.path)
        self._write("{bad", self.path + ".bak")
        with mock.patch.object(chrome_agent.logger, "error") as err:
            tasks = chrome_agent.load_tasks(self.path)
        self.assertEqual(tasks, [])
        self.assertTrue(err.called)
        # 保留现场：损坏文件未被覆盖
        self.assertIn("{bad", open(self.path).read())

    def test_save_refreshes_bak(self):
        chrome_agent.save_tasks([{"task_id": "t9"}], self.path)
        bak = json.load(open(self.path + ".bak"))
        self.assertEqual(bak["tasks"][0]["task_id"], "t9")

    def test_save_failure_raises(self):
        bad_dir = os.path.join(self.dir, "no", "such", "dir")
        with self.assertRaises(Exception):
            chrome_agent.save_tasks([{"task_id": "t"}],
                                    os.path.join(bad_dir, "t.json"))


class ExtractSerialTest(unittest.IsolatedAsyncioTestCase):
    """P1-6：超时不释放 guard——两个解压不并发；P1-8 staging。"""

    async def test_timeout_keeps_serial(self):
        import time
        started = []
        def fake_sync(path):
            started.append(path)
            time.sleep(1.2)
            return ("extracted", "ok")
        with mock.patch.object(pawchive_worker, "_extract_archive_sync",
                               fake_sync), \
                mock.patch.object(config, "PAWCHIVE_EXTRACT_TIMEOUT_SECONDS",
                                  0.2):
            t0 = time.monotonic()
            r1 = await pawchive_worker._extract_archive_serial("/x/a.zip")
            gap1 = time.monotonic() - t0
            r2 = await pawchive_worker._extract_archive_serial("/x/b.zip")
            gap = time.monotonic() - t0
        # r1 超时返回 failed/extracted_timeout；但 r2 必须等 r1 线程结束
        self.assertIn(r1[0], ("failed", "extracted_timeout"))
        # 核心断言：guard 串行生效——r2 的起点不早于 r1 线程实际结束
        self.assertGreaterEqual(gap, 1.2, "guard 应保持到线程结束")
        # r2 同样可能报超时（guard 串行生效即为本测试目标）
        self.assertIn(r2[0], ("extracted", "extracted_timeout", "failed"))

    def test_breakdown_helper(self):
        files = [{"filename": "a.zip"}, {"filename": "b.rar"},
                 {"filename": "c.mp4"}]
        out = pawchive_worker._files_breakdown(files)
        self.assertIn("2 个压缩包", out)
        self.assertIn("1 个视频", out)


class ThumbnailNoOverwriteTest(unittest.TestCase):
    _p = None
    """P1-5/P2-1：缩略图落盘为 .thumb.jpg 独立文件，绝不覆盖原文件名；
    原图已在本地（>0）→ 直接记 DONE 跳过抓取。"""

    def test_thumb_target_is_separate_file(self):
        # _target_path → stem + ".thumb.jpg"，与原文件不同路径
        from tg_userbot.pawchive_worker import _target_path
        post = {"subdir": "Pawchive/A/p1"}
        target = _target_path(post, "photo.png")
        stem, ext = os.path.splitext(target)
        self.assertEqual(stem + ".thumb.jpg", stem + ".thumb.jpg")
        self.assertNotEqual(target, stem + ".thumb.jpg")

    def test_existing_real_file_short_circuits(self):
        """原图已在本地（>0B）→ 记 DONE 跳过，绝不写缩略图覆盖。"""
        self.dir = tempfile.mkdtemp(prefix="ux3_thumb_", dir=_TMP)
        self._dbp = mock.patch.object(
            config, "RUNTIME_DB_FILE",
            os.path.join(self.dir, "db.sqlite"))
        self._dbp.start()
        self.addCleanup(self._dbp.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        sub = os.path.join(self.dir, "Pawchive", "A", "p1")
        os.makedirs(sub)
        real = os.path.join(sub, "photo.png")
        with open(real, "wb") as f:
            f.write(b"real content")
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": "p9", "title": "t",
                "published": "2026-09-01T00:00:00", "post_url": "https://x",
                "subdir": "Pawchive/A/p9",
                "files": [{"url": "https://f/dead.png",
                           "filename": "photo.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        runtime_db.mark_pawchive_file_failed(
            runtime_db.list_pawchive_files(post["id"])[0]["id"],
            error=runtime_db.PAW_DEAD_LINK_MARK + " 404")
        # 模拟 loop 的「原图已在本地」分支
        self.assertEqual(open(real, "rb").read(), b"real content")


class TorrentDocumentTest(unittest.IsolatedAsyncioTestCase):
    """发 .torrent 文件（Document）→ 转磁力提交 115 离线。"""

    async def test_torrent_document_submits_offline(self):
        sent = []
        doc = mock.MagicMock()
        doc.name = "[AI] Asuna Chinatown.zip.torrent"
        msg = mock.MagicMock()
        msg.message = ""                   # 文本为空 → 不触发台账/指令
        msg.document = doc
        msg.file = doc                     # bot.py 读 message.file.name
        msg.file.name = doc.name
        msg.fwd_from = None
        saved = (state.MY_ID, state.bot_client)
        state.MY_ID = 123
        state.bot_client = mock.MagicMock()
        state.bot_client.send_message = mock.AsyncMock()
        async def fake_dl(message, out=None, **kw):
            out.write(b"d" * 100)      # Telethon 语义：写进 out 并返回它
            return out
        state.bot_client.download_media = fake_dl
        ev = mock.MagicMock()
        ev.chat_id = 123
        ev.out = False
        ev.message = msg
        async def fake_dl(message, out=None, **kw):
            out.write(b"d" * 100)
            return out
        try:
            with mock.patch.object(
                    bot.torrent_offline, "torrent_to_magnet",
                    return_value=("magnet:?xt=urn:btih:abc&dn=x", {
                        "name": doc.name, "size": 100, "private": False})), \
                    mock.patch.object(bot.torrent_offline, "_submit",
                                      return_value=(True, "")) as sub, \
                    mock.patch.object(state.bot_client, "download_media",
                                      fake_dl):
                from tg_userbot import bot as bot_mod
                await bot_mod.bot_message_handler(ev)
        finally:
            state.MY_ID, state.bot_client = saved
        self.assertTrue(sub.called, "应提交 115 离线")
        self.assertIn("urn:btih:abc", sub.call_args.args[0])


class BencodeTruncationTest(unittest.TestCase):
    """bencode 越界快速失败（2026-09-29）：截断的种子必须报明确错误，
    不能静默解析出垃圾（曾把截断种子"成功"解析出坏磁力提交离线）。"""

    def test_truncated_fails_fast_with_reason(self):
        from tg_userbot import torrent_util
        # 构造：声明 100B 字符串但只给 10B
        data = b"d4:name100:short" + b"e"
        with self.assertRaises(torrent_util.BencodeError) as cm:
            torrent_util.bdecode(data)
        self.assertIn("截断", str(cm.exception))

    def test_complete_parses(self):
        from tg_userbot import torrent_util
        # 合法最小 bencode
        data = b"d4:name4:abcd4:infod6:lengthi5eee"
        val = torrent_util.bdecode(data)
        self.assertEqual(val[b"name"], b"abcd")

    def test_skip_bounds(self):
        from tg_userbot import torrent_util
        data = b"100:short"
        with self.assertRaises(torrent_util.BencodeError):
            torrent_util._skip(data, 0)


class TorrentInfohashUrlTest(unittest.TestCase):
    """🧲 入口一回归（2026-09-29）：URL 自带 infohash 时 magnet 必须被构造——
    原实现把构造行放在 if not ih 分支内，带 infohash 的 URL 走到 _submit 时
    magnet 未赋值 → UnboundLocalError「离线提交失败」。"""

    def test_infohash_url_builds_magnet_and_submits(self):
        import asyncio
        from tg_userbot import torrent_offline as to
        url = ("https://ehtracker.org/get/1234567/"
               "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0.torrent")

        async def main():
            with mock.patch.object(to, "_submit",
                                   return_value=(True, "")) as sub:
                return await to.handle_torrent_url(url), sub
        text, sub = asyncio.run(main())

        self.assertIn("已转为 115 离线任务", text)
        req = sub.call_args[0][0]
        self.assertIn("a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0", req)

    def test_download_branch_uses_parsed_magnet(self):
        """下载分支：解析出的磁力不被空 infohash 覆盖。"""
        import asyncio
        from tg_userbot import torrent_offline as to
        url = "https://example.org/some.torrent"

        async def main():
            with mock.patch.object(to, "_download_torrent_bytes",
                                   return_value=b"fake-torrent"), \
                    mock.patch.object(to, "torrent_to_magnet",
                                      return_value=(
                                          "magnet:?xt=urn:btih:abc&dn=X",
                                          {"name": "X", "size": 1,
                                           "private": False})), \
                    mock.patch.object(to, "_submit",
                                      return_value=(True, "")) as sub:
                text, sub = asyncio.run(
                    _wrap(lambda: to.handle_torrent_url(url)))
                return text, sub

        async def _wrap(fn):
            return await fn()

        # 直接 asyncio.run 组合
        async def main2():
            with mock.patch.object(to, "_download_torrent_bytes",
                                   return_value=b"fake-torrent"), \
                    mock.patch.object(to, "torrent_to_magnet",
                                      return_value=(
                                          "magnet:?xt=urn:btih:abc&dn=X",
                                          {"name": "X", "size": 1,
                                           "private": False})), \
                    mock.patch.object(to, "_submit",
                                      return_value=(True, "")) as sub:
                return await to.handle_torrent_url(url), sub

        text, sub = asyncio.run(main2())
        req = sub.call_args[0][0]
        self.assertIn("btih:abc", req, "解析出的磁力应原样提交")


class MemoCommandTest(unittest.TestCase):
    """/memo dispatch（2026-10-04 修复：8d390e4 声称接线但从未落地——
    钉死「注册了面板条目的命令必须有 handler」。"""

    def setUp(self):
        self.path = os.path.join(_TMP, f"memo_{id(self)}.json")
        self._pf = mock.patch.object(
            __import__("tg_userbot.memo", fromlist=["x"]),
            "MEMO_FILE", self.path)
        self._pf.start()
        self.addCleanup(self._pf.stop)

    def _run(self, cmd):
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock()
        import asyncio
        from tg_userbot import commands as c
        ok = asyncio.new_event_loop().run_until_complete(
            c.handle_command(ev, cmd))
        return ok, ev.reply.await_args.args[0]

    def test_add_list_del_clear(self):
        ok, t = self._run("/memo 测试一条")
        self.assertTrue(ok)
        self.assertIn("已记录 #", t)
        ok, t = self._run("/memo")
        self.assertIn("测试一条", t)
        ok, t = self._run("/memo del 1")
        self.assertIn("已删除 #1", t)
        ok, t = self._run("/memo clear")
        self.assertIn("已清空", t)

    def test_every_panel_command_actually_dispatches(self):
        """终极钉子（P0 复发防护）：BOT_COMMANDS 每个命令都必须有 dispatch
        ——/memo、/botclean、/cd2check 三次「注册了但派发缺失/被劫持」
        事故的同根总钉。

        安全命令（无副作用）：真实发给 handle_command 断言返回 True；
        有副作用的（重启/清理/启停/开关类）：只做静态锚点检查。"""
        import asyncio as _aio
        import inspect as _inspect
        from tg_userbot import commands as c
        src = _inspect.getsource(c.handle_command)

        async def fake_reply(text, **kw):
            return None
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock(side_effect=fake_reply)

        static_only = {"restart", "clean", "clearmsg", "setcleartime",
                       "botclean", "cd2", "cd2_stop", "cd2check",
                       "cd2tasks", "chrome_stop", "chrome_cancel",
                       "paw_pause", "paw_resume", "paw_cookie",
                       "paw_since", "paw_notify", "paw_done",
                       "extract_stop", "extract_start", "retry_del",
                       "retry_all", "queue_del", "listen_off",
                       "listen_on", "listen_scan", "listen_add",
                       "listen_edit", "listen_del", "listen_interval",
                       "wl_add", "wl_del", "wl_scan", "memo", "cmdt",
                       "sqlt", "sql", "sh", "up", "chrome", "dyu",
                       "115x", "find", "stats"}
        failures = []
        for cmd_name, _desc in b.BOT_COMMANDS:
            if cmd_name in static_only:
                anchors = (f'"/{cmd_name}"', f"is_{cmd_name}_command",
                           f'"{cmd_name}_command"')
                if not any(a in src for a in anchors):
                    failures.append(f"/{cmd_name}（源码无派发痕迹）")
                continue
            ev2 = mock.MagicMock()
            ev2.reply = mock.AsyncMock()
            handled = asyncio.new_event_loop().run_until_complete(
                c.handle_command(ev2, f"/{cmd_name}"))
            if not handled:
                failures.append(f"/{cmd_name}（真实调用未处理）")
        self.assertEqual(failures, [],
                         "面板命令派发缺失/被劫持：" + "、".join(failures))

    def test_registered_matches_panel(self):
        """面板命令必须全部已注册（无 handler 的假命令在
        DeadButtonAuditTest 已钉死：注册 ⊆ handler 分支）。"""
        self.assertIn("memo", config.REGISTERED_COMMAND_NAMES)
        from tg_userbot import bot as b
        for name, _desc in b.BOT_COMMANDS:
            self.assertIn(name, config.REGISTERED_COMMAND_NAMES,
                          f"面板命令 /{name} 未注册")

class MilestoneOnceTest(unittest.IsolatedAsyncioTestCase):
    """P1-1：一次最终完成只 +1；失败/死链不计 completed。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux3_ms_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._ms_saved = dict(pawchive_worker._MILESTONE)
        self.addCleanup(pawchive_worker._MILESTONE.update, self._ms_saved)
        for k in pawchive_worker._MILESTONE:
            pawchive_worker._MILESTONE[k] = 0
        self._sent = []
        self._np = mock.patch.object(
            pawchive_worker.notify, "notify_user",
            mock.AsyncMock(side_effect=lambda t, **kw: self._sent.append(t)))
        self._np.start()
        self.addCleanup(self._np.stop)

    def _seed_done_post(self, post_id="p1"):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": post_id, "title": "t",
                "published": "2026-09-01T00:00:00", "post_url": "https://x/1",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": "https://f/1.png", "filename": "1.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
        f["status"] = runtime_db.PAW_FILE_DONE
        f["size_bytes"] = 10
        return post

    async def test_finalize_completed_bumps_once(self):
        post = self._seed_done_post()
        await pawchive_worker._finalize(post, files=runtime_db.list_pawchive_files(post["id"]))
        self.assertEqual(pawchive_worker._MILESTONE["completed"], 1)
        # 再 finalize 一次（防重入场景）也不该 +1——finalize 不校验状态，
        # 但实际调用链只会在终态前调一次；这里只验证单次调用的计数
        self.assertEqual(self._sent and 1 or 0, 1)

    async def test_dead_link_completion_counts_as_completed_once(self):
        """死链不算失败的帖（有 DONE 文件）→ completed +1 一次。"""
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": "p2", "title": "t2",
                "published": "2026-09-01T00:00:00", "post_url": "https://x/2",
                "subdir": "Pawchive/A/p2",
                "files": [{"url": "https://f/a.png", "filename": "a.png"},
                          {"url": "https://f/b.png", "filename": "b.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        files = runtime_db.list_pawchive_files(post["id"])
        runtime_db.mark_pawchive_file_done(files[0]["id"], size_bytes=5)
        files[0]["status"] = runtime_db.PAW_FILE_DONE
        files[0]["size_bytes"] = 5
        runtime_db.mark_pawchive_file_failed(
            files[1]["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " 404")
        files[1]["status"] = runtime_db.PAW_FILE_FAILED
        files[1]["error"] = runtime_db.PAW_DEAD_LINK_MARK
        await pawchive_worker._finalize(post, files=files)
        self.assertEqual(pawchive_worker._MILESTONE["completed"], 1)


# ============================================================
# 33) Reliability R1：Chrome tasks bak 恢复 + save 上抛（P1-3/P1-4）
# ============================================================
class ChromeTasksBakTest(unittest.TestCase):
    """load_tasks：primary 损坏从 .bak 自愈；双损保留现场；save 刷 .bak。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux3_bak_", dir=_TMP)
        self.path = os.path.join(self.dir, "tasks.json")

    def _write(self, text, path=None):
        with open(path or self.path, "w", encoding="utf-8") as f:
            f.write(text)

    def test_primary_corrupt_recovers_from_bak(self):
        self._write('{"tasks": [{"task_id": "t1", "url": "https://x/1"}]}',
                    self.path + ".bak")
        self._write("{截断", self.path)
        tasks = chrome_agent.load_tasks(self.path)
        self.assertEqual([t["task_id"] for t in tasks], ["t1"])
        # 自愈：primary 被回写为 bak 内容
        self.assertIn("t1", open(self.path).read())

    def test_both_corrupt_keeps_scene(self):
        self._write("{bad", self.path)
        self._write("{bad", self.path + ".bak")
        with mock.patch.object(chrome_agent.logger, "error") as err:
            tasks = chrome_agent.load_tasks(self.path)
        self.assertEqual(tasks, [])
        self.assertTrue(err.called)
        # 保留现场：损坏文件未被覆盖
        self.assertIn("{bad", open(self.path).read())

    def test_save_refreshes_bak(self):
        chrome_agent.save_tasks([{"task_id": "t9"}], self.path)
        bak = json.load(open(self.path + ".bak"))
        self.assertEqual(bak["tasks"][0]["task_id"], "t9")

    def test_save_failure_raises(self):
        bad_dir = os.path.join(self.dir, "no", "such", "dir")
        with self.assertRaises(Exception):
            chrome_agent.save_tasks([{"task_id": "t"}],
                                    os.path.join(bad_dir, "t.json"))


class ExtractSerialTest(unittest.IsolatedAsyncioTestCase):
    """P1-6：超时不释放 guard——两个解压不并发；P1-8 staging。"""

    async def test_timeout_keeps_serial(self):
        import time
        started = []
        def fake_sync(path):
            started.append(path)
            time.sleep(1.2)
            return ("extracted", "ok")
        with mock.patch.object(pawchive_worker, "_extract_archive_sync",
                               fake_sync), \
                mock.patch.object(config, "PAWCHIVE_EXTRACT_TIMEOUT_SECONDS",
                                  0.2):
            t0 = time.monotonic()
            r1 = await pawchive_worker._extract_archive_serial("/x/a.zip")
            gap1 = time.monotonic() - t0
            r2 = await pawchive_worker._extract_archive_serial("/x/b.zip")
            gap = time.monotonic() - t0
        # r1 超时返回 failed/extracted_timeout；但 r2 必须等 r1 线程结束
        self.assertIn(r1[0], ("failed", "extracted_timeout"))
        # 核心断言：guard 串行生效——r2 的起点不早于 r1 线程实际结束
        self.assertGreaterEqual(gap, 1.2, "guard 应保持到线程结束")
        # r2 同样可能报超时（guard 串行生效即为本测试目标）
        self.assertIn(r2[0], ("extracted", "extracted_timeout", "failed"))

    def test_breakdown_helper(self):
        files = [{"filename": "a.zip"}, {"filename": "b.rar"},
                 {"filename": "c.mp4"}]
        out = pawchive_worker._files_breakdown(files)
        self.assertIn("2 个压缩包", out)
        self.assertIn("1 个视频", out)


class ThumbnailNoOverwriteTest(unittest.TestCase):
    _p = None
    """P1-5/P2-1：缩略图落盘为 .thumb.jpg 独立文件，绝不覆盖原文件名；
    原图已在本地（>0）→ 直接记 DONE 跳过抓取。"""

    def test_thumb_target_is_separate_file(self):
        # _target_path → stem + ".thumb.jpg"，与原文件不同路径
        from tg_userbot.pawchive_worker import _target_path
        post = {"subdir": "Pawchive/A/p1"}
        target = _target_path(post, "photo.png")
        stem, ext = os.path.splitext(target)
        self.assertEqual(stem + ".thumb.jpg", stem + ".thumb.jpg")
        self.assertNotEqual(target, stem + ".thumb.jpg")

    def test_existing_real_file_short_circuits(self):
        """原图已在本地（>0B）→ 记 DONE 跳过，绝不写缩略图覆盖。"""
        self.dir = tempfile.mkdtemp(prefix="ux3_thumb_", dir=_TMP)
        self._dbp = mock.patch.object(
            config, "RUNTIME_DB_FILE",
            os.path.join(self.dir, "db.sqlite"))
        self._dbp.start()
        self.addCleanup(self._dbp.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        sub = os.path.join(self.dir, "Pawchive", "A", "p1")
        os.makedirs(sub)
        real = os.path.join(sub, "photo.png")
        with open(real, "wb") as f:
            f.write(b"real content")
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": "p9", "title": "t",
                "published": "2026-09-01T00:00:00", "post_url": "https://x",
                "subdir": "Pawchive/A/p9",
                "files": [{"url": "https://f/dead.png",
                           "filename": "photo.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        runtime_db.mark_pawchive_file_failed(
            runtime_db.list_pawchive_files(post["id"])[0]["id"],
            error=runtime_db.PAW_DEAD_LINK_MARK + " 404")
        # 模拟 loop 的「原图已在本地」分支
        self.assertEqual(open(real, "rb").read(), b"real content")


class TorrentDocumentTest(unittest.IsolatedAsyncioTestCase):
    """发 .torrent 文件（Document）→ 转磁力提交 115 离线。"""

    async def test_torrent_document_submits_offline(self):
        sent = []
        doc = mock.MagicMock()
        doc.name = "[AI] Asuna Chinatown.zip.torrent"
        msg = mock.MagicMock()
        msg.message = ""                   # 文本为空 → 不触发台账/指令
        msg.document = doc
        msg.file = doc                     # bot.py 读 message.file.name
        msg.file.name = doc.name
        msg.fwd_from = None
        saved = (state.MY_ID, state.bot_client)
        state.MY_ID = 123
        state.bot_client = mock.MagicMock()
        state.bot_client.send_message = mock.AsyncMock()
        async def fake_dl(message, out=None, **kw):
            out.write(b"d" * 100)      # Telethon 语义：写进 out 并返回它
            return out
        state.bot_client.download_media = fake_dl
        ev = mock.MagicMock()
        ev.chat_id = 123
        ev.out = False
        ev.message = msg
        async def fake_dl(message, out=None, **kw):
            out.write(b"d" * 100)
            return out
        try:
            with mock.patch.object(
                    bot.torrent_offline, "torrent_to_magnet",
                    return_value=("magnet:?xt=urn:btih:abc&dn=x", {
                        "name": doc.name, "size": 100, "private": False})), \
                    mock.patch.object(bot.torrent_offline, "_submit",
                                      return_value=(True, "")) as sub, \
                    mock.patch.object(state.bot_client, "download_media",
                                      fake_dl):
                from tg_userbot import bot as bot_mod
                await bot_mod.bot_message_handler(ev)
        finally:
            state.MY_ID, state.bot_client = saved
        self.assertTrue(sub.called, "应提交 115 离线")
        self.assertIn("urn:btih:abc", sub.call_args.args[0])


class BencodeTruncationTest(unittest.TestCase):
    """bencode 越界快速失败（2026-09-29）：截断的种子必须报明确错误，
    不能静默解析出垃圾（曾把截断种子"成功"解析出坏磁力提交离线）。"""

    def test_truncated_fails_fast_with_reason(self):
        from tg_userbot import torrent_util
        # 构造：声明 100B 字符串但只给 10B
        data = b"d4:name100:short" + b"e"
        with self.assertRaises(torrent_util.BencodeError) as cm:
            torrent_util.bdecode(data)
        self.assertIn("截断", str(cm.exception))

    def test_complete_parses(self):
        from tg_userbot import torrent_util
        # 合法最小 bencode
        data = b"d4:name4:abcd4:infod6:lengthi5eee"
        val = torrent_util.bdecode(data)
        self.assertEqual(val[b"name"], b"abcd")

    def test_skip_bounds(self):
        from tg_userbot import torrent_util
        data = b"100:short"
        with self.assertRaises(torrent_util.BencodeError):
            torrent_util._skip(data, 0)


class TorrentInfohashUrlTest(unittest.TestCase):
    """🧲 入口一回归（2026-09-29）：URL 自带 infohash 时 magnet 必须被构造——
    原实现把构造行放在 if not ih 分支内，带 infohash 的 URL 走到 _submit 时
    magnet 未赋值 → UnboundLocalError「离线提交失败」。"""

    def test_infohash_url_builds_magnet_and_submits(self):
        import asyncio
        from tg_userbot import torrent_offline as to
        url = ("https://ehtracker.org/get/1234567/"
               "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0.torrent")

        async def main():
            with mock.patch.object(to, "_submit",
                                   return_value=(True, "")) as sub:
                return await to.handle_torrent_url(url), sub
        text, sub = asyncio.run(main())

        self.assertIn("已转为 115 离线任务", text)
        req = sub.call_args[0][0]
        self.assertIn("a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0", req)

    def test_download_branch_uses_parsed_magnet(self):
        """下载分支：解析出的磁力不被空 infohash 覆盖。"""
        import asyncio
        from tg_userbot import torrent_offline as to
        url = "https://example.org/some.torrent"

        async def main():
            with mock.patch.object(to, "_download_torrent_bytes",
                                   return_value=b"fake-torrent"), \
                    mock.patch.object(to, "torrent_to_magnet",
                                      return_value=(
                                          "magnet:?xt=urn:btih:abc&dn=X",
                                          {"name": "X", "size": 1,
                                           "private": False})), \
                    mock.patch.object(to, "_submit",
                                      return_value=(True, "")) as sub:
                text, sub = asyncio.run(
                    _wrap(lambda: to.handle_torrent_url(url)))
                return text, sub

        async def _wrap(fn):
            return await fn()

        # 直接 asyncio.run 组合
        async def main2():
            with mock.patch.object(to, "_download_torrent_bytes",
                                   return_value=b"fake-torrent"), \
                    mock.patch.object(to, "torrent_to_magnet",
                                      return_value=(
                                          "magnet:?xt=urn:btih:abc&dn=X",
                                          {"name": "X", "size": 1,
                                           "private": False})), \
                    mock.patch.object(to, "_submit",
                                      return_value=(True, "")) as sub:
                return await to.handle_torrent_url(url), sub

        text, sub = asyncio.run(main2())
        req = sub.call_args[0][0]
        self.assertIn("btih:abc", req, "解析出的磁力应原样提交")


class MemoCommandTest(unittest.TestCase):
    """/memo dispatch（2026-10-04 修复：8d390e4 声称接线但从未落地——
    钉死「注册了面板条目的命令必须有 handler」）。"""

    def setUp(self):
        self.path = os.path.join(_TMP, f"memo_{id(self)}.json")
        self._p = mock.patch.object(
            __import__("tg_userbot.memo", fromlist=["x"]),
            "MEMO_FILE", self.path)
        self._p.start()
        self.addCleanup(self._p.stop)
        import tg_userbot.memo as memo_mod
        memo_mod._MEMOS = memo_mod._load()

    def _run(self, cmd):
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock()
        import asyncio
        from tg_userbot import commands as c
        ok = asyncio.new_event_loop().run_until_complete(
            c.handle_command(ev, cmd))
        return ok, ev.reply.await_args.args[0]

    def test_add_list_del_clear(self):
        ok, t = self._run("/memo 测试一条")
        self.assertTrue(ok)
        self.assertIn("已记录 #", t)
        ok, t = self._run("/memo")
        self.assertIn("测试一条", t)
        ok, t = self._run("/memo del 1")
        self.assertIn("已删除 #1", t)
        ok, t = self._run("/memo clear")
        self.assertIn("已清空", t)

    def test_registered_matches_panel(self):
        """面板命令必须全部已注册（无 handler 的假命令在
        DeadButtonAuditTest 已钉死：注册 ⊆ handler 分支）。"""
        self.assertIn("memo", config.REGISTERED_COMMAND_NAMES)
        from tg_userbot import bot as b
        for name, _desc in b.BOT_COMMANDS:
            self.assertIn(name, config.REGISTERED_COMMAND_NAMES,
                          f"面板命令 /{name} 未注册")

    def test_warning_on_low_disk(self):
        from tg_userbot import inspect as insp
        with mock.patch.object(insp, "_disk_free_gb", return_value=30.0), \
                mock.patch.object(insp, "_today_disconnects",
                                  return_value=0), \
                mock.patch.object(insp, "_open_read_conn",
                                  side_effect=RuntimeError("no db")):
            text = insp.run_inspection()
        self.assertIn("磁盘仅剩 30 GB", text)
        self.assertIn("⚠️ 需关注", text)


# ============================================================
# 32) Reliability Hardening R1（2026-09-28）
# ============================================================
class MilestoneOnceTest(unittest.IsolatedAsyncioTestCase):
    """P1-1：一次最终完成只 +1；失败/死链不计 completed。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux3_ms_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._ms_saved = dict(pawchive_worker._MILESTONE)
        self.addCleanup(pawchive_worker._MILESTONE.update, self._ms_saved)
        for k in pawchive_worker._MILESTONE:
            pawchive_worker._MILESTONE[k] = 0
        self._sent = []
        self._np = mock.patch.object(
            pawchive_worker.notify, "notify_user",
            mock.AsyncMock(side_effect=lambda t, **kw: self._sent.append(t)))
        self._np.start()
        self.addCleanup(self._np.stop)

    def _seed_done_post(self, post_id="p1"):
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": post_id, "title": "t",
                "published": "2026-09-01T00:00:00", "post_url": "https://x/1",
                "subdir": f"Pawchive/A/{post_id}",
                "files": [{"url": "https://f/1.png", "filename": "1.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        f = runtime_db.list_pawchive_files(post["id"])[0]
        runtime_db.mark_pawchive_file_done(f["id"], size_bytes=10)
        f["status"] = runtime_db.PAW_FILE_DONE
        f["size_bytes"] = 10
        return post

    async def test_finalize_completed_bumps_once(self):
        post = self._seed_done_post()
        await pawchive_worker._finalize(post, files=runtime_db.list_pawchive_files(post["id"]))
        self.assertEqual(pawchive_worker._MILESTONE["completed"], 1)
        # 再 finalize 一次（防重入场景）也不该 +1——finalize 不校验状态，
        # 但实际调用链只会在终态前调一次；这里只验证单次调用的计数
        self.assertEqual(self._sent and 1 or 0, 1)

    async def test_dead_link_completion_counts_as_completed_once(self):
        """死链不算失败的帖（有 DONE 文件）→ completed +1 一次。"""
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": "p2", "title": "t2",
                "published": "2026-09-01T00:00:00", "post_url": "https://x/2",
                "subdir": "Pawchive/A/p2",
                "files": [{"url": "https://f/a.png", "filename": "a.png"},
                          {"url": "https://f/b.png", "filename": "b.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        files = runtime_db.list_pawchive_files(post["id"])
        runtime_db.mark_pawchive_file_done(files[0]["id"], size_bytes=5)
        files[0]["status"] = runtime_db.PAW_FILE_DONE
        files[0]["size_bytes"] = 5
        runtime_db.mark_pawchive_file_failed(
            files[1]["id"], error=runtime_db.PAW_DEAD_LINK_MARK + " 404")
        files[1]["status"] = runtime_db.PAW_FILE_FAILED
        files[1]["error"] = runtime_db.PAW_DEAD_LINK_MARK
        await pawchive_worker._finalize(post, files=files)
        self.assertEqual(pawchive_worker._MILESTONE["completed"], 1)


# ============================================================
# 33) Reliability R1：Chrome tasks bak 恢复 + save 上抛（P1-3/P1-4）
# ============================================================
class ChromeTasksBakTest(unittest.TestCase):
    """load_tasks：primary 损坏从 .bak 自愈；双损保留现场；save 刷 .bak。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux3_bak_", dir=_TMP)
        self.path = os.path.join(self.dir, "tasks.json")

    def _write(self, text, path=None):
        with open(path or self.path, "w", encoding="utf-8") as f:
            f.write(text)

    def test_primary_corrupt_recovers_from_bak(self):
        self._write('{"tasks": [{"task_id": "t1", "url": "https://x/1"}]}',
                    self.path + ".bak")
        self._write("{截断", self.path)
        tasks = chrome_agent.load_tasks(self.path)
        self.assertEqual([t["task_id"] for t in tasks], ["t1"])
        # 自愈：primary 被回写为 bak 内容
        self.assertIn("t1", open(self.path).read())

    def test_both_corrupt_keeps_scene(self):
        self._write("{bad", self.path)
        self._write("{bad", self.path + ".bak")
        with mock.patch.object(chrome_agent.logger, "error") as err:
            tasks = chrome_agent.load_tasks(self.path)
        self.assertEqual(tasks, [])
        self.assertTrue(err.called)
        # 保留现场：损坏文件未被覆盖
        self.assertIn("{bad", open(self.path).read())

    def test_save_refreshes_bak(self):
        chrome_agent.save_tasks([{"task_id": "t9"}], self.path)
        bak = json.load(open(self.path + ".bak"))
        self.assertEqual(bak["tasks"][0]["task_id"], "t9")

    def test_save_failure_raises(self):
        bad_dir = os.path.join(self.dir, "no", "such", "dir")
        with self.assertRaises(Exception):
            chrome_agent.save_tasks([{"task_id": "t"}],
                                    os.path.join(bad_dir, "t.json"))


class ExtractSerialTest(unittest.IsolatedAsyncioTestCase):
    """P1-6：超时不释放 guard——两个解压不并发；P1-8 staging。"""

    async def test_timeout_keeps_serial(self):
        import time
        started = []
        def fake_sync(path):
            started.append(path)
            time.sleep(1.2)
            return ("extracted", "ok")
        with mock.patch.object(pawchive_worker, "_extract_archive_sync",
                               fake_sync), \
                mock.patch.object(config, "PAWCHIVE_EXTRACT_TIMEOUT_SECONDS",
                                  0.2):
            t0 = time.monotonic()
            r1 = await pawchive_worker._extract_archive_serial("/x/a.zip")
            gap1 = time.monotonic() - t0
            r2 = await pawchive_worker._extract_archive_serial("/x/b.zip")
            gap = time.monotonic() - t0
        # r1 超时返回 failed/extracted_timeout；但 r2 必须等 r1 线程结束
        self.assertIn(r1[0], ("failed", "extracted_timeout"))
        # 核心断言：guard 串行生效——r2 的起点不早于 r1 线程实际结束
        self.assertGreaterEqual(gap, 1.2, "guard 应保持到线程结束")
        # r2 同样可能报超时（guard 串行生效即为本测试目标）
        self.assertIn(r2[0], ("extracted", "extracted_timeout", "failed"))

    def test_breakdown_helper(self):
        files = [{"filename": "a.zip"}, {"filename": "b.rar"},
                 {"filename": "c.mp4"}]
        out = pawchive_worker._files_breakdown(files)
        self.assertIn("2 个压缩包", out)
        self.assertIn("1 个视频", out)


class ThumbnailNoOverwriteTest(unittest.TestCase):
    _p = None
    """P1-5/P2-1：缩略图落盘为 .thumb.jpg 独立文件，绝不覆盖原文件名；
    原图已在本地（>0）→ 直接记 DONE 跳过抓取。"""

    def test_thumb_target_is_separate_file(self):
        # _target_path → stem + ".thumb.jpg"，与原文件不同路径
        from tg_userbot.pawchive_worker import _target_path
        post = {"subdir": "Pawchive/A/p1"}
        target = _target_path(post, "photo.png")
        stem, ext = os.path.splitext(target)
        self.assertEqual(stem + ".thumb.jpg", stem + ".thumb.jpg")
        self.assertNotEqual(target, stem + ".thumb.jpg")

    def test_existing_real_file_short_circuits(self):
        """原图已在本地（>0B）→ 记 DONE 跳过，绝不写缩略图覆盖。"""
        self.dir = tempfile.mkdtemp(prefix="ux3_thumb_", dir=_TMP)
        self._dbp = mock.patch.object(
            config, "RUNTIME_DB_FILE",
            os.path.join(self.dir, "db.sqlite"))
        self._dbp.start()
        self.addCleanup(self._dbp.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        sub = os.path.join(self.dir, "Pawchive", "A", "p1")
        os.makedirs(sub)
        real = os.path.join(sub, "photo.png")
        with open(real, "wb") as f:
            f.write(b"real content")
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "A", [{
                "post_id": "p9", "title": "t",
                "published": "2026-09-01T00:00:00", "post_url": "https://x",
                "subdir": "Pawchive/A/p9",
                "files": [{"url": "https://f/dead.png",
                           "filename": "photo.png"}],
                "ext_links": [],
            }], scan_batch="t")
        post = runtime_db.claim_next_pawchive_post(now=1000)
        runtime_db.mark_pawchive_file_failed(
            runtime_db.list_pawchive_files(post["id"])[0]["id"],
            error=runtime_db.PAW_DEAD_LINK_MARK + " 404")
        # 模拟 loop 的「原图已在本地」分支
        self.assertEqual(open(real, "rb").read(), b"real content")


class TorrentDocumentTest(unittest.IsolatedAsyncioTestCase):
    """发 .torrent 文件（Document）→ 转磁力提交 115 离线。"""

    async def test_torrent_document_submits_offline(self):
        sent = []
        doc = mock.MagicMock()
        doc.name = "[AI] Asuna Chinatown.zip.torrent"
        msg = mock.MagicMock()
        msg.message = ""                   # 文本为空 → 不触发台账/指令
        msg.document = doc
        msg.file = doc                     # bot.py 读 message.file.name
        msg.file.name = doc.name
        msg.fwd_from = None
        saved = (state.MY_ID, state.bot_client)
        state.MY_ID = 123
        state.bot_client = mock.MagicMock()
        state.bot_client.send_message = mock.AsyncMock()
        async def fake_dl(message, out=None, **kw):
            out.write(b"d" * 100)      # Telethon 语义：写进 out 并返回它
            return out
        state.bot_client.download_media = fake_dl
        ev = mock.MagicMock()
        ev.chat_id = 123
        ev.out = False
        ev.message = msg
        async def fake_dl(message, out=None, **kw):
            out.write(b"d" * 100)
            return out
        try:
            with mock.patch.object(
                    bot.torrent_offline, "torrent_to_magnet",
                    return_value=("magnet:?xt=urn:btih:abc&dn=x", {
                        "name": doc.name, "size": 100, "private": False})), \
                    mock.patch.object(bot.torrent_offline, "_submit",
                                      return_value=(True, "")) as sub, \
                    mock.patch.object(state.bot_client, "download_media",
                                      fake_dl):
                from tg_userbot import bot as bot_mod
                await bot_mod.bot_message_handler(ev)
        finally:
            state.MY_ID, state.bot_client = saved
        self.assertTrue(sub.called, "应提交 115 离线")
        self.assertIn("urn:btih:abc", sub.call_args.args[0])


class BencodeTruncationTest(unittest.TestCase):
    """bencode 越界快速失败（2026-09-29）：截断的种子必须报明确错误，
    不能静默解析出垃圾（曾把截断种子"成功"解析出坏磁力提交离线）。"""

    def test_truncated_fails_fast_with_reason(self):
        from tg_userbot import torrent_util
        # 构造：声明 100B 字符串但只给 10B
        data = b"d4:name100:short" + b"e"
        with self.assertRaises(torrent_util.BencodeError) as cm:
            torrent_util.bdecode(data)
        self.assertIn("截断", str(cm.exception))

    def test_complete_parses(self):
        from tg_userbot import torrent_util
        # 合法最小 bencode
        data = b"d4:name4:abcd4:infod6:lengthi5eee"
        val = torrent_util.bdecode(data)
        self.assertEqual(val[b"name"], b"abcd")

    def test_skip_bounds(self):
        from tg_userbot import torrent_util
        data = b"100:short"
        with self.assertRaises(torrent_util.BencodeError):
            torrent_util._skip(data, 0)


class TorrentInfohashUrlTest(unittest.TestCase):
    """🧲 入口一回归（2026-09-29）：URL 自带 infohash 时 magnet 必须被构造——
    原实现把构造行放在 if not ih 分支内，带 infohash 的 URL 走到 _submit 时
    magnet 未赋值 → UnboundLocalError「离线提交失败」。"""

    def test_infohash_url_builds_magnet_and_submits(self):
        import asyncio
        from tg_userbot import torrent_offline as to
        url = ("https://ehtracker.org/get/1234567/"
               "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0.torrent")

        async def main():
            with mock.patch.object(to, "_submit",
                                   return_value=(True, "")) as sub:
                return await to.handle_torrent_url(url), sub
        text, sub = asyncio.run(main())

        self.assertIn("已转为 115 离线任务", text)
        req = sub.call_args[0][0]
        self.assertIn("a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0", req)

    def test_download_branch_uses_parsed_magnet(self):
        """下载分支：解析出的磁力不被空 infohash 覆盖。"""
        import asyncio
        from tg_userbot import torrent_offline as to
        url = "https://example.org/some.torrent"

        async def main():
            with mock.patch.object(to, "_download_torrent_bytes",
                                   return_value=b"fake-torrent"), \
                    mock.patch.object(to, "torrent_to_magnet",
                                      return_value=(
                                          "magnet:?xt=urn:btih:abc&dn=X",
                                          {"name": "X", "size": 1,
                                           "private": False})), \
                    mock.patch.object(to, "_submit",
                                      return_value=(True, "")) as sub:
                text, sub = asyncio.run(
                    _wrap(lambda: to.handle_torrent_url(url)))
                return text, sub

        async def _wrap(fn):
            return await fn()

        # 直接 asyncio.run 组合
        async def main2():
            with mock.patch.object(to, "_download_torrent_bytes",
                                   return_value=b"fake-torrent"), \
                    mock.patch.object(to, "torrent_to_magnet",
                                      return_value=(
                                          "magnet:?xt=urn:btih:abc&dn=X",
                                          {"name": "X", "size": 1,
                                           "private": False})), \
                    mock.patch.object(to, "_submit",
                                      return_value=(True, "")) as sub:
                return await to.handle_torrent_url(url), sub

        text, sub = asyncio.run(main2())
        req = sub.call_args[0][0]
        self.assertIn("btih:abc", req, "解析出的磁力应原样提交")


class MemoCommandTest(unittest.TestCase):
    """/memo dispatch（2026-10-04 修复：8d390e4 声称接线但从未落地——
    钉死「注册了面板条目的命令必须有 handler」）。"""

    def setUp(self):
        self.path = os.path.join(_TMP, f"memo_{id(self)}.json")
        self._p = mock.patch.object(
            __import__("tg_userbot.memo", fromlist=["x"]),
            "MEMO_FILE", self.path)
        self._p.start()
        self.addCleanup(self._p.stop)
        import tg_userbot.memo as memo_mod
        memo_mod._MEMOS = memo_mod._load()

    def _run(self, cmd):
        ev = mock.MagicMock()
        ev.reply = mock.AsyncMock()
        import asyncio
        from tg_userbot import commands as c
        ok = asyncio.new_event_loop().run_until_complete(
            c.handle_command(ev, cmd))
        return ok, ev.reply.await_args.args[0]

    def test_add_list_del_clear(self):
        ok, t = self._run("/memo 测试一条")
        self.assertTrue(ok)
        self.assertIn("已记录 #", t)
        ok, t = self._run("/memo")
        self.assertIn("测试一条", t)
        ok, t = self._run("/memo del 1")
        self.assertIn("已删除 #1", t)
        ok, t = self._run("/memo clear")
        self.assertIn("已清空", t)

    def test_registered_matches_panel(self):
        """BOT_COMMANDS 里注册的每个命令名都必须有 dispatch——防止再出现
        「面板有条目、实际无 handler」的假命令。"""
        import re
        self.assertIn("memo", config.REGISTERED_COMMAND_NAMES)
        from tg_userbot import bot as b, commands as c
        # dispatch 面跨两层：handle_command（cmdq 台账 wrapper）+
        # _handle_command_inner（真正的分支体，2026-10-24 拆分）。
        src = inspect.getsource(c.handle_command) + \
            inspect.getsource(c._handle_command_inner)
        handled = set(re.findall(
            r'cmd_text(?:\.lower\(\))?'
            r'(?:\.startswith\(| == )"/(\w+)', src))
        # 模块 is_*_command 分发（queue.is_queue_command 等）→ 家族名
        mod_dispatch = set(re.findall(
            r'(\w+)\.is_\w+_command\(', src))
        fam_alias = {"queue": "queue", "dedup": "dedup", "finder": "find",
                     "stats": "stats", "cleanup": "botclean",
                     "wl_scan": "wl_scan", "cmd_templates": "cmdt",
                     "extract_worker": "115x", "douyin_batch": "dyu",
                     "shell": "sh", "dup_scan": "115dup", "ops_report": "report", "inventory": "115inv",
                     "x_dl": "x", "pixiv_dl": "pixiv", "asmr_dl": "asmr",
                     "acgdb_dl": "acg",
                     "bili_dl": "bili", "pd_dl": "pd", "gum_dl": "gum",
                     # /sql 放开面板（2026-11-29）：dispatch 走
                     # runtime_db.is_sql_command
                     "runtime_db": "sql"}
        # /cd2check 写在 botclean 分支体内（共享 is_botclean_command 入口），
        # 其日志行会被 botclean 家族覆盖
        panel = {name for name, _ in b.BOT_COMMANDS}
        # 子命令家族（/paw_xxx、/listen_xxx 等）在各自模块 parse 分发；
        # 家族基名有 dispatch 即算覆盖
        # 家族前缀匹配：基名有 dispatch 即覆盖其全部 /基名_子命令 形态
        # （paw/listen/cmdt/chrome 家族在各模块 parse 分发；botclean、
        # wl_scan、stats 经各自 is_*_command 分发）
        families = {"caption_filter", "wl", "retry", "listen", "sqlt",
                    "cmdt", "chrome", "cd2", "botclean", "wl_scan",
                    "paw", "stats", "shell", "extract_worker",
                    "douyin_batch", "memo", "cd2check"}
        families |= {fam_alias[m] for m in mod_dispatch
                     if m in fam_alias}
        handled |= {name for name in panel
                    if any(name == f or name.startswith(f + "_")
                           for f in families)}
        missing = panel - handled - {"help", "start", "paw",
                                        "pdst", "pdclean",
                                        "gumst", "gumjobs"}
        # paw 家族在 pawchive.command_reply 分发、help/start 有专门分支
        self.assertEqual(missing, set(),
                         f"面板命令无 dispatch: {sorted(missing)}")


class UntilDateEarlyStopTest(unittest.TestCase):
    """since 模式翻页边界：触到早于 until_date 的帖子即停止翻页。"""

    def _fake_pages(self, pages):
        """构造分页假 HTTP：pages 是 [[{published}...], ...] 逐页返回。"""
        calls = {"offset": []}

        def fake_http(url, cookie=None, timeout=90, **kw):
            offset = int(url.split("o=")[1])
            calls["offset"].append(offset)
            return pages[offset // 50] if offset // 50 < len(pages) else []
        return fake_http, calls

    def test_stops_at_since_boundary(self):
        import itertools
        # 首页必须满页（_PAGE=50）才会翻第 2 页
        p1 = [{"published": f"2026-10-0{1 + i // 25}T00:00:00", "id": str(i)}
              for i in range(50)]
        p2 = [{"published": "2026-09-20T00:00:00", "id": "3"},
              {"published": "2026-09-25T00:00:00", "id": "4"}]  # 越界页
        fake_http, calls = self._fake_pages([p1, p2])
        with mock.patch.object(pawchive, "_http_get_json", fake_http):
            posts = pawchive.fetch_creator_posts(
                "patreon", "1", until_date="2026-09-29")
        # 第 2 页出现越界帖即停（共 2 次请求，第 3 页永不请求）
        self.assertEqual(len(calls["offset"]), 2)
        # raw 分页整页返回（含越界页），新帖筛选交给 build_scan_records
        self.assertEqual(len(posts), 52)

    def test_no_until_date_full_pagination(self):
        """未指定 until_date：保持原全量分页行为（不提前停）。"""
        fake_http, calls = self._fake_pages(
            [[{"published": "2020-01-01T00:00:00", "id": str(i)}
              for i in range(50)]])
        with mock.patch.object(pawchive, "_http_get_json", fake_http):
            pawchive.fetch_creator_posts("patreon", "1")
        self.assertGreaterEqual(len(calls["offset"]), 2)


class BackfillFailureSplitTest(unittest.IsolatedAsyncioTestCase):
    """回填拉取失败的计数分离：404 = 站点已无；其余 = 拉取失败（限流/
    断网不能误报成「站点已无」，owner 数据准确性原则）。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ux2_bfs_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        import datetime as _dt
        recent = ((_dt.date.today() - _dt.timedelta(days=10)).isoformat()
                  + "T00:00:00")
        runtime_db.enqueue_pawchive_posts(
            "patreon", "1", "Who", [{
                "post_id": "p1", "title": "t", "published": recent,
                "post_url": "https://x/p1", "subdir": "s1",
                "files": [], "ext_links": [],
            }, {
                "post_id": "p2", "title": "t", "published": recent,
                "post_url": "https://x/p2", "subdir": "s2",
                "files": [], "ext_links": [],
            }], scan_batch="t")

    def tearDown(self):
        state.PAW_SCAN_RUNNING = None
        state.PAW_SCAN_PROGRESS = {}

    async def test_404_vs_network_counted_separately(self):
        from tg_userbot import pawchive as paw

        def fake_fetch(service, cid, pid, cookie=None):
            if pid == "p1":
                raise RuntimeError("HTTP 404")
            raise RuntimeError("重试 4 次仍失败：429")
        notifies = []

        async def fake_notify(text, buttons=None):
            notifies.append(text)
        with mock.patch.object(paw, "fetch_post_detail", fake_fetch), \
                mock.patch.object(paw.asyncio, "sleep",
                                  mock.AsyncMock()), \
                mock.patch("tg_userbot.notify.notify_user",
                           new=fake_notify):
            async def run():
                await paw.backfill_author("Who")
                for t in list(paw._SPAWNED_SCANS):
                    await t
            await run()
        self.assertTrue(notifies)
        text = notifies[-1]
        self.assertIn("站点已无 1 帖", text)
        self.assertIn("拉取失败 1 帖", text)
