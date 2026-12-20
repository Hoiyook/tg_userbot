"""wnacg 模块测试：地址解析 / 下载页解析 / DB 生命周期 / 命令 / worker。

跑法：
    .venv/bin/python -m unittest tests.test_wnacg -v
"""
import asyncio
import atexit
import os
import shutil
import tempfile
import unittest
from unittest import mock

import httpx

import sys  # noqa: E402
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import conftest as _btn_shim  # noqa: F401,E402

_TMP = tempfile.mkdtemp(prefix="tg_userbot_wnacg_test_")
atexit.register(shutil.rmtree, _TMP, ignore_errors=True)
os.environ.setdefault("TG_SAVE_FOLDER", _TMP)

from tg_userbot import config  # noqa: E402
from tg_userbot import runtime_db  # noqa: E402
from tg_userbot import wnacg  # noqa: E402


class NS:
    def __init__(self, **kw):
        self.__dict__.update(kw)


PAGE = """<html><body>
<h1 class="text-xl font-bold">目白阿尔丹去按摩(真按摩)[卖瓜老板个人翻译].zip</h1>
<a href="//dl1.wn01.download/down/3984/8fbe3bea4181951625e6aab6e00d9884.zip?n=xxx">點擊下載</a>
</body></html>"""


class ParseTest(unittest.TestCase):
    def test_ref_forms(self):
        self.assertEqual(
            wnacg.parse_wnacg_ref(
                "https://www.wnacg.com/photos-index-aid-398337.html"), 398337)
        self.assertEqual(
            wnacg.parse_wnacg_ref(
                "https://www.wnacg.com/download-index-aid-42.html"), 42)
        self.assertEqual(wnacg.parse_wnacg_ref("398337"), 398337)
        self.assertIsNone(wnacg.parse_wnacg_ref("https://example.com/x"))
        self.assertIsNone(wnacg.parse_wnacg_ref(""))
        self.assertIsNone(wnacg.parse_wnacg_ref("wnacg 首页"))

    def test_download_page_parse(self):
        title, url = wnacg.parse_download_page(PAGE)
        self.assertEqual(title, "目白阿尔丹去按摩(真按摩)[卖瓜老板个人翻译]")
        self.assertEqual(
            url, "https://dl1.wn01.download/down/3984/"
                 "8fbe3bea4181951625e6aab6e00d9884.zip")

    def test_title_fallback_from_title_tag(self):
        title, url = wnacg.parse_download_page(
            "<title>某本子.zip 下載 - 紳士漫畫</title>"
            '<a href="//dl1.x/down/1/2.zip">d</a>')
        self.assertEqual(title, "某本子")

    def test_download_page_garbage(self):
        self.assertEqual(wnacg.parse_download_page("<html>404</html>"),
                         (None, None))
        self.assertEqual(wnacg.parse_download_page(None), (None, None))


class _DbCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="wnacg_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())


class DbLifecycleTest(_DbCase):
    def test_enqueue_claim_complete(self):
        self.assertTrue(runtime_db.enqueue_wnacg_task(100, "标题A"))
        self.assertFalse(runtime_db.enqueue_wnacg_task(100, "重复"),
                         "aid 主键判重")
        t = runtime_db.claim_next_wnacg_task()
        self.assertEqual(t["aid"], 100)
        self.assertEqual(t["status"], runtime_db.WNACG_PROCESSING)
        self.assertIsNone(runtime_db.claim_next_wnacg_task(),
                          "没有第二条可领")
        runtime_db.complete_wnacg_task(100, size_bytes=12345)
        done = runtime_db.get_wnacg_task(100)
        self.assertEqual(done["status"], runtime_db.WNACG_DONE)
        self.assertEqual(done["size_bytes"], 12345)

    def test_fail_backoff_and_cap_then_retry(self):
        runtime_db.enqueue_wnacg_task(200)
        with mock.patch.object(config, "WNACG_MAX_ATTEMPTS", 2):
            runtime_db.claim_next_wnacg_task()
            st = runtime_db.fail_wnacg_task(200, "HTTP 500", max_attempts=2)
            self.assertEqual(st, runtime_db.WNACG_PENDING)   # 1 < 2 退避
            t = runtime_db.claim_next_wnacg_task(now=10 ** 12)  # 过了退避
            self.assertEqual(t["aid"], 200)
            st = runtime_db.fail_wnacg_task(200, "又挂", max_attempts=2)
            self.assertEqual(st, runtime_db.WNACG_FAILED)    # 到上限
        self.assertEqual(runtime_db.retry_wnacg_task(200), 1)
        self.assertEqual(runtime_db.get_wnacg_task(200)["status"],
                         runtime_db.WNACG_PENDING)

    def test_lease_recovery(self):
        runtime_db.enqueue_wnacg_task(300)
        runtime_db.claim_next_wnacg_task(now=1000, lease_seconds=60)
        self.assertEqual(
            runtime_db.recover_expired_wnacg_tasks(now=2000), 1)
        self.assertEqual(runtime_db.get_wnacg_task(300)["status"],
                         runtime_db.WNACG_PENDING)

    def test_release_back_to_pending(self):
        """优雅停机取消在途：立即放回 PENDING（不等 15 分钟租约）。"""
        runtime_db.enqueue_wnacg_task(400)
        runtime_db.claim_next_wnacg_task()
        self.assertTrue(runtime_db.release_wnacg_task(400))
        after = runtime_db.get_wnacg_task(400)
        self.assertEqual(after["status"], runtime_db.WNACG_PENDING)
        self.assertIsNone(after["lease_until"])
        # 释放后立即可重新领取
        again = runtime_db.claim_next_wnacg_task()
        self.assertEqual(again["aid"], 400)
        # 重复释放/释放非在途 → False（幂等不误伤）
        self.assertFalse(runtime_db.release_wnacg_task(999))


class SubcommandFormTest(_DbCase):
    """子命令的两种写法必须等效（2026-12-20）。

    指令入口 commands._canonical_command 把映射表内的「/wnacg del N」统一
    改写成下划线标准形「/wnacg_del N」——处理器在线上收到的**永远**是
    下划线形。此前 command_reply 只按空白切：`_del` 粘在命令头上被丢掉，
    正文只剩 aid → 落进「发地址入队」分支，回「已在队列」而任务原样留着，
    指令台账还记 SUCCESS（owner 对同一任务点了 4 次删除都没删掉）。
    retry / stop / start 同理全失效。旧测试只拿空格形直接调 command_reply，
    绕开了入口改写，所以一直是绿的。"""

    AID = 405755

    def _failed(self, aid=AID, title="标题"):
        runtime_db.delete_wnacg_task(aid)
        runtime_db.enqueue_wnacg_task(aid, title)
        runtime_db.claim_next_wnacg_task()
        with mock.patch.object(config, "WNACG_MAX_ATTEMPTS", 1):
            runtime_db.fail_wnacg_task(aid, "TypeError: expected str", max_attempts=1)
        self.assertEqual(runtime_db.get_wnacg_task(aid)["status"],
                         runtime_db.WNACG_FAILED)

    def test_entry_rewrites_space_form_to_underscore(self):
        """入口改写是既定设计（下划线为标准形）——处理器必须认它。"""
        from tg_userbot import commands
        canon = commands._canonical_command
        self.assertEqual(canon("/wnacg del 405755"), "/wnacg_del 405755")
        self.assertEqual(canon("/wnacg retry all"), "/wnacg_retry all")
        self.assertEqual(canon("/wnacg stop"), "/wnacg_stop")
        self.assertEqual(canon("/wnacg start"), "/wnacg_start")

    def test_del_removes_task_in_every_form(self):
        for form in ("/wnacg del {aid}", "/wnacg_del {aid}",
                     "/wnacg_del@bot {aid}", "/wnacg@bot del {aid}"):
            with self.subTest(form=form):
                self._failed()
                out = wnacg.command_reply(form.format(aid=self.AID))
                self.assertIn(f"已移除 #{self.AID}", out)
                self.assertNotIn("已在队列", out, "不能当成重新提交这本漫画")
                self.assertIsNone(runtime_db.get_wnacg_task(self.AID),
                                  "任务记录必须真的被删掉")

    def test_retry_one_in_both_forms(self):
        for form in ("/wnacg retry {aid}", "/wnacg_retry {aid}"):
            with self.subTest(form=form):
                self._failed()
                out = wnacg.command_reply(form.format(aid=self.AID))
                self.assertIn(f"#{self.AID} 已重投", out)
                self.assertNotIn("认不出", out)
                self.assertEqual(runtime_db.get_wnacg_task(self.AID)["status"],
                                 runtime_db.WNACG_PENDING)

    def test_retry_all_in_both_forms(self):
        for form in ("/wnacg retry all", "/wnacg_retry all"):
            with self.subTest(form=form):
                self._failed()
                self._failed(aid=2)
                out = wnacg.command_reply(form)
                self.assertIn("重投 2 本", out)
                self.assertEqual(runtime_db.get_wnacg_task(self.AID)["status"],
                                 runtime_db.WNACG_PENDING)
                self.assertEqual(runtime_db.get_wnacg_task(2)["status"],
                                 runtime_db.WNACG_PENDING)

    def test_stop_start_in_both_forms(self):
        for form in ("/wnacg stop", "/wnacg_stop"):
            with self.subTest(form=form):
                self.assertIn("已暂停", wnacg.command_reply(form))
                self.assertTrue(wnacg._PAUSED["paused"])
        for form in ("/wnacg start", "/wnacg_start"):
            with self.subTest(form=form):
                self.assertIn("已恢复", wnacg.command_reply(form))
                self.assertFalse(wnacg._PAUSED["paused"])

    def test_del_missing_aid_does_not_claim_success(self):
        """"删除"的回执必须说真话：什么都没删就不能说「已移除」。"""
        self.assertIsNone(runtime_db.get_wnacg_task(404000))
        out = wnacg.command_reply("/wnacg_del 404000")
        self.assertIn("404000", out)
        self.assertIn("不存在", out)
        self.assertNotIn("已移除", out)

    def test_through_real_command_entry(self):
        """走真实入口（面板 /api/cmd 与 bot 对话是同一条路）：空格形 →
        _canonical_command 改写 → 分发 → 真的删掉。只测处理器的下划线形
        不够——入口怎么改写、分发按什么前缀，都只有这条路能钉住。"""
        from tg_userbot import commands

        class _Ev:
            def __init__(self):
                self.replies = []

            async def reply(self, text, **kw):
                self.replies.append(text)

        self._failed()
        ev = _Ev()
        handled = asyncio.run(
            commands.handle_command(ev, f"/wnacg del {self.AID}"))
        self.assertTrue(handled)
        out = "\n".join(ev.replies)
        self.assertIn(f"已移除 #{self.AID}", out)
        self.assertNotIn("已在队列", out)
        self.assertIsNone(runtime_db.get_wnacg_task(self.AID),
                          "任务记录必须真的被删掉")


class CommandTest(_DbCase):
    def test_enqueue_by_url(self):
        text = wnacg.command_reply(
            "/wnacg https://www.wnacg.com/photos-index-aid-398337.html")
        self.assertIn("已入队 #398337", text)
        # 重复发：回已有
        again = wnacg.command_reply(
            "/wnacg https://www.wnacg.com/photos-index-aid-398337.html")
        self.assertIn("已在队列", again)

    def test_status_and_retry_usage(self):
        runtime_db.enqueue_wnacg_task(7, "标题")
        text = wnacg.command_reply("/wnacg")
        self.assertIn("PENDING=1", text)
        self.assertIn("#7", text)
        self.assertIn("用法", wnacg.command_reply("/wnacg retry"))

    def test_bad_input(self):
        self.assertIn("认不出", wnacg.command_reply("/wnacg https://x.com/y"))

    def test_author_subdir_routed(self):
        text = wnacg.command_reply(
            "/wnacg https://www.wnacg.com/photos-index-aid-777.html 某作者/测试")
        self.assertIn("已入队 #777", text)
        self.assertIn("漫画/某作者_测试/", text,
                      "作者名经 sanitize（/ → _，单层安全名）")
        row = runtime_db.get_wnacg_task(777)
        self.assertEqual(row["subdir"], "某作者_测试")
        task = dict(row)
        self.assertEqual(wnacg._remote_dir_for(task), "/Volumes/V1/wnacg/某作者_测试")

    def test_remote_size_swallows_grpc_not_found(self):
        # 新作者子目录首跑：gRPC 列目录抛「find by path not found」→ None
        import tg_userbot.cd2_api as cd2
        with mock.patch.object(
                cd2, "list_remote_dir",
                side_effect=RuntimeError(
                    'find by path: "/115open/漫画/新作者" not found')):
            self.assertIsNone(wnacg._remote_size_blocking(
                "x.zip", "/115open/漫画/新作者"))

    def test_no_author_goes_to_root(self):
        wnacg.command_reply("/wnacg 888")
        self.assertEqual(wnacg._remote_dir_for(runtime_db.get_wnacg_task(888)),
                         config.WNACG_REMOTE_DIR)


class WorkerFlowTest(_DbCase):
    """worker 全流程 mock：解析 → 下载 → 落 115 → 解压入队。"""

    def setUp(self):
        super().setUp()
        self.staging = tempfile.mkdtemp(prefix="wnacg_st_", dir=_TMP)
        self._st = mock.patch.object(config, "RUNTIME_DIR", self.staging)
        self._st.start()
        self.addCleanup(self._st.stop)
        self._ntf = mock.patch("tg_userbot.notify.notify_user",
                               new=mock.AsyncMock())
        self._ntf.start()
        self.addCleanup(self._ntf.stop)

    def _patch_net(self, size=100):
        local_zip = os.path.join(self.staging, "x.zip")
        with open(local_zip, "wb") as f:
            f.write(b"z" * size)
        info = {"title": "T", "zip_url": "https://dl/x.zip",
                "filename": "x.zip"}
        remote = {"x.zip": size}
        copy_calls = []

        def fake_download(url, dest, expected=None):
            shutil.copyfile(local_zip, dest)
            return size

        def fake_copy(src, dst):
            copy_calls.append(dst)   # 模拟落挂载

        def fake_list(path=None, limit=500):
            if copy_calls:
                return [(n, s, False) for n, s in remote.items()]
            return []

        def fake_mount(remote_dir):
            return os.path.join(_TMP, "fake_mount")
        p1 = mock.patch.object(wnacg, "fetch_album_info_blocking",
                               return_value=info)
        p2 = mock.patch.object(wnacg, "download_zip_blocking",
                               side_effect=fake_download)
        p3 = mock.patch.object(wnacg, "_copy_with_progress",
                               side_effect=fake_copy)
        p4 = mock.patch.object(wnacg, "_remote_size_blocking",
                               side_effect=lambda name, rd: remote.get(name)
                               if copy_calls else None)
        p5 = mock.patch("tg_userbot.extract_worker.mount_of",
                        side_effect=fake_mount)
        for p in (p1, p2, p3, p4, p5):
            p.start()
            self.addCleanup(p.stop)

    def test_full_flow(self):
        self._patch_net(size=2048)
        runtime_db.enqueue_wnacg_task(500)
        task = runtime_db.claim_next_wnacg_task()
        asyncio.run(wnacg._run_one(task))
        row = runtime_db.get_wnacg_task(500)
        self.assertEqual(row["status"], runtime_db.WNACG_DONE)
        self.assertEqual(row["size_bytes"], 2048)
        # 解压任务已入队（进 /115x 管线）
        extracts = runtime_db.list_extract_tasks(limit=5)
        self.assertTrue(any(r["archive_name"] == "x.zip"
                            for r in extracts))

    def test_cbz_name(self):
        self.assertEqual(wnacg._cbz_name("abc.zip"), "abc.cbz")
        self.assertEqual(wnacg._cbz_name("a.b.ZIP"), "a.b.cbz")
        self.assertEqual(wnacg._cbz_name("noext"), "noext.cbz")

    def test_local_dest_lands_cbz_without_115(self):
        """本地落盘（非 /115open 路径）：真实 copy 成 .cbz、不进解压管线、
        通知如实（owner 2026-11-23：wnacg 放 V1/wnacg + zip 改 cbz）。

        该分支此前零覆盖——mount_of 被本类的 _patch_net 恒替换成假挂载，
        只测得到 115 路径；上线版的 os.makedirs(None) 当场就炸却没被
        发现。这里不 mock mount_of / _copy_with_progress。"""
        dest = tempfile.mkdtemp(prefix="wnacg_local_", dir=_TMP)
        size = 300
        local_zip = os.path.join(self.staging, "x.zip")
        with open(local_zip, "wb") as f:
            f.write(b"z" * size)
        info = {"title": "T", "zip_url": "https://dl/x.zip",
                "filename": "x.zip"}

        def fake_download(url, dest_, expected=None):
            shutil.copyfile(local_zip, dest_)
            return size

        with mock.patch.object(config, "WNACG_REMOTE_DIR", dest), \
             mock.patch.object(wnacg, "fetch_album_info_blocking",
                               return_value=info), \
             mock.patch.object(wnacg, "download_zip_blocking",
                               side_effect=fake_download):
            runtime_db.enqueue_wnacg_task(800)
            task = runtime_db.claim_next_wnacg_task()
            asyncio.run(wnacg._run_one(task))
            row = runtime_db.get_wnacg_task(800)
            self.assertEqual(row["status"], runtime_db.WNACG_DONE,
                             row.get("error") or "")
            self.assertEqual(row["filename"], "x.cbz")
            landed = os.path.join(dest, "x.cbz")
            self.assertTrue(os.path.isfile(landed), "必须真实落盘")
            self.assertEqual(os.path.getsize(landed), size)
            self.assertFalse(os.path.exists(os.path.join(dest, "x.zip")))
            self.assertFalse(any(r["archive_name"] in ("x.zip", "x.cbz")
                                 for r in runtime_db.list_extract_tasks(
                                     limit=20)),
                             "本地落盘不进 /115x 解压管线")
            self.assertFalse(os.path.exists(
                os.path.join(self.staging, "wnacg", "x.zip")), "暂存已清")
            # 同名同尺寸已在 → 跳拷贝（重试不重写好文件）
            with open(landed, "wb") as f:
                f.write(b"y" * size)
            asyncio.run(wnacg._run_one(task))
            with open(landed, "rb") as f:
                self.assertEqual(f.read(1), b"y", "已存在的文件不得被重写")

    def test_transient_postpone_does_not_burn_attempts(self):
        runtime_db.enqueue_wnacg_task(700)
        runtime_db.claim_next_wnacg_task()
        runtime_db.postpone_wnacg_task(
            700, "下载页请求失败：ConnectError: EOF", delay_seconds=60)
        row = runtime_db.get_wnacg_task(700)
        self.assertEqual(row["status"], runtime_db.WNACG_PENDING)
        self.assertEqual(row["attempts"], 0, "瞬时故障不烧尝试额度")
        self.assertIn("ConnectError", row["error"])

    def test_fetch_retries_transient_then_ok(self):
        calls = {"n": 0}

        def flaky_get(url, **kw):
            calls["n"] += 1
            if calls["n"] < 3:
                raise httpx.ConnectError("EOF occurred in violation")
            return NS(status_code=200, text=PAGE)
        with mock.patch.object(wnacg.time, "sleep"), \
                mock.patch.object(wnacg.httpx, "get", side_effect=flaky_get), \
                mock.patch.dict(os.environ, {"TG_PROXY": "socks5://x"}):
            info = wnacg.fetch_album_info_blocking(1)
        self.assertEqual(calls["n"], 3)
        self.assertIn("dl1", info["zip_url"])

    def test_fetch_404_no_retry(self):
        calls = {"n": 0}

        def always_404(url, **kw):
            calls["n"] += 1
            return NS(status_code=404, text="")
        with mock.patch.object(wnacg.httpx, "get", side_effect=always_404), \
                mock.patch.dict(os.environ, {"TG_PROXY": "socks5://x"}):
            with self.assertRaises(RuntimeError) as ctx:
                wnacg.fetch_album_info_blocking(1)
        self.assertEqual(calls["n"], 1, "404 是永久事实，不重试")
        self.assertIn("不存在", str(ctx.exception))

    def test_fail_marks_retryable(self):
        with mock.patch.object(
                wnacg, "fetch_album_info_blocking",
                side_effect=RuntimeError("下载页请求失败：x")):
            runtime_db.enqueue_wnacg_task(600)
            task = runtime_db.claim_next_wnacg_task()
            asyncio.run(wnacg._run_one(task))
        row = runtime_db.get_wnacg_task(600)
        self.assertEqual(row["status"], runtime_db.WNACG_PENDING)
        self.assertIn("下载页请求失败", row["error"])


if __name__ == "__main__":
    unittest.main()


class WorkerFrameworkTest(_DbCase):
    """wnacg → SerialTaskWorker 迁移回归：取消在途 → 框架放回 PENDING。"""

    def test_cancel_via_framework_releases_task(self):
        import asyncio
        from tg_userbot import wnacg
        runtime_db.enqueue_wnacg_task(500, "标题")

        async def drive():
            # Event 必须在 run 的同一个 loop 里建（跨 loop 会把 wait 变
            # RuntimeError，被框架当业务异常吞掉——首版测试就踩的这坑）
            gate = asyncio.Event()

            async def slow(task):
                await gate.wait()

            w = wnacg._WnacgWorker()
            claimed = {"n": 0}

            def real_claim():
                claimed["n"] += 1
                return (runtime_db.claim_next_wnacg_task()
                        if claimed["n"] == 1 else None)

            w.claim = real_claim
            w.process = slow
            with mock.patch.object(wnacg.logger, "info"):
                runner = asyncio.ensure_future(w.run())
                await asyncio.sleep(0.05)
                self.assertIsNotNone(w._current, "应已在途")
                runner.cancel()
                try:
                    await runner
                except asyncio.CancelledError:
                    pass
        asyncio.run(drive())
        after = runtime_db.get_wnacg_task(500)
        self.assertEqual(after["status"], runtime_db.WNACG_PENDING,
                         "框架取消路径必须把在途放回待处理")
        self.assertIsNone(after["lease_until"])
        # 立即可重领（不等租约）
        again = runtime_db.claim_next_wnacg_task()
        self.assertEqual(again["aid"], 500)
