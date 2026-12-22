"""Pawchive Worker（pawchive_worker.py，内置 httpx 下载器）的单元测试。

打桩点：`worker._download_one`（并发执行体）与 `worker._head_status`（死链
预检）；`_download_one` 本体用 httpx.MockTransport 真跑 HTTP 层（直连/续传/
404 判死/大小校验），不联网。
运行方式（项目根目录）：
    .venv/bin/python -m unittest discover -s tests -p "test_*.py" -v
"""
import asyncio
import atexit
import os
import shutil
import tempfile
import time
import unittest
from unittest import mock

import httpx

_TMP = tempfile.mkdtemp(prefix="tg_userbot_paw_worker_test_")
atexit.register(shutil.rmtree, _TMP, ignore_errors=True)
os.environ["TG_SAVE_FOLDER"] = _TMP

from tg_userbot import config  # noqa: E402
from tg_userbot import runtime_db  # noqa: E402
from tg_userbot import state  # noqa: E402
from tg_userbot import pawchive_worker as worker  # noqa: E402


def _post(post_id="1", files=None, ext_links=None):
    return {
        "post_id": post_id,
        "title": f"T{post_id}",
        "published": "2026-09-13T04:57:26",
        "post_url": f"https://pawchive.pw/patreon/user/42/post/{post_id}",
        "subdir": f"Pawchive/C/2026-09-13_{post_id}_t",
        "files": files if files is not None else [
            {"url": "https://file.pawchive.pw/data/a.mp4",
             "filename": "a.mp4"}],
        "ext_links": ext_links or [],
    }


class _WorkerDbTestCase(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="pawwk_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        self._dl = mock.patch.object(config, "DOWNLOAD_DIR", self.dir)
        self._dl.start()
        self.addCleanup(self._dl.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        worker.resume()
        worker._NET_STATE.update(ok=True, checked_at=0.0, notified=False)
        worker.release_inflight()
        self.addCleanup(worker.release_inflight)
        # 里程碑计数复位（模块级全局，跨用例隔离）
        for k in worker._MILESTONE:
            worker._MILESTONE[k] = 0
        # 帖子开始/完成通知默认关（存量契约测试按静默口径断言）；开关行为
        # 由 test_ux_round2.NotifyOnProcessTest 单独正向覆盖
        self._ntf_path = os.path.join(
            os.path.dirname(self.__dict__.get("dir", ".")) or ".",
            f"ntf_{id(self)}.json")
        from tg_userbot import pawchive as _paw_mod
        self._ntf_patch = mock.patch.object(
            _paw_mod, "_notify_toggle_path", return_value=self._ntf_path)
        self._ntf_patch.start()
        self.addCleanup(self._ntf_patch.stop)
        _paw_mod.set_notify_each_post(False)
        # 续租循环打桩：测试里若把 asyncio.sleep 换成瞬时返回，该循环会变成
        # 无间隔写库忙循环与主线程争锁（2026-09-17 实测 CPU 94% 卡死）——
        # 直接不启动它；续租语义由 test_pawchive_db 单独覆盖
        async def _no_renew(post_row):
            return None
        self._renew_patch = mock.patch.object(worker, "_renew_lease_loop",
                                              new=_no_renew)
        self._renew_patch.start()
        self.addCleanup(self._renew_patch.stop)
        self._notifies = []      # worker 发出的帖子级通知
        self._downloads = []     # _download_one 收到的 (post, file)
        patches = [
            mock.patch.object(worker, "_disk_free_gb", return_value=100.0),
            mock.patch.object(worker, "_head_status", return_value=200),
            mock.patch.object(worker.notify, "notify_user",
                              side_effect=self._capture_notify),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        state.MY_ID = 12345
        self.addCleanup(setattr, state, "MY_ID", None)

    async def _capture_notify(self, text, buttons=None):
        self._notifies.append(text)

    def _patch_downloader(self, result=None):
        """替换内置下载执行体：普通函数（side_effect 对协程返回值不会
        自动 await，会得到 coroutine 对象）；调用侧用 to_thread 包它，
        所以这里直接同步返回三元组即可。"""
        def fake(post, f, progress):
            self._downloads.append((post, f))
            return result or ("done", 123, None)
        return mock.patch.object(worker, "_download_one", side_effect=fake)

    def _seed_and_claim(self, post=None):
        """入库 + 领取，返回 (post_row, files)。"""
        runtime_db.enqueue_pawchive_posts(
            "patreon", "42", "Creator", [post or _post()])
        claimed = runtime_db.claim_next_pawchive_post(now=1000)
        self.assertIsNotNone(claimed)
        return claimed, runtime_db.list_pawchive_files(claimed["id"])


class PrecheckTest(_WorkerDbTestCase):

    async def test_dead_link_failed_without_download(self):
        """404 死链：预检直接标 FAILED，不进下载器；活的照常下载。"""
        post, _ = self._seed_and_claim(_post(
            "11", files=[
                {"url": "https://x/dead.jpg", "filename": "dead.jpg"},
                {"url": "https://x/alive.mp4", "filename": "alive.mp4"},
            ]))
        codes = {"https://x/dead.jpg": 404, "https://x/alive.mp4": 200}
        with mock.patch.object(worker, "_head_status",
                               side_effect=lambda u: codes[u]), \
                self._patch_downloader(("done", 5, None)):
            ok = await worker.process_post(post)
        self.assertTrue(ok)
        rows = {r["url"]: r for r in runtime_db.list_pawchive_files(post["id"])}
        self.assertEqual(rows["https://x/dead.jpg"]["status"],
                         runtime_db.PAW_FILE_FAILED)
        self.assertIn("站点缺文件", rows["https://x/dead.jpg"]["error"])
        self.assertEqual(rows["https://x/alive.mp4"]["status"],
                         runtime_db.PAW_FILE_DONE)
        # 死链+活链混合：死链文件保留 FAILED 行（不进下载器），活链下载；
        # 帖子按 2026-09-26 决策「404 不计入失败」→ COMPLETED
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_COMPLETED)
        # 基座默认关帖子通知（NotifyOnProcessTest 正向覆盖开关行为）
        self.assertEqual(self._notifies, [])
        self.assertEqual([f["url"] for _, f in self._downloads],
                         ["https://x/alive.mp4"])

    async def test_head_error_treated_alive(self):
        """HEAD 网络异常不预判——交给下载重试。"""
        f = {"id": 1, "url": "https://x/a.mp4",
             "status": runtime_db.PAW_FILE_PENDING}
        with mock.patch.object(worker, "_head_status", return_value=None):
            dead, repaired = await asyncio.to_thread(worker._head_dead_ids,
                                                     [(f, f["url"])])
        self.assertEqual((dead, repaired), (set(), {}))


class RateLimitPolicyTest(unittest.TestCase):
    """站点限流规则（2026-11-27 实读 403 页面原文）：≤1 请求/秒、≤5 并发、
    可识别 UA。此前是 10 并发 + "Mozilla/5.0" 伪浏览器 UA → 被拦。"""

    def test_policy_constants(self):
        self.assertEqual(worker.PAWCHIVE_DL_MAX_CONCURRENT, 5)
        self.assertEqual(worker.PAWCHIVE_DL_MIN_INTERVAL, 1.0)

    def test_ua_is_identifiable_not_browser(self):
        ua = worker.PAWCHIVE_DL_UA
        self.assertFalse(ua.startswith("Mozilla"), "不许伪装浏览器")
        self.assertIn("tg-userbot", ua)
        self.assertIn("github.com/Hoiyook/tg_userbot", ua,
                      "站点要求'便于联系'的标识")

    def test_rate_limit_page_detection(self):
        class _R:
            def __init__(self, code, text=""):
                self.status_code, self.text = code, text
        body = ("Are you a bot or using download tools? Please show respect "
                "and use reasonable rate limits with downloading")
        self.assertTrue(worker._is_rate_limit_page(_R(403, body)))
        self.assertTrue(worker._is_rate_limit_page(_R(429)))
        # 普通 403（真禁止）/404 不按限流处理
        self.assertFalse(worker._is_rate_limit_page(_R(403, "forbidden")))
        self.assertFalse(worker._is_rate_limit_page(_R(404)))

    def test_rate_limit_sets_global_cooldown(self):
        self.addCleanup(setattr, worker, "_DL_PAUSE_UNTIL", 0.0)
        self.addCleanup(setattr, worker, "_DL_LAST_REQ", 0.0)
        worker._dl_note_rate_limit(30)
        before = worker._DL_PAUSE_UNTIL
        self.assertGreater(before, time.monotonic())
        worker._dl_note_rate_limit(5)
        self.assertGreaterEqual(worker._DL_PAUSE_UNTIL, before,
                                "冷却只延长不缩短")


class LegacyRequeueTest(_WorkerDbTestCase):

    async def test_submitted_requeued_for_builtin(self):
        """执行体切换迁移：旧 Chrome 时代的 SUBMITTED → PENDING，清 task id。"""
        post, files = self._seed_and_claim()
        runtime_db.mark_pawchive_file_submitted(files[0]["id"], "task-old")
        files = runtime_db.list_pawchive_files(post["id"])
        worker._requeue_legacy_submitted(files)
        row = runtime_db.list_pawchive_files(post["id"])[0]
        self.assertEqual(row["status"], runtime_db.PAW_FILE_PENDING)
        self.assertIsNone(row["chrome_task_id"])


class FinalizeTest(_WorkerDbTestCase):

    async def test_completed_no_notify(self):
        post, files = self._seed_and_claim()
        for f in files:
            f["status"] = runtime_db.PAW_FILE_DONE
        await worker._finalize(post, files)
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_COMPLETED)
        self.assertEqual(self._notifies, [])

    async def test_manual_with_ext_links_notifies(self):
        post, files = self._seed_and_claim(_post(
            "2", ext_links=[{"kind": "link", "domain": "mega.nz",
                             "url": "https://mega.nz/x#k", "text": "M"}]))
        for f in files:
            f["status"] = runtime_db.PAW_FILE_DONE
        await worker._finalize(post, files)
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_MANUAL)
        self.assertEqual(len(self._notifies), 1)
        self.assertIn("https://mega.nz/x#k", self._notifies[0])

    async def test_failed_notifies_with_humanized_reason(self):
        """失败通知必须带人话原因（用户要求：不给日志原文）。"""
        post, files = self._seed_and_claim()
        for f in files:
            f["status"] = runtime_db.PAW_FILE_FAILED
            f["error"] = ("RemoteProtocolError: peer closed connection "
                          "without sending complete message body")
        await worker._finalize(post, files)
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_FAILED)
        self.assertIn(f"/paw retry {post['id']}", self._notifies[0])
        self.assertIn("连接被远端中断", self._notifies[0])
        self.assertNotIn("RemoteProtocolError", self._notifies[0])

    async def test_all_dead_finalize_silent(self):
        """全部死链：帖子 FAILED 且不发通知（重试也一样 404，不可行动）。"""
        post, files = self._seed_and_claim()
        for f in files:
            f["status"] = runtime_db.PAW_FILE_FAILED
            f["error"] = worker._MISSING_MARK + " HTTP 404"
        await worker._finalize(post, files)
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_FAILED)
        self.assertEqual(self._notifies, [])


class ProcessPostTest(_WorkerDbTestCase):

    async def test_full_flow_completed(self):
        post, _ = self._seed_and_claim()
        with self._patch_downloader(("done", 4096, None)):
            ok = await worker.process_post(post)
        self.assertTrue(ok)
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_COMPLETED)
        row = runtime_db.list_pawchive_files(post["id"])[0]
        self.assertEqual(row["status"], runtime_db.PAW_FILE_DONE)
        self.assertEqual(row["size_bytes"], 4096)

    async def test_disk_guard_pauses_and_releases(self):
        post, _ = self._seed_and_claim()
        with mock.patch.object(worker, "_disk_free_gb", return_value=0.5):
            ok = await worker.process_post(post)
        self.assertFalse(ok)
        self.assertTrue(worker.paused())
        self.assertIn("磁盘", worker.worker_state_text())
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_PENDING)
        self.assertEqual(self._downloads, [])
        worker.resume()

    async def test_ext_only_post_goes_manual_without_download(self):
        post, _ = self._seed_and_claim(_post(
            "9", files=[], ext_links=[{"kind": "link", "domain": "mega.nz",
                                       "url": "https://mega.nz/y#k",
                                       "text": "M"}]))
        ok = await worker.process_post(post)
        self.assertTrue(ok)
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_MANUAL)
        self.assertEqual(self._downloads, [])


class PanelTest(_WorkerDbTestCase):
    """进度面板：正文构建 / 原地编辑容错 / 里程碑汇总。"""

    async def test_build_progress_text_contains_counts_and_disk(self):
        self._seed_and_claim()
        text = worker.build_progress_text()
        self.assertIn("🔄1", text)
        self.assertIn("磁盘剩余", text)

    async def test_panel_edit_unchanged_and_invalid(self):
        global _PANEL_MSG_ID
        w = worker
        # 直接驱动 _refresh_panel：首次创建 → 编辑不变 → 失效重建
        sent, edited = [], []

        class FakePanelClient:
            async def send_message(self, target, text):
                sent.append(text)

                class M:
                    id = 777
                return M()

            async def edit_message(self, target, mid, text):
                edited.append((mid, text))
                raise Exception("MessageIdInvalidError: boom")

        old_client = state.client
        state.client = FakePanelClient()
        old_bot = state.BOT_ID
        state.BOT_ID = 999
        old_mid = w._PANEL_MSG_ID
        old_last = w._PANEL_LAST_TEXT
        try:
            w._PANEL_MSG_ID = None
            w._PANEL_LAST_TEXT = None
            self.assertTrue(await w._refresh_panel())
            self.assertEqual(len(sent), 1)
            self.assertEqual(w._PANEL_MSG_ID, 777)
            # 同内容 → 跳过编辑
            self.assertTrue(await w._refresh_panel())
            self.assertEqual(len(edited), 0)
            # 内容变化但消息失效 → 面板 id 重置（下轮重建）
            runtime_db.enqueue_pawchive_posts(
                "patreon", "42", "C", [_post("555")])
            self.assertFalse(await w._refresh_panel())
            self.assertIsNone(w._PANEL_MSG_ID)
        finally:
            state.client = old_client
            state.BOT_ID = old_bot
            w._PANEL_MSG_ID = old_mid
            w._PANEL_LAST_TEXT = old_last

    async def test_milestone_digest_and_reset(self):
        self._seed_and_claim()
        with mock.patch.object(config, "PAWCHIVE_MILESTONE_POSTS", 2):
            self.assertFalse(await worker._milestone_notify_if_due())
            worker._bump_milestone("completed")
            self.assertFalse(await worker._milestone_notify_if_due())
            worker._bump_milestone("manual")
            self.assertTrue(await worker._milestone_notify_if_due())
        self.assertEqual(len(self._notifies), 1)
        self.assertIn("✅完成 1", self._notifies[0])
        self.assertIn("👤待人工 1", self._notifies[0])
        # 计数已复位
        self.assertEqual(worker._MILESTONE,
                         {"completed": 0, "manual": 0, "failed": 0})


class PanelGuardTest(unittest.TestCase):
    """Pawchive 面板是主账号自产消息：bot 消息处理器不得当成 owner 指令
    （2026-09-17 实测：每 60s 面板刷新误触发一次主菜单回复）。"""

    def test_panel_text_starts_with_prefix(self):
        self.assertTrue(worker.build_progress_text().startswith("🐾 Pawchive 进度"))

    def test_bot_handler_ignores_panel_text(self):
        from tg_userbot import bot as bot_mod
        # 守卫在 bot_message_handler 前段：静态验证存在 startswith 判定
        import inspect
        src = inspect.getsource(bot_mod.bot_message_handler)
        self.assertIn('"🐾 Pawchive 进度"', src)


class RateLimitTest(_WorkerDbTestCase):
    """429 限流感知：等待不烧额度；纯 429 失败帖自动重投。"""

    async def test_429_uses_long_wait_not_budget(self):
        """429：等 60s（服务端节奏），不消耗 3 次额度。"""
        post, _ = self._seed_and_claim()
        sleeps = []

        async def fake_sleep(sec):
            sleeps.append(sec)

        def handler(request):
            return httpx.Response(429, text="slow down")

        transport = httpx.MockTransport(handler)
        real_client = httpx.Client
        with mock.patch.object(worker.httpx, "Client",
                               side_effect=lambda **kw: real_client(
                                   transport=transport, **kw)), \
                mock.patch.object(worker.time, "sleep",
                                  new=lambda s: sleeps.append(s)):
            result = await asyncio.to_thread(
                worker._download_one, post,
                {"id": 1, "url": "https://x/a.mp4", "filename": "a.mp4",
                 "status": runtime_db.PAW_FILE_PENDING},
                lambda c, t: None)
        self.assertEqual(result[0], "failed")
        self.assertIn("429", result[2])
        # 429 每次等满 60s；12 次硬上限内不消耗无进展额度。
        # 2026-11-27 起还有"站点闸门"的其它 sleep（并发/1rps 预占）混在
        # 同一个 time.sleep 里，只断言"足够的 60s 级等待"。
        # 2026-11-27 起 429 不再单文件 sleep，而是设全局冷却、由闸门在
        # 下一次取槽时统一等待（所有下载一起停）——所以首次尝试没有长等待
        long_waits = [s for s in sleeps if s >= 55]
        self.assertGreaterEqual(len(long_waits), 11)
        self.assertTrue(any(abs(s - config.PAWCHIVE_429_WAIT_SECONDS) < 6
                            for s in long_waits), "429 应等满 60s")
        self.assertGreater(worker._DL_PAUSE_UNTIL, 0,
                           "429 必须设置全局冷却（不是只睡自己）")

    async def test_429_auto_requeue_sweep(self):
        """纯 429 失败帖：扫描自动重投；attempts 超限的不动。"""
        # 节流时间戳是模块级的：主循环用例（NetworkGateTest）跑过会把
        # 它设为当前时刻，这里必须重置，否则本用例被节流成 (0, 0)
        worker._LAST_429_SWEEP = None
        runtime_db.enqueue_pawchive_posts("patreon", "42", "C", [
            _post("301"), _post("302")])
        rows = runtime_db.list_pawchive_posts(limit=10)
        p301 = next(r for r in rows if r["post_id"] == "301")
        p302 = next(r for r in rows if r["post_id"] == "302")
        for row, attempts in ((p301, 1), (p302, 9)):
            runtime_db.claim_next_pawchive_post()
            for f in runtime_db.list_pawchive_files(row["id"]):
                runtime_db.mark_pawchive_file_failed(
                    f["id"], error="HTTP 429")
            runtime_db.finalize_pawchive_post(
                row["id"], runtime_db.PAW_POST_FAILED, error="429")
            # 直接写 attempts（p302 超限不再自动投）
            runtime_db._write(
                lambda conn, _rid=row["id"]: conn.execute(
                    "UPDATE pawchive_posts SET attempts=? WHERE id=?",
                    (attempts, _rid)),
                "测试：设置 attempts")
        requeued, _skipped = await worker._auto_requeue_429()
        self.assertEqual(requeued, 1)   # 301 重投；302 attempts=9 > 5 跳过
        self.assertEqual(
            runtime_db.get_pawchive_post(p301["id"])["status"],
            runtime_db.PAW_POST_PENDING)
        self.assertEqual(
            runtime_db.get_pawchive_post(p302["id"])["status"],
            runtime_db.PAW_POST_FAILED)


class ThumbnailFallbackTest(_WorkerDbTestCase):
    """原文件 404 → 缩略图替代存档（用户 2026-09-28 要求）。"""

    async def test_dead_link_falls_back_to_thumbnail(self):
        """原文件 404、缩略图 200 → 缩略图落盘，文件标 DONE+备注；帖子 COMPLETED。"""
        post, _ = self._seed_and_claim(_post(
            "601", files=[
                {"url": "https://x/dead.jpg", "filename": "dead.jpg"},
                {"url": "https://x/alive.mp4", "filename": "alive.mp4"},
            ]))
        codes = {"https://x/dead.jpg": 404, "https://x/alive.mp4": 200}
        thumbs = {"https://x/dead.jpg": b"thumb-bytes"}

        with mock.patch.object(worker, "_head_status",
                               side_effect=lambda u: codes[u]), \
                mock.patch.object(worker, "_fetch_thumbnails",
                                  side_effect=lambda targets: {
                                      f["id"]: thumbs.get(f["url"])
                                      for f, u in targets}), \
                self._patch_downloader(("done", 5, None)):
            ok = await worker.process_post(post)
        self.assertTrue(ok)
        by_url = {f["url"]: f for f in runtime_db.list_pawchive_files(post["id"])}
        # 死链文件的缩略图已存档（DONE + 备注）
        d = by_url["https://x/dead.jpg"]
        self.assertEqual(d["status"], runtime_db.PAW_FILE_DONE)
        self.assertIn("缩略图替代", d["error"])
        target = worker._target_path(post, "dead.jpg")
        self.assertTrue(os.path.isfile(target))
        with open(target, "rb") as fh:
            self.assertEqual(fh.read(), b"thumb-bytes")
        # 帖子：可下载文件全部完成 → COMPLETED（死链已存档不算失败）
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_COMPLETED)

    async def test_thumbnail_404_marks_failed(self):
        """缩略图也没有 → 维持死链 FAILED。"""
        post, _ = self._seed_and_claim(_post(
            "602", files=[{"url": "https://x/dead.jpg",
                           "filename": "dead.jpg"}]))
        with mock.patch.object(worker, "_head_status", return_value=404), \
                mock.patch.object(worker, "_fetch_thumbnails", return_value={}):
            ok = await worker.process_post(post)
        self.assertTrue(ok)
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_FAILED)


class InflightCleanupTest(_WorkerDbTestCase):
    """_INFLIGHT 泄漏修复（面板曾显示早已终态的帖子）：成功/失败/取消都要
    清在途标记；面板只显示仍处 PROCESSING 的帖子。"""

    async def test_success_discards_inflight(self):
        post, _ = self._seed_and_claim()
        with self._patch_downloader(("done", 1, None)):
            await worker.process_post(post)
        self.assertNotIn(post["id"], worker._INFLIGHT)

    async def test_panel_ignores_non_processing(self):
        """面板「当前」只认 PROCESSING：已终态的残留行不再显示。"""
        post, _ = self._seed_and_claim()
        worker._INFLIGHT.add(post["id"])
        runtime_db.finalize_pawchive_post(
            post["id"], runtime_db.PAW_POST_MANUAL)
        self.assertIsNone(worker.current_post_label())

    async def test_multi_post_claim_up_to_limit(self):
        """多帖并发：inflight < 上限时持续领取。"""
        runtime_db.enqueue_pawchive_posts("patreon", "42", "C", [
            _post(str(i)) for i in range(1, 6)])
        claimed = [worker.claim_next_post() for _ in range(4)]
        self.assertTrue(all(claimed))
        self.assertEqual(len(worker._INFLIGHT), 4)


class WorkerLoopAuthorCapTest(_WorkerDbTestCase):
    """主循环 × 单作者在途上限（2026-12-20 owner：总量 8 时单作者最多
    3 个）：真 worker_loop 跑几拍，名额应填成「A 先占 3、B 的 2 帖上、
    剩下 3 个借回 A」；上限关闭时则回到 A 一家占满。"""

    def setUp(self):
        super().setUp()
        for attr, value in (("PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR", 3),
                            ("PAWCHIVE_WORKER_POLL_SECONDS", 0.02)):
            p = mock.patch.object(config, attr, value)
            p.start()
            self.addCleanup(p.stop)

    async def _run_loop_until_full(self, started):
        """跑真实 worker_loop 直到名额填满（或超时），返回在途数。"""
        gate = asyncio.Event()

        async def hang(post):                 # 帖子挂住不结束 → 名额占住
            started.append(post["creator_id"])
            await gate.wait()

        with mock.patch.object(worker, "_spawn_post", new=hang), \
                mock.patch.object(worker, "recover_expired"), \
                mock.patch.object(worker, "_auto_requeue_429",
                                  new=mock.AsyncMock()), \
                mock.patch.object(worker, "_net_ok_cached", return_value=True):
            task = asyncio.create_task(worker.worker_loop())
            try:
                for _ in range(500):
                    if len(worker._INFLIGHT) >= int(
                            config.PAWCHIVE_MAX_INFLIGHT_POSTS):
                        break
                    await asyncio.sleep(0.01)
                await asyncio.sleep(0.1)      # 再让几拍：确认不会超领
                return len(worker._INFLIGHT)
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                gate.set()
                await asyncio.sleep(0)

    async def test_loop_caps_one_author_and_fills_the_rest(self):
        runtime_db.enqueue_pawchive_posts("patreon", "A", "Alpha", [
            _post(str(i)) for i in range(1, 31)])
        runtime_db.enqueue_pawchive_posts("patreon", "B", "Beta", [
            _post(f"b{i}") for i in range(1, 3)])
        started = []
        self.assertEqual(await self._run_loop_until_full(started), 8)
        self.assertEqual(started[:5], ["A", "A", "A", "B", "B"],
                         "A 到 3 个就让位，B 的帖先上")
        self.assertEqual({c: started.count(c) for c in set(started)},
                         {"A": 6, "B": 2}, "B 没帖后闲置名额借回 A")

    async def test_loop_without_cap_lets_one_author_take_everything(self):
        runtime_db.enqueue_pawchive_posts("patreon", "A", "Alpha", [
            _post(str(i)) for i in range(1, 31)])
        runtime_db.enqueue_pawchive_posts("patreon", "B", "Beta", [
            _post(f"b{i}") for i in range(1, 3)])
        started = []
        with mock.patch.object(config, "PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR", 0):
            self.assertEqual(await self._run_loop_until_full(started), 8)
        self.assertEqual(started, ["A"] * 8, "关闭上限 = 原行为：B 被 A 挤掉")


class PawPoolIsolationTest(_WorkerDbTestCase):
    """pawchive 下载/IO 不走 asyncio 默认线程池（2026-12-22 实发事故：8 贴
    在途 × 帖内 gather 全部 pending 文件 → 每个 to_thread(_download_one) 在线程
    里先等 Semaphore(5) → 默认池 12 线程被占满，全进程 asyncio.to_thread
    （B站单集、CD2 查询、/api/cmd…）全体卡死 40 分钟）。"""

    async def test_process_does_not_use_shared_to_thread_pool(self):
        post, _ = self._seed_and_claim()
        with mock.patch.object(worker.asyncio, "to_thread",
                               side_effect=RuntimeError("默认线程池已死")), \
             self._patch_downloader(("done", 3, None)):
            ok = await worker.process_post(post)
        self.assertTrue(ok)
        rows = runtime_db.list_pawchive_files(post["id"])
        self.assertTrue(rows)
        self.assertTrue(all(r["status"] == runtime_db.PAW_FILE_DONE
                            for r in rows))

    async def test_dead_link_precheck_does_not_use_shared_to_thread_pool(self):
        """死链预检（_head_dead_ids）同样走专用池。"""
        post, _ = self._seed_and_claim()
        with mock.patch.object(worker.asyncio, "to_thread",
                               side_effect=RuntimeError("默认线程池已死")), \
             self._patch_downloader(("done", 3, None)):
            ok = await worker.process_post(post)
        self.assertTrue(ok)


class PauseResumeTest(_WorkerDbTestCase):

    async def test_pause_blocks_claim(self):
        worker.pause("测试")
        self.assertIsNone(worker.claim_next_post())
        worker.resume()


class DownloadOneHttpTest(_WorkerDbTestCase):
    """_download_one 本体：httpx.MockTransport 真跑 HTTP 层。"""

    def _run_download(self, handler, filename="a.mp4", pre_exists=False,
                      pre_size=None):
        """构造一条文件记录并用 MockTransport 跑 _download_one（线程里）。"""
        post = _post()
        f = {"id": 1, "url": "https://file.pawchive.pw/data/a.mp4",
             "filename": filename, "status": runtime_db.PAW_FILE_PENDING}
        target = worker._target_path(post, filename)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        if pre_exists:
            with open(target, "wb") as fh:
                fh.write(b"x" * (pre_size or 4))
        transport = httpx.MockTransport(handler)
        # 先捕获真实类：打桩后模块属性是 MagicMock，工厂要绕过它
        real_client = httpx.Client
        client_factory = lambda **kw: real_client(
            transport=transport, **kw)

        # 可达性缓存是模块级的：测试之间必须清掉，否则上一个用例的探测
        # 结果会让本用例走错分支（环境不通 → 不烧额度 → 无限循环）
        worker._NET_STATE.update(ok=True, checked_at=0.0, notified=False)

        calls = {"n": 0}

        def progress(c, t):
            calls["n"] += 1

        with mock.patch.object(worker.httpx, "Client",
                               side_effect=client_factory), \
                mock.patch.object(worker.time, "sleep", new=_noop):
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f, progress))
        return result, target, calls["n"]

    def test_success_writes_target(self):
        def handler(request):
            return httpx.Response(200, content=b"hello-video")
        result, target, _ = self._run_download(handler)
        self.assertEqual(result[0], "done")
        self.assertEqual(result[1], 11)
        with open(target, "rb") as fh:
            self.assertEqual(fh.read(), b"hello-video")

    def test_404_marked_dead(self):
        def handler(request):
            return httpx.Response(404, text="nope")
        result, target, _ = self._run_download(handler)
        self.assertEqual(result[0], "dead")
        self.assertIn("404", result[2])
        self.assertFalse(os.path.exists(target))

    def test_resume_uses_range(self):
        """.part 已有前半段：请求带 Range，206 续写。"""
        seen_headers = []

        def handler(request):
            seen_headers.append(request.headers.get("range"))
            rng = request.headers.get("range")
            if rng == "bytes=5-":
                return httpx.Response(206, content=b"-world")
            return httpx.Response(200, content=b"hello-world")

        post = _post()
        f = {"id": 1, "url": "https://file.pawchive.pw/data/a.mp4",
             "filename": "a.mp4", "status": runtime_db.PAW_FILE_PENDING}
        target = worker._target_path(post, "a.mp4")
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target + ".part", "wb") as fh:
            fh.write(b"hello")
        transport = httpx.MockTransport(handler)
        real_client = httpx.Client
        with mock.patch.object(worker.httpx, "Client",
                               side_effect=lambda **kw: real_client(
                                   transport=transport, **kw)), \
                mock.patch.object(worker.time, "sleep",
                                  new=(lambda s: None)):
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f,
                                  lambda c, t: None))
        self.assertEqual(result[0], "done")
        self.assertIn("bytes=5-", seen_headers[0])
        with open(target, "rb") as fh:
            self.assertEqual(fh.read(), b"hello-world")

    def test_size_mismatch_retries_then_fails(self):
        """Content-Length 与实际不符：校验失败计入额度 → 耗尽 → failed。

        撒谎的服务器不能靠无限续传迁就（可能永远差一截）。"""
        def handler(request):
            return httpx.Response(200, content=b"short",
                                  headers={"Content-Length": "100"})
        result, target, _ = self._run_download(handler)
        self.assertEqual(result[0], "failed")

    def test_progress_made_disconnects_do_not_burn_retry_budget(self):
        """任务书场景（2026-09-15 深夜 CDN 断流）：有进账的断流不消耗重试
        额度——每尝试 +3 字节，连断 4 次仍未到上限，第 5 次给全量 → done。"""
        state_n = {"n": 0}

        def handler(request):
            state_n["n"] += 1
            if state_n["n"] <= 4:
                # 断流：先给 300KB（要超过 iter_bytes 的 256KB 缓冲，字节才会
                # 真正落到 .part）再掐——模拟 CDN 传输中途断
                def stream():
                    yield b"abc" * 100000
                    raise httpx.RemoteProtocolError("peer closed")
                return httpx.Response(206, content=stream())
            return httpx.Response(200, content=b"abcdefghij")

        post = _post()
        f = {"id": 1, "url": "https://x/big.mp4", "filename": "big.mp4",
             "status": runtime_db.PAW_FILE_PENDING}
        transport = httpx.MockTransport(handler)
        real_client = httpx.Client
        with mock.patch.object(worker.httpx, "Client",
                               side_effect=lambda **kw: real_client(
                                   transport=transport, **kw)), \
                mock.patch.object(worker.time, "sleep",
                                  new=lambda s: None):
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f,
                                  lambda c, t: None))
        self.assertEqual(result[0], "done")
        self.assertGreaterEqual(state_n["n"], 5,
                                "断流有进账不应消耗 3 次重试额度")

    def test_no_progress_disconnects_exhaust_budget(self):
        """无进账断流：3 次额度耗尽 → failed（不无限空转）。"""
        state_n = {"n": 0}

        def handler(request):
            state_n["n"] += 1
            raise httpx.RemoteProtocolError("peer closed")

        post = _post()
        f = {"id": 1, "url": "https://x/x.mp4", "filename": "x.mp4",
             "status": runtime_db.PAW_FILE_PENDING}
        transport = httpx.MockTransport(handler)
        real_client = httpx.Client
        with mock.patch.object(worker.httpx, "Client",
                               side_effect=lambda **kw: real_client(
                                   transport=transport, **kw)), \
                mock.patch.object(worker.time, "sleep",
                                  new=lambda s: None):
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f,
                                  lambda c, t: None))
        self.assertEqual(result[0], "failed")
        self.assertEqual(state_n["n"], worker._DOWNLOAD_ATTEMPTS)

    def test_connect_error_while_site_down_does_not_burn_budget(self):
        """环境不通：连都连不上、站点主域也不可达 → 不是文件的问题，不计
        额度，等一会儿续传。连败 5 次（超过 3 次无进展额度）后网络恢复
        → done。此前按普通失败计，3 次「连接被拒」就把文件、帖子烧成
        FAILED（2026-12-07）。"""
        state_n = {"n": 0}

        def handler(request):
            state_n["n"] += 1
            if state_n["n"] <= 5:
                raise httpx.ConnectError("[Errno 61] Connection refused")
            return httpx.Response(200, content=b"hello-world")

        # 主域可达性：第 5 次失败之后网络恢复
        with mock.patch.object(worker, "_site_reachable",
                               side_effect=lambda: state_n["n"] >= 5):
            result, target, _ = self._run_download(handler)
        self.assertEqual(result[0], "done")
        self.assertGreaterEqual(state_n["n"], 6)
        with open(target, "rb") as fh:
            self.assertEqual(fh.read(), b"hello-world")

    def test_connect_error_while_site_up_still_exhausts_budget(self):
        """主域可达但文件主机连不上 = 文件的问题：照常 3 次额度 → failed
        （有界——「环境」分支不会因为它无限等下去）。"""
        state_n = {"n": 0}

        def handler(request):
            state_n["n"] += 1
            raise httpx.ConnectError("[Errno 61] Connection refused")

        with mock.patch.object(worker, "_site_reachable", return_value=True):
            result, target, _ = self._run_download(handler)
        self.assertEqual(result[0], "failed")
        self.assertEqual(state_n["n"], worker._DOWNLOAD_ATTEMPTS)

    def test_existing_target_wrong_size_redownloads(self):
        """任务书 §8-A 反例：目标存在但大小不符（截断/损坏）→ 重新下载。"""
        post = _post()
        f = {"id": 1, "url": "https://file.pawchive.pw/data/a.mp4",
             "filename": "a.mp4", "status": runtime_db.PAW_FILE_PENDING}
        target = worker._target_path(post, "a.mp4")
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "wb") as fh:
            fh.write(b"truncated")   # 9 字节，远端是 11 字节

        def handler(request):
            return httpx.Response(200, content=b"hello-world")

        transport = httpx.MockTransport(handler)
        real_client = httpx.Client
        with mock.patch.object(worker, "_head_alive",
                               return_value=(200, 11)), \
                mock.patch.object(worker.httpx, "Client",
                                  side_effect=lambda **kw: real_client(
                                      transport=transport, **kw)), \
                mock.patch.object(worker.time, "sleep",
                                  new=lambda s: None):
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f,
                                  lambda c, t: None))
        self.assertEqual(result[0], "done")
        self.assertEqual(result[1], 11)
        with open(target, "rb") as fh:
            self.assertEqual(fh.read(), b"hello-world")

    def test_410_marked_dead(self):
        def handler(request):
            return httpx.Response(410, text="gone")
        post = _post()
        f = {"id": 1, "url": "https://x/gone.mp4", "filename": "gone.mp4",
             "status": runtime_db.PAW_FILE_PENDING}
        transport = httpx.MockTransport(handler)
        real_client = httpx.Client
        with mock.patch.object(worker.httpx, "Client",
                               side_effect=lambda **kw: real_client(
                                   transport=transport, **kw)):
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f,
                                  lambda c, t: None))
        self.assertEqual(result[0], "dead")
        self.assertIn("410", result[2])

    def test_500_retries_then_failed_not_dead(self):
        """任务书 §8-D：服务端错误可重试，耗尽后 failed（≠ 死链 dead）。"""
        def handler(request):
            return httpx.Response(500, text="boom")
        post = _post()
        f = {"id": 1, "url": "https://x/err.mp4", "filename": "err.mp4",
             "status": runtime_db.PAW_FILE_PENDING}
        transport = httpx.MockTransport(handler)
        real_client = httpx.Client
        with mock.patch.object(worker.httpx, "Client",
                               side_effect=lambda **kw: real_client(
                                   transport=transport, **kw)), \
                mock.patch.object(worker.time, "sleep",
                                  new=lambda s: None):
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f,
                                  lambda c, t: None))
        self.assertEqual(result[0], "failed")
        self.assertIn("500", result[2])

    def test_existing_target_same_size_skips(self):
        """目标已存在且远端大小一致 → 直接算完成，不发起下载。"""
        post = _post()
        f = {"id": 1, "url": "https://file.pawchive.pw/data/a.mp4",
             "filename": "a.mp4", "status": runtime_db.PAW_FILE_PENDING}
        target = worker._target_path(post, "a.mp4")
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "wb") as fh:
            fh.write(b"x" * 7)
        with mock.patch.object(worker, "_head_alive",
                               return_value=(200, 7)), \
                mock.patch.object(worker.httpx, "Client") as client_cls:
            result = asyncio.run(
                asyncio.to_thread(worker._download_one, post, f,
                                  lambda c, t: None))
        self.assertEqual(result, ("done", 7, None))
        client_cls.assert_not_called()   # 完全没发起 HTTP


async def _noop(_):
    return None


if __name__ == "__main__":
    unittest.main()


class ElapsedDisplayTest(unittest.TestCase):
    """进度面板的「已处理时长」：格式化纯函数 + 当前帖行拼接。"""

    def test_format_elapsed(self):
        f = worker._fmt_elapsed
        self.assertEqual(f(0), "0秒")
        self.assertEqual(f(59), "59秒")
        self.assertEqual(f(125), "2分05秒")
        self.assertEqual(f(3725), "1时02分")
        self.assertEqual(f(36000), "10时00分")

    def test_negative_or_none(self):
        f = worker._fmt_elapsed
        self.assertEqual(f(None), "")
        self.assertEqual(f(-5), "")


class CurrentPostElapsedTest(_WorkerDbTestCase):
    """current_post_label 带上「已处理 X」——用 started_at 计算时长。"""

    def _claim_one(self):
        post = _post(files=[{"url": "https://x/1.mp4",
                             "filename": "1.mp4"}])
        runtime_db.enqueue_pawchive_posts("patreon", "42", "Creator", [post])
        claimed = runtime_db.claim_next_pawchive_post()
        worker._INFLIGHT.add(claimed["id"])
        self.addCleanup(worker._INFLIGHT.clear)
        return claimed

    def test_label_contains_elapsed(self):
        self._claim_one()
        label = worker.current_post_label()
        self.assertIn("#", label)
        # started_at 刚写入 → 已处理应在秒级（不含时/分）
        self.assertIn("已处理", label)
        self.assertIn("秒", label)

    def test_started_at_hours_ago_shows_hours(self):
        import time as _t
        claimed = self._claim_one()
        old = int(_t.time()) - 7200
        runtime_db._write(
            lambda c: runtime_db._execute(
                c, "UPDATE pawchive_posts SET started_at=? WHERE id=?",
                (old, claimed["id"])), "回拨 started_at")
        label = worker.current_post_label()
        self.assertIn("已处理 2时00分", label)


class InflightLeakTest(_WorkerDbTestCase):
    """多帖并发后成功路径必须清 _INFLIGHT（2026-09-18 事故：成功分支漏
    discard → 4 槽被僵尸占满 → worker 永不再领帖，1019 PENDING 饿死）。"""

    async def test_spawn_post_discards_on_success(self):
        post = _post(files=[{"url": "https://x/1.mp4", "filename": "1.mp4"}])
        runtime_db.enqueue_pawchive_posts("patreon", "42", "C", [post])
        claimed = runtime_db.claim_next_pawchive_post()
        worker._INFLIGHT.add(claimed["id"])
        self.addCleanup(worker._INFLIGHT.clear)

        async def fake_download(p, files):
            for f in files:
                f["status"] = runtime_db.PAW_FILE_DONE
            return False

        with mock.patch.object(worker, "_download_post_files",
                               side_effect=fake_download), \
                mock.patch.object(worker, "notify") as fake_notify:
            fake_notify.notify_user = mock.AsyncMock()
            await worker._spawn_post(claimed)
        self.assertNotIn(claimed["id"], worker._INFLIGHT,
                         "成功路径漏清 _INFLIGHT → 并发槽死锁")

    async def test_spawn_post_discards_on_manual(self):
        """MANUAL（外链帖）同样要清。"""
        post = _post(files=[])          # 纯外链帖 → _finalize → MANUAL
        runtime_db.enqueue_pawchive_posts("patreon", "42", "C", [post])
        claimed = runtime_db.claim_next_pawchive_post()
        worker._INFLIGHT.add(claimed["id"])
        self.addCleanup(worker._INFLIGHT.clear)
        with mock.patch.object(worker.notify, "notify_user",
                               mock.AsyncMock()):
            await worker._spawn_post(claimed)
        self.assertNotIn(claimed["id"], worker._INFLIGHT)


def _signed(url_path, e_offset, s="abc"):
    """带签名的 temp_url 形态直链（t1.pawchive.pw/f/<token>?e=&s=）。"""
    return (f"https://t1.pawchive.pw/{url_path}"
            f"?e={int(time.time()) + e_offset}&s={s}")


async def _noop_download(post, files):
    return None


class SignedRefreshTest(_WorkerDbTestCase):
    """签名直链刷新：temp_url 约 6h 过期，排队超窗即 403（帖 161805432
    实测）。领取后对临期/过期的 PENDING 文件重拉单帖 API 换新签。"""

    async def test_expired_signed_urls_refreshed_by_token(self):
        from tg_userbot import pawchive as paw_mod
        old = _signed("f/tokA/a.mp4", -100)      # 已过期
        old2 = _signed("f/tokB/b.mp4", 1800)     # 临期（<2h 余量）
        post, _ = self._seed_and_claim(_post(
            "61", files=[
                {"url": old, "filename": "a.mp4"},
                {"url": old2, "filename": "b.mp4"},
                {"url": "https://file.pawchive.pw/data/c.gif",
                 "filename": "c.gif"},                    # 无签名：不动
            ]))
        fresh_a = _signed("f/tokA/a.mp4", 20000, s="new-a")
        fresh_b = _signed("f/tokB/b.mp4", 20000, s="new-b")
        with mock.patch.object(
                paw_mod, "fetch_post_detail",
                return_value={"attachments": [
                    {"temp_url": fresh_a, "name": "a.mp4"},
                    {"temp_url": fresh_b, "name": "b.mp4"},
                    {"path": "63/0c/x.gif", "name": "c.gif"},
                ]}), \
                self._patch_downloader(("done", 5, None)):
            ok = await worker.process_post(post)
        self.assertTrue(ok)
        rows = {r["filename"]: r
                for r in runtime_db.list_pawchive_files(post["id"])}
        self.assertEqual(rows["a.mp4"]["url"], fresh_a)
        self.assertEqual(rows["b.mp4"]["url"], fresh_b)
        self.assertEqual(rows["c.gif"]["url"],
                         "https://file.pawchive.pw/data/c.gif")
        # 换新后下载成功 → 帖子 COMPLETED
        self.assertEqual(
            runtime_db.get_pawchive_post(post["id"])["status"],
            runtime_db.PAW_POST_COMPLETED)

    async def test_api_failure_keeps_old_urls(self):
        from tg_userbot import pawchive as paw_mod
        old = _signed("f/tokA/a.mp4", -100)
        post, _ = self._seed_and_claim(_post(
            "62", files=[{"url": old, "filename": "a.mp4"}]))
        with mock.patch.object(
                paw_mod, "fetch_post_detail",
                side_effect=RuntimeError("api down")), \
                mock.patch.object(worker, "_download_post_files",
                                  new=_noop_download):
            ok = await worker.process_post(post)
        self.assertTrue(ok)
        rows = runtime_db.list_pawchive_files(post["id"])
        self.assertEqual(rows[0]["url"], old, "API 挂了按旧链走，不炸流程")


class NetworkGateTest(_WorkerDbTestCase):
    """网络闸门（2026-12-07）：站点连不上（代理/网络没起来）时不领帖。

    此前照常领取，HEAD 预检与下载全灭，3 次无进展即把文件判 FAILED、帖子
    判 FAILED——线上 11-22~12-02 因「连接被拒」永久丢了 135 帖（24,044
    个 404 死链之外的几乎全部）。闸门放在**领取之前**：worker 是多帖并发，
    放在领到之后会在断网期间不停地「领取→放回→再领取」把任务堆起来。"""

    async def _run_loop(self, reachable, seconds=0.25):
        spawned = []

        async def fake_spawn(post):
            spawned.append(post["id"])

        with mock.patch.object(worker, "_site_reachable",
                               return_value=reachable), \
             mock.patch.object(config, "PAWCHIVE_WORKER_POLL_SECONDS", 0.02), \
             mock.patch.object(worker, "_spawn_post", new=fake_spawn):
            task = asyncio.ensure_future(worker.worker_loop())
            await asyncio.sleep(seconds)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        return spawned

    async def test_site_unreachable_does_not_claim_and_notifies(self):
        worker._NET_STATE.update(ok=True, checked_at=0.0)
        runtime_db.enqueue_pawchive_posts("patreon", "42", "C", [_post("501")])
        spawned = await self._run_loop(reachable=False)
        self.assertEqual(spawned, [], "网络不通时不应领取帖子")
        self.assertEqual(
            runtime_db.get_pawchive_post(
                runtime_db.list_pawchive_posts(limit=5)[0]["id"])["status"],
            runtime_db.PAW_POST_PENDING)
        self.assertTrue(any("连不上" in t for t in self._notifies),
                        self._notifies)

    async def test_site_reachable_claims_and_notifies_recovery(self):
        # 模拟「上一轮已探测不通并通知过」：notified=True 才会在恢复时发通知
        worker._NET_STATE.update(ok=False, checked_at=0.0, notified=True)
        runtime_db.enqueue_pawchive_posts("patreon", "42", "C", [_post("502")])
        spawned = await self._run_loop(reachable=True)
        self.assertEqual(len(spawned), 1)
        self.assertTrue(any("恢复" in t for t in self._notifies),
                        self._notifies)

    def test_site_reachable_probe(self):
        """探测 = 与站点主域建 TCP 连接： refused/不可达 → False。"""
        with mock.patch.object(worker.socket, "create_connection",
                               side_effect=OSError(61, "Connection refused")):
            self.assertFalse(worker._site_reachable())
        with mock.patch.object(worker.socket, "create_connection",
                               return_value=mock.MagicMock()) as cc:
            self.assertTrue(worker._site_reachable())
        self.assertEqual(cc.call_args.args[0], ("pawchive.pw", 443))
