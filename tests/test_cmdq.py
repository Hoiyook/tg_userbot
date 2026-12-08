"""cmdq 指令回放测试：恰好一次 / 水位线推进 / 过期跳过 / 回放执行 /
在线入账不重复 / 台账查询。跑法：
    .venv/bin/python -m unittest tests.test_cmdq -v
"""
import asyncio
import atexit
import os
import shutil
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import conftest as _btn_shim  # noqa: F401,E402

_TMP = tempfile.mkdtemp(prefix="tg_userbot_cmdq_test_")
atexit.register(shutil.rmtree, _TMP, ignore_errors=True)
os.environ.setdefault("TG_SAVE_FOLDER", _TMP)

from tg_userbot import cmdq, config, runtime_db, state  # noqa: E402


class _DbCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="cmdq_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())


class LedgerDbTest(_DbCase):
    def test_record_once_and_finish(self):
        self.assertTrue(runtime_db.record_cmd(1, 100, "/paw"))
        self.assertFalse(runtime_db.record_cmd(1, 100, "/paw"),
                         "UNIQUE(chat,msg) 恰好一次")
        row = runtime_db.get_cmd_status(1, 100)
        self.assertEqual(row["status"], runtime_db.CMD_PENDING)
        runtime_db.finish_cmd(1, 100, runtime_db.CMD_SUCCESS)
        self.assertEqual(runtime_db.get_cmd_status(1, 100)["status"],
                         runtime_db.CMD_SUCCESS)

    def test_cursor_only_advances(self):
        runtime_db.advance_cmd_cursor(1, 50)
        runtime_db.advance_cmd_cursor(1, 30)     # 旧消息不回退
        self.assertEqual(runtime_db.get_cmd_cursor(1), 50)

    def test_counts_and_list(self):
        runtime_db.record_cmd(1, 1, "/a")
        runtime_db.record_cmd(1, 2, "/b")
        runtime_db.finish_cmd(1, 1, runtime_db.CMD_SUCCESS)
        self.assertEqual(runtime_db.cmd_ledger_counts(),
                         {"SUCCESS": 1, "PENDING": 1})
        self.assertEqual(len(runtime_db.list_cmd_ledger(
            status=runtime_db.CMD_PENDING)), 1)


class CommandTextTest(unittest.TestCase):
    def test_is_command_text(self):
        self.assertTrue(cmdq.is_command_text("/paw_plan x"))
        self.assertTrue(cmdq.is_command_text("/wnacg https://…"))
        self.assertTrue(cmdq.is_command_text("/115x /115open/云下载"))
        self.assertFalse(cmdq.is_command_text("普通文本"))
        self.assertFalse(cmdq.is_command_text("/不存在指令 abc"))


class _Msg:
    def __init__(self, mid, text, date=None):
        self.id = mid
        self.message = text
        self.date = date


class _Cli:
    def __init__(self, msgs):
        self._msgs = msgs
        self.get_calls = []

    async def get_messages(self, chat, **kw):
        self.get_calls.append((chat, kw))
        return [m for m in self._msgs
                if m.id > (kw.get("min_id") or 0)][:kw.get("limit", 100)]


class ReplayFlowTest(_DbCase):
    """回放全流程：水位线后的指令入账并执行，非指令只推水位线。"""

    def setUp(self):
        super().setUp()
        self.executed = []
        self._mark = mock.patch.object(cmdq, "_mark", new=mock.AsyncMock())
        self._mark.start()
        self.addCleanup(self._mark.stop)
        # 拦截通知（2026-11-27）必须可测且不触网
        from tg_userbot import notify as _notify
        self._ntf = mock.patch.object(
            _notify, "notify_user", new=mock.AsyncMock())
        self._notify_mock = self._ntf.start()
        self.addCleanup(self._ntf.stop)

        async def fake_handle(event, cmd_text):
            self.executed.append(cmd_text)
            return True

        async def _setup_and_patch():
            from tg_userbot import commands as _c   # loop 存活期导入（Lock 需 loop）
            self._h = mock.patch.object(_c, "handle_command",
                                        side_effect=fake_handle)
            self._h.start()
        asyncio.run(_setup_and_patch())
        self.addCleanup(lambda: self._h.stop())

    def test_listen_history_is_a_write_command_in_replay(self):
        """/listen history 是写操作：回放必须拦（2026-12-08 实测事故）。

        这条命令跑一次要翻 288 万条消息。它此前不在写命令名单里，重启时
        「启动恢复：1 条中断指令回到待执行」把它归位成 PENDING，回放直接
        重跑——完成过的全量回扫又从头扫了一遍。拦截名单按首词匹配（listen），
        空格形子命令必须先归一成 listen_history 才认得出。
        """
        runtime_db.record_cmd("me", 40, "/listen history @talu3D #LMSK")
        row = runtime_db.get_cmd_status("me", 40)
        st = asyncio.run(cmdq.execute_ledger_row(row))
        self.assertEqual(st, runtime_db.CMD_CONFIRM, "回放必须先拦下")
        self.assertEqual(self.executed, [], "未确认前不得执行")

    def test_listen_history_confirmed_executes(self):
        """/cmdq confirm 放行后照常执行（闸门只进也要能出）。"""
        runtime_db.record_cmd("me", 41, "/listen history @talu3D #LMSK")
        row = runtime_db.get_cmd_status("me", 41)
        st = asyncio.run(cmdq.execute_ledger_row(row, confirmed=True))
        self.assertEqual(st, runtime_db.CMD_SUCCESS)
        self.assertEqual(self.executed, ["/listen history @talu3D #LMSK"])

    def test_plain_listen_stays_replayable(self):
        """/listen（只读查看）不是写操作，回放照常执行。"""
        runtime_db.record_cmd("me", 42, "/listen")
        row = runtime_db.get_cmd_status("me", 42)
        st = asyncio.run(cmdq.execute_ledger_row(row))
        self.assertEqual(st, runtime_db.CMD_SUCCESS)
        self.assertEqual(self.executed, ["/listen"])

    def test_replay_executes_pending_commands(self):
        """回放执行幂等安全命令（查询类）；写操作命令转 CONFIRM 待人工
        （2026-11-22 事故：历史 /pd /retry 被回放重放——pixeldrain 重下、
        wnacg 重投）。"""
        msgs = [_Msg(10, "/stats"), _Msg(11, "闲聊"),
                _Msg(12, "/paw_plan 作者"), _Msg(13, "/wnacg 123 作者")]
        cli = _Cli(msgs)
        state.client = cli
        state.bot_client = None
        state.MY_ID = None
        self.addCleanup(setattr, state, "client", None)

        async def run():
            return await cmdq.replay_chat("me")
        res = asyncio.run(run())
        self.assertEqual(res["found"], 3)
        self.assertEqual(res["executed"], 1, "只有幂等安全的 /stats 自动执行")
        self.assertEqual(self.executed, ["/stats"])
        # 写操作命令转 CONFIRM（待人工 /cmdq confirm）
        conf = [r for r in runtime_db.list_cmd_ledger(
                    status=runtime_db.CMD_CONFIRM, limit=10)]
        self.assertEqual(len(conf), 2, "写操作命令应转 CONFIRM")
        # 水位线推进到最后一条（含非指令）
        self.assertEqual(runtime_db.get_cmd_cursor(_chat_key("me")), 13)
        # 再跑一遍：水位线后无新消息，CONFIRM 不再重放
        res2 = asyncio.run(run())
        self.assertEqual(res2["found"], 0)
        self.assertEqual(len(self.executed), 1, "恰好一次，不重复")

    def test_replay_stale_skipped(self):
        runtime_db.record_cmd("me", 5, "/旧指令", now=time.time() - 8 * 86400)
        row = runtime_db.get_cmd_status("me", 5)
        st = asyncio.run(cmdq.execute_ledger_row(row))
        self.assertEqual(st, runtime_db.CMD_STALE)
        self.assertEqual(runtime_db.get_cmd_status("me", 5)["status"],
                         runtime_db.CMD_STALE)
        self.assertEqual(self.executed, [], "过期指令不执行")

    def test_fresh_write_command_executes_via_replay(self):
        """重启/断连间隙漏掉的现发指令（≤15 分钟）：写操作补执行不拦
        （2026-11-27 owner 实测：09:25 发 /paw_plan，09:26 回放静默拦成
        ⏸——"没跑也找不到"）；更老的写指令仍拦，但必须发 TG 通知。"""
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        msgs = [_Msg(20, "/paw_plan 作者",
                     date=now - timedelta(seconds=120)),
                _Msg(21, "/pd https://pixeldrain.com/l/陈年旧链",
                     date=now - timedelta(days=2))]
        cli = _Cli(msgs)
        state.client = cli
        state.bot_client = None
        state.MY_ID = None
        self.addCleanup(setattr, state, "client", None)

        async def run():
            return await cmdq.replay_chat("me")
        res = asyncio.run(run())
        self.assertEqual(res["executed"], 1, "刚发的指令直接补执行")
        self.assertEqual(res["parked"], 1, "两天前的写指令仍然拦")
        self.assertEqual(self.executed, ["/paw_plan 作者"])
        # 拦截不再是静默 ⏸：一条 TG 通知列出被拦命令与放行方式
        self.assertEqual(self._notify_mock.call_count, 1)
        notified = self._notify_mock.call_args[0][0]
        self.assertIn("/cmdq confirm", notified)
        self.assertIn("/pd", notified)

    def test_confirm_cmd_actually_executes(self):
        """/cmdq confirm 真正放行（2026-11-27 修复：confirm 再执行时再次
        撞上写操作拦截，状态原地打回 CONFIRM——闸门只进不出，人工确认
        永远放不了行，今早 4 条 /paw_plan 因此一直卡死）。"""
        runtime_db.record_cmd("me", 30, "/paw_plan 作者")
        row = runtime_db.get_cmd_status("me", 30)
        st = asyncio.run(cmdq.execute_ledger_row(row))
        self.assertEqual(st, runtime_db.CMD_CONFIRM, "回放先拦下来")
        self.assertEqual(self.executed, [], "未确认前不执行")
        parked = runtime_db.list_cmd_ledger(
            status=runtime_db.CMD_CONFIRM, limit=10)
        self.assertEqual(len(parked), 1)
        tid = parked[0]["id"]
        reply = asyncio.run(cmdq.confirm_cmd(str(tid)))
        self.assertIn("✅", reply)
        self.assertEqual(self.executed, ["/paw_plan 作者"],
                         "确认后必须真执行（而非原地再拦一次）")
        self.assertEqual(
            runtime_db.get_cmd_status("me", 30)["status"],
            runtime_db.CMD_SUCCESS)

    def test_msg_age_unknown_parks_safely(self):
        """无日期消息按陈旧处理（安全默认）；带年龄且新鲜 → 执行。"""
        runtime_db.record_cmd("me", 40, "/wnacg 123 作者")
        row = runtime_db.get_cmd_status("me", 40)
        st = asyncio.run(cmdq.execute_ledger_row(row, msg_age=None))
        self.assertEqual(st, runtime_db.CMD_CONFIRM, "未知年龄 = 拦截")
        runtime_db.record_cmd("me", 41, "/wnacg 124 作者")
        row = runtime_db.get_cmd_status("me", 41)
        st = asyncio.run(cmdq.execute_ledger_row(row, msg_age=30))
        self.assertEqual(st, runtime_db.CMD_SUCCESS, "30 秒前 = 现发指令")
        self.assertEqual(runtime_db.get_cmd_status("me", 40)["status"],
                         runtime_db.CMD_CONFIRM)


def _chat_key(chat):
    # cursor 存库时 chat 键：replay_chat 用原样 chat（"me" 或 int）
    return chat if not isinstance(chat, int) else int(chat)


class StatusReplyTest(_DbCase):
    def test_reply_shapes(self):
        runtime_db.record_cmd(1, 9, "/ok")
        runtime_db.finish_cmd(1, 9, runtime_db.CMD_SUCCESS)
        runtime_db.record_cmd(1, 10, "/bad")
        runtime_db.finish_cmd(1, 10, runtime_db.CMD_FAILED, error="HTTP 500")
        text = cmdq.status_reply("")
        self.assertIn("✅ 成功1", text)
        self.assertIn("❌ 失败1", text)
        self.assertIn("/bad", text)
        only = cmdq.status_reply("失败")
        self.assertIn("/bad", only)
        self.assertNotIn("/ok", only)
        self.assertIn("用法", cmdq.status_reply("不明参数"))


class LiveRecordTest(_DbCase):
    """在线入账：record_live 落账 RUNNING；handle_command wrapper 落终态。"""

    def test_record_live_idempotent(self):
        ev = cmdq.ReplayEvent(77, 300, "/paw")

        async def run():
            await cmdq.record_live(ev, "/paw")
            await cmdq.record_live(ev, "/paw")   # 幂等
        asyncio.run(run())
        self.assertEqual(runtime_db.get_cmd_status(77, 300)["status"],
                         runtime_db.CMD_RUNNING)

    def test_recover_stale_running(self):
        runtime_db.record_cmd(1, 1, "/x")
        runtime_db.finish_cmd(1, 1, runtime_db.CMD_RUNNING)
        self.assertEqual(cmdq.recover_stale_running(), 1)
        self.assertEqual(runtime_db.get_cmd_status(1, 1)["status"],
                         runtime_db.CMD_PENDING)


class CrossClientDedupeTest(_DbCase):
    """2026-11-30 owner 截图：同一指令在面板出现两行、状态还对不上。

    根因：bot 对话在 bot 客户端与主客户端是两套 message id（同一条
    /x @sadecedennis 实时记 103991、回放记 200971），UNIQUE(chat_id,
    msg_id) 挡不住；且 bot 实时入账用 MY_ID、回放用 BOT_ID，键也不同。
    修复：聊天键归一 + msg_date 去重 + 单条异常隔离 + 遗孤补执行。"""

    def setUp(self):
        super().setUp()
        self._mark = mock.patch.object(cmdq, "_mark", new=mock.AsyncMock())
        self._mark.start()
        self.addCleanup(self._mark.stop)
        self.executed = []

        async def fake_handle(event, cmd_text):
            self.executed.append(cmd_text)
            return True

        async def _setup():
            from tg_userbot import commands as _c
            self._h = mock.patch.object(_c, "handle_command",
                                        side_effect=fake_handle)
            self._h.start()
        asyncio.run(_setup())
        self.addCleanup(lambda: self._h.stop())
        for name, val in (("client", None), ("bot_client", None),
                          ("MY_ID", None), ("BOT_ID", None)):
            self.addCleanup(setattr, state, name, getattr(state, name))
            setattr(state, name, val)

    def test_same_message_date_dedupes_across_id_spaces(self):
        md = time.time() - 60
        self.assertTrue(runtime_db.record_cmd(
            8942353476, 103991, "/x @a", msg_date=md))
        self.assertFalse(runtime_db.record_cmd(
            8942353476, 200971, "/x @a", msg_date=md),
            "同一消息换 id 空间也必须判重")
        self.assertEqual(len(runtime_db.list_cmd_ledger()), 1)
        # 同文本但不同消息（日期不同）→ 正常入账
        self.assertTrue(runtime_db.record_cmd(
            8942353476, 200972, "/x @a", msg_date=md + 600))
        self.assertEqual(len(runtime_db.list_cmd_ledger()), 2)

    def test_live_bot_client_records_under_bot_id(self):
        bot = object()
        state.bot_client, state.MY_ID, state.BOT_ID = bot, 5452449426, 8942353476

        class _Ev:
            chat_id = 5452449426
            client = bot
            message = _Msg(103991, "/paw", date=None)

        asyncio.run(cmdq.record_live(_Ev(), "/paw"))
        self.assertEqual(
            runtime_db.get_cmd_status(8942353476, 103991)["status"],
            runtime_db.CMD_RUNNING, "实时入账必须归一到 BOT_ID（与回放同键）")
        self.assertIsNone(runtime_db.get_cmd_status(5452449426, 103991))

    def test_replay_skips_live_recorded_same_message(self):
        from datetime import datetime, timezone
        md = datetime.now(timezone.utc)
        runtime_db.record_cmd(8942353476, 103991, "/paw",
                              msg_date=md.timestamp())
        runtime_db.finish_cmd(8942353476, 103991, runtime_db.CMD_SUCCESS)
        state.client = _Cli([_Msg(200971, "/paw", date=md)])
        res = asyncio.run(cmdq.replay_chat(8942353476))
        self.assertEqual(res["found"], 1)
        self.assertEqual(self.executed, [], "同一消息不得回放重执行")
        self.assertEqual(len(runtime_db.list_cmd_ledger()), 1, "不得入第二行")

    def test_relay_replay_route_result_has_no_ok_attr(self):
        """🛰 回放曾用 res.ok（RouteResult 没这属性）AttributeError 中断
        整批，后续命令永远停在 PENDING。"""
        from tg_userbot import routing
        from datetime import datetime, timezone
        relay = "🛰 " + "a" * 32 + " https://x.com/i/status/1"
        state.client = _Cli([_Msg(200971, relay,
                                  date=datetime.now(timezone.utc))])
        decision = mock.Mock(handled=True, urls=(), kind="x")
        with mock.patch.object(routing, "classify", return_value=decision), \
             mock.patch.object(routing, "execute",
                               new=mock.AsyncMock(
                                   return_value=routing.RouteResult(
                                       kind="x", message="ok"))):
            res = asyncio.run(cmdq.replay_chat(8942353476))
        self.assertEqual(res["failed"], 0)
        self.assertEqual(
            runtime_db.get_cmd_status(8942353476, 200971)["status"],
            runtime_db.CMD_SUCCESS)

    # ── 🛰 中转回放：正文完整 + 幂等台账（2026-12-05）────────────────
    def _replay_relay(self, text, msg_id, decision=None, execute=None):
        """跑一次 🛰 中转回放。返回 (res, classify 收到的入参, execute)。"""
        from tg_userbot import routing
        from datetime import datetime, timezone
        state.client = _Cli([_Msg(msg_id, text,
                                  date=datetime.now(timezone.utc))])
        self.addCleanup(setattr, state, "client", None)
        seen = {}

        def fake_classify(body, allow=None, message=None):
            seen["body"], seen["message"] = body, message
            return decision if decision is not None else mock.Mock(
                handled=True, urls=(), kind="bili", text=body,
                message=message)

        ex = execute if execute is not None else mock.AsyncMock(
            return_value=routing.RouteResult(kind="bili", message="ok"))
        # 首次受理会补发回执通知——测试不触网
        from tg_userbot import notify as _notify
        with mock.patch.object(routing, "classify",
                               side_effect=fake_classify), \
             mock.patch.object(routing, "execute", new=ex), \
             mock.patch.object(_notify, "notify_user",
                               new=mock.AsyncMock()) as ntf:
            res = asyncio.run(cmdq.replay_chat(8942353476))
        seen["notify"] = [c.args[0] for c in ntf.await_args_list]
        return res, seen, ex

    def test_relay_replay_keeps_whole_body_after_request_id(self):
        """🛰 回放拆 request_id 只切第一段空格：「标题 + 链接」的正文必须
        完整进分类。曾 split(" ", 2) 只取 parts[1]，链接落在 parts[2]
        被丢——带标题的分享回放全是「未识别」（2026-12-05 日志 10/10），
        断连补漏形同虚设。首次受理 → 幂等台账落 DONE。"""
        rid = "b" * 32
        res, seen, ex = self._replay_relay(
            "🛰 " + rid + " 不准喊妈妈 https://b23.tv/jlST7uP", 200972)
        self.assertEqual(seen["body"], "不准喊妈妈 https://b23.tv/jlST7uP")
        ex.assert_awaited_once()
        self.assertEqual(res["executed"], 1)
        self.assertEqual(runtime_db.api_request_claim(rid)[0], "done")
        self.assertEqual(len(seen["notify"]), 1, "首次受理要补发回执")
        self.assertIn("分享直达已受理", seen["notify"][0])

    def test_relay_replay_passes_message_shim(self):
        """抖音/Instagram 路由要读 message.id / message.message——回放
        得给替身（id 用真实消息 id：与实时链路同键，处理中会被判重）。"""
        rid = "a" * 32
        _res, seen, _ex = self._replay_relay(
            "🛰 " + rid + " 标题 https://v.douyin.com/xxxx/", 200977)
        self.assertIsNotNone(seen["message"])
        self.assertEqual(seen["message"].id, 200977)
        self.assertEqual(seen["message"].message,
                         "标题 https://v.douyin.com/xxxx/")

    def test_relay_replay_skips_when_live_path_already_accepted(self):
        """实时链路已受理（幂等台账 DONE）→ 回放不得二次分流。"""
        rid = "c" * 32
        runtime_db.api_request_claim(rid)
        runtime_db.api_request_complete(rid, {"ok": True, "routed": "bili"})
        res, seen, ex = self._replay_relay(
            "🛰 " + rid + " 标题 https://b23.tv/xxxx", 200973)
        ex.assert_not_awaited()
        self.assertEqual(res["executed"], 1)
        self.assertEqual(seen["notify"], [], "实时已受理过，不再发回执")
        self.assertEqual(
            runtime_db.get_cmd_status(8942353476, 200973)["status"],
            runtime_db.CMD_SUCCESS)

    def test_relay_replay_waits_while_live_path_in_flight(self):
        """实时链路正在处理（PROCESSING）→ 留 PENDING 下轮再看，不抢跑。"""
        rid = "d" * 32
        runtime_db.api_request_claim(rid)
        res, _seen, ex = self._replay_relay(
            "🛰 " + rid + " 标题 https://b23.tv/yyyy", 200974)
        ex.assert_not_awaited()
        self.assertEqual((res["executed"], res["failed"]), (0, 0))
        self.assertEqual(
            runtime_db.get_cmd_status(8942353476, 200974)["status"],
            runtime_db.CMD_PENDING)

    def test_relay_replay_failure_releases_claim(self):
        """回放执行炸了/未识别 → 释放认领（同实时链路：失败结果不缓存），
        否则同一分享永远回放不了；单条异常照旧不连累整批。"""
        rid = "e" * 32
        res, _seen, _ex = self._replay_relay(
            "🛰 " + rid + " 标题 https://b23.tv/zzzz", 200975,
            execute=mock.AsyncMock(side_effect=RuntimeError("boom")))
        self.assertEqual(res["failed"], 1)
        self.assertEqual(runtime_db.api_request_claim(rid)[0], "new")
        self.assertEqual(
            runtime_db.get_cmd_status(8942353476, 200975)["status"],
            runtime_db.CMD_FAILED)
        rid2 = "f" * 32
        self._replay_relay(
            "🛰 " + rid2 + " 随便一段文字", 200976,
            decision=mock.Mock(handled=False, urls=(), kind="none"))
        self.assertEqual(runtime_db.api_request_claim(rid2)[0], "new",
                         "未识别的结果不缓存")

    def test_single_row_error_does_not_strand_batch(self):
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        state.client = _Cli([_Msg(10, "/stats", date=now),
                             _Msg(11, "/paw", date=now)])
        orig = cmdq.execute_ledger_row
        calls = []

        async def flaky(row, **kw):
            calls.append(row["cmd_text"])
            if len(calls) == 1:
                raise RuntimeError("boom")
            return await orig(row, **kw)

        with mock.patch.object(cmdq, "execute_ledger_row", side_effect=flaky):
            res = asyncio.run(cmdq.replay_chat(5452449426))
        self.assertEqual(res["failed"], 1)
        self.assertEqual(res["executed"], 1, "第一条炸掉不能连累第二条")
        self.assertEqual(runtime_db.get_cmd_status(5452449426, 10)["status"],
                         runtime_db.CMD_FAILED)
        self.assertEqual(runtime_db.get_cmd_status(5452449426, 11)["status"],
                         runtime_db.CMD_SUCCESS)

    def test_retry_stranded_heals_pending(self):
        runtime_db.record_cmd(1, 99, "/stats", now=time.time() - 3600)
        state.client = object()
        with mock.patch.object(
                cmdq, "execute_ledger_row",
                new=mock.AsyncMock(return_value=runtime_db.CMD_SUCCESS)) as m:
            n = asyncio.run(cmdq.retry_stranded())
        self.assertEqual(n, 1)
        m.assert_awaited_once()
        self.assertEqual(m.call_args.args[0]["msg_id"], 99)


class _StopEvent:
    def __init__(self, set_=False):
        self._s = set_

    def is_set(self):
        return self._s


class NetworkCancelTest(_DbCase):
    """2026-12-03 事故回归：断线时 Telethon 取消 pending future，CancelledError
    从 get_messages 穿出——它不是 Exception 子类，旧代码让 main() 直接退出、
    整个进程消失（日志无 SIGTERM 却有完整收尾）。必须以 STOP_EVENT 区分
    「真停服」与「网络层取消」。"""

    def setUp(self):
        super().setUp()
        self._mark = mock.patch.object(cmdq, "_mark", new=mock.AsyncMock())
        self._mark.start()
        self.addCleanup(self._mark.stop)
        for name in ("client", "MY_ID", "BOT_ID", "STOP_EVENT"):
            self.addCleanup(setattr, state, name, getattr(state, name, None))

    @staticmethod
    def _cancel_cli():
        class _Cli:
            async def get_messages(self, *a, **kw):
                raise asyncio.CancelledError()
        return _Cli()

    def test_network_cancel_skipped_when_not_stopping(self):
        state.client = self._cancel_cli()
        state.MY_ID, state.BOT_ID = 111, 222
        state.STOP_EVENT = _StopEvent(False)

        async def run():
            return await cmdq.replay_all()
        total, _fails = asyncio.run(run())
        self.assertEqual(total["scanned"], 0,
                         "网络层取消应逐聊天跳过，不得上抛")

    def test_stop_still_propagates_cancel(self):
        state.client = self._cancel_cli()
        state.MY_ID, state.BOT_ID = 111, 222
        state.STOP_EVENT = _StopEvent(True)

        async def run():
            return await cmdq.replay_all()
        with self.assertRaises(asyncio.CancelledError):
            asyncio.run(run())

    def test_stopping_helper(self):
        state.STOP_EVENT = _StopEvent(False)
        self.assertFalse(cmdq._stopping())
        state.STOP_EVENT = _StopEvent(True)
        self.assertTrue(cmdq._stopping())
        state.STOP_EVENT = None
        self.assertFalse(cmdq._stopping())


if __name__ == "__main__":
    unittest.main()
