"""指令审计（2026-11-29 owner）单元测试：配置/回复捕获/后续通知关联/
面板入账/审计视图。跑法：
    .venv/bin/python -m unittest tests.test_cmd_audit -v
"""
import asyncio
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import conftest as _btn_shim  # noqa: F401,E402

_TMP = tempfile.mkdtemp(prefix="tg_userbot_cmd_audit_test_")
os.environ.setdefault("TG_SAVE_FOLDER", _TMP)

from tg_userbot import cmdq, config, runtime_db, state  # noqa: F402


class _DbCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="audit_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        runtime_db.cmd_audit_rules_set = None  # 占位防误用（无 setter 语义）

    def _seed(self, cmd="/paw_plan Rat_Huang", status="SUCCESS"):
        runtime_db.record_cmd(8942353476, 100, cmd)
        runtime_db.finish_cmd(8942353476, 100, runtime_db.CMD_SUCCESS
                              if status == "SUCCESS" else
                              runtime_db.CMD_FAILED)
        return (8942353476, 100)


class AuditRulesTest(_DbCase):
    def test_add_remove_cycle(self):
        runtime_db.cmd_audit_rules_add("/paw_plan")
        runtime_db.cmd_audit_rules_add("pd")
        self.assertEqual(runtime_db.cmd_audit_rules(), ["paw_plan", "pd"])
        runtime_db.cmd_audit_rules_add("/paw_plan")   # 去重
        self.assertEqual(len(runtime_db.cmd_audit_rules()), 2)
        runtime_db.cmd_audit_rules_remove("pd")
        self.assertEqual(runtime_db.cmd_audit_rules(), ["paw_plan"])

    def test_empty_rules_audit_view_empty(self):
        self.assertEqual(runtime_db.list_cmd_audit(limit=50), [])


class AuditViewTest(_DbCase):
    def setUp(self):
        super().setUp()
        runtime_db.cmd_audit_rules_add("paw_plan")

    def test_matching_row_shown_with_reply(self):
        chat, msg = self._seed("/paw_plan Rat_Huang")
        runtime_db.append_cmd_reply(chat, msg, "🐾 开始扫描 Rat_Huang")
        rows = runtime_db.list_cmd_audit(limit=10)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["status"], "SUCCESS")
        self.assertIn("开始扫描", rows[0]["reply_text"])

    def test_non_configured_not_shown(self):
        runtime_db.record_cmd(8942353476, 101, "/115x 3")
        runtime_db.finish_cmd(8942353476, 101, runtime_db.CMD_SUCCESS)
        self.assertEqual(runtime_db.list_cmd_audit(limit=10), [],
                         "未配置指令不得进审计表")

    def test_pending_shows_as_unhandled(self):
        runtime_db.record_cmd(8942353476, 102, "/paw_plan 延迟")
        rows = runtime_db.list_cmd_audit(limit=10)
        self.assertEqual(rows[0]["status"], "PENDING")


class FollowupAttachTest(_DbCase):
    def setUp(self):
        super().setUp()
        runtime_db.cmd_audit_rules_add("paw_plan")

    def test_notification_with_keyword_attaches(self):
        chat, msg = self._seed("/paw_plan Rat_Huang")
        n = runtime_db.audit_attach_followup(
            "🐾 Pawchive 扫描完成：Rat_Huang，新增 2 帖")
        self.assertEqual(n, 1)
        rows = runtime_db.list_cmd_audit(limit=10)
        self.assertIn("后续通知", rows[0]["reply_text"])
        self.assertIn("Rat_Huang", rows[0]["reply_text"])

    def test_notification_without_keyword_skipped(self):
        self._seed("/paw_plan Rat_Huang")
        n = runtime_db.audit_attach_followup("📦 wnacg 任务完成：某本子")
        self.assertEqual(n, 0)

    def test_unconfigured_command_not_attached(self):
        runtime_db.record_cmd(8942353476, 103, "/115x 3")
        runtime_db.finish_cmd(8942353476, 103, runtime_db.CMD_SUCCESS)
        n = runtime_db.audit_attach_followup("任务完成：115x 3 已处理")
        self.assertEqual(n, 0)

    def test_ttl_expiry_skipped(self):
        runtime_db.record_cmd(8942353476, 104, "/paw_plan Rat_Huang")
        # 把 received_at 拨回 25h 前
        conn_row = runtime_db.get_cmd_status(8942353476, 104)
        runtime_db.finish_cmd(8942353476, 104, runtime_db.CMD_SUCCESS)
        import sqlite3 as _s3
        with runtime_db._conn() as conn:
            conn.execute("UPDATE cmd_ledger SET received_at=? "
                         "WHERE chat_id=? AND msg_id=?",
                         (int(__import__("time").time()) - 25 * 3600,
                          8942353476, 104))
            conn.commit()
        n = runtime_db.audit_attach_followup("扫描完成：Rat_Huang")
        self.assertEqual(n, 0, "TTL 过期不关联")

    def test_reply_cap(self):
        chat, msg = self._seed("/paw_plan Rat_Huang")
        for i in range(20):
            runtime_db.append_cmd_reply(chat, msg, "x" * 200)
        rows = runtime_db.list_cmd_audit(limit=10)
        self.assertLessEqual(len(rows[0]["reply_text"]), 2100)


class ReplyWrapTest(_DbCase):
    def test_wrap_only_for_configured(self):
        runtime_db.cmd_audit_rules_add("paw_plan")
        ev = mock.MagicMock()
        ev.message.id = 7
        ev.chat_id = 8942353476
        wrapped = cmdq.audit_reply_wrap(ev, "/paw_plan Rat_Huang")
        self.assertIsNot(wrapped, ev, "命中配置必须返回捕获代理")
        bare = cmdq.audit_reply_wrap(ev, "/stats")
        self.assertIs(bare, ev, "未配置命令零开销直通")

    def test_proxy_captures_reply(self):
        runtime_db.cmd_audit_rules_add("paw_plan")
        ev = mock.MagicMock()
        ev.message.id = 8
        ev.chat_id = 8942353476
        ev.reply = mock.AsyncMock(return_value="sent")
        # 台账行必须先入账（reply 捕获是 append 到已存在的行）
        runtime_db.record_cmd(8942353476, 8, "/paw_plan Rat_Huang")
        wrapped = cmdq.audit_reply_wrap(ev, "/paw_plan Rat_Huang")
        out = asyncio.run(wrapped.reply("🐾 开始扫描"))
        self.assertEqual(out, "sent")
        rows = runtime_db.list_cmd_audit(limit=10)
        self.assertIn("开始扫描", rows[0]["reply_text"])


class PanelAuditTest(_DbCase):
    def test_record_and_view(self):
        runtime_db.cmd_audit_rules_add("sql")
        runtime_db.record_panel_audit("/sql SELECT 1", "📋 SQL\n1", "SUCCESS")
        runtime_db.record_panel_audit("/sql SELECT 2", "📋 SQL\n2", "SUCCESS")
        rows = runtime_db.list_cmd_audit(limit=10)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["cmd_text"], "/sql SELECT 2")
        self.assertIn("📋 SQL", rows[0]["reply_text"])


if __name__ == "__main__":
    unittest.main()
