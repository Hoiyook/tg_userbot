"""面板解压进度（2026-12-10）：running 时把「当前包 + 已用时间」写进 last。

前端零改动：`loadExtractState` 在 running 时本来就显示 ``d.last``。
"""
import asyncio
import json
import time
import unittest

from tg_userbot import api_server


class ExtractProgressTest(unittest.TestCase):
    def setUp(self):
        self._saved = dict(api_server._EXTRACT_STATE)
        api_server._EXTRACT_STATE.clear()
        api_server._EXTRACT_STATE.update(
            {"running": False, "rounds": [], "last": "", "started": 0,
             "progress": None})

    def tearDown(self):
        api_server._EXTRACT_STATE.clear()
        api_server._EXTRACT_STATE.update(self._saved)

    def test_progress_text(self):
        api_server._EXTRACT_STATE.update({
            "running": True,
            "progress": {"name": "24.01.rar", "index": 2, "total": 4,
                         "started": time.time() - 130},
        })
        txt = api_server._extract_progress_text()
        self.assertIn("24.01.rar", txt)
        self.assertIn("2/4", txt)
        self.assertIn("2分10秒", txt)

    def test_state_reports_progress_as_last(self):
        api_server._EXTRACT_STATE.update({
            "running": True,
            "progress": {"name": "a.rar", "index": 1, "total": 1,
                         "started": time.time()},
        })
        resp = asyncio.run(api_server.handle_extract_state(None))
        data = json.loads(resp.body)
        self.assertTrue(data["running"])
        self.assertIn("正在解压", data["last"])
        self.assertIn("a.rar", data["last"])

    def test_idle_keeps_last_result(self):
        api_server._EXTRACT_STATE.update({"running": False,
                                          "last": "成功 1 | 失败 0 | 跳过 0"})
        resp = asyncio.run(api_server.handle_extract_state(None))
        data = json.loads(resp.body)
        self.assertEqual(data["last"], "成功 1 | 失败 0 | 跳过 0")


if __name__ == "__main__":
    unittest.main()
