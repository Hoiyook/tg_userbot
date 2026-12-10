"""文件页脚本执行（2026-12-10）：只允许 DATA_ROOT/script 下的 .sh/.command。

面板是 0.0.0.0 上的 HTTP 服务；把「执行数据盘上的任意文件」开成 API 等于
给任何能写数据盘的东西（下载内容、解压产物、CD2 同步）一个后门。这里
把可执行区收死在专用脚本目录，路径 realpath 校验防符号链接/.. 逃逸。
"""
import os
import tempfile
import unittest
from unittest import mock

from tg_userbot import api_server
from tg_userbot import config


class FsExecAllowTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="fs_exec_")
        self._p = mock.patch.object(config, "DATA_ROOT", self.tmp)
        self._p.start()
        self.addCleanup(self._p.stop)
        os.makedirs(os.path.join(self.tmp, "script"), exist_ok=True)
        os.makedirs(os.path.join(self.tmp, "downloads"), exist_ok=True)

    def test_allows_script_dir(self):
        p = os.path.join(self.tmp, "script", "清理.command")
        open(p, "w").write("#!/bin/bash\necho hi\n")
        self.assertTrue(api_server._fs_exec_allowed(p))

    def test_rejects_outside_script_dir(self):
        p = os.path.join(self.tmp, "downloads", "evil.sh")
        self.assertFalse(api_server._fs_exec_allowed(p))

    def test_rejects_wrong_suffix(self):
        p = os.path.join(self.tmp, "script", "notes.txt")
        self.assertFalse(api_server._fs_exec_allowed(p))

    def test_rejects_traversal(self):
        p = os.path.join(self.tmp, "script", "..", "downloads", "evil.sh")
        self.assertFalse(api_server._fs_exec_allowed(p))

    def test_rejects_symlink_escape(self):
        outside = os.path.join(self.tmp, "downloads", "real.sh")
        open(outside, "w").write("#!/bin/bash\necho hi\n")
        link = os.path.join(self.tmp, "script", "link.sh")
        os.symlink(outside, link)
        self.assertFalse(api_server._fs_exec_allowed(link))


class FsExecRunTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="fs_exec_run_")
        self._p = mock.patch.object(config, "DATA_ROOT", self.tmp)
        self._p.start()
        self.addCleanup(self._p.stop)
        os.makedirs(os.path.join(self.tmp, "script"), exist_ok=True)
        self._saved = dict(api_server._FS_OP)
        api_server._FS_OP.clear()
        api_server._FS_OP.update({"running": False, "msg": "", "error": ""})

    def tearDown(self):
        api_server._FS_OP.clear()
        api_server._FS_OP.update(self._saved)

    def test_runs_script_and_captures_output(self):
        p = os.path.join(self.tmp, "script", "hello.command")
        open(p, "w").write("#!/bin/bash\necho 你好\necho 第二行\n")
        api_server._fs_exec_blocking(p)
        op = api_server._FS_OP
        self.assertFalse(op["running"])
        self.assertIn("你好", op.get("output") or "")
        self.assertIn("退出码 0", op.get("msg") or "")

    def test_nonzero_exit_reports_error(self):
        p = os.path.join(self.tmp, "script", "bad.sh")
        open(p, "w").write("#!/bin/bash\necho boom\nexit 3\n")
        api_server._fs_exec_blocking(p)
        op = api_server._FS_OP
        self.assertIn("退出码 3", op.get("msg") or "")
        self.assertIn("boom", op.get("output") or "")


if __name__ == "__main__":
    unittest.main()
