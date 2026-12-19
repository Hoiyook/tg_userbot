"""pd_dl（pixeldrain daemon 桥接）单元测试。

daemon 交互全部 mock（_daemon_api / urllib），绝不真发请求。覆盖：
- is_pd_command 命令识别（/pd /pdst /pdjobs /pdclean，含带参与误匹配）；
- command_reply：start 成功 / already_running / daemon 不可达提示 /
  /pdst 单任务与全部 / /pdclean / 未知子命令 / 裸 /pd 列任务；
- tag_of：/l/ /file/ /u/ 与非法输入；
- api_* 薄封装：透传与 OSError 收口成 ok=False。
跑法：
    .venv/bin/python -m unittest tests.test_pd_dl -v
"""
import sys
import os
import shutil
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from tg_userbot import config, pd_dl


class IsPdCommandTest(unittest.TestCase):
    def test_matches(self):
        for c in ('/pd', '/pd https://pixeldrain.com/l/abc',
                  '/pdst', '/pdst pd-abc', '/pdjobs', '/pdclean https://x'):
            self.assertTrue(pd_dl.is_pd_command(c), c)

    def test_rejects_lookalikes_and_others(self):
        for c in ('/pdxxx', '/pdst2 x', '/pdz', '/stats', '', None):
            self.assertFalse(pd_dl.is_pd_command(c), repr(c))


class TagOfTest(unittest.TestCase):
    def test_list_and_file(self):
        self.assertEqual(pd_dl.tag_of('https://pixeldrain.com/l/AbCd1234'),
                         'pd-AbCd1234')
        self.assertEqual(pd_dl.tag_of('https://pixeldrain.com/l/abc?download'),
                         'pd-abc')
        self.assertEqual(pd_dl.tag_of('https://pixeldrain.com/file/XyZ12'),
                         'pd-f-XyZ12')
        self.assertEqual(pd_dl.tag_of('https://pixeldrain.com/u/GSUS7nsN'),
                         'pd-f-GSUS7nsN')
        self.assertEqual(pd_dl.tag_of('https://pixeldrain.com/u/xYz99/张三'),
                         'pd-f-xYz99')

    def test_garbage(self):
        self.assertEqual(pd_dl.tag_of('https://example.com/x'), '')


class PdTagCleanTest(unittest.TestCase):
    """裸 tag 清理（2026-12-15）：忘了链接时直接发 pd-f-i63PDdZL 也能清。"""

    def test_is_pd_tag(self):
        for t in ('pd-f-i63PDdZL', 'pd-AbCd1234', 'pd-misc-1a2b3c4d'):
            self.assertTrue(pd_dl.is_pd_tag(t), t)
        for t in ('pd-', 'pd-f-', 'pdx', 'https://pixeldrain.com/l/abc',
                  'pd-f-abc def', 'hello', '', None):
            self.assertFalse(pd_dl.is_pd_tag(t), repr(t))

    def test_clean_reply_with_tag(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'ok': True}) as m:
            out = pd_dl.clean_reply('pd-f-i63PDdZL')
        self.assertIn('已清理', out)
        self.assertIn('pd-f-i63PDdZL', out)
        self.assertEqual(m.call_args.args[2], {'tag': 'pd-f-i63PDdZL'})

    def test_clean_reply_with_link(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'ok': True}) as m:
            out = pd_dl.clean_reply('https://pixeldrain.com/l/AbCd1234')
        self.assertIn('已清理', out)
        self.assertEqual(m.call_args.args[2], {'tag': 'pd-AbCd1234'})

    def test_clean_reply_unrecognized(self):
        out = pd_dl.clean_reply('随便什么')
        self.assertIn('❌', out)

    def test_api_clean_accepts_tag(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'ok': True}) as m:
            d = pd_dl.api_clean('pd-f-i63PDdZL')
        self.assertTrue(d.get('ok'))
        self.assertEqual(m.call_args.args[2], {'tag': 'pd-f-i63PDdZL'})


class CommandReplyTest(unittest.IsolatedAsyncioTestCase):
    async def test_pdclean_accepts_bare_tag(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'ok': True}) as m:
            out = await pd_dl.command_reply('/pdclean pd-f-i63PDdZL')
        self.assertIn('已清理', out)
        self.assertEqual(m.call_args.args[2], {'tag': 'pd-f-i63PDdZL'})

    async def test_start_success(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'started',
                                             'tag': 'pd-abc', 'pid': 1,
                                             'dest': '/tmp/x'}):
            out = await pd_dl.command_reply('/pd https://pixeldrain.com/l/abc')
        self.assertIn('已开始下载', out)
        self.assertIn('pd-abc', out)

    async def test_start_with_dest_passes_dest(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'started',
                                             'tag': 'pd-abc'}) as m:
            await pd_dl.command_reply(
                '/pd https://pixeldrain.com/l/abc /Volumes/V1/dest')
        body = m.call_args[0][2]
        self.assertEqual(body['dest'], '/Volumes/V1/dest')

    async def test_start_relative_dest_joins_root(self):
        """/pd 链接 一级/二级（2026-12-01 owner）：相对目录拼到下载根下，
        绝对路径维持透传；回复里回显真实落盘目录。"""
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'started',
                                             'tag': 'pd-abc'}) as m:
            out = await pd_dl.command_reply(
                '/pd https://pixeldrain.com/l/abc 电影/2024')
        body = m.call_args[0][2]
        self.assertEqual(body['dest'],
                         config.PD_DOWNLOAD_ROOT + '/电影/2024')
        self.assertIn('目录: ' + config.PD_DOWNLOAD_ROOT + '/电影/2024', out)
        # 绝对路径原样（历史行为）
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'started',
                                             'tag': 'pd-abc'}) as m2:
            await pd_dl.command_reply(
                '/pd https://pixeldrain.com/l/abc /Volumes/V1/别处')
        self.assertEqual(m2.call_args[0][2]['dest'], '/Volumes/V1/别处')

    async def test_dest_with_newline_rejected(self):
        """2026-12-04：消息带换行 → 建出名字带换行的目录，文件对不上账。"""
        with mock.patch.object(pd_dl, '_daemon_api') as m:
            out = await pd_dl.command_reply(
                '/pd https://pixeldrain.com/l/abc RedgectX\n/25.11')
        m.assert_not_called()
        self.assertIn('控制字符', out)

    async def test_absolute_dest_outside_volumes_rejected(self):
        """/RedgectX 这种根路径建不出目录，任务会空转（12-04 实测）。"""
        with mock.patch.object(pd_dl, '_daemon_api') as m:
            out = await pd_dl.command_reply(
                '/pd https://pixeldrain.com/l/abc /RedgectX/25.11/3')
        m.assert_not_called()
        self.assertIn('/Volumes', out)

    async def test_start_dest_traversal_rejected(self):
        with mock.patch.object(pd_dl, '_daemon_api') as m:
            out = await pd_dl.command_reply(
                '/pd https://pixeldrain.com/l/abc ../逃出去')
        m.assert_not_called()
        self.assertIn('..', out)
        self.assertIn('越出下载根', out)

    async def test_api_start_resolves_relative_dest(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'started'}) as m:
            pd_dl.api_start('https://pixeldrain.com/l/abc', 'a/b')
        self.assertEqual(m.call_args[0][2]['dest'],
                         config.PD_DOWNLOAD_ROOT + '/a/b')
        with mock.patch.object(pd_dl, '_daemon_api') as m2:
            d = pd_dl.api_start('https://pixeldrain.com/l/abc', '../x')
        self.assertFalse(d['ok'])
        self.assertIn('越出下载根', d['error'])
        m2.assert_not_called()

    async def test_start_already_running(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'already_running',
                                             'tag': 'pd-abc', 'dest': '/d'}):
            out = await pd_dl.command_reply('/pd https://pixeldrain.com/l/abc')
        self.assertIn('已在下载中', out)

    async def test_bare_pd_lists_jobs(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'jobs': {'pd-abc': {
                                   'alive': True, 'dest': '/d',
                                   'started': 'x'}}}):
            out = await pd_dl.command_reply('/pd')
        self.assertIn('pixeldrain 任务', out)
        self.assertIn('pd-abc', out)

    async def test_daemon_down_hint(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               side_effect=OSError('refused')):
            out = await pd_dl.command_reply('/pd https://pixeldrain.com/l/abc')
        self.assertIn('pd_daemon 不可达', out)

    async def test_pdst_single_tag(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'alive': False, 'dest': '/d',
                                             'ok_files': 3,
                                             'log_tail': 'line1\nline2\nline3\nline4'}):
            out = await pd_dl.command_reply('/pdst pd-abc')
        self.assertIn('pd-abc', out)
        self.assertIn('已结束', out)
        self.assertIn('3 个', out)

    async def test_pdclean(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'ok': True, 'cleaned': 'pd-abc'}):
            out = await pd_dl.command_reply(
                '/pdclean https://pixeldrain.com/l/abc')
        self.assertIn('已清理', out)

    async def test_unknown_subcommand(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={}):
            out = await pd_dl.command_reply('/pd_nope x')
        self.assertIn('未知子命令', out)


class ApiWrappersTest(unittest.TestCase):
    def test_api_start_passthrough(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'started'}):
            d = pd_dl.api_start('https://pixeldrain.com/l/abc')
        self.assertTrue(d['ok'])
        self.assertEqual(d['status'], 'started')

    def test_api_status_oserror(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               side_effect=OSError('down')):
            d = pd_dl.api_status('pd-abc')
        self.assertFalse(d['ok'])
        self.assertIn('pd_daemon 不可达', d['error'])

    def test_api_jobs_and_clean(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'jobs': {}}):
            self.assertTrue(pd_dl.api_jobs()['ok'])
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'ok': True}):
            self.assertTrue(pd_dl.api_clean('https://pixeldrain.com/l/abc')['ok'])


if __name__ == '__main__':
    unittest.main()


class LocalProgressTest(unittest.TestCase):
    """直链任务本地进度（2026-11-29 owner）：运行中任务此前只有"运行中"
    三个字。进度数据全部本地可得——~/.pd_state 清单 + dest .ok 计数。"""

    def setUp(self):
        self.d = tempfile.mkdtemp(prefix="pd_prog_")
        self.addCleanup(shutil.rmtree, self.d, ignore_errors=True)
        self.state_dir = os.path.join(self.d, ".pd_state")
        os.makedirs(self.state_dir)
        self.dest = os.path.join(self.d, "dest")
        os.makedirs(self.dest)
        # 清单：3 个文件 100+200+300 字节
        with open(os.path.join(self.state_dir, "pd-TEST.tsv"), "w") as f:
            f.write("id1\ta.rar\t100\tsha1\n")
            f.write("id2\tb.rar\t200\tsha2\n")
            f.write("id3\tc.rar\t300\tsha3\n")
        with open(os.path.join(self.state_dir, "pd-TEST.dest"), "w") as f:
            f.write(self.dest)

    def _progress(self):
        with mock.patch.object(pd_dl, "_state_dir",
                               return_value=self.state_dir):
            return pd_dl._local_progress("pd-TEST")

    def test_no_ok_means_zero(self):
        p = self._progress()
        self.assertEqual(p["total_files"], 3)
        self.assertEqual(p["done_files"], 0)
        self.assertEqual(p["pct"], 0)
        self.assertEqual(p["current"], "a.rar")

    def test_ok_counts_files_and_bytes(self):
        for n in ("a.rar", "b.rar"):
            open(os.path.join(self.dest, n + ".ok"), "w").close()
        p = self._progress()
        self.assertEqual(p["done_files"], 2)
        self.assertEqual(p["done_bytes"], 300)
        self.assertEqual(p["pct"], 50.0)
        self.assertEqual(p["current"], "c.rar", "第一个没 .ok 的行")

    def test_all_done_active_false(self):
        for n in ("a.rar", "b.rar", "c.rar"):
            open(os.path.join(self.dest, n + ".ok"), "w").close()
        p = self._progress()
        self.assertEqual(p["done_files"], 3)
        self.assertFalse(p["active"])

    def test_missing_state_returns_none(self):
        with mock.patch.object(pd_dl, "_state_dir",
                               return_value=self.state_dir):
            self.assertIsNone(pd_dl._local_progress("pd-NOPE"))

    def test_partial_blocks_count_toward_bytes(self):
        """正在拉的分块计入字节进度（2026-12-06）。

        此前只认 .ok，几十 GB 的任务在面板上长时间显示 0%，用户以为卡死
        （实测 4 小时里已下 200MB 仍显示 0.0/80.0GB）。.part-NN 就在目标
        目录里，累加即真实进度。"""
        with open(os.path.join(self.dest, "a.rar.part-00"), "wb") as f:
            f.write(b"x" * 60)
        p = self._progress()
        self.assertEqual(p["done_files"], 0)
        self.assertEqual(p["done_bytes"], 60)
        self.assertEqual(p["pct"], 10.0)   # 60 / 600

    def test_partial_blocks_use_asset_name_rule(self):
        """清单里带空格的名字，分块名是 GitHub 净化过的（空格→点）——
        按清单原名找 .part 会漏计。"""
        with open(os.path.join(self.state_dir, "pd-TEST.tsv"), "a") as f:
            f.write("id4\td e.rar\t100\tsha4\n")
        with open(os.path.join(self.dest, "d.e.rar.part-00"), "wb") as f:
            f.write(b"y" * 40)
        p = self._progress()
        self.assertEqual(p["done_bytes"], 40, "d.e.rar.part-00 应计 40 字节")

    def test_done_bytes_never_exceed_total(self):
        """分块累加 + .ok 可能重复计（.ok 存在时文件也在）——封顶到总量。"""
        with open(os.path.join(self.dest, "a.rar"), "wb") as f:
            f.write(b"x" * 100)
        open(os.path.join(self.dest, "a.rar.ok"), "w").close()
        with open(os.path.join(self.dest, "a.rar.part-00"), "wb") as f:
            f.write(b"x" * 100)   # 陈旧残留分块
        p = self._progress()
        self.assertEqual(p["done_bytes"], 100)
        self.assertLessEqual(p["done_bytes"], p["total_bytes"])

    def test_missing_dest_returns_none(self):
        with open(os.path.join(self.state_dir, "pd-TEST.dest"), "w") as f:
            f.write(os.path.join(self.d, "gone"))
        self.assertIsNone(self._progress())

    def test_api_jobs_enriches_progress(self):
        daemon = {"jobs": {"pd-TEST": {"alive": True, "dest": self.dest}}}
        with mock.patch.object(pd_dl, "_daemon_api",
                               return_value=daemon), (
             mock.patch.object(pd_dl, "_state_dir",
                               return_value=self.state_dir)
        ):
            d = pd_dl.api_jobs()
        p = d["jobs"]["pd-TEST"]["progress"]
        self.assertEqual(p["total_files"], 3, "api_jobs 必须带上本地进度")
        self.assertEqual(p["dest"], self.dest)


class CancelTest(unittest.TestCase):
    """取消 = 标 done（巡检不再复活）+ 杀进程 + 清中转（2026-11-30）。
    此前只杀进程不标 done，巡检 5 分钟内把它当"意外退出"复活。"""

    def test_cancel_calls_daemon_then_clean(self):
        calls = []

        def fake_daemon(method, path, body=None, timeout=8):
            calls.append((method, path))
            if path == "/cancel":
                return {"ok": True, "cancelled": "pd-TEST"}
            if path == "/clean":
                return {"ok": True, "cleaned": "pd-TEST"}
            return {}

        with mock.patch.object(pd_dl, "_daemon_api",
                               side_effect=fake_daemon):
            d = pd_dl.api_cancel("https://pixeldrain.com/l/TEST")
        self.assertTrue(d["ok"])
        self.assertEqual(d["cancel"]["cancelled"], "pd-TEST")
        self.assertIn("/clean", [c[1] for c in calls],
                      "取消后必须跟一次中转清理")

    def test_cancel_with_bare_tag_or_wrong_link_prefix(self):
        """面板旧 JS 把 tag 拼成 /l/pd-xxx（503 实测）→ 归一成 tag 再调 daemon。"""
        bodies = []

        def fake_daemon(method, path, body=None, timeout=8):
            bodies.append((path, body))
            if path == "/cancel":
                return {"ok": True, "cancelled": "pd-ZLovwoNW"}
            return {"ok": True, "cleaned": "pd-ZLovwoNW"}

        with mock.patch.object(pd_dl, "_daemon_api", side_effect=fake_daemon):
            d1 = pd_dl.api_cancel("https://pixeldrain.com/l/pd-ZLovwoNW")
            d2 = pd_dl.api_cancel("pd-ZLovwoNW")
            d3 = pd_dl.api_cancel("https://pixeldrain.com/l/ZLovwoNW")
        self.assertTrue(d1["ok"])
        self.assertTrue(d2["ok"])
        self.assertTrue(d3["ok"])
        self.assertEqual(bodies[0], ("/cancel", {"tag": "pd-ZLovwoNW"}))
        self.assertEqual(bodies[1], ("/clean", {"tag": "pd-ZLovwoNW"}))
        self.assertEqual(bodies[2], ("/cancel", {"tag": "pd-ZLovwoNW"}))
        self.assertEqual(bodies[3], ("/clean", {"tag": "pd-ZLovwoNW"}))
        self.assertEqual(bodies[4], ("/cancel",
                         {"link": "https://pixeldrain.com/l/ZLovwoNW"}))

    def test_daemon_down_reports(self):
        with mock.patch.object(pd_dl, "_daemon_api",
                               side_effect=OSError("refused")):
            d = pd_dl.api_cancel("https://pixeldrain.com/l/TEST")
        self.assertFalse(d["ok"])
        self.assertIn("不可达", d["error"])

    def test_daemon_http_error_not_reported_as_unreachable(self):
        """daemon 可达但拒绝（HTTP 4xx，如老进程没有 /cancel 路由）
        必须报"拒绝"而不是"不可达"——2026-12-01 owner 点 ✕ 被这条
        误导。且 clean 失败不得掩盖"已取消成功"。"""
        with mock.patch.object(pd_dl, "_daemon_api", side_effect=[
                pd_dl.DaemonError("daemon 返回 HTTP 404：unknown"),
                {"ok": True, "cleaned": "pd-TEST"}]):
            d = pd_dl.api_cancel("https://pixeldrain.com/l/TEST")
        self.assertFalse(d["ok"])
        self.assertIn("拒绝", d["error"])
        self.assertNotIn("不可达", d["error"])

    def test_clean_failure_does_not_mask_cancel_ok(self):
        with mock.patch.object(pd_dl, "_daemon_api", side_effect=[
                {"ok": True, "cancelled": "pd-TEST"},
                OSError("daemon 中途死了")]):
            d = pd_dl.api_cancel("https://pixeldrain.com/l/TEST")
        self.assertTrue(d["ok"], "取消成功就是成功")
        self.assertFalse(d["clean"]["ok"])
