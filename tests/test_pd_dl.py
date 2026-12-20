"""pd_dl（pixeldrain daemon 桥接）单元测试。

daemon 交互全部 mock（_daemon_api / urllib），绝不真发请求。覆盖：
- is_pd_command 命令识别（/pd /pdst /pdjobs /pdclean，含带参与误匹配）；
- command_reply：start 成功 / already_running / daemon 不可达提示 /
  /pdst 单任务与全部 / /pdclean / 未知子命令 / 裸 /pd 列任务；
- tag_of：/l/ /file/ /u/ 与非法输入；
- 合集里选文件（#item=下标）：链接原样送达 daemon、回执显示文件名/大小/tag、
  daemon 拒绝时报原因、#item 链接禁止 /pdclean；
- api_* 薄封装：透传与 OSError 收口成 ok=False。
跑法：
    .venv/bin/python -m unittest tests.test_pd_dl -v
"""
import asyncio
import io
import json
import sys
import os
import shutil
import tempfile
import unittest
import urllib.error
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


class ItemLinkTest(unittest.IsolatedAsyncioTestCase):
    """合集里选文件（/l/<合集ID>#item=下标，2026-12-20）。

    下标换算成文件 ID 在 daemon /start 里做（经代理查清单）；这里只管：
    链接原样送达 daemon、回执把 daemon 解析出的文件名 / 大小 / 任务 tag
    摆出来、daemon 拒绝时（下标越界等）报原因而不是抛异常。"""

    LINK = 'https://pixeldrain.com/l/gUFTUB4j#item=15'
    ITEM = {'item': 15, 'id': 'H389KTgs', 'name': '2026-05-#28.5.part2.rar',
            'size': 2608008828, 'tag': 'pd-f-H389KTgs',
            'dest': '/Volumes/V1/pixeldrain/tthanabi/26.1-26.5',
            'status': 'started'}
    ITEM2 = {'item': 14, 'id': 'HCcJrNMy', 'name': '2026-05-#28.5.part1.rar',
             'size': 4294967296, 'tag': 'pd-f-HCcJrNMy',
             'dest': '/Volumes/V1/pixeldrain/tthanabi/26.1-26.5',
             'status': 'queued'}

    def _resp(self, *resolved):
        total = sum(r['size'] for r in resolved)
        return {'status': 'items', 'tag': resolved[0]['tag'],
                'tags': [r['tag'] for r in resolved],
                'list_title': 'TTHanabi 2601~2605 (18 files)',
                'count': len(resolved), 'total_size': total,
                'resolved': list(resolved)}

    async def test_link_and_dest_reach_daemon_intact(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value=self._resp(self.ITEM)) as m:
            out = await pd_dl.command_reply(
                '/pd ' + self.LINK + ' tthanabi/26.1-26.5')
        body = m.call_args[0][2]
        self.assertEqual(body['link'], self.LINK, '#item= 片段必须原样送达 daemon')
        self.assertEqual(body['dest'],
                         config.PD_DOWNLOAD_ROOT + '/tthanabi/26.1-26.5')

    async def test_single_item_receipt_shows_file_name_size_tag(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value=self._resp(self.ITEM)):
            out = await pd_dl.command_reply('/pd ' + self.LINK)
        self.assertIn('#15', out)                        # 回显选中下标
        self.assertIn('2026-05-#28.5.part2.rar', out)    # 下标换算出的文件名
        self.assertIn('2.43GB', out)
        self.assertIn('TTHanabi 2601~2605', out)         # 来自哪个合集
        self.assertIn('已开始', out)
        self.assertIn('pd-f-H389KTgs', out)
        self.assertIn('目录: /Volumes/V1/pixeldrain/tthanabi/26.1-26.5', out)
        self.assertIn('/pdst pd-f-H389KTgs', out)

    async def test_multi_select_receipt_lists_every_file(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value=self._resp(self.ITEM2, self.ITEM)):
            out = await pd_dl.command_reply(
                '/pd https://pixeldrain.com/l/gUFTUB4j#item=14,15 x')
        self.assertIn('2 个文件', out)
        self.assertIn('6.43GB', out)
        self.assertIn('2026-05-#28.5.part1.rar', out)
        self.assertIn('2026-05-#28.5.part2.rar', out)
        self.assertIn('排队', out)                       # item 14 超出并发 → 排队
        self.assertIn('pd-f-HCcJrNMy', out)
        self.assertIn('pd-f-H389KTgs', out)
        # 多个任务没法用一个 /pdst 概括 → 给裸命令（看全部）
        self.assertIn('/pdst', out)
        self.assertNotIn('/pdst pd-f-', out)

    async def test_daemon_rejection_is_reported_not_raised(self):
        """下标越界 / 合集失效 / 代理不通：daemon 回 400，必须把原因告诉
        用户，而不是让命令处理炸掉（此前 DaemonError 一路裸抛）。"""
        err = pd_dl.DaemonError(
            'daemon 返回 HTTP 400：#item=99 超出范围：合集共 18 个文件（下标 0~17）')
        err.detail = '#item=99 超出范围：合集共 18 个文件（下标 0~17）'
        with mock.patch.object(pd_dl, '_daemon_api', side_effect=err):
            out = await pd_dl.command_reply('/pd ' + self.LINK)
        self.assertIn('❌', out)
        self.assertIn('超出范围', out)
        self.assertIn('0~17', out)
        self.assertNotIn('HTTP 400', out)               # 给人看原因，不给人看协议细节

    async def test_plain_bad_link_rejection_reported_too(self):
        err = pd_dl.DaemonError('daemon 返回 HTTP 400：需要 pixeldrain 链接')
        err.detail = '需要 pixeldrain 链接'
        with mock.patch.object(pd_dl, '_daemon_api', side_effect=err):
            out = await pd_dl.command_reply('/pd 随便什么')
        self.assertIn('❌', out)
        self.assertIn('需要 pixeldrain 链接', out)

    async def test_item_start_allows_time_for_list_lookup(self):
        """daemon 要先经代理查一次清单才能换算下标——默认 8 秒偏紧。"""
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value=self._resp(self.ITEM)) as m:
            await pd_dl.command_reply('/pd ' + self.LINK)
        self.assertEqual(m.call_args.kwargs.get('timeout'), 30)
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'status': 'started', 'tag': 'pd-x'}) as m:
            await pd_dl.command_reply('/pd https://pixeldrain.com/l/abc')
        self.assertNotIn('timeout', m.call_args.kwargs, '普通链接维持默认超时')

    def test_api_start_daemon_error_is_ok_false(self):
        err = pd_dl.DaemonError('daemon 返回 HTTP 400：x')
        err.detail = 'x'
        with mock.patch.object(pd_dl, '_daemon_api', side_effect=err):
            d = pd_dl.api_start(self.LINK)
        self.assertFalse(d['ok'])
        self.assertEqual(d['error'], 'x')

    def test_api_start_item_uses_long_timeout(self):
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value=self._resp(self.ITEM)) as m:
            self.assertTrue(pd_dl.api_start(self.LINK)['ok'])
        self.assertEqual(m.call_args.kwargs.get('timeout'), 30)

    def test_pdclean_refuses_item_link(self):
        """#item 链接对应的是若干 pd-f-<文件ID> 任务；按合集 tag 去清会误删
        同合集整合集下载任务的云端中转（分块全丢、从头重下）。必须拒绝并指路。"""
        with mock.patch.object(pd_dl, '_daemon_api') as m:
            out = pd_dl.clean_reply(self.LINK)
            d = pd_dl.api_clean(self.LINK)
        m.assert_not_called()
        self.assertIn('❌', out)
        self.assertIn('pd-f-', out)
        self.assertFalse(d['ok'])
        self.assertIn('pd-f-', d['error'])

    def test_tag_of_item_link_is_not_the_list_tag(self):
        """选中的文件属于哪个 pd-f-<文件ID> 任务只有 daemon 查完清单才知道：
        本地绝不能把它折叠成合集 tag。非 #item 的片段照常剥掉。"""
        self.assertEqual(pd_dl.tag_of(self.LINK), '')
        self.assertEqual(pd_dl.tag_of('https://pixeldrain.com/l/gUFTUB4j#'), 'pd-gUFTUB4j')
        self.assertEqual(pd_dl.tag_of('https://pixeldrain.com/l/gUFTUB4j#foo'), 'pd-gUFTUB4j')

    async def test_jobs_listing_shows_file_name(self):
        """裸 /pd 列任务：pd-f-<ID> 本身看不出是哪个文件，带上 daemon 记的文件名。"""
        jobs = {'pd-f-H389KTgs': {'alive': True, 'dest': '/d', 'started': 'x',
                                  'name': '2026-05-#28.5.part2.rar'},
                'pd-abc': {'alive': False, 'dest': '/d', 'started': 'y'}}
        with mock.patch.object(pd_dl, '_daemon_api',
                               return_value={'jobs': jobs}):
            out = await pd_dl.command_reply('/pd')
        self.assertIn('pd-f-H389KTgs · 2026-05-#28.5.part2.rar', out)
        self.assertNotIn('pd-abc ·', out)               # 没有文件名的任务不加装饰


class DaemonApiErrorTest(unittest.TestCase):
    def test_http_error_body_error_field_becomes_message(self):
        """daemon 的错误应答是 {"error": "…"}：取出来当人话，别把 JSON 甩给用户
        （还会被 120 字截断——中文原因正好断在半路）。"""
        payload = json.dumps(
            {'error': '#item=99 超出范围：合集共 18 个文件（下标 0~17）'},
            ensure_ascii=False).encode()

        def fake_urlopen(req, timeout=8):
            raise urllib.error.HTTPError(req.full_url, 400, 'Bad Request', {},
                                         io.BytesIO(payload))

        with mock.patch.object(pd_dl.urllib.request, 'urlopen', fake_urlopen):
            with self.assertRaises(pd_dl.DaemonError) as cm:
                pd_dl._daemon_api('POST', '/start', {'link': 'x'})
        self.assertEqual(cm.exception.detail,
                         '#item=99 超出范围：合集共 18 个文件（下标 0~17）')
        self.assertIn('HTTP 400', str(cm.exception))    # 既有格式不变

    def test_http_error_non_json_body_kept_raw(self):
        def fake_urlopen(req, timeout=8):
            raise urllib.error.HTTPError(req.full_url, 404, 'NF', {},
                                         io.BytesIO(b'unknown'))
        with mock.patch.object(pd_dl.urllib.request, 'urlopen', fake_urlopen):
            with self.assertRaises(pd_dl.DaemonError) as cm:
                pd_dl._daemon_api('POST', '/cancel', {'link': 'x'})
        self.assertEqual(str(cm.exception), 'daemon 返回 HTTP 404：unknown')
        self.assertEqual(cm.exception.detail, 'unknown')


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
