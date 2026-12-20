"""pd_daemon「合集里选文件」支持（#item=N，2026-12-20）。

背景：网页上点开合集里的某个文件，地址栏是 /l/<合集ID>#item=<下标>
（下标 0 起，按清单接口原始顺序）。此前 daemon / pd.sh 都不认这个片段：
pd.sh 取清单时片段被丢掉，整个合集全部派发（实测 18 个文件 54GB）；且
pd.sh 把 tag 算成 pd-<id>#item=N、daemon 记的是 pd-<id>，清单 / 目录 /
心跳全部对不上，任务永远收不了尾。

daemon 本体不在仓库里（~/Library/Application Support/pd_daemon/pd_daemon.py，
launchd 常驻），这里把它的源码加载进隔离命名空间跑：HOME 指到临时目录、
不启动巡检线程；HTTP 用真 server，但只绑 127.0.0.1 临时端口。外部依赖
（清单接口的 curl、pd.sh 进程）全部打桩——绝不真发请求、不碰真实注册表、
不拉起 pd.sh。跑法：
    .venv/bin/python -m unittest tests.test_pd_daemon_items -v
"""
import json
import os
import shutil
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from unittest import mock

DAEMON = os.path.expanduser(
    '~/Library/Application Support/pd_daemon/pd_daemon.py')

LIST_ID = 'Lst12345'
LIST_LINK = f'https://pixeldrain.com/l/{LIST_ID}'
LIST = {
    'success': True, 'id': LIST_ID, 'title': 'TTHanabi 2601~2605 (18 files)',
    # 接口原始顺序 ≠ 文件名顺序：下标必须按原始顺序取，不能按名字排序
    'files': [
        {'id': 'ZZzz9999', 'name': 'zz.part1.rar', 'size': 100},
        {'id': 'AAaa1111', 'name': 'aa.part2.rar', 'size': 250},
        {'id': 'MMmm5555', 'name': 'mm.mp4', 'size': 37},
    ],
}
# 不带目录时与整合集下载落同一个目录：pd.sh 的 <根>/<标题净化>
DEFAULT_DEST = '/Volumes/V1/pixeldrain/TTHanabi_2601_2605_(18_files)'


def load_daemon_ns(home):
    """daemon 源码加载进隔离命名空间：HOME=home、不起服务、不起巡检。"""
    src = open(DAEMON, encoding='utf-8').read()
    code = src[:src.index('srv = QuietServer(')]
    ns = {'__name__': 'pd_daemon_under_test', '__file__': DAEMON}
    old = os.environ.get('HOME')
    os.environ['HOME'] = home
    try:
        exec(compile(code, DAEMON, 'exec'), ns)
    finally:
        if old is None:
            os.environ.pop('HOME', None)
        else:
            os.environ['HOME'] = old
    return ns


@unittest.skipUnless(os.path.exists(DAEMON), '本机没有 pd_daemon.py')
class _DaemonBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='pdd_items_')
        self.home = os.path.join(self.tmp, 'home')
        os.makedirs(self.home)
        self.ns = load_daemon_ns(self.home)
        self.started = []          # _start_job(tag, link, dest) 的调用记录
        self.curls = []            # _curl_json(url) 的调用记录
        self.curl_reply = (200, LIST, '')
        self.ns['_notify_tg'] = lambda text: None
        self.ns['_proxy_ready'] = lambda: True
        self.ns['_disk_free_gb'] = lambda p: 100.0
        self.ns['_start_job'] = self._fake_start_job
        self.real_curl_json = self.ns.get('_curl_json')   # 真函数留给 CurlJsonTest
        self.ns['_curl_json'] = self._fake_curl
        self.srv = self.ns['QuietServer'](('127.0.0.1', 0), self.ns['H'])
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _fake_start_job(self, tag, link, dest):
        self.started.append((tag, link, dest))
        return 4000000 + len(self.started)     # 假 pid（ps 查不到 → 不算活跃）

    def _fake_curl(self, url):
        self.curls.append(url)
        return self.curl_reply

    def _reg(self):
        p = os.path.join(self.home, '.pd_jobs.json')
        return json.load(open(p)) if os.path.exists(p) else {}

    def _call(self, path, body=None):
        """POST path → (HTTP 码, JSON)。"""
        req = urllib.request.Request(
            f'http://127.0.0.1:{self.port}{path}',
            data=json.dumps(body or {}).encode(), method='POST')
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status, json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode() or '{}')


class ItemIndicesTest(_DaemonBase):
    def test_parses_single_list_and_range(self):
        f = self.ns.get('item_indices')
        self.assertIsNotNone(f, 'daemon 缺少 item_indices（#item 解析）')
        cases = {
            '#item=15': [15],
            '#item=14,15': [14, 15],
            '#item=14-15': [14, 15],
            '#item=3,5-7,3': [3, 5, 6, 7],        # 重复去重，保序
            '#item=17-15': [15, 16, 17],          # 区间写反自动纠正
            '#item=0': [0],
        }
        for frag, want in cases.items():
            self.assertEqual(f(LIST_LINK + frag), want, frag)

    def test_no_item_fragment_means_none(self):
        f = self.ns.get('item_indices')
        self.assertIsNotNone(f, 'daemon 缺少 item_indices（#item 解析）')
        for link in (LIST_LINK, LIST_LINK + '#', LIST_LINK + '#foo',
                     'https://pixeldrain.com/u/AbCd1234', ''):
            self.assertIsNone(f(link), link)

    def test_norm_tag_ignores_fragment(self):
        """回归护栏：daemon 侧 tag 一直按 /l/<id> 取，带不带片段都一样。"""
        self.assertEqual(self.ns['norm_tag'](LIST_LINK + '#item=15'), 'pd-' + LIST_ID)
        self.assertEqual(self.ns['norm_tag'](LIST_LINK), 'pd-' + LIST_ID)


class StartItemsTest(_DaemonBase):
    def test_single_item_becomes_one_single_file_job(self):
        code, d = self._call('/start', {'link': LIST_LINK + '#item=1'})
        self.assertEqual(code, 200, d)
        self.assertEqual(d.get('status'), 'items')
        # 下标 1 = 接口原始顺序第 2 个（aa.part2.rar），不是按名字排序的第 1 个
        self.assertEqual(d.get('tag'), 'pd-f-AAaa1111')
        res = d.get('resolved') or []
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]['item'], 1)
        self.assertEqual(res[0]['name'], 'aa.part2.rar')
        self.assertEqual(res[0]['size'], 250)
        self.assertEqual(res[0]['status'], 'started')
        # 注册表：只有这一个单文件任务，整个合集没有被登记
        reg = self._reg()
        self.assertEqual(list(reg), ['pd-f-AAaa1111'])
        j = reg['pd-f-AAaa1111']
        self.assertEqual(j['link'], 'https://pixeldrain.com/u/AAaa1111')
        self.assertEqual(j['item'], 1)
        self.assertEqual(j['name'], 'aa.part2.rar')
        self.assertEqual(j['src_link'], LIST_LINK + '#item=1')
        self.assertFalse(j.get('queued'))
        # pd.sh 收到的是单文件链接 + 目录（不带目录 = 合集标题目录）
        self.assertEqual(self.started, [
            ('pd-f-AAaa1111', 'https://pixeldrain.com/u/AAaa1111', DEFAULT_DEST)])
        # 清单接口按合集 ID 取了一次
        self.assertEqual(self.curls,
                         [f'https://pixeldrain.com/api/list/{LIST_ID}'])

    def test_multi_select_shares_explicit_dest(self):
        dest = '/Volumes/V1/pixeldrain/tthanabi/26.1-26.5'
        code, d = self._call('/start', {'link': LIST_LINK + '#item=0,2',
                                        'dest': dest})
        self.assertEqual(code, 200, d)
        self.assertEqual(d.get('tags'), ['pd-f-ZZzz9999', 'pd-f-MMmm5555'])
        self.assertEqual(d.get('count'), 2)
        self.assertEqual(d.get('total_size'), 137)
        self.assertEqual([r['status'] for r in d['resolved']],
                         ['started', 'started'])
        self.assertEqual(sorted(self._reg()), ['pd-f-MMmm5555', 'pd-f-ZZzz9999'])
        self.assertEqual({s[2] for s in self.started}, {dest})

    def test_range_select_respects_concurrency_cap(self):
        """选中文件多于空余槽位：先启动到上限，其余排队（不绕过 MAX_ACTIVE）。"""
        self.ns['MAX_ACTIVE'] = 1
        code, d = self._call('/start', {'link': LIST_LINK + '#item=0-2'})
        self.assertEqual(code, 200, d)
        st = [r['status'] for r in d['resolved']]
        self.assertEqual(sorted(st), ['queued', 'queued', 'started'])
        reg = self._reg()
        self.assertEqual(len(reg), 3)
        self.assertEqual(sum(1 for j in reg.values() if j.get('queued')), 2)
        self.assertEqual(len(self.started), 1)
        self.assertEqual(len(self.curls), 1)         # 清单只取一次

    def test_out_of_range_rejected_and_nothing_registered(self):
        code, d = self._call('/start', {'link': LIST_LINK + '#item=5'})
        self.assertEqual(code, 400)
        self.assertIn('超出范围', d['error'])
        self.assertIn('0~2', d['error'])          # 告诉用户合法下标范围
        self.assertIn('#item=5', d['error'])
        self.assertEqual(self._reg(), {})
        self.assertEqual(self.started, [])

    def test_resolve_failure_reports_reason_and_registers_nothing(self):
        for reply, needle in (
                ((0, None, 'curl 7: Failed to connect to 127.0.0.1 port 12334'),
                 '请求失败'),
                ((404, None, ''), '不存在或已失效'),
                ((200, {'success': False, 'message': 'rate limited'}, ''),
                 'rate limited'),
                ((200, None, ''), '响应不是 JSON')):
            with self.subTest(needle=needle):
                self.curl_reply = reply
                code, d = self._call('/start', {'link': LIST_LINK + '#item=0'})
                self.assertEqual(code, 400)
                self.assertIn(needle, d['error'])
        self.assertEqual(self._reg(), {})
        self.assertEqual(self.started, [])

    def test_proxy_down_never_touches_network(self):
        self.ns['_proxy_ready'] = lambda: False
        self.ns['_curl_json'] = lambda url: self.fail('代理不通时不该发任何请求')
        code, d = self._call('/start', {'link': LIST_LINK + '#item=0'})
        self.assertEqual(code, 400)
        self.assertIn('代理不通', d['error'])
        self.assertEqual(self._reg(), {})

    def test_item_on_non_list_link_rejected(self):
        code, d = self._call('/start', {'link': 'https://pixeldrain.com/u/AAaa1111#item=1'})
        self.assertEqual(code, 400)
        self.assertIn('合集', d['error'])
        self.assertEqual(self._reg(), {})
        self.assertEqual(self.curls, [])

    def test_rerunning_item_is_already_running(self):
        self._call('/start', {'link': LIST_LINK + '#item=0'})
        pid = self._reg()['pd-f-ZZzz9999']['pid']
        self.ns['alive'] = lambda p: p == pid
        code, d = self._call('/start', {'link': LIST_LINK + '#item=0'})
        self.assertEqual(code, 200, d)
        self.assertEqual(d['resolved'][0]['status'], 'already_running')
        self.assertEqual(len(self.started), 1)   # 没有重复拉起
        # 其余未运行的照常登记启动
        code, d = self._call('/start', {'link': LIST_LINK + '#item=0,1'})
        self.assertEqual([r['status'] for r in d['resolved']],
                         ['already_running', 'started'])


class PlainStartRegressionTest(_DaemonBase):
    """不带 #item 的 /start 行为不变（登记逻辑被抽成公共函数后的护栏）。"""

    def test_started(self):
        dest = '/Volumes/V1/pixeldrain/x'
        code, d = self._call('/start', {'link': LIST_LINK, 'dest': dest})
        self.assertEqual(code, 200, d)
        self.assertEqual(d['status'], 'started')
        self.assertEqual(d['tag'], 'pd-' + LIST_ID)
        self.assertEqual(d['pid'], 4000001)
        self.assertEqual(self.started, [('pd-' + LIST_ID, LIST_LINK, dest)])
        j = self._reg()['pd-' + LIST_ID]
        self.assertEqual(j['link'], LIST_LINK)
        self.assertFalse(j.get('queued'))

    def test_already_running_and_queued(self):
        self._call('/start', {'link': LIST_LINK, 'dest': '/Volumes/V1/pixeldrain/x'})
        pid = self._reg()['pd-' + LIST_ID]['pid']
        self.ns['alive'] = lambda p: p == pid
        code, d = self._call('/start', {'link': LIST_LINK})
        self.assertEqual(d['status'], 'already_running')
        self.assertEqual(d['dest'], '/Volumes/V1/pixeldrain/x')

        self.ns['alive'] = lambda p: False
        self.ns['MAX_ACTIVE'] = 0                      # 没有空余槽位 → 保持排队
        code, d = self._call('/start', {'link': LIST_LINK})
        self.assertEqual(d['status'], 'queued')
        code, d = self._call('/start', {'link': LIST_LINK})
        self.assertEqual(d['status'], 'queued')
        self.assertEqual(len(self.started), 1)         # 排队中的重复 /start 不重置


class StartJobFreshHomeTest(unittest.TestCase):
    def test_start_job_creates_state_dir_on_fresh_home(self):
        """全新机器上 ~/.pd_state 还不存在（它原本由 pd.sh 首跑时创建，可
        _start_job 先于 pd.sh 往里写 err.log）：此前首次 /start 必崩，
        任务永远排在队列里——2026-12-20 隔离实例冒烟时撞到。"""
        tmp = tempfile.mkdtemp(prefix='pdd_fresh_')
        try:
            home = os.path.join(tmp, 'home')
            os.makedirs(home)
            stub = os.path.join(home, 'pd.sh')
            open(stub, 'w').write('#!/bin/bash\nsleep 30\n')
            os.chmod(stub, 0o755)
            ns = load_daemon_ns(home)
            self.assertFalse(os.path.exists(os.path.join(home, '.pd_state')))
            pid = ns['_start_job']('pd-abc', 'https://pixeldrain.com/l/abc', '')
            try:
                self.assertTrue(ns['alive'](pid), 'pd.sh 应已被拉起')
                self.assertTrue(os.path.exists(
                    os.path.join(home, '.pd_state', 'pd-abc.err.log')))
            finally:
                os.killpg(os.getpgid(pid), 9)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class CurlJsonTest(_DaemonBase):
    def test_pins_proxy_explicitly_never_direct(self):
        """清单请求用 -x 显式钉死本地代理：环境里换成别的 https_proxy、甚至
        no_proxy=*（会让 curl 绕过 -x 直连）都不认——owner 纪律：pixeldrain
        只走代理，绝不直连。"""
        f = self.real_curl_json
        self.assertIsNotNone(f, 'daemon 缺少 _curl_json（清单请求）')
        seen = {}

        def fake_run(cmd, env=None, **kw):
            seen['cmd'] = cmd
            seen['env'] = env
            return subprocess.CompletedProcess(
                cmd, 0, stdout='{"success": true}\n200', stderr='')

        env = {'PD_PROXY': '', 'https_proxy': 'http://9.9.9.9:1',
               'HTTPS_PROXY': 'http://9.9.9.9:1', 'no_proxy': '*', 'NO_PROXY': '*'}
        with mock.patch.dict(os.environ, env):
            os.environ.pop('PD_PROXY')
            with mock.patch.object(self.ns['subprocess'], 'run', fake_run):
                code, data, err = f('https://pixeldrain.com/api/list/x')
        self.assertEqual((code, err), (200, ''))
        self.assertEqual(data, {'success': True})
        cmd = seen['cmd']
        self.assertEqual(cmd[cmd.index('-x') + 1], 'http://127.0.0.1:12334')
        self.assertEqual(cmd[-1], 'https://pixeldrain.com/api/list/x')
        self.assertFalse(any(k.lower() == 'no_proxy' for k in seen['env']),
                         'no_proxy 必须从子进程环境剔除')

    def test_maps_curl_outcomes(self):
        f = self.real_curl_json
        self.assertIsNotNone(f, 'daemon 缺少 _curl_json（清单请求）')
        for cp, want in (
                (subprocess.CompletedProcess([], 0, stdout='{"a": 1}\n200', stderr=''),
                 (200, {'a': 1}, '')),
                (subprocess.CompletedProcess([], 0, stdout='\n404', stderr=''),
                 (404, None, '')),
                (subprocess.CompletedProcess([], 0, stdout='<html>\n200', stderr=''),
                 (200, None, '')),
                (subprocess.CompletedProcess([], 7, stdout='',
                                             stderr='curl: (7) Failed to connect'),
                 (0, None, 'curl: (7) Failed to connect'))):
            with self.subTest(want=want):
                with mock.patch.object(self.ns['subprocess'], 'run', return_value=cp):
                    self.assertEqual(f('https://pixeldrain.com/api/list/x'), want)


if __name__ == '__main__':
    unittest.main()
