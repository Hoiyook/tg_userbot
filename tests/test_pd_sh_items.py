"""~/pd.sh 对 # 片段 / #item= 链接的处理（2026-12-20）。

pd.sh 不在仓库里（~/pd.sh，由 pd_daemon 驱动）。此前 norm_tag 只剥 ? 后面
的部分：/l/<id>#item=15 → tag pd-<id>#item=15，daemon 记的却是 pd-<id>，
清单 / 目录 / 心跳文件全部落在另一个 tag 下，任务永远对不上账；而且
#item 被静默忽略，整个合集全部派发。

现在：① tag / 文件 ID 一律剥掉 # 片段，且必须与 daemon 的 norm_tag 同结果；
② 手工直接跑带 #item= 的链接时明确报错（选文件要经 daemon 解析成单文件
任务），不再悄悄下整个合集。测试全程离线：pd.sh 用死代理地址，不可能发出
真实请求。跑法：
    .venv/bin/python -m unittest tests.test_pd_sh_items -v
"""
import os
import subprocess
import tempfile
import unittest

PD_SH = os.path.expanduser('~/pd.sh')
DEAD_PROXY = 'http://127.0.0.1:1'      # 没有东西在监听：curl 立刻失败


def _bash_fn(name):
    """从 pd.sh 抽出单个顶层函数定义（name() { … } 到第一个顶格 } 为止）。"""
    out, on = [], False
    for ln in open(PD_SH, encoding='utf-8').read().split('\n'):
        if ln.startswith(name + '()'):
            on = True
        if on:
            out.append(ln)
            if ln.startswith('}'):
                break
    return '\n'.join(out) + '\n'


def run_fn(names, *args):
    """在干净的 bash 里只加载 pd.sh 的这几个函数（有依赖的先写）并调用最后
    一个 → CompletedProcess。环境清空：函数必须是纯函数，不依赖脚本顶层的
    全局变量，也不可能发出真实请求。"""
    src = ''.join(_bash_fn(n) for n in names)
    with tempfile.NamedTemporaryFile('w', suffix='.sh', delete=False) as f:
        f.write(src)
        path = f.name
    try:
        return subprocess.run(
            ['bash', '-c', 'source "$1"; shift; ' + names[-1] + ' "$@"', '_', path, *args],
            capture_output=True, text=True, timeout=20,
            env={'PATH': '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin'})
    finally:
        os.unlink(path)


@unittest.skipUnless(os.path.exists(PD_SH), '本机没有 ~/pd.sh')
class NormTagFragmentTest(unittest.TestCase):
    LINKS = (
        'https://pixeldrain.com/l/gUFTUB4j#item=15',
        'https://pixeldrain.com/l/gUFTUB4j#',
        'https://pixeldrain.com/l/gUFTUB4j?download',
        'https://pixeldrain.com/l/gUFTUB4j',
        'https://pixeldrain.com/u/AbCd1234#item=2',
        'https://pixeldrain.com/file/AbCd1234?x',
        'https://pixeldrain.com/u/AbCd1234',
    )

    def test_fragment_never_leaks_into_tag(self):
        want = {
            'https://pixeldrain.com/l/gUFTUB4j#item=15': 'pd-gUFTUB4j',
            'https://pixeldrain.com/l/gUFTUB4j#': 'pd-gUFTUB4j',
            'https://pixeldrain.com/l/gUFTUB4j?download': 'pd-gUFTUB4j',
            'https://pixeldrain.com/l/gUFTUB4j': 'pd-gUFTUB4j',
            'https://pixeldrain.com/u/AbCd1234#item=2': 'pd-f-AbCd1234',
            'https://pixeldrain.com/file/AbCd1234?x': 'pd-f-AbCd1234',
            'https://pixeldrain.com/u/AbCd1234': 'pd-f-AbCd1234',
        }
        for link in self.LINKS:
            with self.subTest(link=link):
                p = run_fn(['link_id', 'norm_tag'], link)
                self.assertEqual(p.returncode, 0, p.stderr)
                self.assertEqual(p.stdout.strip(), want[link])

    def test_same_tag_as_daemon(self):
        """pd.sh 与 daemon 各算各的 tag——两边必须永远同结果（对不上账的根因）。"""
        daemon = os.path.expanduser(
            '~/Library/Application Support/pd_daemon/pd_daemon.py')
        if not os.path.exists(daemon):
            self.skipTest('本机没有 pd_daemon.py')
        import re
        src = open(daemon, encoding='utf-8').read()
        body = src[src.index('def norm_tag(link):'):src.index('def load_reg():')]
        ns = {'re': re}
        exec(body, ns)
        for link in self.LINKS:
            with self.subTest(link=link):
                self.assertEqual(run_fn(['link_id', 'norm_tag'], link).stdout.strip(),
                                 ns['norm_tag'](link))


@unittest.skipUnless(os.path.exists(PD_SH), '本机没有 ~/pd.sh')
class DirectItemLinkTest(unittest.TestCase):
    def test_direct_run_with_item_link_is_rejected_before_any_io(self):
        """手工 ~/pd.sh '<合集链接>#item=3'：立刻报错退出并指路，不取清单、
        不建状态目录、不派发。"""
        tmp = tempfile.mkdtemp(prefix='pdsh_item_')
        try:
            p = subprocess.run(
                ['bash', PD_SH, 'https://pixeldrain.com/l/gUFTUB4j#item=3'],
                capture_output=True, text=True, timeout=10,
                env={'PATH': '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin',
                     'HOME': tmp, 'PD_TOKEN': 'x',      # 不调 gh auth
                     'PD_PROXY': DEAD_PROXY})           # 万一发了请求也发不出去
        except subprocess.TimeoutExpired:
            self.fail('带 #item= 的链接没有立刻退出——仍在走整合集下载流程')
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn('#item=3', p.stderr)
        self.assertIn('/pd ', p.stderr)                # 指路：用 /pd 启动
        self.assertIn('/u/', p.stderr)                 # 或改用单文件链接
        self.assertEqual(os.listdir(tmp), [], '不应创建任何状态文件')

    def test_plain_list_link_still_reaches_metadata_stage(self):
        """不带 #item 的链接不受影响：照常进入取清单阶段（这里被死代理挡住）。"""
        tmp = tempfile.mkdtemp(prefix='pdsh_item_')
        try:
            p = subprocess.run(
                ['bash', PD_SH, 'https://pixeldrain.com/l/gUFTUB4j'],
                capture_output=True, text=True, timeout=8,
                env={'PATH': '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin',
                     'HOME': tmp, 'PD_TOKEN': 'x', 'PD_PROXY': DEAD_PROXY})
        except subprocess.TimeoutExpired:
            return          # 卡在「元数据暂不可得，重试」循环里 = 没有被误拒
        self.fail('普通链接应当停在元数据重试循环，不应退出：' + p.stdout + p.stderr)


if __name__ == '__main__':
    unittest.main()
