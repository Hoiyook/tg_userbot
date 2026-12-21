"""控制面板前端的自动化守卫（典型问题库 P1/P2 的落地）。

背景（2026-11-16 问题库整理）：看板 JS 曾两次整页静默坏死——gum 轮次
遗留的语法错误（async async function / 非 async 内 await）让全部按钮
"点了没反应"，直到 owner 反馈才发现；_sseOK 标志只在 onopen 置 true、
断开不清，SSE 断连后页面冻结在旧数据（owner 看到早已变 SUCCESS 的
任务还挂着 RETRY_WAIT）。

控制措施：
  ① node --check 全 script 语法校验——语法错误再也进不了主干；
  ② 关键"状态标志"语义断言——onerror 必须清 _sseOK（防止兜底轮询
    被跳过、页面冻结这一模式复发）。

node 不存在（CI/极简环境）时 skip——守卫只在有 node 的开发机上咬人。
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

_HTML = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "tg_userbot", "api_dashboard.html")
_SW = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "tg_userbot", "pwa", "sw.js")

_HAS_NODE = shutil.which("node") is not None


@unittest.skipUnless(_HAS_NODE, "node 不存在（跳过 JS 语法守卫）")
class DashboardJsSyntaxTest(unittest.TestCase):
    """P1 控制：看板 JS 语法校验——语法错误不得进主干。

    整页静默坏死的两次事故（87dca05 / 80ec775 修复）都是语法级错误，
    任何一个静态语法检查都能当场拦下。"""

    def test_all_script_blocks_pass_node_check(self):
        html = open(_HTML, encoding="utf-8").read()
        blocks = re.findall(r"<script>(.*?)</script>", html, re.S)
        self.assertTrue(blocks, "找不到 <script> 块（HTML 结构异常）")
        for i, block in enumerate(blocks):
            with tempfile.NamedTemporaryFile("w", suffix=".js",
                                             delete=False) as f:
                f.write(block)
                path = f.name
            try:
                r = subprocess.run(["node", "--check", path],
                                   capture_output=True, text=True, timeout=30)
            finally:
                os.unlink(path)
            self.assertEqual(
                r.returncode, 0,
                f"script 块 {i} 语法错误（整页静默坏死模式）：\n"
                f"{r.stderr[:600]}")


class DashboardJsStateFlagGuardTest(unittest.TestCase):
    """P8 控制：SSE 连接状态可观测——断开必须清 _sseOK。

    冻结假状态模式（57f9a06 修复）：标志只置不清 → batch 轮询兜底被
    跳过 → 页面停在旧数据上给 owner 看假状态。此断言钉住三件事：
    onopen 置位、onerror 清位、_refreshLoop 以 _sseOK 决定是否兜底。"""

    def setUp(self):
        self.js = open(_HTML, encoding="utf-8").read()

    def test_sse_ok_set_on_open_and_cleared_on_error(self):
        self.assertIn("_sseOK = true", self.js, "onopen 必须置位 _sseOK")
        self.assertRegex(
            self.js, r"onerror[^{]*\{[^}]*_sseOK\s*=\s*false",
            "onerror 必须清 _sseOK（否则 SSE 断连后兜底轮询被跳过，"
            "页面冻结在旧数据——57f9a06 修复的模式不得复发）")

    def test_batch_polling_gated_by_sse_ok(self):
        self.assertRegex(
            self.js, r"if\s*\(!\s*window\._sseOK\s*\)",
            "batch 轮询必须以 _sseOK 为闸（断连时接管刷新）")

    def test_disconnect_banner_wiring(self):
        self.assertIn('id="connBanner"', self.js, "断连横幅元素缺失")
        self.assertIn("_connBanner(true)", self.js,
                      "onerror 路径必须亮断连横幅")

    def test_action_refresh_hooked(self):
        """操作成功后必须即时刷新（UX-4 模式：点了没反应感）。"""
        self.assertIn("refreshActiveView()", self.js)
        self.assertRegex(
            self.js, r"if\s*\(\s*d\.ok\s*\)\s*refreshActiveView\(\)",
            "runCmdDirect 成功路径必须调 refreshActiveView")


class DashboardBuildCheckGuardTest(unittest.TestCase):
    """P3 控制（面板自刷新）：SSE 会自动重连但 HTML 停在打开时的版本——
    重启部署后 owner 面板仍显示旧布局（2026-11-27 实测）。断言钉住
    自刷新链路三环：构建号注入位、SSE 重连核对、不一致自动 reload。"""

    def setUp(self):
        self.js = open(_HTML, encoding="utf-8").read()

    def test_build_placeholder_present(self):
        self.assertIn('APP_BUILD = "__BUILD_COMMIT__"',
                      self.js, "页面必须带构建号注入位（服务端替换）")

    def test_sse_reconnect_triggers_build_check(self):
        self.assertRegex(
            self.js, r"onopen[^{]*\{[^}]*checkBuild\(\)",
            "SSE 每次重连（=服务端刚重启）必须核对构建号")

    def test_mismatch_reloads_with_both_sides_guarded(self):
        self.assertIn("location.reload()", self.js,
                      "构建号不一致必须整页刷新")
        self.assertRegex(
            self.js, r"v\.commit\s*&&\s*v\.commit\s*!==\s*APP_BUILD",
            "只有服务端 commit 非空且与页面不一致才刷新")
        self.assertIn("if (_buildChecking || !APP_BUILD) return;",
                      self.js, "页面构建号为空（旧缓存页/git 失败）不得刷"
                      "——防刷新死循环")


class PawRunningPanelTest(unittest.TestCase):
    """回填页「当前执行」列表（2026-11-27 owner）：删掉执行计划文本区，
    换实时列表——作者 / 本次已执行时长 / 当前执行到的帖子日期。"""

    def setUp(self):
        self.js = open(_HTML, encoding="utf-8").read()

    def test_schedule_text_block_removed(self):
        self.assertNotIn("执行计划（/paw schedule 同源）", self.js,
                         "执行计划文本区应已删除")
        self.assertNotIn('id="pawSched"', self.js)
        self.assertNotIn("loadPawSchedule", self.js,
                         "残留调用会抛错（元素已不存在）")

    def test_running_list_rendered(self):
        self.assertIn('id="pawRunning"', self.js)
        self.assertIn("renderPawRunning", self.js)
        for label in ("作者 / 阶段", "已执行", "当前帖日期"):
            self.assertIn(label, self.js, f"缺列：{label}")
        self.assertIn("r.post_date", self.js, "必须渲染帖子日期")
        self.assertIn("fmtDur(r.elapsed_s)", self.js, "必须渲染已执行时长")


class ServiceWorkerCacheGuardTest(unittest.TestCase):
    """P4 控制（陈旧缓存）：SW 绝不能缓存看板 HTML。

    2026-11-27 事故：旧 SW 把 HTML 也进缓存兜底——网络抖动时拿几天前的
    页面顶上，页面看着"活着"（SSE 自动重连），实际是旧 UI；owner 三次
    部署都看到旧布局。导航请求必须纯网络，失败宁可显示离线提示。"""

    def setUp(self):
        self.sw = open(_SW, encoding="utf-8").read()

    def test_navigation_never_cache_fallback(self):
        self.assertIn('e.request.mode === "navigate"', self.sw,
                      "导航请求必须单独处理")
        self.assertIn('cache: "no-store"', self.sw,
                      "导航 fetch 必须绕过 HTTP 缓存")
        nav_block = self.sw.split('e.request.mode === "navigate"')[1][:600]
        self.assertNotIn("caches.match", nav_block,
                         "导航失败绝不回退到缓存 HTML（旧 UI 伪装新版本）")

    def test_only_static_assets_cached(self):
        self.assertIn("ASSETS =", self.sw)
        self.assertIn("manifest.json", self.sw)

    def test_sw_registration_bypasses_http_cache(self):
        js = open(_HTML, encoding="utf-8").read()
        self.assertIn('updateViaCache: "none"', js,
                      "SW 脚本自身必须绕过 HTTP 缓存，否则旧 SW 常驻")


class DashboardActionWhitelistGuardTest(unittest.TestCase):
    """P3 控制（双入口漂移）：hint 命令模板必须指向真实注册的命令。

    x/pixiv 的 hint 曾因注释过时（『站点侧没有重试命令』）长期缺失，
    而 /x retry 早已存在——面板弱于 bot。此断言钉住四段视图 hint
    模板里的命令名都是 command_registry 注册过的。"""

    def test_qd_hint_commands_are_registered(self):
        # __file__ = <repo>/tests/test_dashboard_js.py → repo 是上两级
        repo = os.path.dirname(os.path.dirname(
            os.path.abspath(__file__)))
        sys.path.insert(0, repo)
        from tg_userbot import command_registry
        src = open(os.path.join(repo, "tg_userbot", "api_server.py"),
                   encoding="utf-8").read()
        # 提取 _qd_* 里 hint 模板中的命令（/xxx retry {key} 形态）
        hints = re.findall(r'"(/(?:[a-z_]+))\s+(?:retry|del)\s*\{key\}"',
                           src)
        self.assertTrue(hints, "未找到 queue_detail hint 模板（结构变动？）")
        reg = {c.name for c in command_registry.ALL}
        for h in hints:
            self.assertIn(h.lstrip("/"), reg,
                          f"hint 模板命令 {h} 未在 command_registry 注册"
                          "（双入口漂移：面板指向了不存在的命令）")


class ProblemChipConfirmGuardTest(unittest.TestCase):
    """P2 控制（2026-12-20）：失败卡片上不可逆的处置按钮必须过确认。

    renderProblems 按 hint 拆 chip，confirm 规则原为 /cancel|del/i。
    pawchive 的 /paw_done（人工关账：FAILED → COMPLETED，没有撤销命令）
    紧挨着 /paw_retry，误触一下帖子就不再重试——必须与 del 同等待遇；
    /paw_retry、/paw_archive failed 可重做/记录保留，不得被误伤成每次弹窗。
    """

    @staticmethod
    def _need_confirm_line():
        html = open(_HTML, encoding="utf-8").read()
        m = re.search(r"function renderProblems\(problems\) \{(.*?)\n\}\n",
                      html, re.S)
        assert m, "未找到 renderProblems（结构变动？）"
        line = next((l.strip() for l in m.group(1).splitlines()
                     if l.strip().startswith("const needConfirm =")), None)
        assert line, "renderProblems 未找到 needConfirm 判定"
        return line

    def test_paw_done_rule_present_without_node(self):
        self.assertRegex(self._need_confirm_line(), r"paw_done",
                         "/paw_done 未列入确认规则")

    @unittest.skipUnless(_HAS_NODE, "node 不存在（跳过规则求值）")
    def test_only_irreversible_chips_need_confirm(self):
        # 规则那行原样交给 node 求值（不重写规则，避免测试与实现各说各话）
        script = ("const cmd = process.argv[1];\n"
                  + self._need_confirm_line() + "\nconsole.log(needConfirm);\n")

        def needs(cmd):
            out = subprocess.run(["node", "-e", script, cmd],
                                 capture_output=True, text=True,
                                 timeout=20).stdout.strip()
            return out == "true"

        self.assertTrue(needs("/paw_done 163"), "/paw_done 关账不可逆，必须确认")
        for cmd in ("/x del 5", "/retry_del 2"):
            self.assertTrue(needs(cmd), f"{cmd} 既有确认不得回退")
        for cmd in ("/paw_retry 163", "/paw_archive failed", "/115x retry 7"):
            self.assertFalse(needs(cmd), f"{cmd} 不该弹确认")


def _extract_function(html, name):
    """从看板 HTML 里原样抠出一个顶层函数（到行首第一个 } 为止）。"""
    m = re.search(r"function " + re.escape(name) + r"\([^)]*\) \{.*?\n\}\n",
                  html, re.S)
    assert m, f"未找到函数 {name}（结构变动？）"
    return m.group(0)


class PawAuthorToolsGuardTest(unittest.TestCase):
    """扫描作者的增 / 删 / 模糊查（2026-12-20 owner）。

    「增」必须走既有的 /paw_plan（不另造接口）；「模糊查」在本地筛、
    不发请求（输入即筛）；作者行上的不可逆/半不可逆按钮必须用页内弹窗
    fsModal——原生 confirm() 在 iOS PWA standalone 下被静默吞掉，按钮会
    「点了没反应」（2026-11-08 实测，见文件管理器处注释；旧的「取消排队」
    一直踩着这个坑）。
    """

    def _html(self):
        return open(_HTML, encoding="utf-8").read()

    def test_inputs_present(self):
        # 对整份 HTML 断言一律用 in（assertIn 失败会把 100KB 页面全打出来）
        html = self._html()
        self.assertTrue('id="pawAuthorQ"' in html, "缺搜索框")
        self.assertTrue('id="pawPlanIn"' in html, "缺「扫描并添加」输入框")
        self.assertTrue("pawPlanAdd" in html)
        self.assertTrue("pawAuthorRemove" in html)
        self.assertTrue("pawPlanReadd" in html, "已移出名单要能一键加回")
        self.assertTrue("paw_author_remove" in html)

    def test_add_runs_existing_plan_command(self):
        add = _extract_function(self._html(), "pawPlanAdd")
        self.assertIn('"/paw_plan "', add, "「增」必须执行既有 bot 命令 /paw_plan")
        self.assertNotIn("/api/action/", add, "不另造接口")
        readd = _extract_function(self._html(), "pawPlanReadd")
        self.assertIn('"/paw_plan "', readd)

    def test_filter_is_local_no_request(self):
        render = _extract_function(self._html(), "renderPawAuthors")
        self.assertNotIn("api(", render, "模糊查必须本地筛，不发请求")
        self.assertIn("pawAuthorQ", render)

    def test_author_buttons_use_inpage_modal(self):
        html = self._html()
        for fn in ("pawAuthorOp", "pawAuthorRemove"):
            # 只看代码：整行注释里提到「原生 confirm()」是说明，不算调用
            src = "\n".join(
                ln for ln in _extract_function(html, fn).splitlines()
                if not ln.strip().startswith("//"))
            self.assertNotRegex(src, r"(?<![\w.])confirm\(",
                                f"{fn} 用了原生 confirm()——iOS PWA 下被吞掉")
        self.assertIn("fsModal(", _extract_function(html, "pawAuthorRemove"))

    @unittest.skipUnless(_HAS_NODE, "node 不存在（跳过渲染求值）")
    def test_filter_and_removed_list_rendering(self):
        # 渲染函数原样交给 node 跑（只垫 esc / document）：筛名字、筛 id、
        # 不区分大小写、计数行、无匹配、已移出名单一键加回
        fn = _extract_function(self._html(), "renderPawAuthors")
        script = (
            "const esc = s => String(s);\n"
            "const _stubs = {};\n"
            "const document = {getElementById: id => _stubs[id] || {value: ''}};\n"
            "let _pawAuthors = []; let _pawRemoved = [];\n"
            + fn +
            "\nconst rows = [\n"
            "  {id: '1', name: 'ABP_ART', last_run: '12-18 16:51',"
            " latest_post: '2025-11-29', next: true},\n"
            "  {id: '22', name: 'Zuki', last_run: '', latest_post: ''},\n"
            "  {id: '90317094', name: 'Yukino AI\\u2764\\ufe0f', last_run: '',"
            " latest_post: '', paused: true},\n"
            "];\n"
            "const removed = [{id: '7', name: '\\u5df2\\u79fb\\u51fa\\u7684\\u4f5c\\u8005'}];\n"
            "const run = q => {_stubs.pawAuthorQ = {value: q};\n"
            "  return renderPawAuthors(rows, removed);};\n"
            "const names = h => [...h.matchAll(/class=\"nm wrap\">([^<]*)/g)]\n"
            "  .map(m => m[1].trim());\n"
            "const count = h => (h.match(/\\u5339\\u914d \\d+ \\/ \\u5171 \\d+/)"
            " || [''])[0];\n"
            "console.log(JSON.stringify({\n"
            "  all: names(run('')), q1: names(run('zuk')), q2: names(run('yukino')),\n"
            "  q3: names(run('9031')), q5: names(run('uki')), q4: names(run('zzz')),\n"
            "  c1: count(run('uki')), c0: count(run('')),\n"
            "  removed: run('').includes('\\u5df2\\u79fb\\u51fa\\u7684\\u4f5c\\u8005'),\n"
            "  readd: run('').includes(\"pawPlanReadd('7')\"),\n"
            "  removeBtn: run('').includes(\"pawAuthorRemove('1'\"),\n"
            "}));\n"
        )
        out = subprocess.run(["node", "-e", script], capture_output=True,
                             text=True, timeout=20)
        self.assertEqual(out.returncode, 0, out.stderr[:400])
        r = json.loads(out.stdout)
        self.assertEqual(r["all"], ["ABP_ART", "Zuki", "Yukino AI❤️"])
        self.assertEqual(r["q1"], ["Zuki"], "按名字包含匹配")
        self.assertEqual(r["q2"], ["Yukino AI❤️"], "不区分大小写")
        self.assertEqual(r["q3"], ["Yukino AI❤️"], "按 id（前缀）匹配")
        self.assertEqual(r["q5"], ["Zuki", "Yukino AI❤️"], "多命中全列出，保持原顺序")
        self.assertEqual(r["q4"], [], "无匹配时列表为空")
        self.assertEqual(r["c1"], "匹配 2 / 共 3")
        self.assertEqual(r["c0"], "", "无关键词时不显示计数行")
        self.assertTrue(r["removed"], "已移出名单要显示")
        self.assertTrue(r["readd"], "已移出名单点名字走 /paw_plan 加回")
        self.assertTrue(r["removeBtn"], "作者行要有「移出扫描」按钮")

    @unittest.skipUnless(_HAS_NODE, "node 不存在（跳过接线求值）")
    def test_typing_in_search_box_updates_the_list_container(self):
        """真实接线：搜索框 oninput 属性里的表达式执行后，列表容器的内容
        必须跟着变。只测 renderPawAuthors 的返回值会漏掉「返回值被丢弃」
        这种接线错误——2026-12-20 线上实测：打完字列表纹丝不动。"""
        html = self._html()
        m = re.search(r'id="pawAuthorQ"[^>]*?oninput="([^"]+)"', html, re.S)
        self.assertTrue(m, "搜索框没有 oninput")
        handler = json.dumps(m.group(1))
        fns = [f for f in ("renderPawAuthors", "pawAuthorRerender")
               if re.search(r"function " + f + r"\(", html)]
        script = (
            "const esc = s => String(s);\n"
            "const els = {};\n"
            "const document = {getElementById: id => els[id] ||"
            " (els[id] = {value: '', innerHTML: ''})};\n"
            "let _pawAuthors = []; let _pawRemoved = [];\n"
            + "\n".join(_extract_function(html, f) for f in fns) +
            "\nconst rows = [{id: '1', name: 'ABP_ART'},"
            " {id: '2', name: 'Falling Sakee'}];\n"
            "const box = document.getElementById('pawAuthors');\n"
            "box.innerHTML = renderPawAuthors(rows, []);   // 首次加载\n"
            "const q = document.getElementById('pawAuthorQ');\n"
            "const n = () => (box.innerHTML.match(/class=\"ptab\"/g) || []).length;\n"
            "const out = {loaded: n()};\n"
            "q.value = 'sakee'; eval(" + handler + "); out.typed = n();\n"
            "out.count = (box.innerHTML.match(/匹配 \\d+ \\/ 共 \\d+/) || [''])[0];\n"
            "out.sakeeOnly = box.innerHTML.includes('Falling Sakee') &&"
            " !box.innerHTML.includes('ABP_ART');\n"
            "q.value = ''; eval(" + handler + "); out.cleared = n();\n"
            "console.log(JSON.stringify(out));\n"
        )
        res = subprocess.run(["node", "-e", script], capture_output=True,
                             text=True, timeout=20)
        self.assertEqual(res.returncode, 0, res.stderr[:400])
        r = json.loads(res.stdout)
        self.assertEqual(r["loaded"], 2)
        self.assertEqual(r["typed"], 1, "打字后列表容器里只剩匹配的作者")
        self.assertEqual(r["count"], "匹配 1 / 共 2")
        self.assertTrue(r["sakeeOnly"])
        self.assertEqual(r["cleared"], 2, "清空搜索框后恢复全部")

    def test_actions_cell_does_not_squeeze_author_name(self):
        """作者行的操作格不得挤占作者名列（2026-12-20，加第 4 个按钮
        「移出扫描」时实测）。

        面板内容列固定 max-width:560px（.wrap），所以这张表在任何设备上
        都只在 560px 内排版。操作格若是 auto 列，会按「4 个按钮排成一行」
        占位（~400px），作者名列从 ~190px 缩到 ~106px。规则必须**无条件**
        生效（放进 @media 的窄屏特例在宽屏设备上永远不触发）：操作格另起
        一行占满整行，表头的空第 4 列隐藏。"""
        css = self._html().split("<style>", 1)[1].split("</style>", 1)[0]
        # 去掉所有 @media 块，只留无条件规则
        base = re.sub(r"@media[^{]*\{(?:[^{}]*\{[^{}]*\})*[^{}]*\}", "", css)
        self.assertRegex(
            base, r"\.ptab\s*\{[^}]*grid-template-columns:\s*1\.7fr \.95fr \.7fr\s*;",
            "作者表应是 3 列网格（操作格不再占第 4 列）")
        self.assertRegex(
            base, r"\.ptab > div:last-child\s*\{[^}]*grid-column:\s*1 / -1",
            "操作格必须无条件另起一行占满整行")
        self.assertRegex(
            base, r"\.ptab\.hd > div:last-child\s*\{[^}]*display:\s*none",
            "表头的空第 4 列应隐藏")


class PawSlotsGuardTest(unittest.TestCase):
    """面板「下载名额」行（2026-12-20 owner：分别看到 8 个名额谁占了几个）。

    数据来自 /api/paw_backfill 的 current.inflight（与单作者在途上限同一
    个计数口径）。停在回填页时每 5 秒只更新这一行和作者行的「在途 N」
    标记——不重画整张表（重画会把正要点的按钮换掉、打断输入）。
    """

    def _html(self):
        return open(_HTML, encoding="utf-8").read()

    def _node(self, script):
        res = subprocess.run(["node", "-e", script], capture_output=True,
                             text=True, timeout=20)
        self.assertEqual(res.returncode, 0, res.stderr[:400])
        return json.loads(res.stdout)

    @unittest.skipUnless(_HAS_NODE, "node 不存在（跳过渲染求值）")
    def test_slots_line_rendering(self):
        fn = _extract_function(self._html(), "renderPawSlots")
        r = self._node(
            "const esc = s => String(s);\n" + fn +
            "\nconst full = renderPawSlots({total: 8, max: 8, cap: 3,"
            " per_author: [{id: '1', name: 'Yukino AI', n: 8}]});\n"
            "const part = renderPawSlots({total: 3, max: 8, cap: 3,"
            " per_author: [{id: 'a', name: '甲', n: 2},"
            " {id: 'b', name: '乙', n: 1}]});\n"
            "const off = renderPawSlots({total: 5, max: 8, cap: 0,"
            " per_author: [{id: 'c', name: '丙', n: 5}]});\n"
            "console.log(JSON.stringify({full, part, off,"
            " none: renderPawSlots(), undef: renderPawSlots(undefined)}));\n")
        self.assertIn("8/8", r["full"])
        self.assertIn("Yukino AI <b", r["full"])
        self.assertIn(">8</b>", r["full"])
        self.assertIn("单作者上限 3", r["full"])
        self.assertNotIn("空闲", r["full"], "名额占满时没有空闲")
        self.assertIn("3/8", r["part"])
        self.assertIn("空闲", r["part"])
        self.assertIn(">5</b>", r["part"])
        self.assertLess(r["part"].index("甲"), r["part"].index("乙"),
                        "在途多的排前面")
        self.assertIn("5/8", r["off"])
        self.assertIn("空闲", r["off"])
        self.assertNotIn("单作者上限", r["off"], "上限关闭时不显示上限说明")
        self.assertEqual((r["none"], r["undef"]), ("", ""),
                         "旧进程没有该字段时整行不显示")

    @unittest.skipUnless(_HAS_NODE, "node 不存在（跳过渲染求值）")
    def test_author_rows_carry_inflight_tags_and_update_in_place(self):
        html = self._html()
        r = self._node(
            "const esc = s => String(s);\n"
            "const els = {};\n"
            "const mk = () => ({attrs: {}, style: {}, textContent: '',"
            " getAttribute(k) { return this.attrs[k]; }});\n"
            "const document = {getElementById: id => els[id] ||"
            " (els[id] = {value: '', innerHTML: ''}),"
            " querySelectorAll: () => globalThis.__tags};\n"
            "let _pawAuthors = []; let _pawRemoved = [];\n"
            + _extract_function(html, "renderPawAuthors") + "\n"
            + _extract_function(html, "updatePawInflightTags") +
            "\nconst rows = [{id: '1', name: '甲', inflight: 3},"
            " {id: '2', name: '乙', inflight: 0}];\n"
            "const html1 = renderPawAuthors(rows, []);\n"
            "const tags = [...html1.matchAll(/<span class=\"tag t-run\""
            " data-ifl=\"([^\"]+)\"([^>]*)>([^<]*)<\\/span>/g)]\n"
            "  .map(m => { const e = mk(); e.attrs['data-ifl'] = m[1];"
            " e.textContent = m[3];"
            " e.style.display = /display:\\s*none/.test(m[2]) ? 'none' : '';"
            " return e; });\n"
            "globalThis.__tags = tags;\n"
            "const out = {count: tags.length,"
            " rendered: tags.map(e => [e.attrs['data-ifl'], e.textContent,"
            " e.style.display])};\n"
            "updatePawInflightTags([{id: '2', name: '乙', n: 1}]);\n"
            "out.after = tags.map(e => [e.attrs['data-ifl'], e.textContent,"
            " e.style.display]);\n"
            "console.log(JSON.stringify(out));\n")
        self.assertEqual(r["count"], 2, "每个作者行都有一个在途标记位")
        self.assertEqual(r["rendered"],
                         [["1", "在途 3", ""], ["2", "", "none"]])
        self.assertEqual(r["after"],
                         [["1", "在途 3", "none"], ["2", "在途 1", ""]],
                         "就地更新：甲没了在途就隐藏，乙有了就显示")

    def test_refresh_is_polite(self):
        html = self._html()
        self.assertTrue("setInterval(refreshPawSlots, 5000)" in html,
                        "停在回填页时每 5 秒刷新名额行")
        fn = _extract_function(html, "refreshPawSlots")
        self.assertIn('"p-paw"', fn, "先确认停在回填页")
        self.assertIn('classList.contains("on")', fn)
        self.assertNotIn("renderPawAuthors(", fn,
                         "定时刷新不得重画整张作者表")
        self.assertIn("pawSlots", fn)
        self.assertIn('id="pawSlots"', _extract_function(html, "loadPawBackfill"),
                      "状态卡里有名额行的落点")


class BiliDualLaneCardGuardTest(unittest.TestCase):
    """B站双车道进度卡（2026-12-21）：/api/status 的 bili.running 是列表
    （单集/合集各最多一条）——面板必须遍历渲染，不再只认单个 d.bili.label。"""

    def test_dashboard_renders_bili_running_list(self):
        html = open(_HTML, encoding="utf-8").read()
        self.assertTrue("d.bili.running" in html,
                        "面板未读取 bili.running 列表（双车道无法同时显示）")
        self.assertTrue("B站[" in html, "进度卡应标出车道（单集/合集）")
        self.assertNotIn("串行下载中", html, "旧单车道文案残留")


if __name__ == "__main__":
    unittest.main()
