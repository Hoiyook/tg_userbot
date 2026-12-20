"""pixeldrain 下载（pd_daemon 桥接，2026-11-04）。

下载管线本体在 pd.sh + GitHub runner（pixeldrain → runner 中转 → 本地
拉回 → SHA256 校验），这里的职责只是把指令/看板的调用转给本机常驻的
pd_daemon（127.0.0.1:8791，见工作区 pd_daemon.py），daemon 再驱动 pd.sh。
daemon 不可达时一切指令都回启动提示，绝不抛异常。

命令：
  /pd <链接> [目录]   —— 启动下载（重复调用幂等，按 tag 去重）
      合集里只下某个文件：/pd <合集链接>#item=下标 [目录]（下标 0 起，与网页
      地址栏一致；支持多选 #item=14,16-18）。下标换算成文件 ID 在 daemon
      /start 里做（经代理查清单），这里负责把解析结果（文件名/大小/任务
      tag）摆进回执（2026-12-20）。
  /pdst [tag]         —— 全部/单任务进度
  /pdclean <链接>     —— 清理云端中转 release
tag 规则：/l/<id> → pd-<id>；/file/<id>、/u/<id> → pd-f-<id>。
"""
import json
import os
import re
import time
import asyncio
import urllib.error
import urllib.request

_PD_DAEMON = 'http://127.0.0.1:8791'
_START_HINT = ('⚠️ pd_daemon 不可达。启动：cd '
               '~/Documents/Claude/tg_userbot && python3 '
               'pd_daemon.py 所在工作区 && 见工作区 pd_daemon.py')
# daemon 的 /start 遇到 #item= 链接要先经代理查一次清单（换算下标），默认
# 8 秒偏紧：慢节点上这边先超时报「不可达」，那边其实已经登记成功。
_ITEM_START_TIMEOUT = 30


class DaemonError(Exception):
    """daemon 可达但应答错误（HTTP 4xx/5xx）。与连不上的 OSError 分开——
    2026-12-01 实测把 daemon 的 404（老进程没有 /cancel 路由）报成
    "不可达"，误导排查方向。

    detail：应答体 {"error": "…"} 里给人看的原因（2026-12-20）；应答体不是
    JSON 时是原文前 120 字。回执用它，str(e) 仍是「daemon 返回 HTTP 码：…」。"""
    detail = ''


def _daemon_api(method, path, body=None, timeout=8):
    """调 daemon。连不上抛 OSError；应答了但非 2xx 抛 DaemonError。"""
    url = _PD_DAEMON + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header('Content-Type', 'application/json')
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try:
            raw = e.read().decode(errors='replace')
        except Exception:
            raw = ''
        detail = raw[:120]
        try:
            detail = str(json.loads(raw).get('error') or detail)[:300]
        except Exception:
            pass
        err = DaemonError(f"daemon 返回 HTTP {e.code}：{detail}")
        err.detail = detail
        raise err from e

def tag_of(link):
    """链接 → tag，与 daemon norm_tag / pd.sh 同规则（含 /u/ 单文件）。
    仅测试/展示用——线上 /pd 直传链接给 daemon，由 daemon norm_tag 定 tag。

    合集选文件链接（/l/<id>#item=N，2026-12-20）返回 ''：选中的文件属于
    哪个 pd-f-<文件ID> 任务，只有 daemon 查完清单才知道。本地绝不能把它
    折叠成合集 tag——/pdclean 会因此删掉同合集整合集任务的云端中转。"""
    link = str(link or '')
    if _is_item_link(link):
        return ''
    link = link.partition('#')[0]        # 非 #item 的片段（如结尾的 #）不影响
    m = link.rsplit('/l/', 1)
    if len(m) == 2:
        return 'pd-' + m[1].split('?')[0].strip()
    m = link.rsplit('/file/', 1)
    if len(m) == 2:
        return 'pd-f-' + m[1].split('?')[0].split('/')[0].strip()
    m = link.rsplit('/u/', 1)
    if len(m) == 2:
        return 'pd-f-' + m[1].split('?')[0].split('/')[0].strip()
    return ''

def is_pd_command(cmd_text):
    cmd = str(cmd_text or '').strip().split(' ', 1)[0]
    return cmd in ('/pd', '/pdst', '/pdjobs', '/pdclean')


_PD_TAG_RE = re.compile(r'^pd-(?:f-|misc-)?[A-Za-z0-9]+$')
_ITEM_RE = re.compile(r'#item=\d')


def is_pd_tag(text):
    """裸释放 tag（pd-AbCd1234 / pd-f-i63PDdZL / pd-misc-1a2b3c4d）？
    2026-12-15 owner：忘了链接时直接发 tag 就能清理云端中转。"""
    return bool(_PD_TAG_RE.match(str(text or '').strip()))


def _is_item_link(text):
    """合集选文件链接（/l/<合集ID>#item=下标）？与 daemon item_indices 同样
    只认「#item=数字」开头。"""
    return bool(_ITEM_RE.search(str(text or '')))


def _tag_or_link(arg):
    """'pd-f-xxx' → 自身；pixeldrain 链接 → tag_of；认不出 → None。"""
    s = str(arg or '').strip()
    if is_pd_tag(s):
        return s
    return tag_of(s) or None


def _err_text(e):
    """DaemonError → 给人看的原因。"""
    return getattr(e, 'detail', '') or str(e)


def clean_reply(arg):
    """清理云端中转（tag 或链接均可）→ 回执文本（绝不上抛）。

    daemon 侧做真正的 gh release delete；这里只解析目标与措辞。"""
    if _is_item_link(arg):
        # 2026-12-20：#item 链接对应的是若干 pd-f-<文件ID> 单文件任务，本地
        # 无从得知是哪些；若折叠成合集 tag 去清，会删掉同合集整合集下载
        # 任务的云端中转（分块全丢、从头重下）。拒绝并指路。
        return ('❌ 带 #item= 的合集链接不能直接清理（它对应的是单文件任务）。\n'
                '请用启动回执里的任务 tag：/pdclean pd-f-xxxx')
    tag = _tag_or_link(arg)
    if not tag:
        return (f'❌ 认不出 pd tag 或 pixeldrain 链接：{str(arg)[:60]}\n'
                '用法：/pdclean pd-f-i63PDdZL 或 /pdclean https://pixeldrain.com/l/xxx')
    try:
        d = _daemon_api('POST', '/clean', {'tag': tag})
    except OSError:
        return _START_HINT
    except DaemonError as e:
        return f'❌ {_err_text(e)}'
    if d.get('ok'):
        return f'🧹 云端中转已清理（{tag}）'
    return f'清理失败（{tag}）：{d.get("error", "未知")}'


def _start_timeout(link):
    """/start 的超时参数：#item 链接要等 daemon 经代理查一次清单 → 放宽；
    其余维持默认。"""
    return {'timeout': _ITEM_START_TIMEOUT} if _is_item_link(link) else {}


def _fmt_jobs(data):
    jobs = data.get('jobs') or {}
    if not jobs:
        return '📭 没有 pixeldrain 下载任务。发 /pd <链接> 开始。'
    lines = ['📥 pixeldrain 任务：']
    for tag, j in jobs.items():
        alive = '🟢 运行中' if j.get('alive') else '⚪ 已结束'
        # 合集里选出的单文件任务（2026-12-20）daemon 记了文件名：pd-f-<ID>
        # 本身看不出是哪个文件
        name = f" · {j['name']}" if j.get('name') else ''
        lines.append(f"{alive} {tag}{name}\n   目录: {j.get('dest') or '?'}\n   启动: {j.get('started', '?')}")
    return '\n'.join(lines)


_ITEM_STATUS_MARK = {'started': '🚀 已开始', 'queued': '⏳ 排队中',
                     'already_running': '♻️ 已在下载'}


def _fmt_items(d):
    """合集选文件启动的回执（daemon /start 的 status=items 应答）：一行汇总
    （几个文件、总大小、合集标题），再每个文件一行——下标、文件名、大小、
    任务 tag、状态。目录各任务相同时列一次；查进度单个给 tag、多个给裸命令。"""
    res = d.get('resolved') or []
    gb = lambda size: f"{int(size or 0) / 1073741824:.2f}GB"
    title = str(d.get('list_title') or '')
    lines = [f"🎯 合集里选了 {len(res)} 个文件，共 "
             f"{gb(sum(int(r.get('size') or 0) for r in res))}"
             + (f"｜{title}" if title else '')]
    for r in res:
        mark = _ITEM_STATUS_MARK.get(r.get('status'), str(r.get('status') or ''))
        lines.append(f"  #{r.get('item')} {r.get('name')}（{gb(r.get('size'))}）"
                     f" {mark} {r.get('tag')}")
    dests = {r.get('dest') for r in res if r.get('dest')}
    if len(dests) == 1:
        lines.append(f"目录: {dests.pop()}")
    if len(res) == 1 and res[0].get('tag'):
        lines.append(f"查进度: /pdst {res[0]['tag']}")
    else:
        lines.append('查进度: /pdst（看全部任务）')
    return '\n'.join(lines)

def status_text(tag=None):
    """全部/单任务进度文本。daemon 不可达回启动提示。"""
    try:
        if tag:
            d = _daemon_api('GET', f'/status?tag={tag}')
            lines = [f"📥 {tag}（{'运行中' if d.get('alive') else '已结束'}）",
                     f"目录: {d.get('dest') or '?'} · 已校验: {d.get('ok_files', 0)} 个"]
            tail = (d.get('log_tail') or '').strip()
            if tail:
                lines.append('日志尾部:\n' + '\n'.join(tail.splitlines()[-6:]))
            return '\n'.join(lines)
        return _fmt_jobs(_daemon_api('GET', '/jobs'))
    except OSError:
        return _START_HINT

def _resolve_dest(raw):
    """目标目录解析（2026-12-01 owner：/pd 链接 一级/二级）。

    绝对路径（/ 开头）原样透传（历史行为不变）；相对路径拼到
    PD_DOWNLOAD_ROOT（= pd.sh 无目录时的根 /Volumes/V1/pixeldrain，
    两处默认必须一致——pd.sh:124）。段级清洗：拒绝「..」防逃出根，
    合并空段/多余斜杠。返回 (resolved, None) 或 (None, 错误信息)。"""
    from . import config
    d = str(raw or "").strip()
    if not d:
        return None, None
    # 控制字符（换行/制表等）直接拒——2026-12-04 实测：消息里带换行的
    # 「RedgectX\n/25.11」建出了名字带换行的目录，文件永远对不上账。
    if any(ord(ch) < 32 for ch in d):
        return None, "目录参数含换行/控制字符（请写成 一级/二级）"
    if d.startswith("/"):
        # 绝对路径只接受 /Volumes 下（数据盘）；手滑写成 /RedgectX 会在
        # 根目录建不出目录、任务空转（2026-12-04 实测）
        if not (d == "/Volumes" or d.startswith("/Volumes/")):
            return None, "绝对路径必须位于 /Volumes 下，或改用相对路径（如 RedgectX/25.11/3）"
        return d.rstrip("/") or "/", None
    segs = [s.strip() for s in d.split("/") if s.strip()]
    if not segs:
        return None, None
    if any(s in ("..", ".") for s in segs):
        return None, "目录参数不能包含 .. 或 .（防越出下载根）"
    return "/".join([config.PD_DOWNLOAD_ROOT.rstrip("/")] + segs), None


async def command_reply(cmd_text):
    """/pd /pdst /pdclean 统一入口。"""
    parts = str(cmd_text or '').strip().split(maxsplit=1)
    cmd = parts[0]
    arg = parts[1].strip() if len(parts) > 1 else ''
    try:
        if cmd == '/pd':
            if not arg:
                return _fmt_jobs(_daemon_api('GET', '/jobs'))
            sub = arg.split(maxsplit=1)
            link = sub[0]
            dest = sub[1].strip() if len(sub) > 1 else ''
            body = {'link': link}
            if dest:
                resolved, err = _resolve_dest(dest)
                if err:
                    return f"❌ {err}"
                if resolved:
                    body['dest'] = resolved
            try:
                d = _daemon_api('POST', '/start', body, **_start_timeout(link))
            except DaemonError as e:
                # daemon 拒绝（认不出链接 / #item 下标越界 / 合集失效 / 代理
                # 不通…）→ 把原因告诉用户。2026-12-20 前一路裸抛，命令处理炸掉。
                return f"❌ {_err_text(e)}"
            if d.get('status') == 'items':
                return _fmt_items(d)        # 合集选文件：每个文件一行
            if d.get('status') == 'already_running':
                return (f"⏳ 该任务已在下载中（{d.get('tag')}）。\n"
                        f"目录: {d.get('dest', '?')}\n查进度: /pdst {d.get('tag')}")
            return (f"🚀 已开始下载（{d.get('tag')}）\n"
                    + (f"目录: {body['dest']}\n" if 'dest' in body else "")
                    + "完成标记: 目录内 .ok 文件\n查进度: /pdst "
                    + str(d.get('tag')))
        if cmd == '/pdst':
            return status_text(arg.strip() or None)
        if cmd == '/pdjobs':
            return _fmt_jobs(_daemon_api('GET', '/jobs'))
        if cmd == '/pdclean':
            if not arg:
                return ('用法: /pdclean <链接|pd-tag>'
                        '（确认本地文件完好后再清；忘链接时发 pd-f-xxx 也可）')
            return clean_reply(arg)
        return f'未知子命令: {cmd}'
    except OSError:
        return _START_HINT

_WATCH_STATE = {}   # tag → 已通知的文件名集合（进程内幂等）


async def completion_watch_loop(interval=120.0):
    """pixeldrain 完成观察器（2026-11-06 补盲区）。

    pd.sh 的 .ok 落地此前无观察者——完成无通知、台账无记录。本循环对
    注册表内 dest 目录数 .ok，有新完成文件即通知 + 写 history（幂等：
    记录过的文件名不重复通知）。daemon 不可达时静默跳过。"""
    while True:
        try:
            d = _daemon_api("GET", "/jobs")
            for tag, j in (d.get("jobs") or {}).items():
                dest = j.get("dest")
                if not dest or not os.path.isdir(dest):
                    continue
                oks = {f for f in os.listdir(dest) if f.endswith(".ok")}
                seen = _WATCH_STATE.setdefault(tag, set())
                fresh = {f for f in oks if f not in seen}
                if not fresh:
                    continue
                seen |= fresh
                n = len(oks)
                size = sum(
                    os.path.getsize(os.path.join(dest, f[:-3]))
                    for f in oks
                    if os.path.exists(os.path.join(dest, f[:-3])))
                from .history import append_history
                from .naming import format_size
                append_history(
                    f"{time.strftime('%Y-%m-%d %H:%M:%S')} | pixeldrain | "
                    f"{os.path.basename(dest.rstrip('/'))} | "
                    f"{n} 个文件 | {format_size(size)} | 来源：pixeldrain下载")
                from . import notify
                try:
                    await notify.notify_user(
                        f"📥 pixeldrain 新增完成 {n} 个文件（{tag}）\n"
                        f"落盘 {dest}\n（云端中转可用 /pdclean <链接> 清理）")
                except Exception:
                    pass
        except Exception:
            pass
        await asyncio.sleep(interval)


# ============================================================
# /api 端点薄封装（api_server 调用；异常收口成 ok=False，绝不裸抛）
# ============================================================
def api_start(link, dest=None):
    try:
        resolved, err = _resolve_dest(dest)
        if err:
            return {'ok': False, 'error': err}
        d = _daemon_api('POST', '/start', {'link': link, 'dest': resolved},
                        **_start_timeout(link))
        d['ok'] = True
        return d
    except DaemonError as e:
        # daemon 拒绝（如 #item 下标越界）→ 原因回给面板，别变成 500
        return {'ok': False, 'error': _err_text(e)}
    except OSError as e:
        return {'ok': False, 'error': f'pd_daemon 不可达: {e}'}

def api_status(tag=None):
    try:
        path = '/jobs' if not tag else f'/status?tag={tag}'
        d = _daemon_api('GET', path)
        d['ok'] = True
        return d
    except OSError as e:
        return {'ok': False, 'error': f'pd_daemon 不可达: {e}'}

def api_jobs():
    try:
        d = _daemon_api('GET', '/jobs')
        d['ok'] = True
    except OSError as e:
        return {'ok': False, 'error': f'pd_daemon 不可达: {e}'}
    # 本地进度增强（2026-11-29 owner：运行中任务只有"运行中"三个字，
    # 93 文件 353GB 的任务没法判断还要多久）。数据全部本地可得：
    # ~/.pd_state/<tag>.tsv 清单（id/name/size/sha）+ dest 目录 .ok 计数。
    jobs = d.get('jobs') or {}
    for tag, j in jobs.items():
        try:
            j['progress'] = _local_progress(tag)
        except Exception:
            j['progress'] = None     # 增强失败不影响原视图
    return d


def _state_dir():
    """pd.sh 的状态目录（tag → 清单/dest 指针）。测试可 patch。"""
    return os.path.expanduser('~/.pd_state')


def _asset_name(name):
    """清单文件名 → 云端中转分块名前缀（与 pd.sh 的 asset_name 同规则）。

    GitHub 资产名净化：非 [A-Za-z0-9._-] → '.'，连续点折叠，去首尾点。
    分块落盘名是 `<asset_name>.part-NN`——按清单原名找会漏计带空格的名字。
    """
    s = re.sub(r'[^A-Za-z0-9._-]', '.', str(name or ''))
    s = re.sub(r'\.\.*', '.', s)
    return s.strip('.')


def _local_progress(tag):
    """从 ~/.pd_state 清单 + dest 目录算下载进度；数据不齐返回 None。

    .ok 是 pd.sh 校验 SHA256 后落的标记 = 文件真正完成；正在拉的分块
    （`<asset>.part-NN`）也计入字节进度（2026-12-06）——此前只认 .ok，
    几十 GB 的任务在面板上长时间显示 0%，用户以为卡死（实测 4 小时下了
    200MB 仍显示 0.0/80.0GB）。字节数封顶到清单总量，防陈旧残留分块虚高。"""
    state_tsv = os.path.join(_state_dir(), f'{tag}.tsv')
    if not os.path.isfile(state_tsv):
        return None
    rows = []
    with open(state_tsv, encoding='utf-8') as f:
        for ln in f:
            # 清单格式：id \t name \t size \t sha——name 是第 2 列
            parts = (ln.rstrip('\n').split('\t') + ['', '', '', ''])[:4]
            name, size = parts[1], parts[2]
            try:
                sz = int(float(size) if size else 0)
            except ValueError:
                sz = 0
            if name:
                rows.append((name, sz))
    if not rows:
        return None
    dest = ''
    dest_path = os.path.join(_state_dir(), f'{tag}.dest')
    try:
        with open(dest_path, encoding='utf-8') as f:
            dest = f.read().strip()
    except OSError:
        pass
    if not dest or not os.path.isdir(dest):
        return None
    done_files = 0
    done_bytes = 0
    current = None
    try:
        entries = os.listdir(dest)
    except OSError:
        entries = []
    # 分块字节按前缀归并（一次 listdir，O(n)）
    part_bytes = {}
    for f in entries:
        i = f.find('.part-')
        if i <= 0:
            continue
        try:
            part_bytes[f[:i]] = (part_bytes.get(f[:i], 0)
                                 + os.path.getsize(os.path.join(dest, f)))
        except OSError:
            pass
    for name, sz in rows:
        # 完成判定：.ok 标记 **或** 成品文件存在且尺寸一致（2026-12-02：
        # 任务完成时 pd.sh 会清掉 .ok（"目录干净=完成"），只认标记会把
        # 刚完成的任务显示成 0/86）
        fp = os.path.join(dest, name)
        okp = os.path.isfile(fp + '.ok')
        donep = okp or (os.path.isfile(fp) and os.path.getsize(fp) == sz)
        if donep:
            done_files += 1
            done_bytes += sz
        else:
            done_bytes += part_bytes.get(_asset_name(name), 0)
            if current is None:
                current = name
    total_bytes = sum(sz for _, sz in rows)
    if total_bytes and done_bytes > total_bytes:
        done_bytes = total_bytes     # 陈旧残留分块不计入超过总量
    alive = done_files < len(rows)
    return {
        'total_files': len(rows),
        'done_files': done_files,
        'total_bytes': total_bytes,
        'done_bytes': done_bytes,
        'pct': round(done_bytes * 100.0 / total_bytes, 1) if total_bytes else 0,
        'current': (current or '')[:60],
        'dest': dest,
        'active': alive,
    }

def _cancel_target(link):
    """取消/清理的 daemon 载荷：裸 tag 直接用；旧面板把 tag 拼成
    /l/pd-XXXX 的错误形态也纠正回 tag（2026-12-19 面板取消 500 根因）。"""
    s = str(link or '').strip()
    if is_pd_tag(s):
        return {'tag': s}
    m = re.match(r'^https?://pixeldrain\.com/l/(pd-(?:f-|misc-)?[A-Za-z0-9]+)/?$', s)
    if m:
        return {'tag': m.group(1)}
    return {'link': s}


def api_cancel(link):
    """取消运行中的直链任务：daemon 侧标 done + 杀进程树（巡检不再
    复活），再清云端中转。三步结果都带回来给面板。"""
    out = {'link': link}
    payload = _cancel_target(link)
    try:
        d = _daemon_api('POST', '/cancel', payload)
        out['cancel'] = d
        out['ok'] = bool(d.get('ok'))
    except DaemonError as e:
        return {'ok': False, 'error': f'daemon 拒绝取消：{e}', **out}
    except OSError as e:
        return {'ok': False, 'error': f'pd_daemon 不可达: {e}', **out}
    try:
        out['clean'] = _daemon_api('POST', '/clean', payload)
    except (OSError, DaemonError) as e:
        out['clean'] = {'ok': False, 'error': str(e)}   # 已取消，清理失败不掩盖
    return out


def api_clean(link):
    if _is_item_link(link):
        # 同 clean_reply：#item 链接折叠成合集 tag 会误删整合集任务的云端中转
        return {'ok': False,
                'error': '带 #item= 的合集链接请改用任务 tag（pd-f-xxxx，见启动回执）'}
    tag = _tag_or_link(link)
    try:
        payload = {'tag': tag} if tag else {'link': link}
        d = _daemon_api('POST', '/clean', payload)
        d['ok'] = d.get('ok', True)
        return d
    except DaemonError as e:
        return {'ok': False, 'error': _err_text(e)}
    except OSError as e:
        return {'ok': False, 'error': f'pd_daemon 不可达: {e}'}
