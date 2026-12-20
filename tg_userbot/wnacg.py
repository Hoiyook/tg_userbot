"""wnacg 漫画下载（/wnacg）——发送地址 → 解析 → 下载 zip → 115 → 解压管线。

2026-10-24 实测定稿的链路（别按直觉改）：

    /wnacg https://www.wnacg.com/photos-index-aid-398337.html
      ↓ aid=398337（photos/download/裸数字 三种形态都认）
    GET download-index-aid-398337.html（**必须走 TG_PROXY 同款代理**——
      HTML 站国内直连超时；页面本身就是答案：h1 = 标题.zip、按钮 href =
      CDN 直链，无需浏览器）
    GET //dl1.wn01.download/down/…zip（**必须直连**——走代理反而不通；
      支持 Range 断点续传，.part 恢复）
    拷贝进挂载 云下载/<标题>.zip（CD2 异步上传 115）→ gRPC 轮询验大小
      → enqueue_extract_tasks 进 /115x 管线（解压 → 回传 → 对账 → 通知）

纪律：站点明示「每日限額下載」——串行一次一本 + 节流
WNACG_THROTTLE_SECONDS；aid 主键判重（重复发链接直接回执已有）；
下载 403/404 时先重拉下载页换新直链再计失败（直链带哈希基本长效，
但每日限额可能以 403 呈现——重试退避）。
"""
import asyncio
import os
import re
import time
from urllib.parse import unquote

import httpx

from . import config
from . import runtime_db
from .log import logger
from .naming import format_size, sanitize_filename

TEXT_PREFIX = "📖"
_PAUSED = {"paused": False}
_CURRENT = {}   # /now 实时视图用：{"aid", "title", "stage"}
_AID_RE = re.compile(r"aid-(\d+)")
_ZIP_RE = re.compile(r"(//[a-z0-9.]+/down/[a-z0-9/]+\.zip)")
_H1_RE = re.compile(r"<h1[^>]*>([^<]{1,300})</h1>")
# 瞬时故障标记（不占尝试上限，退避无限重试——与 /115x 同语义）
_TRANSIENT_MARKS = ("下载页请求失败", "ConnectError", "ReadError",
                    "Timeout", "挂载不可用", "上传超时",
                    "not found under")


# ============================================================
# 解析（纯函数）
# ============================================================
def parse_wnacg_ref(text):
    """任意 wnacg 形态 → aid（int）；认不出返回 None。

    支持完整 URL（photos-index / download-index / aid-N）、裸数字。
    """
    q = str(text or "").strip()
    if not q:
        return None
    if q.isdigit():
        return int(q)
    if "wnacg" not in q:
        return None
    m = _AID_RE.search(q)
    return int(m.group(1)) if m else None


def parse_download_page(html):
    """下载页 HTML → (title, zip_url)；解析不出返回 (None, None)。

    页面事实（2026-10-24 实测）：``<h1>标题.zip</h1>`` 与按钮
    ``//dl1.wn01.download/down/…/哈希.zip?n=标题``。
    """
    m = _ZIP_RE.search(html or "")
    zip_url = ("https:" + m.group(1)) if m else None
    h = _H1_RE.search(html or "")
    title = None
    if h:
        title = h.group(1).strip()
        if title.lower().endswith(".zip"):
            title = title[:-4].strip()
        title = unquote(title)
    if not title:
        # <title> 兜底：「标题.zip 下載 - 紳士漫畫…」取前段
        m2 = re.search(r"<title>([^<]{1,300})</title>", html or "")
        if m2:
            t = m2.group(1).split(" 下載")[0].strip()
            if t.lower().endswith(".zip"):
                t = t[:-4].strip()
            if t:
                title = unquote(t)
    return title, zip_url


def _proxy_url():
    """HTML 站用的代理（TG_PROXY 同款，run.sh 注入）；无代理返回 None。"""
    return (os.environ.get("TG_PROXY") or "").strip() or None


# ============================================================
# 网络步骤
# ============================================================
def fetch_album_info_blocking(aid, retries=3):
    """拉下载页解析标题与直链（阻塞，放线程跑）。失败抛 RuntimeError。

    网络类瞬时错误（代理节点 TLS 抖动——2026-10-24 实测 ConnectError:
    EOF 连续出现）内部重试 3 次（5s 退避），单次抖动不再烧任务尝试
    额度；404/解析失败不重试（永久事实）。"""
    url = f"{config.WNACG_BASE}/download-index-aid-{int(aid)}.html"
    proxy = _proxy_url()
    if proxy is None:
        raise RuntimeError("未配置 TG_PROXY——wnacg HTML 站必须走代理")
    last = None
    for attempt in range(retries):
        try:
            r = httpx.get(url, proxy=proxy, trust_env=False,
                          headers={"User-Agent": config.WNACG_UA},
                          timeout=float(config.WNACG_FETCH_TIMEOUT_SECONDS),
                          follow_redirects=True)
        except Exception as e:
            last = f"下载页请求失败：{type(e).__name__}: {e}"
            if attempt < retries - 1:
                time.sleep(5)
            continue
        if r.status_code == 404:
            raise RuntimeError(f"aid {aid} 不存在（404）")
        if r.status_code != 200:
            raise RuntimeError(f"下载页 HTTP {r.status_code}")
        title, zip_url = parse_download_page(r.text)
        if not zip_url:
            raise RuntimeError("下载页解析不到直链（改版或限额提示页？）")
        return {"title": title or f"aid_{aid}", "zip_url": zip_url,
                "filename": sanitize_filename(title or f"aid_{aid}") + ".zip"}
    raise RuntimeError(last or "下载页请求失败：未知错误")


def download_zip_blocking(zip_url, dest, expected=None):
    """直连下载 zip 到 dest（.part 断点续传）。返回落盘大小；失败抛错。"""
    part = dest + ".part"
    headers = {"User-Agent": config.WNACG_UA}
    offset = os.path.getsize(part) if os.path.isfile(part) else 0
    if offset:
        headers["Range"] = f"bytes={offset}-"
    total = None
    with httpx.Client(trust_env=False, timeout=httpx.Timeout(60.0),
                      follow_redirects=True) as cli:
        with cli.stream("GET", zip_url, headers=headers) as resp:
            if resp.status_code in (403, 404):
                raise RuntimeError(f"CDN HTTP {resp.status_code}（限额或直链失效）")
            resp.raise_for_status()
            if offset and resp.status_code != 206:
                offset = 0   # 服务端不支持续传，从头
            length = resp.headers.get("Content-Length")
            total = offset + (int(length) if length else 0)
            mode = "ab" if offset else "wb"
            with open(part, mode) as f:
                for chunk in resp.iter_bytes(1024 * 512):
                    f.write(chunk)
    size = os.path.getsize(part)
    if total and size != total:
        raise RuntimeError(f"短读：{size} / {total} 字节，重试续传")
    if expected is not None and size != int(expected):
        raise RuntimeError(f"大小不符：{size} ≠ 页面声明 {expected}")
    os.replace(part, dest)
    return size


# ============================================================
# 115 落盘 + 解压入队
# ============================================================
def _remote_dir_for(task):
    """任务的目标 115 目录：漫画/ 或 漫画/<作者>/。"""
    base = config.WNACG_REMOTE_DIR
    sub = (task.get("subdir") or "").strip()
    return f"{base}/{sub}" if sub else base


def _remote_size_blocking(name, remote_dir):
    """gRPC 列目录找文件尺寸；目录不存在/不可读一律 None（= 文件不在）。

    新作者子目录首跑会踩「find by path not found」的 gRPC 异常（目录
    尚未建/CD2 尚未同步），吞掉按「不在」处理——轮询自会等到它出现。"""
    from . import cd2_api
    try:
        listing = cd2_api.list_remote_dir(remote_dir, limit=500)
    except Exception:
        return None
    if listing is None:
        return None
    for n, s, _d in listing:
        if n == name:
            return int(s)
    return None


async def _wait_remote_size(name, expect, remote_dir, tries=120, gap=15.0):
    """等 CD2 把挂载写入传到 115（gRPC 轮询对尺寸）。None=超时。"""
    for i in range(tries):
        size = await asyncio.to_thread(_remote_size_blocking, name, remote_dir)
        if size is not None and size == int(expect):
            return size
        if i % 8 == 7:
            logger.info(f"📖 等待 115 上传完成：{name}（第 {i + 1} 轮）")
        await asyncio.sleep(gap)
    return None


def _cbz_name(filename):
    """zip → cbz（漫画阅读器按后缀识别 cbz；容器就是 zip，只改后缀）。
    无扩展名也补 .cbz。"""
    name = str(filename or "").strip()
    if name.lower().endswith(".zip"):
        name = name[:-4]
    return (name or "download") + ".cbz"


async def _process_task(task):
    """处理一本：解析（若缺直链）→ 下载 → 落 115 → 解压入队。"""
    aid = task["aid"]
    # ① 解析（zip_url 空或下载报 403/404 时重拉下载页换新链）
    info = None
    if task.get("zip_url"):
        info = {"title": task.get("title"), "zip_url": task["zip_url"],
                "filename": task.get("filename")}
    if info is None:
        info = await asyncio.to_thread(fetch_album_info_blocking, aid)
        runtime_db.update_wnacg_task(
            aid, title=info["title"], zip_url=info["zip_url"],
            filename=info["filename"])
        task.update(info)

    # ② 下载到本地暂存
    staging = os.path.join(config.RUNTIME_DIR, "wnacg")
    os.makedirs(staging, exist_ok=True)
    local = os.path.join(staging, task["filename"] or f"aid_{aid}.zip")
    try:
        size = await asyncio.to_thread(
            download_zip_blocking, info["zip_url"], local)
    except RuntimeError as e:
        if "403" in str(e) or "404" in str(e):
            # 直链可能过期/限额：换新链再试一次
            info = await asyncio.to_thread(fetch_album_info_blocking, aid)
            runtime_db.update_wnacg_task(aid, zip_url=info["zip_url"])
            size = await asyncio.to_thread(
                download_zip_blocking, info["zip_url"], local)
        else:
            raise
    runtime_db.update_wnacg_task(aid, size_bytes=size)

    # ③ 落盘（2026-11-23 owner：改本地 V1/wnacg，不再经 115）：
    # 本地目录 → 直接落盘即完成（无需 CD2 上传/对账）；115 路径 → 原挂载
    # 上传流程保留（兼容可能的回切）
    from .extract_worker import mount_of
    remote_dir = _remote_dir_for(task)
    mount_dir = mount_of(remote_dir)
    # 非 /115open 路径 = 本地落盘（如 /Volumes/V1/wnacg）。
    # 2026-12-18 修复：此前写死 startswith("/Volumes/") 且后面无条件
    # os.makedirs(mount_dir)——本地路径 mount_dir 为 None → TypeError，
    # 每本 wnacg 都在落盘前炸（task 413606 实测）；本地分支改在下面建目标目录。
    local_dest = (mount_dir is None
                  and not str(remote_dir).startswith("/115open/"))
    if mount_dir is None and not local_dest:
        raise RuntimeError(f"挂载不可用：{remote_dir}"
                           "（CD2/挂载死了，稍后自动重试）")
    if local_dest:
        os.makedirs(remote_dir, exist_ok=True)
        # 本地直落：目标即 remote_dir（V1 本地卷，copy 完即到位）。
        # 2026-11-27 owner：本地落盘一律 zip→cbz（容器不变，只换后缀），
        # 任务文件名同步改掉——面板/通知/重试都按 cbz 显示。
        out_name = _cbz_name(task["filename"] or f"aid_{aid}.zip")
        target = os.path.join(remote_dir, out_name)
        if not (os.path.exists(target) and os.path.getsize(target) == size):
            await asyncio.to_thread(_copy_with_progress, local, target)
        got = os.path.getsize(target) if os.path.exists(target) else None
        if got != size:
            raise RuntimeError("本地落盘校验失败（大小不符），稍后重试")
        if out_name != task.get("filename"):
            runtime_db.update_wnacg_task(aid, filename=out_name)
            task["filename"] = out_name
    else:
        # 作者子目录可能不存在：挂载 mkdir 即 CD2 建远端目录——必须先建，
        # 后续 gRPC 列目录/上传对账才有处可查（首跑实测教训）
        os.makedirs(mount_dir, exist_ok=True)
        remote_now = await asyncio.to_thread(
            _remote_size_blocking, task["filename"], remote_dir)
        if remote_now != size:
            target = os.path.join(mount_dir, task["filename"])
            await asyncio.to_thread(_copy_with_progress, local, target)
            got = await _wait_remote_size(task["filename"], size, remote_dir)
            if got is None:
                raise RuntimeError("115 上传超时（CD2 未在时限内传完），稍后重试")
    try:
        os.remove(local)
    except OSError:
        pass

    # ④ 解压管线：本地落盘（/Volumes）跳过——extract worker 只认 /115open
    # 路径，本地落盘已是可直接读的 .cbz；115 路径照旧
    if not local_dest:
        ins, _skip = runtime_db.enqueue_extract_tasks(
            remote_dir, [(task["filename"], size)])
        if not ins:
            logger.info(f"📖 [aid {aid}] 解压任务已存在（幂等跳过）")
    return {"size": size, "title": task.get("title") or info["title"],
            "local": local_dest, "filename": task.get("filename")}


def _copy_with_progress(src, dst):
    """阻塞拷贝（线程跑）。"""
    done = 0
    with open(src, "rb") as fi, open(dst, "wb") as fo:
        while True:
            b = fi.read(4 * 1024 * 1024)
            if not b:
                break
            fo.write(b)
            done += len(b)


# ============================================================
# Worker
# ============================================================
async def wnacg_worker_loop():
    """常驻循环（SerialTaskWorker 框架实例；保留函数名兼容 app.py）。"""
    await _WORKER.run()


async def _run_one(task):
    from . import notify
    aid = task["aid"]
    title = task.get("title") or f"aid_{aid}"
    logger.info(f"📖 [aid {aid}] 开始：{title}")
    try:
        _CURRENT.update({"aid": aid, "title": title, "stage": "下载/上传"})
        result = await _process_task(task)
        runtime_db.complete_wnacg_task(aid, size_bytes=result["size"])
        from .history import append_history
        append_history(
            f"{time.strftime('%Y-%m-%d %H:%M:%S')} | wnacg | "
            f"{title} | {format_size(result['size'])} | 来源：wnacg下载")
        logger.info(f"📖 [aid {aid}] 完成：{title}（{format_size(result['size'])}）"
                    + ("→ V1/wnacg（cbz 本地直落）" if result.get("local")
                       else "→ 已入解压管线"))
        try:
            if result.get("local"):
                msg = (f"📖 漫画已下载（本地 cbz，可直接阅读）\n\n{title}\n"
                       f"大小：{format_size(result['size'])}\n"
                       f"位置：{_remote_dir_for(task)}/"
                       f"{result.get('filename') or task['filename']}")
            else:
                msg = (f"📖 漫画已转 115 并入解压管线\n\n{title}\n"
                       f"大小：{format_size(result['size'])}\n"
                       f"位置：{_remote_dir_for(task)}/{task['filename']}\n"
                       "解压回传的进度与结果由 115 解压管线另行通知。")
            await notify.notify_user(msg)
        except Exception:
            pass
    except asyncio.CancelledError:
        # 取消放回由 SerialTaskWorker 框架统一接管（2026-10-26 迁移）；
        # 本地半份 zip 下轮重下（download_zip_blocking 带 .part 断点续传，续传点有效）。
        raise
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        if any(m in err for m in _TRANSIENT_MARKS):
            # 瞬时故障（代理抖动/挂载抖动）：不占尝试上限，退避无限重试
            delay = min(300 * (2 ** min(int(task.get("attempts") or 0), 4)), 7200)
            runtime_db.postpone_wnacg_task(aid, err, delay_seconds=delay)
            logger.warning(f"📖 [aid {aid}] 瞬时故障不占上限：{err[:80]}"
                           f"，{delay}s 后重试")
            return
        st = runtime_db.fail_wnacg_task(
            aid, err, max_attempts=int(getattr(config, "WNACG_MAX_ATTEMPTS", 5)))
        logger.warning(f"📖 [aid {aid}] 失败：{err}"
                       + ("（已达上限，/wnacg retry 可重投）"
                          if st == runtime_db.WNACG_FAILED else "，退避重试"))
        try:
            if st == runtime_db.WNACG_FAILED:
                await notify.notify_user(
                    f"📖 漫画下载失败（已达重试上限）\n\n{title}\n"
                    f"原因：{err[:200]}\n可用 /wnacg retry {aid} 重投。")
        except Exception:
            pass
    finally:
        _CURRENT.clear()


def release_inflight():
    """优雅停机：在途任务放回 PENDING（框架兜底——取消路径已先放过）。"""
    return _WORKER.release_inflight()


# ── SerialTaskWorker 框架接线（2026-10-26 缺陷一迁移）──
from .task_worker import SerialTaskWorker   # noqa: E402


class _WnacgWorker(SerialTaskWorker):
    name = "📖 wnacg"

    def __init__(self):
        super().__init__()
        # config 现读（import 期零副作用；测试 patch 可生效）
        self.poll_seconds = 5.0
        self.idle_sleep = float(getattr(config, "WNACG_THROTTLE_SECONDS",
                                        10.0))
        # 周期租约回收（2026-11-22 哨兵告警的根修）：运行期领走的任务若
        # worker 卡死/异常退出，租约过期后 5 分钟内由框架回收回 PENDING——
        # 此前只有启动时 recover_startup 一次，运行期幽灵 PROCESSING
        # 永久卡死（哨兵每 30 分钟喊一次没人理）
        self.recover_seconds = 300.0

    def recover_periodic(self):
        runtime_db.recover_expired_wnacg_tasks()

    def claim(self):
        return runtime_db.claim_next_wnacg_task()

    async def process(self, task):
        await _run_one(task)

    def release(self, task):
        return runtime_db.release_wnacg_task(task["aid"])

    def recover_startup(self):
        runtime_db.recover_expired_wnacg_tasks()

    def paused(self):
        return _PAUSED["paused"]

    def startup_banner(self):
        return (f"📖 wnacg worker 已启动（串行一次一本，"
                f"节流 {self.idle_sleep}s，落 {config.WNACG_REMOTE_DIR}）")


_WORKER = _WnacgWorker()


# ============================================================
# 命令
# ============================================================
def _status_text():
    try:
        rows = runtime_db.list_wnacg_tasks(limit=15)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if not rows:
        return (f"{TEXT_PREFIX}\n队列为空。发送漫画地址入队：\n"
                "  /wnacg https://www.wnacg.com/photos-index-aid-398337.html")
    from collections import Counter
    counts = Counter(r["status"] for r in rows)
    head = " ".join(f"{s}={n}" for s, n in counts.items())
    lines = [f"{TEXT_PREFIX} wnacg 队列（{head}，最近 15 条）", ""]
    for r in rows:
        size = f" {format_size(r['size_bytes'])}" if r.get("size_bytes") else ""
        err = f"｜{str(r['error'])[:28]}" if r.get("error") else ""
        sub = f"→{r['subdir']}/ " if r.get("subdir") else ""
        lines.append(f"  [{r['status']}] #{r['aid']} "
                     f"{(r['title'] or '')[:30]}{size} {sub}{err}")
    lines.append("\n/wnacg retry <aid|all>｜/wnacg del <aid>")
    return "\n".join(lines)[:3900]


def command_reply(cmd_text):
    """/wnacg 命令入口（同步返回文本）。

    子命令认下划线标准形与空格形两种头（/wnacg_del N、/wnacg del N）：
    指令入口的 commands._canonical_command 会把空格形统一改写成下划线形
    （映射表 _COMMAND_SUBS），线上实际进来的**只有** /wnacg_del N。
    2026-12-20 前这里只按空白切：`_del` 粘在命令头上被丢掉、正文只剩
    aid → 落进「发地址入队」分支——已有的回「已在队列」、不存在的反而
    **新入队**，任务记录原样留着，指令台账还记 SUCCESS（owner 对同一任务
    点了 4 次删除都没删掉）。retry / stop / start 同理全失效。"""
    raw = str(cmd_text or "").strip()
    # 剥命令头（/wnacg、/wnacg@bot、/wnacg_xxx 均可），body 为空 = 状态视图
    parts = raw.split(None, 1)
    body = parts[1].strip() if len(parts) > 1 else ""
    cmd = parts[0].split("@")[0].lower() if parts else ""
    if cmd.startswith("/wnacg_"):
        # 下划线标准形：子命令粘在命令头上 → 还原成「子命令 + 正文」，
        # 与空格形走同一条解析（与 /115x、/asmr 的处理一致）
        body = " ".join(x for x in (cmd[len("/wnacg_"):], body) if x)
    low = body.lower()
    if not body:
        return _status_text()
    if low in ("stop", "start"):
        _PAUSED["paused"] = low == "stop"
        return (f"{TEXT_PREFIX} ⏸ 已暂停领取（在途跑完）" if low == "stop"
                else f"{TEXT_PREFIX} ▶️ 已恢复领取")
    parts = body.split()
    head, rest = parts[0], " ".join(parts[1:])
    if head.lower() == "retry":
        if not rest:
            return f"{TEXT_PREFIX} 用法：/wnacg retry <aid|all>"
        if rest.lower() == "all":
            n = runtime_db.retry_wnacg_task(None)
            return f"{TEXT_PREFIX} 🔁 重投 {n} 本 FAILED"
        if not rest.isdigit():
            return f"{TEXT_PREFIX} aid 须为数字"
        if runtime_db.retry_wnacg_task(int(rest)):
            return f"{TEXT_PREFIX} 🔁 #{rest} 已重投"
        return f"{TEXT_PREFIX} #{rest} 不在 FAILED 状态"
    if head.lower() == "del":
        if not rest.isdigit():
            return f"{TEXT_PREFIX} 用法：/wnacg del <aid>"
        # 回执说真话：没有这条记录就不能回「已移除」
        if not runtime_db.get_wnacg_task(int(rest)):
            return f"{TEXT_PREFIX} #{rest} 不存在（无需移除）"
        runtime_db.delete_wnacg_task(int(rest))
        return f"{TEXT_PREFIX} 🗑 已移除 #{rest}"
    aid = parse_wnacg_ref(head)
    if aid is None:
        return (f"{TEXT_PREFIX} 认不出 wnacg 地址。支持：\n"
                "  photos-index-aid-N.html / download-index-aid-N.html / 裸 aid\n"
                "  可带作者：/wnacg <地址> <作者名> → 漫画/<作者>/")
    author = sanitize_filename(rest.strip())[:60] if rest.strip() else None
    existed = runtime_db.get_wnacg_task(aid)
    if existed:
        size = f"｜{format_size(existed['size_bytes'])}" if existed.get("size_bytes") else ""
        sub = f"/{existed['subdir']}" if existed.get("subdir") else ""
        return (f"{TEXT_PREFIX} #{aid} 已在队列（{existed['status']}{size}）"
                f"：{existed.get('title') or ''}"
                f"（→ 漫画{sub or ''}）"[:3900])
    if runtime_db.enqueue_wnacg_task(aid, subdir=author):
        where = f"漫画/{author}/" if author else "漫画/"
        return (f"{TEXT_PREFIX} 📥 已入队 #{aid} → {where}\n"
                "串行下载中（每本间隔 10s 防限额），完成后通知；"
                "标题稍后解析回填。")
    return f"{TEXT_PREFIX} #{aid} 入队失败（DB）"
