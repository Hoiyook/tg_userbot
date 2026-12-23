"""acgdb.de 目录串行下载（/acg）—— OpenList API + Cloudflare 清关 + 代理下载。

2026-12-22 实测定稿的链路：

    /acg https://acgdb.de/3D/avharu/2026/2026-06
      ↓ 规范化站点路径（/3D/avharu/2026/2026-06；task 主键）
    POST {ACGDB_BASE}/api/fs/list（递归分页）→ 文件清单（name/size/hash_info）
    POST {ACGDB_BASE}/api/fs/get  → raw_url（proxy.acgdb.de/...?sign=v2.…）
      ⚠ /api/* 挂 Cloudflare Turnstile：必须带 cf_clearance（Chrome Agent
        专用 profile 过一次验证取得，~1 年有效；被拦时用 CDP 点复选框重取）
      ⚠ sign 绑定请求方 IP：API 与下载统一走 ACGDB_PROXY（Hiddify 12334），
        绝不回落直连（直连会 Invalid sign: ip mismatch）
      逐文件 GET raw_url（Range 断点续传 → .part → 大小/hash 对账 → rename）
      ↓ 落盘 ACGDB_LOCAL_DIR/<站点目录路径>/<原目录树>/<原文件名>
        （本地 V1/acgdb；已有同尺寸文件直接跳过，重启/重投天然续跑）

纪律：串行一次一个目录（一次只下一个文件）+ 文件间节流；任务队列走
TaskDomain（acgdb_tasks，schema v27）：租约 / 退避重试 / 重启恢复。
"""
import asyncio
import concurrent.futures
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.parse
from collections import deque

import httpx

from . import config
from . import runtime_db
from .chrome_agent import ChromeCDPClient, find_chrome_binary, wait_for_cdp
from .log import logger
from .naming import format_size, sanitize_filename

TEXT_PREFIX = "🗂"
_PAUSED = {"paused": False}
_ACQ_HOSTS = {"acgdb.de", "www.acgdb.de"}
_TRAIL_PUNCT = "。，,;；！!？?~～"


class CfBlockedError(RuntimeError):
    """Cloudflare 拦截了 API 请求（cookie 缺失/过期/风控）。"""


class SignExpiredError(RuntimeError):
    """proxy.acgdb.de 签名失效（过期/IP 不匹配；实测是 HTTP 200 Invalid sign 文本）。"""


class DownloadRejectedError(RuntimeError):
    """下载节点偶发 HTTP 403 空 body（最终 CDN 690666.xyz，约 1/5 概率）。

    与签名失效不同（签名失效是 200 text/html Invalid sign）；同一签名
    直链重试即可，属瞬时错误，不需要重取签名或刷新清关 cookie。"""


class RateLimitedError(RuntimeError):
    """下载节点 HTTP 429 限流（带可选 Retry-After）。"""

    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


class ApiError(RuntimeError):
    """站点 API 返回业务错误（路径不存在等）。"""


class HashMismatchError(RuntimeError):
    """落盘文件 hash 与站点声明不符（已删掉坏文件）。"""


# ============================================================
# 解析（纯函数）
# ============================================================
def parse_acgdb_ref(text):
    """URL / 站点路径 → 规范化站点路径（/3D/...）；认不出返回 None。

    支持：https://acgdb.de/<path>（www / http / 带 query/hash / 尾部斜杠 /
    percent 编码）、裸 acgdb.de/<path>、以 / 开头的站点路径；混合文本里
    带目录 URL 也认得（抽第一个链接）。拒绝外站、根路径与 .. 穿越。"""
    q = str(text or "").strip()
    if not q:
        return None
    m = re.search(r"https?://[^\s]+", q)
    if m:
        raw_url = m.group(0).rstrip(_TRAIL_PUNCT)
        parts = urllib.parse.urlsplit(raw_url)
        if parts.scheme not in ("http", "https"):
            return None
        if (parts.hostname or "").lower() not in _ACQ_HOSTS:
            return None
        path = parts.path or ""
    else:
        q = q.rstrip(_TRAIL_PUNCT)
        low = q.lower()
        if low.startswith("acgdb.de/"):
            path = "/" + q[len("acgdb.de/"):]
        elif low.startswith("www.acgdb.de/"):
            path = "/" + q[len("www.acgdb.de/"):]
        elif q.startswith("/"):
            path = q.split("?", 1)[0].split("#", 1)[0]
        else:
            return None
    path = urllib.parse.unquote(path)
    path = path.split("?", 1)[0].split("#", 1)[0]
    segs = []
    for seg in path.split("/"):
        if seg in ("", "."):
            continue
        if seg == ".." or "\x00" in seg or "\\" in seg:
            return None
        segs.append(seg)
    if not segs or any(s == ".." for s in segs):
        return None
    return "/" + "/".join(segs)


def is_acg_command(cmd_text):
    """/acg 或 /acg_<子命令>（/acgfoo 不算）。"""
    s = str(cmd_text or "").strip()
    head = s.split()[0] if s else ""
    return head.lower() == "/acg" or head.lower().startswith("/acg_")


def parse_acg_command(cmd_text):
    """命令 → (action, arg)。action ∈ status/stop/start/login/retry/del/enqueue。

    兼容下划线标准形与空格形（入口规范化把 `/acg retry` 改写成
    `/acg_retry`，剥 /acg 头后去前导下划线，与 asmr/wnacg 同法）。"""
    raw = str(cmd_text or "").strip()
    body = raw[len("/acg"):].strip() if raw[:4].lower() == "/acg" else raw
    if body.startswith("_"):
        body = body[1:].strip()
    if not body:
        return "status", None
    low = body.lower()
    if low in ("stop", "start", "login"):
        return low, None
    head, _, rest = body.partition(" ")
    hl = head.lower()
    if hl in ("retry", "del", "parallel"):
        return hl, rest.strip() or None
    return "enqueue", body


def label_for(path):
    """展示名：去前导 / 的站点目录路径。"""
    return str(path or "").strip().strip("/") or "/"


def dest_dir_for(path, root=None):
    """规范化站点路径 → 本地落盘目录（逐段 sanitize）。"""
    root = config.ACGDB_LOCAL_DIR if root is None else root
    segs = [sanitize_filename(s) for s in str(path).strip("/").split("/")
            if s]
    return os.path.join(root, *segs) if segs else root


def rel_parts_for(rel_path):
    """目录内相对路径 → 逐段 sanitize 的路径段列表。"""
    return [sanitize_filename(s) for s in str(rel_path).split("/") if s]


# ============================================================
# Cloudflare cookie（cf_clearance）存取与判定
# ============================================================
def _load_session():
    try:
        with open(config.ACGDB_SESSION_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError, TypeError):
        return None
    return data if isinstance(data, dict) else None


def load_cf_cookie():
    """读缓存的 cf_clearance；缺失/损坏返回 None。"""
    data = _load_session()
    if not data:
        return None
    cookie = str(data.get("cookie") or "").strip()
    return cookie or None


def load_cf_ua():
    """读取 cookie 时的浏览器 UA（cf_clearance 与 UA 绑定）；无返回 None。"""
    data = _load_session()
    if not data:
        return None
    ua = str(data.get("ua") or "").strip()
    return ua or None


def _user_agent():
    return load_cf_ua() or config.ACGDB_USER_AGENT


def save_cf_cookie(cookie, saved_at=None, ua=None):
    """原子落盘 cf_clearance + 取 cookie 时的浏览器 UA（0600）。"""
    cookie = str(cookie or "").strip()
    if not cookie:
        raise ValueError("cookie 不能为空")
    path = config.ACGDB_SESSION_FILE
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    tmp = f"{path}.{os.getpid()}.tmp"
    payload = {"cookie": cookie, "saved_at": int(saved_at or time.time())}
    if ua:
        payload["ua"] = str(ua).strip()
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except Exception:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def extract_cf_cookie(cookies):
    """CDP cookies 列表 → acgdb.de 的 cf_clearance 值；没有返回 None。"""
    for c in cookies or []:
        try:
            name = str(c.get("name") or "")
            domain = str(c.get("domain") or "").lower()
            value = str(c.get("value") or "")
        except AttributeError:
            continue
        if name == "cf_clearance" and domain.endswith("acgdb.de") and value:
            return value
    return None


def is_cf_challenge(title, body):
    """页面标题/正文是否还是 Cloudflare 安全验证页。"""
    t = str(title or "").lower()
    b = str(body or "").lower()
    if "just a moment" in t or "请稍候" in t:
        return True
    marks = ("正在进行安全验证", "请验证您是真人", "verify you are human",
             "checking your browser", "just a moment")
    return any(m in b for m in marks)


# ============================================================
# OpenList API（全部走固定代理 + cf_clearance）
# ============================================================
def _proxy():
    """固定出口代理（API 与下载必须同 IP，sign 绑定 IP）。"""
    return (getattr(config, "ACGDB_PROXY", "") or "").strip() or None


def _api_headers(referer_path, cookie):
    path = str(referer_path or "/")
    if not path.startswith("/"):
        path = "/" + path
    # HTTP 头必须是 ASCII：站点路径可能含日文/中文/空格（2026-12-22 实发：
    # 2026-05 的「Napoleon 前後腰振りBass Knight」→ httpx headers 构造
    # 直接 UnicodeEncodeError）。percent-encode 后再进 Referer。
    path = urllib.parse.quote(path, safe="/")
    h = {
        "User-Agent": _user_agent(),
        "Accept": "application/json, text/plain, */*",
        "Origin": config.ACGDB_BASE,
        "Referer": config.ACGDB_BASE + path,
    }
    if cookie:
        h["Cookie"] = f"cf_clearance={cookie}"
    return h


_API_RETRY_SLEEP = 2.0


def api_post_blocking(endpoint, payload, referer_path="/", cookie=None,
                      timeout=None):
    """POST 站点 API → data 字典；Cloudflare 拦截抛 CfBlockedError。

    瞬时网络错误（RemoteProtocolError / 连接断开 / 超时）和 429/5xx
    自动退避重试（2026-12-23 实发：fs/get 一次 Server disconnected 让整个
    目录任务失败）；403/HTML 挑战不重试，直接抛 CfBlockedError 交给
    worker 刷新清关 cookie。"""
    if cookie is None:
        cookie = load_cf_cookie()
    attempts = max(1, int(getattr(config, "ACGDB_API_RETRY", 4)))
    url = config.ACGDB_BASE + endpoint
    for attempt in range(attempts):
        kw = {
            "trust_env": False,
            "timeout": float(timeout or config.ACGDB_FETCH_TIMEOUT_SECONDS),
            "follow_redirects": True,
            "headers": _api_headers(referer_path, cookie),
        }
        proxy = _proxy()
        if proxy:
            kw["proxy"] = proxy
        try:
            with httpx.Client(**kw) as cli:
                r = cli.post(url, json=payload)
        except (httpx.HTTPError, TimeoutError, ConnectionError) as e:
            if attempt < attempts - 1:
                delay = min(_API_RETRY_SLEEP * (2 ** attempt), 60.0)
                logger.warning(
                    f"🗂 API 请求失败（{type(e).__name__}: "
                    f"{str(e)[:80]}），{delay:.1f}s 后重试"
                    f"（{attempt + 1}/{attempts - 1}）…")
                time.sleep(delay)
                continue
            raise RuntimeError(
                f"API 请求失败：{type(e).__name__}: {e}") from e
        ct = (r.headers.get("content-type") or "").lower()
        if r.status_code == 403 or "text/html" in ct:
            raise CfBlockedError(f"Cloudflare 拦截（HTTP {r.status_code}）")
        if (r.status_code in (429, 500, 502, 503, 504)
                and attempt < attempts - 1):
            delay = min(_API_RETRY_SLEEP * (2 ** attempt), 60.0)
            if r.status_code == 429:
                try:
                    delay = max(0.0, min(float(
                        r.headers.get("retry-after")), 300.0))
                except (TypeError, ValueError):
                    pass
            logger.warning(
                f"🗂 API HTTP {r.status_code}，{delay:.1f}s 后重试"
                f"（{attempt + 1}/{attempts - 1}）…")
            time.sleep(delay)
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"API HTTP {r.status_code}")
        try:
            j = r.json()
        except ValueError as e:
            raise CfBlockedError(
                "站点返回非 JSON（疑似 Cloudflare 挑战页）") from e
        if not isinstance(j, dict):
            raise ApiError("站点返回格式异常")
        code = j.get("code")
        if code != 200:
            raise ApiError(
                f"站点 API 错误：{j.get('message') or code}"
                f"（{payload.get('path', '') if isinstance(payload, dict) else ''}）")
        return j.get("data") or {}
    raise RuntimeError("API 请求失败：重试耗尽")


def list_dir_blocking(path, cookie=None):
    """列一个目录的全部条目（跟随 total 分页）。"""
    items = []
    page = 1
    per = max(1, int(getattr(config, "ACGDB_PAGE_SIZE", 100)))
    while True:
        data = api_post_blocking(
            "/api/fs/list",
            {"path": path, "password": "", "page": page,
             "per_page": per, "refresh": False},
            referer_path=path, cookie=cookie)
        content = data.get("content") or []
        items.extend(content)
        total = int(data.get("total") or 0)
        if not content:
            break
        if total and len(items) >= total:
            break
        if len(content) < per:
            break
        page += 1
        if page > 10000:
            raise RuntimeError("目录分页异常（>10000 页）")
    return items


def list_tree_blocking(root_path, cookie=None):
    """递归列目录 → 文件清单 [{path, size, hash_info}]（按路径排序）。"""
    root = str(root_path or "").rstrip("/")
    files = []
    queue = [root]
    seen = set()
    while queue:
        d = queue.pop(0)
        if d in seen:
            continue
        seen.add(d)
        if len(seen) > 2000:
            raise RuntimeError("目录数过多（>2000），疑似异常目录树")
        for item in list_dir_blocking(d, cookie=cookie):
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            if not name or name in (".", ".."):
                continue
            full = (root + "/" + name) if not d else (d.rstrip("/") + "/" + name)
            if item.get("is_dir"):
                queue.append(full)
                continue
            hi = item.get("hash_info")
            if not isinstance(hi, dict):
                hi = {}
            files.append({"path": full,
                          "size": int(item.get("size") or 0),
                          "hash_info": hi})
    files.sort(key=lambda f: f["path"])
    return files


def get_raw_url_blocking(file_path, cookie=None):
    """fs/get → (带签名的下载直链, hash_info)。"""
    data = api_post_blocking(
        "/api/fs/get", {"path": file_path, "password": ""},
        referer_path=file_path, cookie=cookie)
    raw = str(data.get("raw_url") or "").strip()
    if not raw or data.get("is_dir"):
        raise ApiError(f"文件没有下载链接：{file_path}")
    hi = data.get("hash_info")
    if not isinstance(hi, dict):
        hi = {}
    return raw, hi


# ============================================================
# 下载（Range 断点续传 + 大小/hash 对账）
# ============================================================
_SIGN_RETRY_SLEEP = 1.0
_FILE_RETRY_SLEEP = 2.0
_RATE_LIMIT_BASE_SLEEP = 5.0


def pick_hash(hash_info):
    """从 hash_info 选最强可用摘要 → (algo, hex) 或 None。"""
    if not isinstance(hash_info, dict):
        return None
    for algo in ("sha256", "sha1", "md5"):
        val = str(hash_info.get(algo) or "").strip().lower()
        expect = {"sha256": 64, "sha1": 40, "md5": 32}[algo]
        if len(val) == expect and all(c in "0123456789abcdef" for c in val):
            return algo, val
    return None


def _file_digest(path, algo):
    h = hashlib.new(algo)
    with open(path, "rb") as f:
        while True:
            b = f.read(1024 * 1024)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def verify_hash_or_raise(path, hash_info):
    """hash_info 有可用摘要就校验；不符删文件并抛 HashMismatchError。"""
    pick = pick_hash(hash_info)
    if pick is None:
        return
    algo, want = pick
    got = _file_digest(path, algo)
    if got != want:
        try:
            os.remove(path)
        except OSError:
            pass
        raise HashMismatchError(
            f"{algo} 校验失败：{got[:16]}… ≠ 声明 {want[:16]}…")


def _download_once(url, part, proxy=None, on_position=None, timeout=None):
    """单次 GET 下载到 part（Range 续传；异常上抛给调用方重试）。"""
    headers = {"User-Agent": _user_agent()}
    offset = os.path.getsize(part) if os.path.isfile(part) else 0
    if offset:
        headers["Range"] = f"bytes={offset}-"
    kw = {
        "trust_env": False,
        "timeout": httpx.Timeout(
            float(timeout or config.ACGDB_FILE_TIMEOUT_SECONDS)),
        "follow_redirects": True,
    }
    if proxy:
        kw["proxy"] = proxy
    window = float(getattr(config, "ACGDB_STALL_WINDOW_SECONDS", 60.0))
    floor = int(getattr(config, "ACGDB_STALL_FLOOR_BYTES", 256 * 1024))
    win_t0 = time.monotonic()
    win_bytes = 0
    with httpx.Client(**kw) as cli:
        with cli.stream("GET", url, headers=headers) as resp:
            status = resp.status_code
            if status == 401:
                raise SignExpiredError(f"下载被拒（HTTP {status}）")
            if status == 403:
                # 2026-12-22 实测：最终 CDN 690666.xyz 间歇返回 403 空 body
                # （server: cloudflare、无 content-type）——不是签名失效，
                # 当瞬时错误重试同一签名直链即可。
                raise DownloadRejectedError(
                    "下载节点拒绝（HTTP 403，CDN 偶发空 body）")
            if status == 404:
                raise RuntimeError("文件不存在（HTTP 404）")
            if status == 429:
                ra = None
                try:
                    ra = float(resp.headers.get("retry-after"))
                except (TypeError, ValueError):
                    ra = None
                raise RateLimitedError("下载被限流（HTTP 429）",
                                       retry_after=ra)
            if status not in (200, 206):
                raise RuntimeError(f"下载 HTTP {status}")
            ct = (resp.headers.get("content-type") or "").lower()
            if "text/" in ct or "json" in ct or "html" in ct:
                try:
                    body = resp.read()[:160].decode("utf-8", "replace")
                except Exception:
                    body = ""
                raise SignExpiredError(f"下载链接失效：{body.strip()}")
            if offset and status != 206:
                offset = 0
                if on_position:
                    on_position(0)
                mode = "wb"
            else:
                mode = "ab" if offset else "wb"
            os.makedirs(os.path.dirname(os.path.abspath(part)),
                        exist_ok=True)
            written = offset
            with open(part, mode) as f:
                for chunk in resp.iter_bytes(1024 * 512):
                    if not chunk:
                        continue
                    f.write(chunk)
                    written += len(chunk)
                    win_bytes += len(chunk)
                    if on_position:
                        on_position(written)
                    now = time.monotonic()
                    if now - win_t0 >= window:
                        if win_bytes < floor:
                            raise TimeoutError(
                                f"下载流速过低（{int(now - win_t0)}s 仅 "
                                f"{win_bytes} 字节）")
                        win_t0 = now
                        win_bytes = 0
            return written


def download_file_blocking(file_path, dest, expected_size, hash_info=None,
                           on_position=None, cookie=None,
                           max_sign_retries=2):
    """下载单文件：fs/get 拿签名 → Range 续传 .part → 大小/hash 对账 → rename。

    签名失效（403/text 响应）自动重新 fs/get（最多 max_sign_retries 次）；
    其他网络异常原样上抛，.part 保留给任务级重试续传。"""
    os.makedirs(os.path.dirname(os.path.abspath(dest)), exist_ok=True)
    part = dest + ".part"
    if (os.path.isfile(part) and expected_size
            and os.path.getsize(part) == int(expected_size)):
        verify_hash_or_raise(part, hash_info or {})
        os.replace(part, dest)
        return int(expected_size)
    hi = hash_info or {}
    raw_url = None
    sign_fails = 0
    sign_limit = max(1, int(max_sign_retries))
    zero_progress_fails = 0
    retry_limit = max(1, int(getattr(
        config, "ACGDB_FILE_RETRY_LIMIT", 4)))
    rate_fails = 0
    rate_limit = max(1, int(getattr(
        config, "ACGDB_RATE_LIMIT_RETRY", 6)))
    last_progress_size = (os.path.getsize(part)
                          if os.path.isfile(part) else 0)
    while True:
        if raw_url is None:
            raw_url, fresh_hi = get_raw_url_blocking(file_path,
                                                     cookie=cookie)
            if not hi:
                hi = fresh_hi
        try:
            _download_once(raw_url, part, proxy=_proxy(),
                           on_position=on_position)
            break
        except SignExpiredError as e:
            raw_url = None
            sign_fails += 1
            if sign_fails >= sign_limit:
                raise RuntimeError(
                    f"下载链接失效（重取签名仍失败）：{e}")
            time.sleep(_SIGN_RETRY_SLEEP)
        except RateLimitedError as e:
            # HTTP 429 限流：按 Retry-After（或指数退避）等待后重试同一
            # 签名直链，不再一次 429 就失败整个目录任务。
            rate_fails += 1
            if rate_fails >= rate_limit:
                raise RuntimeError(
                    f"下载被限流（HTTP 429，连续 {rate_fails} 次）")
            if e.retry_after is not None:
                delay = float(e.retry_after)
            else:
                delay = _RATE_LIMIT_BASE_SLEEP * (2 ** (rate_fails - 1))
            delay = max(0.0, min(delay, 300.0))
            logger.warning(
                f"🗂 下载被限流（HTTP 429），{delay:.0f}s 后重试"
                f"（{rate_fails}/{rate_limit}）…")
            time.sleep(delay)
            continue
        except (httpx.HTTPError, TimeoutError, ConnectionError,
                DownloadRejectedError) as e:
            # 2026-12-22 实发：代理/远端下 300MB 文件时中途掐断连接
            # （RemoteProtocolError: peer closed connection...）。此前
            # 直接抛给任务层，5 次后整目录 FAILED；现在单文件内自动从
            # .part 断点 Range 续传，只有连续无进展才放弃。
            now_size = (os.path.getsize(part)
                        if os.path.isfile(part) else 0)
            if expected_size and now_size >= int(expected_size):
                break   # 已下满：交给下面 size/hash 对账
            if now_size > last_progress_size:
                last_progress_size = now_size
                zero_progress_fails = 0
            else:
                zero_progress_fails += 1
            if zero_progress_fails >= retry_limit:
                raise RuntimeError(
                    f"下载反复中断（连续 {zero_progress_fails} 次无进展）："
                    f"{type(e).__name__}: {e}")
            delay = min(_FILE_RETRY_SLEEP
                        * (2 ** max(0, zero_progress_fails - 1)), 60.0)
            logger.warning(
                f"🗂 下载中断（{type(e).__name__}: {str(e)[:80]}），"
                f"{now_size}/{expected_size} 字节，{delay:.1f}s 后自动"
                "断点续传重试…")
            time.sleep(delay)
            continue
    size = os.path.getsize(part) if os.path.isfile(part) else -1
    if expected_size and size != int(expected_size):
        try:
            os.remove(part)
        except OSError:
            pass
        raise RuntimeError(f"大小不符：{size} ≠ 站点声明 {expected_size}")
    if hi:
        verify_hash_or_raise(part, hi)
    os.replace(part, dest)
    return size


# ============================================================
# Cloudflare 清关（Chrome Agent CDP：过 Turnstile → 取 cf_clearance）
# ============================================================
_CF_POLL_SECONDS = 1.0
_CF_CLICK_GAP_SECONDS = 4.0
_JS_STATE = (
    "(()=>{let b='';try{b=document.body?"
    "document.body.innerText.slice(0,200):''}catch(e){}"
    "return JSON.stringify({t:document.title||'',u:location.href||'',"
    "b:b})})()")
_JS_TURNSTILE_POINT = (
    "(()=>{const out=[];const walk=(root)=>{for(const el of "
    "root.querySelectorAll('*')){try{const r=el.getBoundingClientRect();"
    "if(r.width>0&&r.height>0){const tag=el.tagName||'';"
    "const src=el.getAttribute?el.getAttribute('src')||'':'';"
    "const role=el.getAttribute?el.getAttribute('role')||'':'';"
    "const type=el.getAttribute?el.getAttribute('type')||'':'';"
    "if(tag==='IFRAME'&&src.includes('challenges.cloudflare.com'))"
    "out.push({x:r.x+20,y:r.y+r.height/2,w:r.width,h:r.height,k:'iframe'});"
    "if(role==='checkbox'||(tag==='INPUT'&&type==='checkbox'))"
    "out.push({x:r.x+r.width/2,y:r.y+r.height/2,w:r.width,h:r.height,"
    "k:'checkbox'});}if(el.shadowRoot)walk(el.shadowRoot);}catch(e){}}};"
    "walk(document);if(!out.length){for(const el of "
    "document.querySelectorAll('div')){const r=el.getBoundingClientRect();"
    "if(r.width>=200&&r.width<=600&&r.height>=45&&r.height<=100&&"
    "(!el.innerText||!el.innerText.trim()))out.push({x:r.x+24,"
    "y:r.y+r.height/2,w:r.width,h:r.height,k:'turnstile-widget'});}}"
    "return JSON.stringify(out[0]||null)})()")


_CF_IFRAME_SRC = "challenges.cloudflare.com"


def _find_cf_iframe_backend_id(root):
    """CDP DOM.getDocument(pierce=True) 树 → Turnstile iframe 的 backendNodeId。

    Turnstile 小组件挂在 closed shadow root 里，页面 JS 的 querySelector
    看不到；CDP 的 pierce 树会展开 shadowRoots/contentDocument，能定位到
    真实 iframe 节点。"""
    if not isinstance(root, dict):
        return None
    stack = [root]
    seen = set()
    while stack:
        node = stack.pop()
        if not isinstance(node, dict):
            continue
        key = id(node)
        if key in seen:
            continue
        seen.add(key)
        tag = str(node.get("nodeName") or "").upper()
        attrs = node.get("attributes") or []
        a = dict(zip(attrs[0::2], attrs[1::2]))
        src = str(a.get("src") or "")
        if tag == "IFRAME" and _CF_IFRAME_SRC in src:
            return node.get("backendNodeId")
        for c in node.get("children") or []:
            stack.append(c)
        for c in node.get("shadowRoots") or []:
            stack.append(c)
        cd = node.get("contentDocument")
        if isinstance(cd, dict):
            stack.append(cd)
    return None


async def _dom_turnstile_point(client, sid):
    """CDP pierce DOM 定位 Turnstile iframe → 复选框点击坐标（左内 20px）。"""
    try:
        await client.command("DOM.enable", {}, timeout=10, session_id=sid)
    except Exception:
        pass
    doc = await client.command(
        "DOM.getDocument", {"depth": -1, "pierce": True},
        timeout=15, session_id=sid)
    bid = _find_cf_iframe_backend_id((doc or {}).get("root"))
    if not bid:
        return None
    bm = await client.command(
        "DOM.getBoxModel", {"backendNodeId": bid}, timeout=10,
        session_id=sid)
    model = (bm or {}).get("model") or {}
    quad = (model.get("border") or model.get("content")
            or model.get("padding") or [])
    if len(quad) < 8:
        return None
    xs = quad[0::2]
    ys = quad[1::2]
    try:
        x0, x1 = min(xs), max(xs)
        y0, y1 = min(ys), max(ys)
    except TypeError:
        return None
    if x1 <= x0 or y1 <= y0:
        return None
    return {"x": float(x0) + 20.0, "y": (float(y0) + float(y1)) / 2.0}


async def _find_turnstile_point(client, sid):
    res = await client.command(
        "Runtime.evaluate",
        {"expression": _JS_TURNSTILE_POINT, "returnByValue": True},
        timeout=10, session_id=sid)
    raw = (res or {}).get("result", {}).get("value")
    pt = None
    try:
        pt = json.loads(raw) if isinstance(raw, str) else None
    except ValueError:
        pt = None
    if isinstance(pt, dict):
        try:
            return {"x": float(pt["x"]), "y": float(pt["y"])}
        except (KeyError, TypeError, ValueError):
            pass
    try:
        return await _dom_turnstile_point(client, sid)
    except Exception:
        return None


async def _click_point(client, sid, pt):
    x, y = pt["x"], pt["y"]
    await client.command("Input.dispatchMouseEvent",
                         {"type": "mouseMoved", "x": x, "y": y,
                          "button": "none"}, timeout=10, session_id=sid)
    await asyncio.sleep(0.05)
    await client.command("Input.dispatchMouseEvent",
                         {"type": "mousePressed", "x": x, "y": y,
                          "button": "left", "buttons": 1,
                          "clickCount": 1}, timeout=10, session_id=sid)
    await asyncio.sleep(0.05)
    await client.command("Input.dispatchMouseEvent",
                         {"type": "mouseReleased", "x": x, "y": y,
                          "button": "left", "buttons": 0,
                          "clickCount": 1}, timeout=10, session_id=sid)


def _free_cf_port():
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _cf_chrome_proxy():
    proxy = (getattr(config, "CHROME_PROXY_SERVER", None)
             or getattr(config, "ACGDB_PROXY", "") or "").strip()
    if proxy.startswith("http://") and "12334" in proxy:
        # Hiddify 12334 是 mixed 端口，Chrome 下 socks5 更稳
        proxy = "socks5://" + proxy[len("http://"):]
    return proxy or None


def _launch_temp_cf_chrome():
    """起一个全新的临时有头 Chrome（独立临时 profile）过 Turnstile。

    2026-12-22 实发：Chrome Agent 长驻 Chrome（升级后仍跑旧版 158 / 长驻
    profile）在 Cloudflare 交互验证里点了复选框也一直不通过；全新进程 +
    全新 profile（当前 159）能稳定通过。每次刷新起临时实例、用完即关。"""
    binary = find_chrome_binary()
    if not binary:
        raise RuntimeError("找不到 Chrome 可执行文件（过 Cloudflare 验证需要）")
    port = _free_cf_port()
    profile_dir = tempfile.mkdtemp(prefix="acgdb_cf_chrome_")
    cmd = [binary, f"--user-data-dir={profile_dir}",
           f"--remote-debugging-port={port}",
           "--remote-debugging-address=127.0.0.1"]
    proxy = _cf_chrome_proxy()
    if proxy:
        cmd.append(f"--proxy-server={proxy}")
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            start_new_session=True)
    return proc, port, profile_dir


def _cleanup_temp_cf_chrome(proc, profile_dir):
    try:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
    except Exception:
        pass
    if profile_dir:
        shutil.rmtree(profile_dir, ignore_errors=True)


async def refresh_cf_cookie_async(timeout=None, target_path="/"):
    """用 Chrome Agent CDP 过 Cloudflare Turnstile，取 cf_clearance 并落盘。

    复用的是 Chrome Agent 的专用 profile（~/tg_chrome_agent_profile）——
    与 API 下载共用 Hiddify 出口 IP。失败抛 RuntimeError（Chrome Agent
    未运行 / Turnstile 未通过 / 取不到 cookie）。"""
    budget = float(timeout if timeout is not None
                   else getattr(config, "ACGDB_CF_TIMEOUT_SECONDS", 45.0))
    proc, port, profile_dir = _launch_temp_cf_chrome()
    client = None
    target_id = None
    try:
        ws_url = await wait_for_cdp("127.0.0.1", port, 20.0)
        if not ws_url:
            raise RuntimeError(
                "临时 Chrome 启动失败（CDP 端口未就绪）")
        client = ChromeCDPClient(ws_url)
        await client.connect()
        target_id = await client.open_tab("about:blank")
        attach = await client.command(
            "Target.attachToTarget",
            {"targetId": target_id, "flatten": True})
        sid = (attach or {}).get("sessionId")
        if not sid:
            raise RuntimeError("CDP 附加标签页失败（无 sessionId）")
        # 2026-12-22 实发：Target.createTarget 默认开的是后台 tab——
        # 不激活/提到前台时 Input.dispatchMouseEvent 点不动 Turnstile 复选框
        # （页面一直停在安全验证，刷新 cookie 超时失败）。必须先把目标
        # 激活并把页面提到前台。
        try:
            await client.command("Target.activateTarget",
                                 {"targetId": target_id}, timeout=10)
        except Exception:
            pass
        await client.command("Page.enable", {}, session_id=sid)
        await client.command("Runtime.enable", {}, session_id=sid)
        try:
            await client.command("Page.bringToFront", {}, timeout=10,
                                 session_id=sid)
        except Exception:
            pass
        url = config.ACGDB_BASE + (target_path or "/")
        await client.command("Page.navigate", {"url": url}, session_id=sid)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + budget
        last_click = -1e9
        clicks = 0
        passed = False
        while loop.time() < deadline:
            await asyncio.sleep(_CF_POLL_SECONDS)
            try:
                res = await client.command(
                    "Runtime.evaluate",
                    {"expression": _JS_STATE, "returnByValue": True},
                    timeout=10, session_id=sid)
            except Exception:
                continue
            raw = (res or {}).get("result", {}).get("value")
            try:
                st = json.loads(raw) if isinstance(raw, str) else {}
            except ValueError:
                st = {}
            if not isinstance(st, dict):
                st = {}
            title = str(st.get("t") or "")
            body = str(st.get("b") or "")
            loc = str(st.get("u") or "")
            if loc and "acgdb.de" in loc and not is_cf_challenge(title, body):
                passed = True
                break
            if (is_cf_challenge(title, body) and clicks < 2
                    and loop.time() - last_click >= _CF_CLICK_GAP_SECONDS):
                try:
                    pt = await _find_turnstile_point(client, sid)
                except Exception:
                    pt = None
                if pt:
                    await _click_point(client, sid, pt)
                    clicks += 1
                    last_click = loop.time()
        if not passed:
            raise RuntimeError(
                "Cloudflare 验证未通过（Turnstile 未自动通过）")
        try:
            ck = await client.command("Storage.getCookies", {},
                                      timeout=10, session_id=sid)
        except Exception:
            ck = await client.command("Network.getAllCookies", {},
                                      timeout=10, session_id=sid)
        cookie = extract_cf_cookie((ck or {}).get("cookies"))
        if not cookie:
            raise RuntimeError("验证已过但未取到 cf_clearance cookie")
        ua = ""
        try:
            r = await client.command(
                "Runtime.evaluate",
                {"expression": "navigator.userAgent",
                 "returnByValue": True},
                timeout=10, session_id=sid)
            ua = str((r or {}).get("result", {}).get("value")
                     or "").strip()
        except Exception:
            ua = ""
        save_cf_cookie(cookie, ua=ua or None)
        return cookie
    finally:
        if client is not None:
            if target_id:
                try:
                    await client.close_tab(target_id)
                except Exception:
                    pass
            try:
                await client.command("Browser.close", timeout=5)
            except Exception:
                pass
            try:
                await client.close()
            except Exception:
                pass
        _cleanup_temp_cf_chrome(proc, profile_dir)


# ============================================================
# 并行配置（runtime/acgdb_config.json，/acg parallel N 实时改）
# ============================================================
def _parallel_bounds():
    lo = max(1, int(getattr(config, "ACGDB_PARALLEL_MIN", 1)))
    hi = max(lo, int(getattr(config, "ACGDB_PARALLEL_MAX", 6)))
    return lo, hi


def load_parallel_config():
    """读 runtime 配置里的 parallel；缺失/损坏返回 None。"""
    try:
        with open(config.ACGDB_CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    try:
        n = int(data.get("parallel"))
    except (TypeError, ValueError):
        return None
    lo, hi = _parallel_bounds()
    return max(lo, min(hi, n))


def get_parallel():
    """当前并行列数（实时读配置文件；缺失用默认 2）。"""
    n = load_parallel_config()
    if n is None:
        lo, hi = _parallel_bounds()
        n = int(getattr(config, "ACGDB_PARALLEL_DEFAULT", 2))
        n = max(lo, min(hi, n))
    return n


def save_parallel_config(n):
    n = int(n)
    path = config.ACGDB_CONFIG_FILE
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"parallel": n}, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


# ============================================================
# 目录任务（worker 线程里跑：目录内多文件并行，配置实时生效）
# ============================================================
_SCHED_POLL_SECONDS = 0.5
_ACGDB_EXECUTOR = concurrent.futures.ThreadPoolExecutor(
    max_workers=1, thread_name_prefix="acgdb-dl")
_ACGDB_FILE_EXECUTOR = concurrent.futures.ThreadPoolExecutor(
    max_workers=int(getattr(config, "ACGDB_PARALLEL_MAX", 6)),
    thread_name_prefix="acgdb-file")


def run_acgdb(path, running=None):
    """阻塞处理一个目录任务：递归列目录 → 目录内并行下载（同尺寸跳过）→ 落盘。

    并行路数每轮调度重新读 ``get_parallel()``（/acg parallel N 实时生效）：
    调大立即多派发；调小不打断在途，等在途降到新值以下再派发。"""
    running = running if running is not None else {}
    files = list_tree_blocking(path)
    if not files:
        raise RuntimeError(f"目录为空：{path}")
    total = sum(int(f.get("size") or 0) for f in files)
    root_path = str(path).rstrip("/")
    prefix = root_path + "/"
    dest_dir = dest_dir_for(path)
    os.makedirs(dest_dir, exist_ok=True)

    lock = threading.Lock()
    agg = {"done": 0, "done_bytes": 0, "desired": get_parallel(),
           "active": {}}
    head = {"started": running.get("started"),
            "path": path, "label": label_for(path)}

    def _snapshot_locked():
        act = sorted(agg["active"].values(), key=lambda x: x["index"])
        active_copy = [{
            "index": a["index"], "file": a["file"],
            "file_path": a["path"], "cur_bytes": a["cur_bytes"],
            "file_size": a["file_size"]} for a in act]
        cur_bytes = agg["done_bytes"] + sum(a["cur_bytes"] for a in act)
        pct = (round(min(100.0, 100.0 * cur_bytes / total), 1)
               if total else 0.0)
        snap = {"path": head["path"], "label": head["label"],
                "total": len(files), "index": agg["done"],
                "done_files": agg["done"], "file": "",
                "done_bytes": cur_bytes, "pct": pct,
                "parallel": agg["desired"], "active": active_copy}
        if head["started"] is not None:
            snap["started"] = head["started"]
        running.update(snap)

    pending = deque()
    skipped = 0
    for i, f in enumerate(files, 1):
        fp = str(f.get("path") or "")
        if not fp.startswith(prefix):
            raise RuntimeError(f"文件路径越界：{fp}")
        parts = rel_parts_for(fp[len(prefix):])
        if not parts:
            continue
        target = os.path.join(dest_dir, *parts)
        size = int(f.get("size") or 0)
        entry = {"index": i, "path": fp, "target": target,
                 "file": parts[-1], "size": size,
                 "hash_info": f.get("hash_info") or {}}
        if os.path.isfile(target) and os.path.getsize(target) == size:
            skipped += 1
            agg["done"] += 1
            agg["done_bytes"] += size
        else:
            pending.append(entry)

    with lock:
        _snapshot_locked()
    runtime_db.ACGDB_TASKS.update(path, total_files=len(files),
                                  size_bytes=total)
    if agg["done"]:
        runtime_db.ACGDB_TASKS.update(path, done_files=agg["done"])

    active = {}   # Future -> entry
    first_error = None
    throttle = float(getattr(config, "ACGDB_THROTTLE_SECONDS", 0.0))
    next_launch_at = 0.0

    def _launch(entry):
        state = {"index": entry["index"], "file": entry["file"],
                 "path": entry["path"], "file_size": entry["size"],
                 "cur_bytes": 0}
        with lock:
            agg["active"][entry["index"]] = state
            _snapshot_locked()

        def on_position(pos, _s=state):
            pos = int(pos or 0)
            if _s["file_size"]:
                pos = min(pos, _s["file_size"])
            with lock:
                _s["cur_bytes"] = pos
                _snapshot_locked()

        def _work():
            return download_file_blocking(
                entry["path"], entry["target"], entry["size"],
                entry["hash_info"], on_position=on_position)

        fut = _ACGDB_FILE_EXECUTOR.submit(_work)
        active[fut] = entry

    while pending or active:
        desired = get_parallel()
        with lock:
            agg["desired"] = desired
        if first_error is None:
            now = time.monotonic()
            launched = False
            while (len(active) < desired and pending
                   and now >= next_launch_at):
                entry = pending.popleft()
                _launch(entry)
                launched = True
                now = time.monotonic()
                if throttle > 0:
                    next_launch_at = now + throttle
            if launched:
                with lock:
                    _snapshot_locked()
        if active:
            timeout = _SCHED_POLL_SECONDS
            if first_error is None and throttle > 0 and pending:
                timeout = min(timeout,
                              max(0.01, next_launch_at - time.monotonic()))
            done, _ = concurrent.futures.wait(
                list(active.keys()), timeout=max(0.01, timeout),
                return_when=concurrent.futures.FIRST_COMPLETED)
            for fut in done:
                entry = active.pop(fut)
                err = None
                size = None
                try:
                    size = fut.result()
                except Exception as e:
                    err = e
                done_now = None
                with lock:
                    agg["active"].pop(entry["index"], None)
                    if err is None:
                        finished_size = (int(size) if size
                                         else entry["size"])
                        agg["done"] += 1
                        agg["done_bytes"] += finished_size
                        done_now = agg["done"]
                    _snapshot_locked()
                if err is not None:
                    logger.warning(
                        f"🗂 [acgdb] 文件失败：{entry['path']}："
                        f"{type(err).__name__}: {err}")
                    if first_error is None:
                        first_error = err
                    pending.clear()
                else:
                    try:
                        runtime_db.ACGDB_TASKS.update(
                            path, done_files=done_now)
                        runtime_db.ACGDB_TASKS.renew_lease(path)
                    except Exception:
                        pass
        else:
            if not pending:
                break
            if first_error is not None:
                break
            wait = _SCHED_POLL_SECONDS
            if throttle > 0:
                wait = min(wait,
                           max(0.01, next_launch_at - time.monotonic()))
            time.sleep(max(0.01, wait))

    if first_error is not None:
        with lock:
            _snapshot_locked()
        raise first_error
    with lock:
        agg["done_bytes"] = total
        agg["active"].clear()
        _snapshot_locked()
        running["pct"] = 100.0
        running["done_bytes"] = total
        running["active"] = []
        running["file"] = ""
    return {"files": agg["done"], "total": len(files), "skipped": skipped,
            "size": total, "dest_dir": dest_dir, "label": label_for(path)}


_TRANSIENT_TASK_MARKS = (
    "ConnectError", "RemoteProtocolError", "ReadError", "ReadTimeout",
    "WriteError", "WriteTimeout", "Timeout", "TimeoutException",
    "PoolTimeout", "ProxyError", "NetworkError", "TransportError",
    "SSL", "UNEXPECTED_EOF", "Server disconnected",
    "peer closed connection", "Broken pipe", "Connection reset",
    "ConnectionError", "下载反复中断", "下载被限流", "下载被拒",
    "下载链接失效", "HTTP 429", "HTTP 500", "HTTP 502", "HTTP 503",
    "HTTP 504", "API 请求失败", "Cloudflare",
)


def is_transient_task_error(err):
    """任务级异常是否为瞬时网络/风控故障（不转 FAILED，长退避继续重试）。"""
    s = str(err or "")
    return any(m in s for m in _TRANSIENT_TASK_MARKS)


# ============================================================
# Worker（SerialTaskWorker）
# ============================================================
from .task_worker import SerialTaskWorker   # noqa: E402


class _AcgdbWorker(SerialTaskWorker):
    name = "🗂 acgdb"
    poll_seconds = 5.0

    def __init__(self):
        super().__init__()
        self.running = {}
        self.recover_seconds = float(getattr(
            config, "ACGDB_RECOVER_SECONDS", 600))

    def claim(self):
        return runtime_db.ACGDB_TASKS.claim_next()

    def release(self, task):
        return runtime_db.ACGDB_TASKS.release(task["path"])

    def _requeue_transient_failed(self):
        """把因瞬时网络/风控错误落成 FAILED 的任务自动重投 PENDING
        （网络恢复后无需人工 /acg retry；永久错误保持 FAILED）。"""
        try:
            rows = runtime_db.ACGDB_TASKS.list(status="FAILED", limit=100)
        except Exception as e:
            logger.warning(f"🗂 acgdb 读取 FAILED 队列失败（忽略）：{e}")
            return 0
        n = 0
        for r in rows:
            if not is_transient_task_error(r.get("error")):
                continue
            try:
                if runtime_db.ACGDB_TASKS.retry(r["path"]):
                    n += 1
            except Exception as e:
                logger.warning(
                    f"🗂 acgdb 自动重投 {r.get('path')} 失败（忽略）：{e}")
        if n:
            logger.info(f"🗂 acgdb 自动重投 {n} 条瞬时故障 FAILED 任务")
        return n

    def recover_startup(self):
        runtime_db.ACGDB_TASKS.recover_expired()
        self._requeue_transient_failed()

    def recover_periodic(self):
        runtime_db.ACGDB_TASKS.recover_expired()
        self._requeue_transient_failed()

    def renew_lease(self, task):
        return runtime_db.ACGDB_TASKS.renew_lease(task["path"])

    def paused(self):
        return _PAUSED["paused"]

    def startup_banner(self):
        return (f"🗂 acgdb worker 已启动（串行一次一个目录，逐文件断点续传；"
                f"落 {config.ACGDB_LOCAL_DIR}）")

    async def _run_with_cf_refresh(self, path):
        loop = asyncio.get_running_loop()
        for attempt in range(2):
            try:
                return await loop.run_in_executor(
                    _ACGDB_EXECUTOR, run_acgdb, path, self.running)
            except CfBlockedError as e:
                if attempt == 0:
                    logger.warning(
                        f"🗂 acgdb Cloudflare 拦截（{e}），"
                        "用 Chrome Agent 刷新清关后重试…")
                    await refresh_cf_cookie_async()
                    continue
                raise
        raise RuntimeError("Cloudflare 清关失败")

    async def process(self, task):
        from . import notify
        path = task["path"]
        label = task.get("label") or label_for(path)
        self.running = {"path": path, "label": label,
                        "started": time.time(), "pct": 0.0,
                        "index": 0, "done_files": 0, "total": 0,
                        "file": "", "parallel": get_parallel(),
                        "active": []}
        logger.info(f"🗂 [acgdb] 开始：{label}")
        try:
            result = await self._run_with_cf_refresh(path)
            runtime_db.ACGDB_TASKS.complete(
                path,
                total_files=int(result.get("total") or 0),
                done_files=int(result.get("files") or 0),
                size_bytes=int(result.get("size") or 0))
            from .history import append_history
            append_history(
                f"{time.strftime('%Y-%m-%d %H:%M:%S')} | acgdb | "
                f"{label}（{result.get('files', 0)} 文件）| "
                f"{format_size(int(result.get('size') or 0))} | "
                "来源：acgdb下载")
            logger.info(
                f"🗂 [acgdb] 完成：{label}（{result.get('files', 0)} 文件 / "
                f"{format_size(int(result.get('size') or 0))}）")
            try:
                await notify.notify_user(
                    f"🗂 acgdb 下载完成\n\n"
                    f"{label}\n"
                    f"文件：{result.get('files', 0)} 个｜"
                    f"{format_size(int(result.get('size') or 0))}\n"
                    f"位置：{result.get('dest_dir', '')}/")
            except Exception:
                pass
        except asyncio.CancelledError:
            try:
                runtime_db.ACGDB_TASKS.release(path)
            except Exception as e:
                logger.warning(f"🗂 [acgdb] 放回 PENDING 失败（转租约自愈）：{e}")
            raise
        except Exception as e:
            err = f"{type(e).__name__}: {e}"
            transient = is_transient_task_error(err)
            max_att = (999 if transient
                       else int(getattr(config, "ACGDB_MAX_ATTEMPTS", 5)))
            outcome = runtime_db.ACGDB_TASKS.fail(
                path, err, max_attempts=max_att)
            logger.warning(
                f"🗂 [acgdb] 失败：{err}"
                + ("（瞬时故障，退避后继续自动重试）" if transient else
                   ("（已达上限，/acg retry 可重投）"
                    if outcome == runtime_db.ACGDB_TASKS.FAILED
                    else "，退避重试")))
            if (not transient
                    and outcome == runtime_db.ACGDB_TASKS.FAILED):
                try:
                    await notify.notify_user(
                        f"🗂 acgdb 下载失败（已达重试上限）\n\n{label}\n"
                        f"原因：{err[:200]}\n"
                        f"可用 /acg retry {task.get('id', '?')} 重投。")
                except Exception:
                    pass
        finally:
            self.running = {}


_WORKER = _AcgdbWorker()


async def acgdb_worker_loop():
    """常驻循环（app.py create_task 持强引用）。"""
    await _WORKER.run()


def release_inflight():
    """优雅停机：在途任务放回 PENDING（框架兜底——取消路径已先放过）。"""
    return _WORKER.release_inflight()


def running_list():
    """在途进度视图列表（最多一条：单串行）。"""
    return [dict(_WORKER.running)] if _WORKER.running else []


def acgdb_pending_list():
    """待办队列快照（API/看板用）。"""
    try:
        rows = runtime_db.ACGDB_TASKS.list(status="PENDING", limit=10)
    except Exception:
        return []
    return [{"id": r["id"], "path": r["path"], "label": r.get("label")}
            for r in rows]


# ============================================================
# 命令（/acg）
# ============================================================
def status_text():
    heads = []
    for running in running_list():
        label = running.get("label", "?")
        started = running.get("started")
        elapsed = ""
        if started:
            m, s = divmod(int(time.time() - started), 60)
            elapsed = f"｜已跑 {m}分{s:02d}秒"
        idx, tot = running.get("index"), running.get("total")
        pct = running.get("pct", 0)
        act = running.get("active") or []
        if act:
            done_n = running.get("done_files", idx or 0)
            head = (f"🗂 acgdb 下载进行中：{label}\n"
                    f"并行 {len(act)} 路｜已完成 {done_n}/{tot} 个"
                    f"｜{pct:.0f}%{elapsed}")
            for a in act[:4]:
                size = int(a.get("file_size") or 0)
                cur = int(a.get("cur_bytes") or 0)
                fp = f" {100 * cur / size:.0f}%" if size else ""
                head += f"\n  ▶ {a.get('file', '')}{fp}"
        elif tot:
            head = (f"🗂 acgdb 下载进行中：{label}\n"
                    f"第 {idx}/{tot} 个，{pct:.0f}%{elapsed}")
            if running.get("file"):
                head += f"\n当前：{running['file']}"
        else:
            head = (f"🗂 acgdb 下载进行中：{label}\n"
                    f"进度 {pct:.0f}%{elapsed}")
        heads.append(head)
    head = "\n".join(heads)
    try:
        rows = runtime_db.ACGDB_TASKS.list(limit=12)
    except Exception as e:
        return head or f"🗂 acgdb 队列读取失败：{e}"
    if not rows and not head:
        return ("🗂 /acg <acgdb 目录链接> —— 逐个串行下载目录下全部文件\n"
                "  例：/acg https://acgdb.de/3D/avharu/2026/2026-06\n"
                f"  落盘：{config.ACGDB_LOCAL_DIR}/<站点目录>/"
                "（已有同尺寸跳过，断点续传）\n"
                "  子命令：/acg stop 暂停领取｜/acg start 恢复｜"
                "/acg retry <id|all>｜/acg del <id>｜"
                "/acg login 刷新 Cloudflare 验证｜/acg parallel <1-6> 并行数\n"
                "⏳ 队列：空")
    from collections import Counter
    counts = Counter(r["status"] for r in rows)
    summary = " ".join(f"{s}={n}" for s, n in counts.items())
    lines = ([head] if head else []) + [
        f"⏳ acgdb 队列（{summary}，最近 {len(rows)} 条）："]
    for r in rows:
        name = (r.get("label") or r["path"])[:44]
        prog = (f"｜{r['done_files']}/{r['total_files']}"
                if r.get("total_files") else "")
        err = f"｜{str(r['error'])[:24]}" if r.get("error") else ""
        lines.append(f"  #{r['id']} [{r['status']}] {name}{prog}{err}")
    lines.append("操作：/acg stop 暂停领取｜/acg start 恢复｜"
                 "/acg retry <id|all>｜/acg del <id>｜"
                 "/acg login 刷新 Cloudflare 验证｜"
                 f"/acg parallel <{_parallel_bounds()[0]}-{_parallel_bounds()[1]}>"
                 f"（当前 {get_parallel()} 路）")
    return "\n".join(lines)[:3900]


async def command_reply(cmd_text):
    """/acg 命令入口：enqueue（目录 URL/路径）/ status / stop / start /
    retry / del / login。"""
    action, arg = parse_acg_command(cmd_text)
    if action == "status":
        return status_text()
    if action == "stop":
        _PAUSED["paused"] = True
        logger.info("🗂 acgdb worker 暂停领取（/acg stop）")
        return "🗂 ⏸ 已暂停领取（在途目录会跑完）。恢复：/acg start"
    if action == "start":
        _PAUSED["paused"] = False
        logger.info("🗂 acgdb worker 恢复领取（/acg start）")
        return "🗂 ▶️ 已恢复领取。"
    if action == "login":
        try:
            await refresh_cf_cookie_async()
            return "🗂 ✅ Cloudflare 验证已刷新（cf_clearance 已保存）"
        except Exception as e:
            return f"🗂 ❌ 刷新失败：{type(e).__name__}: {e}"
    if action == "parallel":
        lo, hi = _parallel_bounds()
        if not arg:
            return (f"🗂 ⚡ 当前并行下载数：{get_parallel()}"
                    f"（范围 {lo}-{hi}）\n"
                    "用法：/acg parallel <N>（实时生效，正在下载的文件不中断）")
        if not str(arg).isdigit():
            return f"🗂 用法：/acg parallel <{lo}-{hi}>"
        n = int(arg)
        if not (lo <= n <= hi):
            return f"🗂 ❌ 并行数需在 {lo}-{hi} 之间（当前 {get_parallel()}）"
        save_parallel_config(n)
        logger.info(f"🗂 acgdb 并行下载数设为 {n}（/acg parallel）")
        return (f"🗂 ✅ 并行下载数已设置为 {n}"
                "（下个新文件立即生效，正在下载的不受影响）")
    if action == "retry":
        if not arg:
            return "🗂 用法：/acg retry <id|all>"
        if arg.lower() == "all":
            n = runtime_db.ACGDB_TASKS.retry()
            return f"🗂 🔁 已重投 {n} 条失败任务"
        if arg.isdigit():
            n = runtime_db.ACGDB_TASKS.retry_by_id(int(arg))
            return (f"🗂 🔁 已重投 #{arg}" if n
                    else f"🗂 ℹ️ #{arg} 不是可重投的失败任务")
        return "🗂 用法：/acg retry <id|all>（id 看 /acg 队列列表）"
    if action == "del":
        if not arg or not arg.isdigit():
            return "🗂 用法：/acg del <id>"
        runtime_db.ACGDB_TASKS.delete(int(arg))
        return f"🗂 🗑 已移除 #{arg}"

    path = parse_acgdb_ref(arg)
    if path is None:
        return ("🗂 认不出目录。用法：/acg <acgdb.de 目录链接>\n"
                "  例：/acg https://acgdb.de/3D/avharu/2026/2026-06")
    label = label_for(path)
    if runtime_db.ACGDB_TASKS.enqueue(path, label=label):
        pos = runtime_db.ACGDB_TASKS.count(status="PENDING")
        return (f"🗂 📥 已入队（第 {pos} 位）：{label}\n"
                f"落盘：{dest_dir_for(path)}/\n"
                "串行逐个下载（目录内文件依次；断点续传；已有同尺寸跳过），"
                "完成会通知。进度 /acg 查看")
    row = runtime_db.ACGDB_TASKS.get(path) or {}
    st, rid = row.get("status", "?"), row.get("id", "?")
    if st == "FAILED":
        return (f"⏭️ 该目录已在队列且失败过（#{rid}）——"
                f"/acg retry {rid} 重投")
    return f"⏭️ 该目录已在队列中（#{rid}，{st}）——跑完自动继续下一条"
