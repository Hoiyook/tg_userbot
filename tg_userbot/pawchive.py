"""Pawchive（pawchive.pw 归档站）—— 扫描 / 收藏对比 / 命令与菜单入口。

数据流（与独立 CLI 脚本 ~/Documents/pawchive/pawchive.py 同源逻辑，落点不同）：

    /paw plan <作者>
      ↓ 同源 API：创作者解析 → 帖子分页（o=50）→ 收藏对比（可选 Cookie）→ 外链提取
    帖子级落 SQLite（pawchive_posts/pawchive_files，schema v8，重复扫描幂等）
      ↓ pawchive_worker 逐帖领取
    附件直链由内置并发下载器下载（2026-09-15 起，早期经 Chrome Agent）
    → COMPLETED / MANUAL（有外链）/ FAILED

站点结构（2026-09-14 实测）：
    创作者   GET /api/v1/creators                  （q 参数无效→全量+本地过滤+缓存）
    帖子列表 GET /api/v1/{svc}/user/{id}/posts?o=  公开，每页 50
    收藏     GET /api/v1/account/favorites?type=post   需要 Cookie（Flask session）
    直链     https://file.pawchive.pw/data/{path}?f=   公开，content-disposition
             attachment（Chrome 打开即触发下载而非内嵌播放，worker 依赖这一点）

阻塞 HTTP 一律经 ``asyncio.to_thread`` 下放线程：urllib 没有异步形态，而主循环
上还跑着下载/通知/菜单，绝不能被 20MB 的创作者列表卡住。
"""
import asyncio
import csv
import html as html_mod
import json
import os
import re
import shutil
import time
import urllib.parse
import urllib.request

from telethon import Button

from . import config
from . import runtime_db
from . import state
from .log import logger

TEXT_PREFIX = "🐾 Pawchive"

_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) tg-userbot-pawchive/1.0"
_PAGE = 50

# 扫描是后台一次性工作：强引用集防 GC（asyncio 只对 Task 持弱引用）
_SPAWNED_SCANS = set()


# ============================================================
# HTTP（阻塞层，调用方一律 asyncio.to_thread）
# ============================================================
# 强制直连：系统代理（socks5）会让 urllib 秒抛 ValueError，见 worker 同款注释
_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _http_get_json(url, cookie=None, timeout=30, retries=4, deadline=None):
    """GET 并解析 JSON；429/5xx/网络抖动按指数退避重试。

    收藏接口单次可能 >30s（返回全量收藏帖子），调用方给足 timeout。

    慢滴防护（2026-11-27，Unajyu 两次扫描失败的根因之二）：站点会把
    body 以 ~16 KB/s 慢滴再断——urllib 的 timeout 是**单次 socket 读**
    超时，服务器每滴一块就续命一次，`r.read()` 可以无限挂。这里改成
    分块读 + 挂钟总上限（默认 max(timeout*2, 120)s），到点抛
    TimeoutError 交给重试/降级，绝不无限等。"""
    limit = float(deadline if deadline is not None else max(timeout * 2, 120))
    last = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url)
            req.add_header("User-Agent", _UA)
            if cookie:
                req.add_header("Cookie", cookie)
            t0 = time.monotonic()
            with _DIRECT_OPENER.open(req, timeout=timeout) as r:
                buf = bytearray()
                while True:
                    if time.monotonic() - t0 > limit:
                        raise TimeoutError(
                            f"慢滴超限：{limit:.0f}s 内只收到 "
                            f"{len(buf) // 1024} KB（{url}）")
                    chunk = r.read(65536)
                    if not chunk:
                        break
                    buf.extend(chunk)
                return json.loads(bytes(buf).decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                last = e
                time.sleep(2 * (attempt + 1))
                continue
            raise RuntimeError(f"HTTP {e.code}: {url}") from e
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
            last = e
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"重试 {retries} 次仍失败：{url}（{last}）")


def _http_probe(url, cookie=None, timeout=20, retries=2):
    """只看响应头的轻量探测 → (HTTP 状态码, Content-Type)。**不读 body**。

    鉴权类结论在响应头里就全了：会话有效 200 + JSON，失效 401，登录墙
    HTML。收藏接口的 body 是整份收藏列表（几 MB、~60 KB/s 慢滴、中途
    停顿 ≥20s）——2026-12-20 实测读到 2.88MB/45s 仍未完，读完必超时，所以
    探到响应头立刻关连接。4xx（401 等）是结论、不重试；429/5xx 与网络
    抖动按 _http_get_json 同款退避重试，耗尽抛 RuntimeError（**原因在前、
    URL 在后**，并 from 最后一次异常——原因放在末尾会被调用方的截断丢掉）。"""
    last = None
    for attempt in range(retries):
        req = urllib.request.Request(url)
        req.add_header("User-Agent", _UA)
        if cookie:
            req.add_header("Cookie", cookie)
        try:
            with _DIRECT_OPENER.open(req, timeout=timeout) as r:
                return (int(r.status),
                        str(r.headers.get("Content-Type") or "").lower())
        except urllib.error.HTTPError as e:
            try:
                ctype = str(e.headers.get("Content-Type") or "").lower()
            finally:
                e.close()
            if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                last = e
                time.sleep(2 * (attempt + 1))
                continue
            return int(e.code), ctype
        except (urllib.error.URLError, TimeoutError, ConnectionError,
                OSError) as e:
            last = e
            if attempt < retries - 1:
                time.sleep(2 * (attempt + 1))
    raise RuntimeError(
        f"重试 {retries} 次仍失败：{type(last).__name__}: {last}"
        f"（{url}）") from last


# ============================================================
# 创作者：全量缓存 + 本地过滤（站点 q 参数无效）
# ============================================================
def _cache_path():
    return os.path.join(config.PAWCHIVE_DATA_DIR, "creators.json")


def load_creators(refresh=False, max_age=None):
    """全量创作者列表（约 20MB / 九万条），TTL 内读缓存。阻塞，放线程跑。

    刷新失败（站点慢/超时，2026-10-17 实测 20MB 拉取 4 连败）→ 退回
    过期缓存（stale-if-error）：名字→id 映射极少变动，旧缓存远比失败强。
    无任何缓存才抛错。

    语义定稿（2026-10-18 owner 实测二连败后）：refresh=False 时**绝不碰
    网络**——缓存无论多旧都直接返回（名字→id 映射极少变动，旧缓存远比
    20 分钟的挂起强）；refresh=True 才走网络刷新。"""
    path = _cache_path()
    if not refresh:
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (FileNotFoundError, OSError, ValueError):
            if refresh is False:
                raise RuntimeError(
                    "creators 缓存不存在且禁止联网刷新——先手动重建缓存")
            raise
    stale = None
    try:
        with open(path, "r", encoding="utf-8") as f:
            stale = json.load(f)
    except (FileNotFoundError, OSError, ValueError):
        pass
    try:
        data = _http_get_json(f"{config.PAWCHIVE_API_BASE}/api/v1/creators",
                              timeout=120)
    except Exception as e:
        if stale is not None:
            logger.warning(
                f"🐾 creators 刷新失败，退回过期缓存（{len(stale)} 条）：{e}")
            # 刷新失败落痕（2026-11-12）：stale-if-error 曾让缓存静默
            # 腐烂 39 天无人知晓——记录最后成功/最后失败时间供 /health
            try:
                from . import runtime_db
                runtime_db.set_schema_meta(
                    "creators_refresh_fail_at", str(int(time.time())))
            except Exception:
                pass
            return stale
        raise
    os.makedirs(config.PAWCHIVE_DATA_DIR, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f)
    os.replace(tmp, path)
    try:
        from . import runtime_db
        runtime_db.set_schema_meta("creators_refresh_ok_at", str(int(time.time())))
        runtime_db.set_schema_meta("creators_refresh_fail_at", "")
    except Exception:
        pass
    return data


def creators_cache_health_line():
    """/health 行：creators 缓存年龄 + 刷新失败状态；健康返回 None。"""
    try:
        import os as _os
        st = _os.stat(_cache_path())
        age_days = (time.time() - st.st_mtime) / 86400
        if age_days < 7:
            return None
        return (f"creators 缓存 {age_days:.0f} 天未更新（{len(_load_quiet())} 条）"
                "——新收录作者会「明明有却找不到」，/paw_plan 一次可触发刷新")
    except (OSError, ValueError):
        return None


def _load_quiet():
    try:
        return load_creators(refresh=False)
    except Exception:
        return []


def search_creators(term, limit=5):
    """按名字找创作者：先精确（大小写不敏感），再子串；热门优先。"""
    term = str(term or "").strip().lower()
    if not term:
        return []
    creators = load_creators()
    exact = [c for c in creators if c.get("name", "").lower() == term]
    if exact:
        return exact[:limit]
    fuzzy = [c for c in creators if term in c.get("name", "").lower()]
    fuzzy.sort(key=lambda c: -c.get("favorited", 0))
    return fuzzy[:limit]


def parse_creator_ref(name):
    """「名字#id」/「纯数字 id」→ (名字部分, id部分)；无 id 时 id=None。

    /paw_plan 68838545      → ("", "68838545")
    /paw_plan 愚者s#3704548 → ("愚者s", "3704548")
    /paw_plan 愚者s          → ("愚者s", None)
    """
    q = str(name or "").strip()
    if not q:
        return "", None
    if q.isdigit():
        return "", q
    if "#" in q:
        head, _, tail = q.rpartition("#")
        if tail.isdigit():
            return head.strip(), tail
    return q, None


def resolve_creators(name, allow_refresh=True, refresh_on_miss=False):
    """名字 → 全部候选（重名消歧，2026-10-21：全量缓存 9.6 万创作者里
    实测 2,684 个重名组，旧逻辑静默取第一个可能扫错人）。

    返回 dict：
      kind: "none" | "id" | "exact" | "fuzzy"
      hits: 候选列表（exact = 同名全部，按收藏降序；fuzzy = 包含命中，
            按收藏降序；id = 单元素）
    传「名字#id」或纯数字 id 时按 id 精确解析（kind="id"）。

    refresh_on_miss（2026-11-12）：缓存未命中时自动刷新一次再试——
    缓存 39 天未刷导致新收录创作者"明明有却找不到"的生产案例。刷新
    带 120s 超时 + stale-if-error 回落，最坏多等 2 分钟；未命中才付
    这个成本（命中零开销）。"""
    name_part, id_part = parse_creator_ref(name)
    creators = load_creators(refresh=allow_refresh)
    res = _resolve_from(creators, name_part, id_part)
    if res["kind"] != "none" or not refresh_on_miss or allow_refresh:
        return res
    # 未命中 → 可能是新收录创作者：刷新一次（超时+stale 回落兜底）
    creators = load_creators(refresh=True)
    return _resolve_from(creators, name_part, id_part)


def _resolve_from(creators, name_part, id_part):
    """纯函数：creators 快照 + 查询词 → 候选结果（resolve_creators 的
    解析核，供缓存/刷新两轮复用）。"""
    if id_part:
        hit = next((c for c in creators if str(c.get("id")) == id_part), None)
        return {"kind": "id" if hit else "none", "hits": [hit] if hit else []}
    term = name_part.strip().lower()
    if not term:
        return {"kind": "none", "hits": []}
    exact = [c for c in creators if (c.get("name") or "").lower() == term]
    if exact:
        exact.sort(key=lambda c: -(c.get("favorited") or 0))
        return {"kind": "exact", "hits": exact}
    fuzzy = [c for c in creators if term in (c.get("name") or "").lower()]
    if not fuzzy:
        return {"kind": "none", "hits": []}
    fuzzy.sort(key=lambda c: -(c.get("favorited") or 0))
    return {"kind": "fuzzy", "hits": fuzzy}


def pick_favorited_creator(hits):
    """同名多候选的自动选定：恰有一个收藏过 → 选它（附说明）；否则
    (None, "")，调用方转消歧提示。收藏数是「用户自己关注过」的强信号，
    未收藏的同名号大概率不是你要的那个。"""
    if len(hits) <= 1:
        return (hits[0] if hits else None), ""
    faved = [c for c in hits if (c.get("favorited") or 0) > 0]
    if len(faved) == 1:
        c = faved[0]
        note = (f"同名 {len(hits)} 个创作者，按你的收藏自动选定 "
                f"{c.get('name')}#{c.get('id')}"
                f"（其余 {len(hits) - 1} 个未收藏；要指定用 名字#id）")
        return c, note
    return None, ""


def format_creator_candidates(hits, limit=10):
    """候选清单文案：名字#id（收藏 N）…，供 /paw plan/csv/backfill 消歧。"""
    lines = []
    for c in hits[:limit]:
        lines.append(f"  · {c.get('name')}#{c.get('id')}"
                     f"（收藏 {c.get('favorited') or 0}）")
    if len(hits) > limit:
        lines.append(f"  … 等 {len(hits)} 个，用 名字#id 指定")
    return "\n".join(lines)


def resolve_creator(name, allow_refresh=True):
    """名字 → 创作者 dict（兼容旧签名：id/唯一精确命中 → 该创作者；
    同名多个 → 收藏数最高者；子串 → 收藏数最高者）。找不到返回 None。
    需要消歧语义的入口（plan/csv/backfill）请改用 resolve_creators。"""
    res = resolve_creators(name, allow_refresh=allow_refresh)
    if res["kind"] == "none":
        return None
    return max(res["hits"], key=lambda c: c.get("favorited") or 0)


async def resolve_creator_async(name):
    """resolve_creator 的异步包装（阻塞 HTTP 下放线程；bot 菜单窗口用）。

    解析作者名不触发 20MB 全量刷新——缓存无论多旧都可直接用于「名字→id」，
    刷新失败还会挂起命令 20 分钟（2026-10-18 owner 实测）。"""
    return await asyncio.to_thread(resolve_creator, name, allow_refresh=False)


# ============================================================
# 扫描时间下限（/paw since，2026-09-24）：持久化默认值。plan 未显式给
# since 时自动应用——「有些很久的帖子不想要」设一次即可；显式 since 仍可
# 临时覆盖，/paw since off 清除。
# ============================================================
def _notify_toggle_path():
    return os.path.join(config.PAWCHIVE_DATA_DIR, "notify_each_post.json")


def notify_each_post_enabled():
    """每个帖子的开始/完成通知开关（默认开；/paw notify off 关闭）。"""
    try:
        with open(_notify_toggle_path(), "r", encoding="utf-8") as f:
            data = json.load(f)
        return bool(data.get("enabled", True))
    except (OSError, ValueError):
        return True


def set_notify_each_post(enabled):
    os.makedirs(config.PAWCHIVE_DATA_DIR, exist_ok=True)
    tmp = _notify_toggle_path() + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"enabled": bool(enabled)}, f)
    os.replace(tmp, _notify_toggle_path())


def notify_toggle_reply(arg):
    """/paw notify <on|off> 的回执；无参 = 查看当前。"""
    q = str(arg or "").strip().lower()
    if not q:
        cur = "开" if notify_each_post_enabled() else "关"
        return (f"{TEXT_PREFIX}\n🔔 帖子开始/完成通知：{cur}\n"
                "切换：/paw notify on｜off")
    if q in ("on", "开", "1"):
        set_notify_each_post(True)
        return f"{TEXT_PREFIX}\n✅ 已开启帖子开始/完成通知"
    if q in ("off", "关", "0"):
        set_notify_each_post(False)
        return (f"{TEXT_PREFIX}\n⚪ 已关闭帖子开始/完成通知"
                "（失败帖仍会通知）")
    return (f"{TEXT_PREFIX}\n用法：/paw notify on｜off")


def _since_path():
    return os.path.join(config.PAWCHIVE_DATA_DIR, "scan_since.json")


def get_default_since():
    """当前默认时间下限（YYYY-MM-DD 或 None）。文件损坏按未设置。"""
    try:
        with open(_since_path(), "r", encoding="utf-8") as f:
            return (json.load(f) or {}).get("since") or None
    except (OSError, ValueError):
        return None


def set_default_since(value):
    """写入默认时间下限；value=None 清除。原子写。"""
    os.makedirs(config.PAWCHIVE_DATA_DIR, exist_ok=True)
    tmp = _since_path() + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"since": value}, f, ensure_ascii=False)
    os.replace(tmp, _since_path())


# ------------------------------------------------------------
# 历史帖回填（/paw backfill <作者名>，2026-09-25）：存量帖扫描时站点
# 还没补全数据（file 主文件字段、补传的附件），逐帖重拉详情、按文件名
# 差集补录并重开下载。带节流（站点慢且有 429 前科），复用扫描互斥与
# 进度状态（/paw status 可见）。
# ------------------------------------------------------------
BACKFILL_THROTTLE_SECONDS = 2.5
BACKFILL_GONE_MARK = "站点已无此帖"
# backfill 专用线程池：asyncio 默认 to_thread 池（8 核 = 12 线程）与下载器
# 共享——8 帖并发下载把池占满时，backfill 的逐帖 fetch 在队列里排不上队，
# 604 帖实测 3 小时零进展（2026-10-21）。独立 2 线程，与下载互不抢。
_BACKFILL_POOL = None


def _backfill_pool():
    global _BACKFILL_POOL
    if _BACKFILL_POOL is None:
        import concurrent.futures
        # 3 路（2026-11-27）：与 PAWB_DETAIL_CONCURRENCY 对齐——详情兜底
        # 路径 gather 3 个，池子只有 2 就有一个白排队
        _BACKFILL_POOL = concurrent.futures.ThreadPoolExecutor(
            max_workers=PAWB_DETAIL_CONCURRENCY,
            thread_name_prefix="paw-backfill")
    return _BACKFILL_POOL


def _catch_up_from_list(creator, posts, since):
    """追新扫描的"零请求"版本：复用回填刚拉的列表（2026-11-27）。

    列表 diff 已经把 3 个月窗口翻全了，再让 _catch_up_scan 重拉一遍纯属
    重复请求（站点慢时那一趟要几分钟）。这里只做落库：帖级幂等，
    新帖自动 PENDING。返回 (created, fetched)。"""
    if not posts:
        return 0, 0
    try:
        records = build_scan_records(creator, posts, None, scope="notfaved",
                                     since=since)
        created, _skipped = runtime_db.enqueue_pawchive_posts(
            creator["service"], str(creator["id"]),
            creator.get("name") or f"{creator['service']}/{creator['id']}",
            records, scan_batch=time.strftime("%Y-%m-%d %H:%M:%S"))
    except Exception as e:
        logger.warning(f"🐾 追新（复用列表）失败：{e}")
        return 0, len(posts)
    if created:
        logger.info(f"🐾 追新（复用列表）：{creator.get('name') or ''} "
                    f"新收录 {created} 帖（拉取 {len(posts)}）")
    return created, len(posts)


async def _catch_up_scan(creator):
    """轻量追新扫描（方案 A，2026-11-17 owner 定档）：回填只重查已收录
    帖，作者**新发的帖子**靠这里收录。

    known_ids 预载 + 增量早停——无新帖时 1~2 页请求即停，风控预算与回填
    本身同量级；有新帖时全量分页拉全，enqueue_pawchive_posts 帖级幂等落
    库，新帖自动 PENDING 由 worker 收割。不对比收藏（追加语义只关心新帖
    落库，收藏范围判定是 /paw_plan 的职责）、不覆盖 PAW_LAST_SCAN（那是
    用户视角的最近一次扫描）。

    时间边界：只收最近 PAWB_MONTHS_LIMIT（3）个月发布的帖（owner
    2026-11-18：太久以前的作品不一定要）——fetch 侧 until_date 页内即停、
    落库侧 since 过滤双保险。

    返回 (created, fetched)；异常安全——追新失败不影响回填结果，只日志。
    creator: {"service", "id", "name"}（回填循环里已有的解析形态）。
    """
    try:
        cookie = config.PAWCHIVE_COOKIE or None
        known_ids = await asyncio.to_thread(
            runtime_db.pawchive_known_post_ids,
            creator["service"], str(creator["id"]))
        # 时间边界（2026-11-18 owner：太久以前的作品不一定要）——与回填
        # 同款默认 3 个月：fetch 侧 until_date 页内即停（请求省到底）+
        # 落库侧 since 过滤（双保险，防 API 倒序抖动漏拦）
        import datetime as _dt
        until = (_dt.date.today()
                 - _dt.timedelta(days=int(PAWB_MONTHS_LIMIT) * 31)
                 ).isoformat()
        posts = await asyncio.to_thread(
            fetch_creator_posts, creator["service"], creator["id"], cookie,
            known_ids=known_ids, until_date=until,
            progress=lambda detail, post_date=None: _scan_stage("追新扫描")(
                detail, post_date))
        if not posts:
            return 0, 0
        # 无 Cookie → 收藏对比缺省（scope 语义是 /paw_plan 的事，追新只
        # 负责把新帖收进来）
        records = build_scan_records(creator, posts, None, scope="notfaved",
                                     since=until)
        created, _skipped = runtime_db.enqueue_pawchive_posts(
            creator["service"], str(creator["id"]),
            creator.get("name") or f"{creator['service']}/{creator['id']}",
            records, scan_batch=time.strftime("%Y-%m-%d %H:%M:%S"))
        if created:
            logger.info(
                f"🐾 追新扫描：{creator.get('name')} 新收录 {created} 帖"
                f"（拉取 {len(posts)}），worker 将自动收割")
        return created, len(posts)
    except Exception as e:
        logger.warning(
            f"🐾 追新扫描失败（不影响回填结果，下轮重试）：{e}")
        return 0, 0


async def backfill_author(name, months=None):
    """回填一个作者的存量帖。返回回执文案（完成后 notify）。

    months：只回填最近 N 个月发布的帖（owner 2026-11-03：默认 3，
    不做全量扫描；None = 不限）。调用方覆盖：
      * 定期轮巡/待办自动执行 → 默认 3 个月
      * /paw backfill <作者> → 默认 3 个月
      * （/paw_plan 不受此限制——扫描的 since 参数自己管）

    同名防混（2026-10-21）：按名字命中多个 creator_id 时拒绝并列出各自
    帖量，要求 名字#id 或纯数字 id 定向；不再默默把两个号混着回填。"""
    label = str(name or "").strip()
    if not label:
        return f"{TEXT_PREFIX}\n用法：/paw backfill <作者名|名字#id|数字id>"
    if months is None:
        months = PAWB_MONTHS_LIMIT   # 函数内解析（默认参数在定义时求值，
                                     # 常量定义在文件后部会 NameError）
    if state.PAW_SCAN_RUNNING is not None:
        # 撞锁 → 自动排队（单待办位）：记下作者，锁释放后自动执行
        pending, displaced = enqueue_plan_pending(label)
        tip = f"\n{displaced}" if displaced else ""
        return (f"{TEXT_PREFIX}\n⏳ 已有扫描/回填在进行"
                f"（{state.PAW_SCAN_RUNNING}）\n"
                f"📌 已排队：扫描结束后自动执行「{pending}」的回填{tip}")
    name_part, id_part = parse_creator_ref(label)
    try:
        rows = runtime_db.posts_for_backfill(
            creator_name=name_part or None, creator_id=id_part,
            months=months)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    # 窗口外存量（2026-12-18）：最近 months 个月内 0 帖 ≠ 没这个作者。
    # 旧逻辑把「窗口内过滤后为空」也当「没有叫…的扫描记录」直接返回，
    # 结果 15 个只有旧帖的作者每圈被游标扫过却从不记 last_run（面板停在
    # 11 月/—）、也不跑追新，面板点「执行」秒退无通知（日志只打
    # 「插队回填完成：🐾 Pawchive」）——看起来完全没生效。改为：仍以
    # 「空回填」走完整流程（记 last_run + 追新扫描），只是不逐帖比详情。
    stale_only = False
    head_rows = rows
    if not rows:
        try:
            rows_all = runtime_db.posts_for_backfill(
                creator_name=name_part or None, creator_id=id_part,
                months=None)
        except runtime_db.DbUnavailable as e:
            return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
        if rows_all and months:
            stale_only = True
            head_rows = rows_all
    if not head_rows:
        return (f"{TEXT_PREFIX}\n❌ 没有叫「{label}」的扫描记录\n"
                "注意：backfill 是**按作者名**回填历史帖（如 /paw backfill SillyTeshii）；"
                "多词作者名直接跟在后面。先 /paw search <词> 确认名字")
    by_id = {}
    for r in head_rows:
        by_id.setdefault(r["creator_id"], []).append(r)
    if len(by_id) > 1:
        breakdown = "\n".join(
            f"  · {rs[0]['creator_name']}#{cid}（{len(rs)} 帖）"
            for cid, rs in by_id.items())
        return (f"{TEXT_PREFIX}\n⚠️ 「{name_part}」名下有 {len(by_id)} 个"
                f"创作者（共 {len(head_rows)} 帖），请定向回填：\n{breakdown}\n"
                "用法：/paw_backfill 名字#id 或 /paw_backfill 数字id")
    only_cid = str(next(iter(by_id)))
    head = head_rows[0]
    if only_cid in paused_author_ids():
        return (f"{TEXT_PREFIX}\n⏸ 作者「{head['creator_name']}」#{only_cid} "
                "已暂停扫描/排队（/paw resume_author 恢复后再回填）")
    scope_txt = f"最近 {months} 个月" if months else "全部存量"
    state.PAW_SCAN_RUNNING = f"回填 {head['creator_name']}（{scope_txt}）"
    state.PAW_SCAN_PROGRESS = {
        "started": time.monotonic(), "stage": "回填详情", "detail": "0/0"}
    try:
        _run_done_event().clear()    # 清上一轮残留，等待方必须等本轮
    except Exception:
        pass

    async def _notify(text):
        from . import notify
        await notify.notify_user(text)

    def _files_of(d):
        """详情/列表项 → 文件条目（两接口同构，2026-11-27 灰度验证过）。"""
        out = [_file_entry(a) for a in (d.get("attachments") or [])
               if a and (a.get("path") or a.get("temp_url"))]
        fmain = d.get("file") or {}
        if fmain.get("path") and not any(
                a.get("path") == fmain["path"]
                for a in (d.get("attachments") or [])):
            out.insert(0, _file_entry({
                "path": fmain["path"],
                "name": fmain.get("name") or os.path.basename(fmain["path"]),
            }))
        return out

    async def _detail_files(r):
        """拉单帖详情取文件集（列表 diff 兜底）；瞬时失败轮内快重试 1 次。"""
        last = None
        for attempt in range(2):
            try:
                await _detail_throttle()
                detail = await asyncio.get_event_loop().run_in_executor(
                    _backfill_pool(), fetch_post_detail,
                    r["service"], r["creator_id"], r["post_id"],
                    config.PAWCHIVE_COOKIE or None)
                d = detail[0] if isinstance(detail, list) else detail
                return _files_of(d), None
            except Exception as e:
                last = e
                if "404" in str(e):
                    break
                if attempt == 0:
                    await asyncio.sleep(BACKFILL_THROTTLE_SECONDS)
        return None, last

    def _apply(r, files):
        """差异落库：只补新增附件 + 必要时重开入队。返回 (新增数, 涉及?)。"""
        existing = {f["filename"] for f in
                    runtime_db.list_pawchive_files(r["id"])}
        missing = [f for f in files if f["filename"] not in existing]
        if not missing:
            return 0, False
        added = runtime_db.add_missing_pawchive_files(r["id"], missing)
        if r["status"] not in (runtime_db.PAW_POST_PENDING,
                               runtime_db.PAW_POST_PROCESSING):
            runtime_db.reopen_pawchive_post(r["id"])
        return added, True

    async def _run():
        added_total = posts_touched = gone = fetch_failed = 0
        skipped = 0
        todo = rows
        cid = str(head["creator_id"])
        t_start = time.monotonic()
        try:
            # ── ① 列表 diff 预取（2026-11-27）：一次翻完 3 个月窗口的列表
            # （通常 2~4 页），按帖算文件集——绝大多数帖就此判完，不必逐帖
            # 拉详情（详情路径实测 10~16s/帖）。列表拉不动就整体降级回详情。
            list_map = None
            if PAWB_LIST_DIFF and months:
                try:
                    _scan_stage("拉取列表")("翻页中…")
                    import datetime as _dt
                    since_ = (_dt.date.today()
                              - _dt.timedelta(days=int(months) * 31)
                              ).isoformat()
                    lst = await asyncio.get_event_loop().run_in_executor(
                        None, lambda: fetch_creator_posts(
                            head["service"], cid,
                            config.PAWCHIVE_COOKIE or None,
                            known_ids=None, until_date=since_))
                    list_map = {str(p.get("id")): p for p in (lst or [])}
                    logger.info(f"🐾 列表 diff 预取 {len(list_map)} 帖"
                                f"（{head['creator_name']}）")
                except Exception as e:
                    logger.warning(f"🐾 列表预取失败，降级逐帖详情：{e}")
            # ── ② 断点续跑：上次被重启/让位打断 → 24h 内接着跑
            done_ids = _load_resume(cid)
            todo = [r for r in rows if str(r["post_id"]) not in done_ids]
            skipped = len(rows) - len(todo)
            if skipped:
                logger.info(f"🐾 断点续跑 {head['creator_name']}："
                            f"跳过已完成 {skipped} 帖")
            total = len(rows)
            need_detail = []
            # ── ③ 列表路径：本地对比，零请求
            for i, r in enumerate(todo, 1):
                _scan_stage("回填详情")(
                    f"{skipped + i}/{total}｜新增 {added_total}",
                    post_date=r.get("published") or "")
                if (skipped + i) % 25 == 0:
                    logger.info(
                        f"🐾 回填进度 {skipped + i}/{total}："
                        f"新增 {added_total}，站点已无 {gone}，"
                        f"拉取失败 {fetch_failed}，跳过 {skipped}，"
                        f"{time.monotonic() - t_start:.0f}s")
                lp = list_map.get(str(r["post_id"])) if list_map else None
                if lp is not None:
                    files = _files_of(lp)
                    # 列表里没附件但库里已有文件 → 站点可能省略了
                    # deferred，拉详情确认；库里也没有 → 本来无附件，跳过
                    if not files and runtime_db.list_pawchive_files(r["id"]):
                        need_detail.append(r)
                    else:
                        added, touched = _apply(r, files)
                        added_total += added
                        posts_touched += bool(touched)
                        _mark_resume(cid, r["post_id"])
                else:
                    need_detail.append(r)
            # ── ④ 详情兜底：并发 3（全局最小间隔 2.5s/请求，429 退避）
            if need_detail:
                _scan_stage("详情兜底")(f"{len(need_detail)} 帖待确认")
                for i in range(0, len(need_detail), PAWB_DETAIL_CONCURRENCY):
                    chunk = need_detail[i:i + PAWB_DETAIL_CONCURRENCY]
                    results = await asyncio.gather(
                        *[_detail_files(r) for r in chunk])
                    for r, (files, err) in zip(chunk, results):
                        if files is None:
                            if err is not None and "404" in str(err):
                                gone += 1
                            else:
                                fetch_failed += 1
                                logger.warning(
                                    f"🐾 回填拉取失败 {r['post_id']}："
                                    f"{str(err)[:80]}")
                            _mark_resume(cid, r["post_id"])
                            continue
                        added, touched = _apply(r, files)
                        added_total += added
                        posts_touched += bool(touched)
                        _mark_resume(cid, r["post_id"])
                    _scan_stage("详情兜底")(
                        f"{min(i + len(chunk), len(need_detail))}/"
                        f"{len(need_detail)}｜新增 {added_total}")
            # 追新扫描（方案 A）：回填只重查已知帖，作者新发的帖子靠
            # 这次轻量枚举收录（known_ids 增量早停，无新帖 1~2 页即停）
            _creator = {
                "service": head["service"],
                "id": head["creator_id"],
                "name": head["creator_name"],
            }
            if list_map is not None:
                # 列表已经把 3 个月窗口翻全 → 直接落库，不再二次联网
                import datetime as _dt2
                _since = (_dt2.date.today()
                          - _dt2.timedelta(days=int(months or 3) * 31)
                          ).isoformat()
                caught_new, fetched_n = _catch_up_from_list(
                    _creator, list(list_map.values()), _since)
            else:
                caught_new, fetched_n = await _catch_up_scan(_creator)
            # 面板「作者回填情况」的最近执行时间（成功跑完才记）
            record_author_backfill(head["creator_id"])
            _clear_resume(head["creator_id"])   # 跑完清断点
            _mode = ("列表 diff" if list_map is not None else "逐帖详情")
            if stale_only:
                summary = (
                    f"🐾 回填完成：{head['creator_name']}（近期无帖）\n"
                    f"最近 {months} 个月内 0 帖（存量 {len(head_rows)} 帖"
                    "均在窗口外，未逐帖比对）"
                    + (f"\n🆕 追新扫描：新收录 {caught_new} 帖"
                       f"（拉取 {fetched_n}）" if caught_new else
                       f"\n追新扫描：无新帖（拉取 {fetched_n}）"))
            else:
                summary = (
                    f"🐾 回填完成：{head['creator_name']}（{_mode}）\n"
                    f"检查 {len(rows)} 帖"
                    + (f"（断点跳过 {skipped}）" if skipped else "")
                    + f"｜站点已无 {gone} 帖"
                    + (f"｜拉取失败 {fetch_failed} 帖" if fetch_failed else "")
                    + f"\n补录新附件 {added_total} 个（涉及 {posts_touched} 帖，"
                    "已重开入队只下新增）"
                    + (f"\n🆕 追新扫描：新收录 {caught_new} 帖"
                       f"（拉取 {fetched_n}）" if caught_new else
                       f"\n追新扫描：无新帖（拉取 {fetched_n}）"))
            if added_total:
                summary += "\nworker 将自动补下，完成进度看 /paw progress"
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception(f"🐾 回填异常：{label}")
            summary = (f"❌ 回填异常（已处理 {skipped + len(todo)}"
                       f"/{len(rows)} 帖）：{e}")
        finally:
            state.PAW_SCAN_RUNNING = None
            state.PAW_SCAN_PROGRESS = {}
            _run_done_event().set()      # 精确唤醒等待方（替代 60s 轮询）
            await _kick_plan_pending()
        try:
            await _notify(summary)
        except Exception as e:
            # 回执也走 TG，撞限频/断连不能让任务带异常死掉（无人知晓）
            logger.warning(f"🐾 回填完成通知发送失败：{e}")

    task = asyncio.create_task(_run())
    _SPAWNED_SCANS.add(task)
    task.add_done_callback(_SPAWNED_SCANS.discard)
    return (f"{TEXT_PREFIX}\n🔁 开始回填 {head['creator_name']}"
            f"（{len(rows)} 帖，节流 {BACKFILL_THROTTLE_SECONDS}s/帖，"
            "预计需一段时间）\n进度看 /paw status，完成后通知")




# ============================================================
# 定期 backfill（owner 2026-10-25）：所有扫过的作者轮巡回填
# ------------------------------------------------------------
# 目的：站点帖子「后来补附件」（deferred/temp_url 后挂）与「后补收藏」
# 不会漏。对账三层已有：帖级 UNIQUE(service,creator,post)、文件级
# (url,filename)、下载侧 file_unique_id——重扫零重复下载。
# 风控：串行一次一作者 + 帖间 2.5s 节流 + 全局周期 3 天 + 每轮上限
# PAWB_MAX_AUTHORS_PER_ROUND，且让位人工扫描（PAW_SCAN_RUNNING）。
# ============================================================
PAWB_STATE_FILE = "pawb_state.json"
PAWB_WAKE_HOURS = 3              # 醒次间隔（owner 2026-11-27：6h → 3h，
                                 # 全量一圈 90h → 45h）
PAWB_ROUND_HOURS = 45            # 全量作者一轮的周期（= ceil(n/per)*wake）
PAWB_MAX_AUTHORS_PER_ROUND = 3   # 单轮最多处理作者数（每轮只啃一点）
PAWB_MONTHS_LIMIT = 3            # 回填只回填最近 N 个月（owner 2026-11-03：
                                 # 不做全量扫描；None = 不限）
PAWB_POST_GAP = 2.5              # 帖间最小间隔（见 _gap_sleep：是"间隔"
                                 # 不是"追加等待"——请求本身耗时会抵扣）
# 列表 diff（2026-11-27 owner 批）：列表接口实测与详情接口附件集合逐帖
# 一致（灰度 3 作者 × 12 帖），回填不必逐帖拉详情——翻 2~3 页列表对比
# 库内文件即可。only-if-diff：列表里没附件/没这帖的才回退拉详情。
PAWB_LIST_DIFF = True
PAWB_DETAIL_CONCURRENCY = 3      # 详情兜底路径的并发（站点风控下保守 3）
PAWB_RESUME_TTL = 24 * 3600      # 断点续跑有效期（超时/换作者重来）


def _pawb_state_path():
    return os.path.join(config.PAWCHIVE_DATA_DIR, PAWB_STATE_FILE)


def _load_pawb_state():
    import json as _j
    try:
        with open(_pawb_state_path(), encoding="utf-8") as f:
            return _j.load(f)
    except (OSError, ValueError):
        return {"cursor": 0, "last_round": 0}




_PLAN_PENDING_FILE = os.path.join(config.RUNTIME_DIR, "paw_plan_pending.json")
_PLAN_PENDING_MAX = 50   # FIFO 队列上限（防异常刷屏；正常远达不到）


def _load_plan_pending() -> list:
    """启动恢复待办队列（FIFO，2026-11-19 owner：解耦——发送方只入队，
    消费方空闲逐个取，绝不覆盖）。

    兼容迁移：旧版单待办位是 JSON 字符串（单个名字）→ 就地转成单元素
    列表（2026-11-17 事故：4 条连续 /paw_plan 后发覆盖先发，3 条静默
    丢弃——单待办位对批量提交不友好，结构性缺陷）。"""
    try:
        with open(_PLAN_PENDING_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return []
    if isinstance(data, str):
        data = [data.strip()] if data.strip() else []
    if not isinstance(data, list):
        return []
    return [str(x).strip() for x in data if str(x).strip()]


def _save_plan_pending(queue):
    try:
        tmp = _PLAN_PENDING_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(queue, f, ensure_ascii=False)
        os.replace(tmp, _PLAN_PENDING_FILE)
    except Exception as e:
        logger.warning(f"🐾 pawchive 待办队列落盘失败：{e}")


def enqueue_plan_pending(name):
    """撞锁时把 /paw_plan 作者追加进 FIFO 待办队列（**绝不覆盖**——
    2026-11-17 事故根因：单待办位后写覆盖先写，4 条连续 plan 丢 3 条）。
    持久化到 runtime/paw_plan_pending.json，重启不丢。
    返回 (生效名, 队列位置文案)。"""
    name = str(name or "").strip()
    q = [x for x in _load_plan_pending() if str(x).strip()]  # 顺带清历史垃圾
    if name and name in q:
        # 重复提交不重复入队（2026-11-27：面板要展示位次，重复条目会骗人）
        pos = q.index(name) + 1
        _queue_set(q)
        return name, f"已在待扫描队列第 {pos} 位（不重复入队）"
    if not name:
        # 空作者名不入队（2026-11-27 实测：裸 /paw_plan 撞锁后把 "" 塞
        # 进 FIFO，白耗一次锁释放的 kick）
        _queue_set(q)
        return "", "空作者名不入队"
    q.append(name)
    if len(q) > _PLAN_PENDING_MAX:
        dropped = len(q) - _PLAN_PENDING_MAX
        q = q[-_PLAN_PENDING_MAX:]
        _queue_set(q)
        return name, f"队列超上限淘汰 {dropped} 条"
    _queue_set(q)
    pos = len(q)   # 队列位置（含本次）
    return name, f"已排队（第 {pos} 位）"


state.PAW_PLAN_QUEUE = _load_plan_pending()   # 启动恢复（重启不丢）
# 兼容垫片：旧代码读 PAW_PLAN_PENDING 单名——取队列头（不动队列）
state.PAW_PLAN_PENDING = state.PAW_PLAN_QUEUE[0] if state.PAW_PLAN_QUEUE else ""


def take_plan_pending() -> str:
    """取走队头作者（FIFO；无则空串）。历史遗留的空串垃圾顺带清掉——
    每次锁释放的 kick 只有一发，不能被垃圾条目白耗。

    队列文件是唯一真相源（2026-12-21 事故）：此前优先读内存镜像
    state.PAW_PLAN_QUEUE，而 enqueue 只写文件不更新镜像——面板「置顶」
    之后入队的「Only4u Art | R1ver AI」被旧镜像（只含队头）在 take 回写
    时静默抹掉。现在总是从文件读，镜像只做展示垫片。"""
    q = _load_plan_pending()
    name = ""
    while q:
        head = q.pop(0)
        if str(head).strip():
            name = str(head).strip()
            break
    state.PAW_PLAN_QUEUE = q
    state.PAW_PLAN_PENDING = q[0] if q else ""
    _save_plan_pending(q)
    return name


_PAW_ACTIVE_FILE = os.path.join(config.RUNTIME_DIR, "paw_scan_active.json")


def _active_path():
    return _PAW_ACTIVE_FILE


def _mark_active_scan(creator, scope, since):
    """扫描开跑前落盘（2026-11-27 事故：待办队列弹出的 Rat_Huang 扫描
    被重启打断——队列项已弹走、状态只在内存，重启即静默丢失）。"""
    try:
        os.makedirs(config.RUNTIME_DIR, exist_ok=True)
        tmp = _active_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"label": _creator_label(creator),
                       "creator": creator, "scope": scope,
                       "since": since, "ts": time.time()},
                      f, ensure_ascii=False)
        os.replace(tmp, _active_path())
    except Exception as e:
        logger.warning(f"🐾 在飞扫描登记失败（不影响扫描）：{e}")


def _clear_active_scan():
    try:
        os.remove(_active_path())
    except OSError:
        pass


def recover_interrupted_scan():
    """启动时：上次扫描被重启打断 → 重新排队 + 通知（返回说明文案）。"""
    try:
        with open(_active_path(), encoding="utf-8") as f:
            rec = json.load(f)
    except (OSError, ValueError):
        return ""
    _clear_active_scan()
    label = str(rec.get("label") or "").strip()
    if not label:
        return ""
    pending, note = enqueue_plan_pending(label)
    msg = (f"♻️ 上次扫描「{label}」被重启打断，已重新排队（{note}），"
           "结束后自动执行")
    logger.info(f"🐾 恢复被打断的扫描：{label}（{note}）")
    try:
        import asyncio as _a
        loop = _a.get_event_loop()
        if loop.is_running():
            loop.create_task(notify_user(msg))
    except Exception:
        pass
    return msg


def plan_queue_view():
    """待扫描队列（面板展示用）：FIFO 位次 + 作者名。"""
    q = [str(x).strip() for x in _load_plan_pending() if str(x).strip()]
    return [{"pos": i + 1, "name": n} for i, n in enumerate(q)]


def _queue_set(q):
    state.PAW_PLAN_QUEUE = q
    state.PAW_PLAN_PENDING = q[0] if q else ""
    _save_plan_pending(q)


def _queue_index(ref, q):
    """ref 可以是 1-based 位次（数字）或作者名。返回下标或 None。"""
    s = str(ref or "").strip()
    if s.isdigit():
        i = int(s) - 1
        return i if 0 <= i < len(q) else None
    for i, n in enumerate(q):
        if n == s:
            return i
    return None


def remove_plan_pending(ref):
    """从待扫描队列移除一条（位次或名字）。返回 (ok, 文案)。"""
    q = [str(x).strip() for x in _load_plan_pending() if str(x).strip()]
    if not q:
        return False, "待扫描队列是空的"
    i = _queue_index(ref, q)
    if i is None:
        return False, f"队列里没有「{ref}」"
    name = q.pop(i)
    _queue_set(q)
    return True, f"已从待扫描队列移除「{name}」（剩 {len(q)} 位）"


def promote_plan_pending(ref):
    """把队列条目提到队头（下一位就扫它）。返回 (ok, 文案)。"""
    q = [str(x).strip() for x in _load_plan_pending() if str(x).strip()]
    if not q:
        return False, "待扫描队列是空的"
    i = _queue_index(ref, q)
    if i is None:
        return False, f"队列里没有「{ref}」"
    name = q.pop(i)
    q.insert(0, name)
    _queue_set(q)
    return True, f"已把「{name}」提到队头（下一位扫描）"


async def _kick_plan_pending():
    """锁释放点钩子：待办位有 /paw_plan 作者 → 自动启动（单待办位，
    后写覆盖先写；再撞锁会再次入位，不会丢）。复用 /paw_plan 真实链路：
    resolve_creators 解析（禁联网走旧缓存）→ start_scan。"""
    name = take_plan_pending()
    if not name:
        return
    logger.info(f"🐾 待办 /paw_plan 自动执行：{name}")
    try:
        import asyncio as _a
        res = await _a.to_thread(resolve_creators, name, False, True)
        kind = res.get("kind")
        if kind == "exact":
            creator, _note = pick_favorited_creator(res["hits"])
            if creator is None:
                creator = res["hits"][0]   # 重名自动取第一个（无法交互确认）
        elif kind in ("id", "fuzzy"):
            creator = res["hits"][0]
        else:
            creator = None
        if creator is not None:
            out = await start_scan(creator)
            # 回执（2026-11-27）：自动执行必须有动静——此前静默启动，
            # 用户只看到"已排队"然后再无下文（Rat_Huang 两次无声失踪）
            logger.info(f"🐾 待办自动扫描：{name} → {str(out)[:60]}")
            if "已排队" in str(out):
                logger.warning(f"🐾 待办自动扫描再次撞锁：{name}")
            return
        # 解析不出：按文本回填兜底（backfill_author 自带防混校验）
        out = await backfill_author(name)
        logger.info(f"🐾 待办按文本回填：{name} → {str(out)[:60]}")
        if "没有叫" in str(out) or "❌" in str(out):
            # 解析/回填都失败 → 必须让用户知道（否则就是静默丢弃）
            try:
                await notify_user(f"⚠️ 待办 /paw_plan「{name}」无法执行：\n"
                                  f"{str(out)[:300]}")
            except Exception:
                pass
    except Exception as e:
        logger.exception(f"🐾 待办自动回填失败：{e}")
        try:
            await notify_user(f"❌ 待办 /paw_plan「{name}」执行异常：{e}")
        except Exception:
            pass


# ---- 回填断点续跑（2026-11-27）：重启/让位打断后不从头再来 ----
# 文件 runtime/pawb_resume.json：{creator_id: {"ts":…, "done":[post_id,…]}}
# 只保留最近 5 个作者；成功跑完即清。24h 过期（换天窗口可能已变）。
_PAWB_RESUME_FILE = os.path.join(config.RUNTIME_DIR, "pawb_resume.json")


def _resume_path():
    return _PAWB_RESUME_FILE


def _load_resume(creator_id) -> set:
    try:
        with open(_resume_path(), encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return set()
    rec = (data or {}).get(str(creator_id)) or {}
    if not rec or time.time() - float(rec.get("ts") or 0) > PAWB_RESUME_TTL:
        return set()
    return {str(x) for x in (rec.get("done") or [])}


def _save_resume_map(data):
    try:
        os.makedirs(config.RUNTIME_DIR, exist_ok=True)
        # 只留最近 5 个作者（按 ts）
        items = sorted((data or {}).items(),
                       key=lambda kv: float((kv[1] or {}).get("ts") or 0),
                       reverse=True)[:5]
        tmp = _resume_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(dict(items), f, ensure_ascii=False)
        os.replace(tmp, _resume_path())
    except Exception as e:
        logger.warning(f"🐾 回填写断点失败（不影响回填）：{e}")


def _mark_resume(creator_id, post_id):
    try:
        with open(_resume_path(), encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        data = {}
    cid = str(creator_id)
    rec = data.get(cid) or {"ts": time.time(), "done": []}
    rec["ts"] = time.time()
    done = set(rec.get("done") or [])
    done.add(str(post_id))
    rec["done"] = sorted(done)
    data[cid] = rec
    _save_resume_map(data)


def _clear_resume(creator_id):
    try:
        with open(_resume_path(), encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return
    if data.pop(str(creator_id), None) is not None:
        _save_resume_map(data)


_PAW_LAST_REQ = 0.0


async def _detail_throttle():
    """请求级**最小间隔**（不是追加等待）：距上次请求不足 2.5s 才补差。

    2026-11-27：原来每帖固定 sleep 2.5s，而请求本身已 7~13s——白烧 20%。
    并发 3 路时也守住 1 请求/2.5s 的总速率（站点风控）。"""
    global _PAW_LAST_REQ
    wait = BACKFILL_THROTTLE_SECONDS - (time.monotonic() - _PAW_LAST_REQ)
    if wait > 0:
        await asyncio.sleep(min(wait, BACKFILL_THROTTLE_SECONDS))
    _PAW_LAST_REQ = time.monotonic()


# ---- 回填完成事件（2026-11-27）：替代 60s 轮询 ----
_PAW_RUN_DONE = None
_PAW_RUN_DONE_LOOP = None


def _run_done_event():
    """一次回填跑完时 set；调用方 wait 它而不是每 60s 轮询。"""
    global _PAW_RUN_DONE, _PAW_RUN_DONE_LOOP
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if _PAW_RUN_DONE is None or (
            loop is not None and _PAW_RUN_DONE_LOOP is not loop):
        _PAW_RUN_DONE = asyncio.Event()
        _PAW_RUN_DONE_LOOP = loop
    return _PAW_RUN_DONE


async def _wait_run_done(timeout=4 * 3600):
    """等当前回填跑完（超时兜底，防单作者卡死整轮）。"""
    try:
        await asyncio.wait_for(_run_done_event().wait(), timeout=timeout)
    except asyncio.TimeoutError:
        logger.warning("🐾 等回填完成超时（4h），继续下一作者")


def _save_pawb_state(st):
    import json as _j
    os.makedirs(config.PAWCHIVE_DATA_DIR, exist_ok=True)
    tmp = _pawb_state_path() + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        _j.dump(st, f, ensure_ascii=False)
    os.replace(tmp, _pawb_state_path())


# ---- 作者级回填执行记录（2026-11-27 owner：面板表格「最近一次执行成功时间」）
# 每个作者一条：回填跑完就落一次时间。首次启用时用 pawb_history 的
# （cursor, author_count）回放到最近一轮——作者序按首帖入库 id 升序、
# 只增不改，游标映射稳定；推算值标 seeded，面板显示 ≈。
def _author_last_path():
    return os.path.join(config.PAWCHIVE_DATA_DIR, "pawb_author_last.json")


def _load_author_last() -> dict:
    try:
        with open(_author_last_path(), encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_author_last(data):
    try:
        os.makedirs(config.PAWCHIVE_DATA_DIR, exist_ok=True)
        tmp = _author_last_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, _author_last_path())
    except Exception as e:
        logger.warning(f"🐾 作者回填记录落盘失败：{e}")


def record_author_backfill(creator_id, ts=None):
    """一次回填正常跑完 → 记该作者的执行成功时间（失败只告警）。"""
    cid = str(creator_id or "").strip()
    if not cid:
        return
    try:
        data = _load_author_last()
        data[cid] = {"ts": float(ts or time.time()), "seeded": False}
        _save_author_last(data)
    except Exception as e:
        logger.warning(f"🐾 作者回填记录写入失败：{e}")


def _seed_author_last(creators):
    """首次启用：按执行历史回放作者位次，推算每作者最近一次执行时间。

    只补缺失项、不改实测值；条目带 seeded=True 供面板标注 ≈。"""
    data = _load_author_last()
    if data or not creators:
        return data
    hist = read_backfill_history(PAWB_HISTORY_MAX)
    n = len(creators)
    per = int(PAWB_MAX_AUTHORS_PER_ROUND)
    for h in hist:                      # 新→旧
        try:
            cur = int(h.get("cursor") or 0) % n
            cnt = min(int(h.get("author_count") or 0), per)
        except (TypeError, ValueError):
            continue
        for k in range(cnt):            # 该轮覆盖位次 [cur-cnt, cur-1]
            idx = (cur - cnt + k) % n
            cid = str(creators[idx].get("creator_id") or "")
            if cid and cid not in data:
                data[cid] = {"ts": float(h.get("ts") or 0), "seeded": True}
        if len(data) >= n:
            break
    if data:
        _save_author_last(data)
    return data


# ---- 回填优先队列（面板「执行」= 提到第一顺位）---------------------
# 点「执行」把作者压到队头并唤醒轮巡循环：下一次醒（立即）先单独跑他，
# 游标轮转不动——不影响其余作者的顺序。落盘重启不丢。
_PAWB_PRIORITY_MAX = 50
_PAWB_WAKE = None
_PAWB_WAKE_LOOP = None


def _priority_path():
    return os.path.join(config.RUNTIME_DIR, "pawb_priority.json")


def _pawb_wake_event():
    """循环唤醒开关。Event 绑在首次使用的 loop 上；loop 变了就重建
    （测试里每个用例一个 loop，复用旧 Event 会 RuntimeError）。"""
    global _PAWB_WAKE, _PAWB_WAKE_LOOP
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if _PAWB_WAKE is None or (
            loop is not None and _PAWB_WAKE_LOOP is not loop):
        _PAWB_WAKE = asyncio.Event()
        _PAWB_WAKE_LOOP = loop
    return _PAWB_WAKE


def _load_priority() -> list:
    try:
        with open(_priority_path(), encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _save_priority(q):
    try:
        os.makedirs(config.RUNTIME_DIR, exist_ok=True)
        tmp = _priority_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(q[:_PAWB_PRIORITY_MAX], f, ensure_ascii=False)
        os.replace(tmp, _priority_path())
    except Exception as e:
        logger.warning(f"🐾 回填优先队列落盘失败：{e}")


def enqueue_priority(creator_id, name):
    """插到队头（重复点同一作者只挪位，不重复入队）。返回队列长度。"""
    cid = str(creator_id or "").strip()
    q = [x for x in _load_priority() if str(x.get("id")) != cid]
    q.insert(0, {"id": cid, "name": str(name or ""), "ts": time.time()})
    _save_priority(q)
    return len(q)


def take_priority():
    """取走队头（无则 None）。"""
    q = _load_priority()
    if not q:
        return None
    head = q.pop(0)
    _save_priority(q)
    return head


def promote_to_front(ref):
    """面板「执行」：把作者提到回填第一顺位并立即唤醒循环。

    ref 传 creator_id 或作者名。返回 (ok, 文案)。"""
    creators = list_scanned_creators()
    key = str(ref or "").strip()
    hit = next((c for c in creators
                if str(c.get("creator_id")) == key), None)
    if hit is None:
        hit = next((c for c in creators
                    if str(c.get("creator_name")) == key), None)
    if hit is None:
        return False, f"找不到作者「{key}」（先 /paw_plan 扫描）"
    pos = enqueue_priority(hit["creator_id"], hit["creator_name"])
    try:
        _pawb_wake_event().set()
    except Exception:
        pass
    return True, (f"⏭ 已把 {hit['creator_name']} 提到回填第一顺位"
                  f"（优先队列第 {pos} 位），循环立即唤醒")



def list_scanned_creators():
    """已扫过的作者（按首帖时间升序稳定排序，含每作者帖数）。

    已移出扫描的作者不在其中（2026-12-20）：轮巡、面板列表、/paw schedule
    共用这一份，移出即处处看不到；重新扫描（start_scan）自动加回。"""
    try:
        rows = runtime_db.list_backfill_creators()
    except runtime_db.DbUnavailable:
        return []
    removed = removed_author_ids()
    if not removed:
        return rows
    return [c for c in rows if str(c.get("creator_id")) not in removed]


# ============================================================
# 作者级暂停 / 取消排队 / 移出扫描（2026-12-17、2026-12-20 owner）
# ============================================================
# 暂停：该作者的 PENDING 帖不再被 worker 领取（SQL 排除）、回填轮巡跳过；
# 恢复后自动继续。取消排队：把某作者 PENDING 帖标 CANCELLED（误扫清理）。
# 移出扫描：作者从扫描名单消失、轮巡跳过，帖子记录与排队下载都不动；
# 重新扫描（/paw_plan）即加回。
def _paused_authors_path():
    return os.path.join(config.RUNTIME_DIR, "paw_paused_authors.json")


def _removed_authors_path():
    return os.path.join(config.RUNTIME_DIR, "paw_removed_authors.json")


def _load_author_file(path):
    """{creator_id: {"name": str, "at": float}}；坏文件按空处理。"""
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _save_author_file(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def load_paused_authors():
    return _load_author_file(_paused_authors_path())


def save_paused_authors(data):
    _save_author_file(_paused_authors_path(), data)


def paused_author_ids():
    """已暂停的 creator_id 集合（worker 领取 / 回填过滤共用）。"""
    return set(load_paused_authors().keys())


def load_removed_authors():
    return _load_author_file(_removed_authors_path())


def save_removed_authors(data):
    _save_author_file(_removed_authors_path(), data)


def removed_author_ids():
    """已移出扫描的 creator_id 集合（扫描作者列表的过滤源）。"""
    return set(load_removed_authors().keys())


def removed_authors_view():
    """已移出扫描的作者（面板展示用）：[{id, name}]，按移出时间升序。"""
    data = load_removed_authors()
    items = [{"id": str(cid),
              "name": str((rec or {}).get("name") or cid)}
             for cid, rec in data.items()]
    items.sort(key=lambda x: float((data[x["id"]] or {}).get("at") or 0))
    return items


def _restore_removed_author(creator):
    """扫描开跑 = 加入扫描名单：被移出过的作者在这里加回。

    /paw_plan、待办队列接力、创作者页链接直投都经 start_scan——TG 里发
    命令加回与面板「扫描并添加」同一条路。返回是否真的加回了谁。"""
    cid = str((creator or {}).get("id") or "").strip()
    if not cid:
        return False
    data = load_removed_authors()
    if cid not in data:
        return False
    data.pop(cid, None)
    save_removed_authors(data)
    return True


def _find_scanned_author(ref):
    """按 名字#id / 纯 id / 名字（精确→包含）在已扫作者里定位。

    返回 (hit, error_text)；多命中/未命中 hit=None 且 error_text 给候选。"""
    creators = list_scanned_creators()
    raw = str(ref or "").strip()
    if not raw:
        return None, "请给作者名（或 名字#id / 数字id）"
    # 先按 creator_id 精确匹配（数字 id 或短 id 都直接命中）
    hit = next((c for c in creators
                if str(c.get("creator_id")) == raw), None)
    if hit:
        return hit, ""
    name_part, id_part = parse_creator_ref(ref)
    if id_part:
        hit = next((c for c in creators
                    if str(c.get("creator_id")) == str(id_part)), None)
        if hit:
            return hit, ""
        return None, f"已扫作者里没有 id={id_part}（先 /paw plan）"
    q = (name_part or "").strip().lower()
    if not q:
        return None, "请给作者名（或 名字#id / 数字id）"
    exact = [c for c in creators
             if (c.get("creator_name") or "").strip().lower() == q]
    if len(exact) == 1:
        return exact[0], ""
    if len(exact) > 1:
        opts = "\n".join(f"  · {c['creator_name']}#{c['creator_id']}"
                         for c in exact[:8])
        return None, f"「{ref}」有 {len(exact)} 个同名作者，请用 名字#id：\n{opts}"
    fuzzy = [c for c in creators
             if q in (c.get("creator_name") or "").lower()]
    if len(fuzzy) == 1:
        return fuzzy[0], ""
    if len(fuzzy) > 1:
        opts = "\n".join(f"  · {c['creator_name']}#{c['creator_id']}"
                         for c in fuzzy[:8])
        return None, (f"「{ref}」匹配到 {len(fuzzy)} 个作者，"
                      f"请写全名或 名字#id：\n{opts}")
    return None, f"已扫作者里没有「{ref}」（先 /paw plan）"


def pause_author_reply(ref):
    """/paw pause_author <作者>：暂停扫描 + 排队领取（保留 PENDING）。"""
    if not str(ref or "").strip():
        return f"{TEXT_PREFIX} 用法：/paw pause_author <作者名|名字#id|数字id>"
    hit, err = _find_scanned_author(ref)
    if not hit:
        return f"{TEXT_PREFIX} ❌ {err}"
    cid = str(hit["creator_id"])
    data = load_paused_authors()
    data[cid] = {"name": hit.get("creator_name") or "", "at": time.time()}
    save_paused_authors(data)
    try:
        n = runtime_db.count_pawchive_pending_for_creator(cid)
    except Exception:
        n = 0
    name = hit.get("creator_name") or cid
    return (f"{TEXT_PREFIX} ⏸ 已暂停作者「{name}」#{cid}\n"
            f"· 不再领取其排队中的 {n} 帖（保留在库，恢复后继续）\n"
            f"· 回填轮巡跳过该作者；在途的下载会跑完\n"
            f"恢复：/paw resume_author {name}#{cid}")


def resume_author_reply(ref):
    """/paw resume_author <作者>：取消暂停（下轮领取/回填自动恢复）。"""
    if not str(ref or "").strip():
        return f"{TEXT_PREFIX} 用法：/paw resume_author <作者名|名字#id|数字id>"
    data = load_paused_authors()
    hit, err = _find_scanned_author(ref)
    cid = str(hit["creator_id"]) if hit else None
    if cid is None:
        # 作者已不在已扫列表：尝试按 id 直接恢复
        _, id_part = parse_creator_ref(ref)
        if id_part and str(id_part) in data:
            cid = str(id_part)
            hit = {"creator_name": (data[cid] or {}).get("name") or cid}
        else:
            return f"{TEXT_PREFIX} ❌ {err}"
    if cid not in data:
        name = hit.get("creator_name") or cid
        return f"{TEXT_PREFIX} ℹ️ 该作者本就未暂停：{name}#{cid}"
    data.pop(cid, None)
    save_paused_authors(data)
    name = hit.get("creator_name") or cid
    return (f"{TEXT_PREFIX} ▶ 已恢复作者「{name}」#{cid}"
            "（排队帖继续领取、回填轮巡恢复）")


def paused_authors_text():
    """/paw paused：当前已暂停作者列表。"""
    data = load_paused_authors()
    if not data:
        return f"{TEXT_PREFIX}\n▶ 当前没有已暂停的作者"
    lines = [f"{TEXT_PREFIX} ⏸ 已暂停作者（{len(data)}）："]
    for cid, rec in sorted(data.items(),
                           key=lambda kv: float((kv[1] or {}).get("at") or 0)):
        cf = time.strftime("%m-%d %H:%M",
                           time.localtime(float((rec or {}).get("at") or 0)))
        lines.append(f"  · {(rec or {}).get('name', '?')}#{cid}（暂停于 {cf}）")
    lines.append("恢复：/paw resume_author <作者名|名字#id|id>")
    return "\n".join(lines)


def cancel_queue_reply(ref):
    """/paw cancel_queue <作者>：把该作者 PENDING 帖标 CANCELLED（误扫清理）。"""
    if not str(ref or "").strip():
        return f"{TEXT_PREFIX} 用法：/paw cancel_queue <作者名|名字#id|数字id>"
    hit, err = _find_scanned_author(ref)
    if not hit:
        return f"{TEXT_PREFIX} ❌ {err}"
    cid = str(hit["creator_id"])
    try:
        n = runtime_db.cancel_pawchive_pending_posts(cid)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX} ❌ Runtime DB 不可用：{e}"
    name = hit.get("creator_name") or cid
    tail = "" if n else "\n（该作者当前没有排队中的帖）"
    return (f"{TEXT_PREFIX} 🗑 已取消「{name}」#{cid} 的 {n} 条排队帖"
            f"（标记 CANCELLED，不再下载；在途的不受影响）{tail}")


def remove_scanned_author_reply(ref):
    """/paw remove_author <作者>：移出扫描名单——以后不再扫描他，不删数据。

    帖子记录、已下载文件、排队中的帖都不动（排队帖照常下载）；作者从
    扫描作者列表与轮巡里消失。加回 = 重新 /paw_plan 他（start_scan 挂钩）。"""
    if not str(ref or "").strip():
        return (f"{TEXT_PREFIX} 用法："
                "/paw remove_author <作者名|名字#id|数字id>")
    hit, err = _find_scanned_author(ref)
    if not hit:
        return f"{TEXT_PREFIX} ❌ {err}"
    cid = str(hit["creator_id"])
    data = load_removed_authors()
    data[cid] = {"name": hit.get("creator_name") or "", "at": time.time()}
    save_removed_authors(data)
    # 看不见的暂停记录会拦住他加回后的排队帖——顺手清掉
    paused = load_paused_authors()
    if cid in paused:
        paused.pop(cid, None)
        save_paused_authors(paused)
    name = hit.get("creator_name") or cid
    return (f"{TEXT_PREFIX} 🚫 已移出扫描「{name}」#{cid}\n"
            "· 回填轮巡、扫描作者列表里都不再有他\n"
            "· 帖子记录和已下载文件不动；已排队的帖照常下载"
            "（要停用 /paw cancel_queue）\n"
            f"· 加回：/paw_plan {name}#{cid}（扫描即回到名单）")


# 回填执行历史（2026-11-02）：每轮结束追加一条 JSONL（单行 append 纪律，
# 读时裁剪）。字段：ts/author_count/summary/cursor——app「回填执行情况」
# 与 /paw schedule 的姊妹视图。
PAWB_HISTORY_FILE = os.path.join(config.PAWCHIVE_DATA_DIR, "pawb_history.jsonl")
PAWB_HISTORY_MAX = 200


def log_backfill_round(author_count, summary, cursor):
    """一轮定期回填结束 → 追加执行记录（失败只告警，绝不影响回填）。"""
    try:
        os.makedirs(config.PAWCHIVE_DATA_DIR, exist_ok=True)
        entry = {"ts": time.time(), "author_count": int(author_count),
                 "summary": str(summary or "")[:400],
                 "cursor": int(cursor or 0)}
        with open(PAWB_HISTORY_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception as e:
        logger.warning(f"🐾 回填执行记录落盘失败：{e}")


def read_backfill_history(n=20) -> list:
    """回填执行历史（新→旧，裁到最近 n 条）。"""
    try:
        with open(PAWB_HISTORY_FILE, encoding="utf-8") as f:
            lines = f.readlines()
    except (OSError, ValueError):
        return []
    items = []
    for ln in lines[-PAWB_HISTORY_MAX:][-n:]:
        try:
            items.append(json.loads(ln))
        except ValueError:
            continue
    return list(reversed(items))


def backfill_status_overview() -> dict:
    """当前回填状态 + 历史 + 计划（app 三段式数据源，一次取全）。

    current：轮巡状态（游标/循环起点/上次运行）；next_batch：按计划序
    取即将回填的作者（前 PAWB_MAX_AUTHORS_PER_ROUND 个）。"""
    import math
    creators = list_scanned_creators()
    st = _load_pawb_state()
    cursor = int(st.get("cursor", 0)) % max(len(creators), 1)
    started = float(st.get("loop_started", 0) or 0)
    per = int(PAWB_MAX_AUTHORS_PER_ROUND)
    wake_h = PAWB_WAKE_HOURS
    now = time.time()
    hist = read_backfill_history(50)
    last_run = hist[0] if hist else None
    # 基准锚点（2026-11-23 修复）：起点随每轮实际执行重锚（backfill_loop
    # done>0 时写 loop_started=now）；历史遗留（起点从未重锚的旧状态）取
    # 最近实际执行时间兜底——两者取较晚者，ETA 不再锚死在过去（面板实测
    # 『下一批 11-03 已逾期』而实际 11-25 还在跑）
    base = started
    if last_run and last_run.get("ts", 0) > base:
        base = last_run["ts"]
    next_batch = []
    if creators:
        for i in range(min(per, len(creators))):
            c = creators[(cursor + i) % len(creators)]
            # 全局醒次：cursor=22 → 下一批是 22//3+1=第 8 醒（相对基准）
            wake_idx = (cursor + i) // per
            eta = base + (wake_idx - cursor // per + 1) * wake_h * 3600
            next_batch.append({
                "name": c.get("creator_name") or "",
                "posts": int(c.get("posts") or 0),
                "eta": time.strftime("%m-%d %H:%M", time.localtime(eta)),
                "overdue": eta < now,
            })
    # （hist/last_run 已提前到循环前供基准计算）
    last_run_at = (time.strftime("%m-%d %H:%M", time.localtime(last_run["ts"]))
                   if last_run else "")
    # 顺延判定：首批预计已逾期，且最近 6h 内没有实际执行记录
    # （被让位/重启顺延了——如实报告，而不是干巴巴「已逾期」）
    deferred = bool(next_batch and next_batch[0].get("overdue")
                    and not (last_run and last_run.get("ts", 0)
                         > now - PAWB_WAKE_HOURS * 3600))
    # 下载名额（2026-12-20 owner：要在面板上看到 8 个名额谁占了几个）——
    # 与单作者在途上限同一个口径（worker._INFLIGHT 现查）
    try:
        from . import pawchive_worker as _pw
        inflight = _pw.inflight_by_author()
    except Exception:
        inflight = []
    infl_map = {str(r["id"]): int(r["n"]) for r in inflight}
    # 作者表格（2026-11-27）：全部作者 × 上次执行成功 × 最新帖子 ×
    # 距下一批的位次（pos=0 即下一批；面板按 pos 升序展示）
    last_map = _seed_author_last(creators)
    paused_ids = paused_author_ids()
    authors = []
    for i, c in enumerate(creators):
        cid = str(c.get("creator_id") or "")
        rec = last_map.get(cid) or {}
        ts = float(rec.get("ts") or 0)
        pos = (i - cursor) % len(creators)
        authors.append({
            "id": cid,
            "name": c.get("creator_name") or "",
            "posts": int(c.get("posts") or 0),
            "latest_post": str(c.get("latest_published") or "")[:10],
            "last_run": (time.strftime("%m-%d %H:%M",
                                       time.localtime(ts)) if ts else ""),
            "seeded": bool(rec.get("seeded")),
            "pos": pos,
            "next": pos < per,
            "paused": cid in paused_ids,
            "inflight": infl_map.get(cid, 0),
        })
    authors.sort(key=lambda a: a["pos"])
    # 当前执行（2026-11-27 owner：面板去掉「执行计划」文本，改实时列表）
    prog = dict(state.PAW_SCAN_PROGRESS or {})
    run_started = float(prog.get("started") or 0)
    running = {
        "active": state.PAW_SCAN_RUNNING is not None,
        "label": state.PAW_SCAN_RUNNING or "",
        "stage": prog.get("stage") or "",
        "detail": prog.get("detail") or "",
        "post_date": prog.get("post_date") or "",
        "elapsed_s": (int(time.monotonic() - run_started)
                      if state.PAW_SCAN_RUNNING is not None
                      and run_started else 0),
    }
    return {
        "current": {
            "cursor": cursor,
            "total_creators": len(creators),
            "loop_started": time.strftime(
                "%m-%d %H:%M", time.localtime(started)) if started else "",
            "full_round_h": math.ceil(len(creators) / per) * wake_h
                            if creators else 0,
            "per_round": per,
            "wake_hours": wake_h,
            "last_run_at": last_run_at,
            "deferred": deferred,
            "inflight": {
                "total": sum(infl_map.values()),
                "max": int(config.PAWCHIVE_MAX_INFLIGHT_POSTS),
                "cap": int(getattr(
                    config, "PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR", 0) or 0),
                "per_author": inflight,
            },
        },
        "next_batch": next_batch,
        "authors": authors,
        "removed": removed_authors_view(),
        "running": running,
        "plan_queue": plan_queue_view(),
        "history": hist,
    }


def _receipt_brief(text, limit=80):
    """回执取「有用的一行」：跳过 TEXT_PREFIX 首行。

    backfill_author 回执固定以「🐾 Pawchive」开头，旧逻辑取 splitlines()[0]
    导致历史摘要/日志清一色只剩「🐾 Pawchive」，看不出跑了哪个作者、
    成功还是报错。"""
    lines = [ln.strip() for ln in str(text or "").strip().splitlines()
             if ln.strip()]
    for ln in lines:
        if ln != TEXT_PREFIX:
            return ln[:limit]
    return (lines[0] if lines else "")[:limit]


async def backfill_round(start_index=0):
    """跑一轮：从游标起取 PAWB_MAX_AUTHORS_PER_ROUND 个作者串行回填。

    返回 (处理数, 汇总文案)。人工扫描进行中则整轮让位。"""
    creators = list_scanned_creators()
    if not creators:
        return 0, "没有已扫作者"
    total = len(creators)
    paused = paused_author_ids()
    todo = []
    skipped = 0
    idx = start_index % total
    examined = 0
    while len(todo) < PAWB_MAX_AUTHORS_PER_ROUND and examined < total:
        c = creators[idx]
        idx = (idx + 1) % total
        examined += 1
        if str(c.get("creator_id")) in paused:
            skipped += 1          # 暂停作者：跳过（游标越过，不占本轮名额）
            continue
        todo.append(c)
    done = 0
    summaries = []
    for c in todo:
        if state.PAW_SCAN_RUNNING is not None:
            # 措辞修正（2026-11-07）：原「让位人工扫描」让用户误以为
            # 是自己触发的扫描——实际让位对象常是**上一轮派发的回填
            # 后台任务**（标签同为「回填 X（最近 3 个月）」）
            summaries.append(f"⏸ 让位进行中任务（{state.PAW_SCAN_RUNNING}）")
            break
        out = await backfill_author(f"{c['creator_name']}#{c['creator_id']}")
        done += 1
        # backfill_author 返回回执文案；摘要取首行
        summaries.append(_receipt_brief(out, 60))
        # 等本作者的后台 _run 真正完成再判下一个（2026-11-07 吞吐修复：
        # author1 刚派发后台、author2 立即让位——每轮实际只处理 1 个，
        # 比设计的 3 个慢 3 倍）。2026-11-27：60s 轮询改事件等待（小作者
        # 30s 跑完却干等 60s，一轮白耗 3~4 分钟）；4h 超时兜底仍在。
        # 只有真在跑才等（mock/早退时 PAW_SCAN_RUNNING 是 None，等会空挂）
        if "开始回填" in out and state.PAW_SCAN_RUNNING is not None:
            await _wait_run_done()
        await asyncio.sleep(10)   # 作者间隔
    next_cursor = (start_index + done + skipped) % max(total, 1)
    return done, "\n".join(summaries), next_cursor


def backfill_schedule_text():
    """回填执行计划（/paw schedule）：每个作者下一次回填的预计时间。

    游标式轮巡：creator 序（首帖入库升序）从 cursor 起每轮（6h 醒一次）
    啃 PAWB_MAX_AUTHORS_PER_ROUND 个。第 i 个待访作者的位次 =
    (cursor + i)，其醒次 = 位次 // 每轮作者数，预计时间 = loop 起点 +
    (醒次+1)×6h。给出的是「预计」，醒后若撞人工扫描会顺延（如实标注）。"""
    import math
    creators = list_scanned_creators()
    if not creators:
        return f"{TEXT_PREFIX}\n还没有已扫作者（先 /paw plan <作者>）"
    st = _load_pawb_state()
    cursor = int(st.get("cursor", 0)) % len(creators)
    started = float(st.get("loop_started", 0) or 0)
    if not started:
        # 循环刚启动还没写过状态：以进程内已知值兜底（首醒在 6h 后）
        started = time.time()
    per = int(PAWB_MAX_AUTHORS_PER_ROUND)
    wake_h = PAWB_WAKE_HOURS
    now = time.time()
    lines = [f"{TEXT_PREFIX} 回填执行计划（{len(creators)} 作者，"
             f"全量一轮 ≈{math.ceil(len(creators) / per) * wake_h}h）", ""]
    # 排序展示：按「下次执行时间从近到远」
    rows = []
    for i in range(len(creators)):
        pos = (cursor + i) % len(creators)
        c = creators[pos]
        # 全局位次的醒次（与 overview 同公式；起点已随轮次滚动）
        wake_idx = (cursor + i) // per + 1
        eta = started + wake_idx * wake_h * 3600
        rows.append((eta, c, i == 0))
    rows.sort(key=lambda r: r[0])
    paused_ids = paused_author_ids()
    for eta, c, is_next in rows[:20]:
        when = time.strftime("%m-%d %H:%M", time.localtime(eta))
        delta_h = (eta - now) / 3600
        mark = "⏭ 下一批" if is_next else ("🕒 已逾期" if eta < now else "　")
        pmark = "⏸ 已暂停 " if str(c.get("creator_id")) in paused_ids else ""
        lines.append(f"{mark} {when}（{delta_h:+.0f}h）　{pmark}"
                     f"{c['creator_name'][:24]}（{c['posts']} 帖）")
    if len(rows) > 20:
        lines.append(f"… 另 {len(rows) - 20} 个作者按序轮转（每 {wake_h}h "
                     f"推进 {per} 个）")
    lines.append("")
    lines.append(f"节奏：每 {PAWB_WAKE_HOURS}h 醒一次 × 每次 3 作者；人工扫描进行时该轮让位顺延；"
                 "游标重启不丢。/paw backfill <作者> 可插队立即回填")
    return "\n".join(lines)[:3900]


async def backfill_loop():
    """定期轮巡循环（每 PAWB_WAKE_HOURS 小时醒一次，全量轮一圈 = 作者数/3 次醒）。"""
    logger.info("🐾 定期 backfill 循环已启动"
                f"（全量一轮 {PAWB_ROUND_HOURS}h，每次醒最多 "
                f"{PAWB_MAX_AUTHORS_PER_ROUND} 个作者）")
    try:
        st = _load_pawb_state()
        if not st.get("loop_started"):
            st["loop_started"] = time.time()
            _save_pawb_state(st)
    except Exception:
        pass
    delay = 300
    try:
        while True:
            # 重启快醒（2026-11-03）：首次醒只等 5 分钟——重启不该把 6h
            # 的醒次往后推（此前重启一次吞掉一个醒次，看板「已逾期」的
            # 根因之一）；后续醒次按 PAWB_WAKE_HOURS。面板「执行」set 事件，
            # 这里立即醒（2026-11-27：插队不能等满 6h）。
            ev = _pawb_wake_event()
            try:
                await asyncio.wait_for(ev.wait(), timeout=delay)
                ev.clear()
                logger.info("🐾 回填循环被插队唤醒（面板「执行」）")
            except asyncio.TimeoutError:
                pass
            delay = PAWB_WAKE_HOURS * 3600
            try:
                st = _load_pawb_state()
                creators_now = list_scanned_creators()
                if not creators_now:
                    continue
                forced = take_priority()
                if forced:
                    # 优先队列：单跑该作者、不推进游标（其余作者顺序不变）
                    done, text = await _backfill_priority_one(forced)
                    if done:
                        # 真跑过才记历史（让位重试每 10 分钟一发，别刷屏）
                        log_backfill_round(done, text, st.get("cursor", 0))
                        # 插队作者恰是下一批队头 → 游标顺手 +1（10 分钟后
                        # 的常规轮次不重复啃他）
                        creators = list_scanned_creators()
                        cur = int(st.get("cursor", 0)) % max(len(creators), 1)
                        if (creators and str(
                                creators[cur].get("creator_id"))
                                == str(forced.get("id"))):
                            st["cursor"] = (cur + 1) % len(creators)
                        st["loop_started"] = time.time()
                        _save_pawb_state(st)
                        logger.info(f"🐾 插队回填完成：{text[:80]}")
                    # 插队是加塞：短醒 10 分钟接着跑常规轮次，不吞 6h 节奏
                    # （撞锁让位时条目已塞回队头，同样 10 分钟后重试）
                    delay = 600
                    continue
                # 全量摊销：每 PAWB_WAKE_HOURS 小时醒一次，每次最多 3 作者
                # 44 作者 → 15 次醒 ≈ 45h 转完一圈
                result = await backfill_round(st.get("cursor", 0))
                done, text, next_cursor = result
                log_backfill_round(done, text, next_cursor)
                if done:
                    # 重锚循环起点（2026-11-23 ETA 修复）：起点随每轮实际
                    # 执行滚动——否则 ETA 公式（起点+醒次×6h）永久锚死在
                    # 首次启动时刻（面板实测：23 天后预计时间全在过去）
                    st.update({"cursor": next_cursor,
                               "loop_started": time.time()})
                    _save_pawb_state(st)
                    logger.info(f"🐾 定期 backfill 本轮 {done} 作者：{text[:80]}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"🐾 定期 backfill 轮异常（下轮再试）：{e}")
    except asyncio.CancelledError:
        logger.info("🐾 定期 backfill 循环停止")
        raise


async def _backfill_priority_one(item):
    """优先队列单跑一个作者（不推进游标）。返回 (done, 摘要)。

    撞锁让位时把条目塞回队头，交由循环 10 分钟后重试，绝不丢。"""
    creators = list_scanned_creators()
    cid = str(item.get("id") or "")
    hit = next((c for c in creators
                if str(c.get("creator_id")) == cid), None)
    if hit is None:
        # 作者已不在池子（被清理）：消费掉不重试，如实记一笔
        return 1, f"⚠️ 优先作者已不在池子里：{item.get('name') or cid}"
    if cid in paused_author_ids():
        return 1, f"⏸ 作者已暂停，跳过插队：{hit.get('creator_name') or cid}"
    if state.PAW_SCAN_RUNNING is not None:
        q = _load_priority()
        q.insert(0, item)
        _save_priority(q)
        return 0, f"⏸ 让位进行中任务（{state.PAW_SCAN_RUNNING}）"
    out = await backfill_author(f"{hit['creator_name']}#{hit['creator_id']}")
    first = _receipt_brief(out, 80)
    if "⏳ 已有扫描" in out:
        # 抢锁失败（检查与调用之间有空隙）：塞回队头，10 分钟后重试
        q = _load_priority()
        q.insert(0, item)
        _save_priority(q)
        return 0, first
    if "开始回填" in out and state.PAW_SCAN_RUNNING is not None:
        await _wait_run_done()
    return 1, first

def author_progress_text(name):
    """/paw progress <作者名|名字#id|数字id>：按作者的处理进度总览（只读）。

    帖子状态计数 + 文件级产出（含死链占比）+ 最近未完成明细（行 id 可接
    /paw pr / /paw retry）。归档帖如实单列——它们是「站点侧已不存在」，
    不是待办。同名创作者（一个名字对应多个 id）按 id 逐个分节报告，
    不再混在一起。"""
    q = str(name or "").strip()
    if not q:
        return (f"{TEXT_PREFIX}\n用法：/paw progress <作者名>\n"
                "例：/paw progress MofuMochii")
    name_part, id_part = parse_creator_ref(q)
    lookup = name_part or q
    try:
        ids = runtime_db.creator_ids_by_name(lookup)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if id_part:
        sections = [id_part]
    elif not ids:
        return (f"{TEXT_PREFIX}\n❌ 没有叫「{q}」的扫描记录\n"
                "（先 /paw plan <作者名> 扫描；不确定用 /paw search <词>）")
    else:
        sections = ids
    parts = []
    annotate = len(sections) > 1 or id_part
    for cid in sections[:5]:
        block = _progress_one_section(lookup, cid, annotate=annotate)
        if block:
            parts.append(block)
    if len(sections) > 5:
        parts.append(f"… 另有 {len(sections) - 5} 个同名创作者，"
                     "用 名字#id 逐个查看")
    if len(sections) > 1:
        parts.insert(0, f"⚠️ 「{lookup}」名下有 {len(sections)} 个创作者，"
                     "分节报告（名字#id 只看一个）：")
    return "\n\n".join(parts)[:3900]


def _progress_one_section(lookup, creator_id, annotate=False):
    """单个 creator_id 的进度分节（author_progress_text 的主体）。
    annotate=False（名字只对应一个 id 的常见情形）保持旧显示格式。"""
    try:
        display, posts, files, recent = runtime_db.author_progress(
            lookup, creator_id=creator_id)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if not posts:
        return None
    header = f"{display}#{creator_id}" if annotate else display

    done_n = posts.get(runtime_db.PAW_POST_COMPLETED, 0)
    total = sum(posts.values())
    lines = [f"{TEXT_PREFIX}：{header} 处理进度", "",
             f"帖子 {total} 个：✅ 完成 {done_n}"]
    for st, n in sorted(posts.items()):
        if st == runtime_db.PAW_POST_COMPLETED:
            continue
        lines.append(f"　　{_STATUS_LABELS.get(st, st)} {n}")
    if total:
        pct = done_n * 100 // total
        lines.append(f"完成率 {pct}%")

    fdone = files.get(runtime_db.PAW_FILE_DONE, [0, 0])
    ffail = files.get(runtime_db.PAW_FILE_FAILED, [0, 0])
    # 失败文件里死链/非死链两分（口径与 /paw fail 一致）
    dead = non_dead = 0
    try:
        split = runtime_db.author_failed_split(display, creator_id=creator_id)
        dead, non_dead = split
    except runtime_db.DbUnavailable:
        pass
    from .naming import format_size
    tail = ""
    if dead:
        tail += f"｜站点死链 {dead} 个"
    if non_dead:
        tail += f"｜⚠️ 可重投 {non_dead} 个"
    lines.append(f"文件：✅ {fdone[0]} 个 / {format_size(fdone[1])}"
                 + (tail if ffail[0] else ""))
    lines.append("（本地目录可能已被 CD2 备份至 115 并删源）" if fdone[0] else "")

    if recent:
        lines.append("")
        lines.append("待处理（最近 8 个）：")
        for r in recent:
            err = f"｜{str(r['last_error'])[:36]}" if r["last_error"] else ""
            lines.append(f"  #{r['id']} {_STATUS_LABELS.get(r['status'], r['status'])}"
                         f"｜{str(r['title'])[:26]}{err}")
        lines.append("单帖详情 /paw pr <行id>｜重投 /paw retry <行id>")
    return "\n".join(lines)


def fail_text(limit=20):
    """/paw fail：**非死链**失败的明细（404 死链不占版面——重投无意义）。

    每帖一行：行 id、作者、标题、非死链错误聚合、尝试次数；按「可救性」
    排序（非死链文件多在前）。部分成功的帖（有 ✅ 有 ❌）单独标出——
    那类最值得人看。死链占多少顺带给个数，方便决定要不要 /paw archive。"""
    try:
        rows = runtime_db.non_dead_failed_posts(limit=limit)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    try:
        dead_files, failed_files = runtime_db.failed_file_split()
    except runtime_db.DbUnavailable:
        dead_files, failed_files = 0, 0

    lines = [f"{TEXT_PREFIX}：非死链失败明细", ""]
    if not rows:
        if dead_files:
            lines.append(f"（{dead_files} 个失败文件全部是 404 死链——"
                         "没有可救的；/paw archive 可归档清版面）")
        else:
            lines.append("没有失败记录")
        return "\n".join(lines)

    for r in rows:
        mix = f"，✅{r['done']}" if r["done"] else ""
        lines.append(
            f"#{r['id']} {r['creator_name']}｜{str(r['title'])[:24]}"
            f"（尝试{r['attempts']}）{mix}")
        for err, n in (r["errors"] or [])[:3]:
            lines.append(f"    {n}× {str(err)[:60]}")
    lines.append("")
    lines.append(f"失败文件：非死链 {failed_files} / 死链 {dead_files}")
    lines.append("重投非死链：/paw retry <行id> 或 /paw retry all；"
                 "单帖详情 /paw pr <行id>")
    return "\n".join(lines)[:3900]


def since_reply(arg):
    """/paw since <YYYY-MM-DD|off> 的回执；无参 = 查看当前。"""
    q = str(arg or "").strip().lower()
    if not q:
        cur = get_default_since()
        if cur:
            return (f"{TEXT_PREFIX}\n📅 当前默认时间下限：{cur}\n"
                    "（/paw plan 未显式给 since 时自动应用；"
                    "取消用 /paw since off）")
        return (f"{TEXT_PREFIX}\n📅 未设置默认时间下限（扫描全量拉取）。\n"
                "设置：/paw since <YYYY-MM-DD>\n取消：/paw since off")
    if q in ("off", "none", "取消"):
        set_default_since(None)
        return f"{TEXT_PREFIX}\n✅ 已清除默认时间下限（恢复全量拉取）"
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", q):
        return (f"{TEXT_PREFIX}\n❌ 日期格式：YYYY-MM-DD\n"
                "例：/paw since 2026-01-01；取消：/paw since off")
    set_default_since(q)
    return (f"{TEXT_PREFIX}\n✅ 已设置默认时间下限：{q}\n"
            "之后 /paw plan 未显式给 since 时自动只收该日期之后的帖子"
            "（显式 since 仍可临时覆盖；取消：/paw since off）")


def creators_cache_stale():
    """创作者缓存是否已过期（文件缺失/超 TTL 都算过期）。"""
    try:
        return (time.time() - os.path.getmtime(_cache_path())
                >= config.PAWCHIVE_CREATORS_CACHE_TTL)
    except OSError:
        return True


# 缓存过期时的即时提示：解析要现拉约 14MB 创作者列表，站点直连较慢
# （2026-09-24 实测 1~2 分钟），不提示的话用户全程静默像「没反应」
STALE_CREATORS_ACK = (
    "⏳ 创作者列表缓存已过期，正在拉取最新列表（站点慢时最长约 30 分钟，"
    "完成后自动继续；期间可先干别的，不用等）")


async def ack_stale_creators(reply):
    """缓存过期时先发一条即时提示再进入慢解析；reply 是单参发送函数。"""
    if creators_cache_stale():
        await reply(STALE_CREATORS_ACK)


# ============================================================
# 帖子 / 收藏 / 外链
# ============================================================
def fetch_creator_posts(service, creator_id, cookie=None, progress=None,
                        known_ids=None, until_date=None):
    """分页拉取创作者帖子；两种提前停止：增量早停 + until_date 边界。

    帖子按发布时间倒序返回：
    - 增量早停：**连续两整页均已入库**才提前停止——单页假象（站点排序
      抖动/补传插页）不会导致漏数据。known_ids=None 时全量分页（首扫）。
    - since 模式（until_date=YYYY-MM-DD）：页内任一帖 published 早于
      该日期即停止翻页——API 按发布时间倒序，越翻越旧，边界之后全是
      更老的帖子，无需继续。省掉 600 条级别的无效翻页（2026-09-28
      Ecchy18 实测：since 边界在 12 页之外，白翻 590 条老帖）。
    """
    posts, offset = [], 0
    all_known_pages = 0
    while True:
        page = _http_get_json(
            f"{config.PAWCHIVE_API_BASE}/api/v1/{service}/user/{creator_id}"
            f"/posts?o={offset}", cookie=cookie, timeout=90, deadline=60)
        posts.extend(page)
        if progress:
            # 第二参数 = 本页最后一帖的发布日期（面板「当前执行」显示
            # 执行到哪一帖）；老回调只收一个参数，TypeError 时退回单参
            _d = (page[-1].get("published") or "")[:10] if page else None
            try:
                progress(f"已拉取 {len(posts)} 条", _d)
            except TypeError:
                progress(f"已拉取 {len(posts)} 条")
        # since 边界：本页出现早于 until_date 的帖子（API 倒序 → 之后全是
        # 更老的）即停，但**本页中晚于边界的数据已收下**，不丢
        if until_date and page and any(
                (p.get("published") or "")[:10] < until_date for p in page):
            logger.info(
                f"🐾 since 边界触及（{until_date}，offset {offset}），"
                f"停止翻页，共拉取 {len(posts)} 条")
            return posts
        if known_ids is not None and page and all(
                str(p["id"]) in known_ids for p in page):
            all_known_pages += 1
            if all_known_pages >= 2:
                logger.info(
                    f"🐾 连续 {all_known_pages} 整页均已入库（offset {offset}），"
                    f"增量扫描提前停止，共拉取 {len(posts)} 条")
                return posts
        else:
            all_known_pages = 0
        if len(page) < _PAGE:
            return posts
        offset += _PAGE


def fetch_favorited_ids(cookie):
    """当前账号收藏的全部帖子 id（Cookie 会话）。阻塞且慢（>30s 常态）。

    2026-11-27 实测（Unajyu 扫描卡 53 分钟的根因）：favorites 接口会
    header 5s 后以 ~16 KB/s 慢滴 body 再断——交给 _http_get_json 的
    挂钟 deadline 兜底，到点抛错，调用方降级为「无收藏对比」（本来就有
    降级路径），不让整场扫描无限挂。"""
    favs = _http_get_json(
        f"{config.PAWCHIVE_API_BASE}/api/v1/account/favorites?type=post",
        cookie=cookie, timeout=30, retries=2, deadline=150)
    return {str(f["id"]) for f in favs}


def _cause_text(e):
    """RuntimeError → 给人看的原因。优先 __cause__（_http_probe 链了最后一次
    异常）；旧格式消息（原因在末尾的括号里）退而取括号内容。"""
    cause = e.__cause__
    if cause is not None:
        return f"{type(cause).__name__}: {cause}"[:120]
    m = re.search(r"（(.+)）\s*$", str(e))
    return (m.group(1) if m else str(e))[:120]


def validate_cookie_blocking(cookie=None, timeout=20, retries=2):
    """校验 Pawchive Cookie 会话是否仍有效（阻塞 HTTP，调用方放线程跑）。

    探 favorites 接口但**只看响应头**（2026-12-20，见 _http_probe）：200 +
    JSON = 会话有效；401/403 = 明确失效；2xx/3xx + HTML = 登录墙，按失效。
    网络抖动 / 5xx **不算**失效——detail 落「校验失败」口径并点名真实原因
    （此前取异常消息前 60 字符，长 URL 把末尾的原因挤掉了，状态里只剩
    「校验失败（重试 2 次仍失败：https://…」），调用方只对「已失效」提醒
    用户换 Cookie。此前把整份收藏列表读完才下结论——Cookie 明明有效，慢滴
    的 body 却让校验必然超时，状态里常挂 ⚠️。返回 (ok, detail)。"""
    cookie = config.PAWCHIVE_COOKIE if cookie is None else cookie
    if not (cookie or "").strip():
        return False, "未配置"
    url = f"{config.PAWCHIVE_API_BASE}/api/v1/account/favorites?type=post"
    try:
        code, ctype = _http_probe(url, cookie=cookie, timeout=timeout,
                                  retries=retries)
    except RuntimeError as e:
        return False, f"校验失败（{_cause_text(e)}）"
    except Exception as e:
        return False, f"校验失败（{type(e).__name__}）"
    if code in (401, 403):
        return False, f"已失效（HTTP {code}）"
    if code == 200 and "json" in ctype:
        return True, "有效"
    if 200 <= code < 400 and "html" in ctype:
        return False, "已失效（站点返回登录页）"
    return False, f"校验失败（HTTP {code}）"


# 校验结果缓存：🧪 按钮连点 / 面板刷新共用，TTL 内不重复打站点
COOKIE_CHECK_TTL_SECONDS = 600


async def cookie_check_cached(force=False):
    """带缓存的 Cookie 校验；结果写 state.PAW_COOKIE_CHECK（status 只读展示）。

    TTL 内重复调用直接回上次结论（面板/连点不重复打站点）；🧪 按钮与每日
    体检传 force=True 现打一次。网络类失败也如实缓存（detail 里带
    「校验失败」字样，与「已失效」区分），下次 force 自然刷新。
    """
    st = state.PAW_COOKIE_CHECK
    now = time.monotonic()
    if (not force and st.get("detail") and st.get("ts")
            and now - st["ts"] < COOKIE_CHECK_TTL_SECONDS):
        return st.get("ok"), st.get("detail")
    ok, detail = await asyncio.to_thread(validate_cookie_blocking)
    st.update({"ts": now, "ok": ok, "detail": detail})
    return ok, detail


def _normalize_single(data):
    """站点接口差异：详情/资料可能包成单元素数组，归一化成 dict。"""
    if isinstance(data, list) and data:
        return data[0]
    return data


def fetch_creator_profile(service, creator_id):
    """创作者资料（名字等，公开接口）——单帖下载用它补齐子目录命名。

    注意走 /profile 子路径：`/user/{id}` 本身返回的是该作者最新一条帖子。
    """
    return _normalize_single(_http_get_json(
        f"{config.PAWCHIVE_API_BASE}/api/v1/{service}/user/{creator_id}"
        f"/profile", timeout=30))


def fetch_post_detail(service, creator_id, post_id, cookie=None):
    """单帖详情（公开接口）：attachments/file/content 与列表接口同构。

    站点实现差异：详情可能包成单元素数组返回，这里归一化成 dict。
    """
    data = _http_get_json(
        f"{config.PAWCHIVE_API_BASE}/api/v1/{service}/user/{creator_id}"
        f"/post/{post_id}", cookie=cookie, timeout=30)
    return _normalize_single(data)


_POST_URL_RE = re.compile(
    r"^https?://pawchive\.pw/(\w+)/user/(\d+)/post/(\d+)", re.I)


def parse_post_ref(text):
    """帖子引用 → (service, creator_id, post_id) 或 None。

    支持两种输入：站点帖子 URL（含 service/创作者）；纯数字帖子 ID
    （此时 service/创作者未知，返回 (None, None, id) 由调用方查库）。
    """
    raw = str(text or "").strip()
    if not raw:
        return None
    m = _POST_URL_RE.match(raw)
    if m:
        return (m.group(1).lower(), m.group(2), m.group(3))
    if raw.isdigit():
        return (None, None, raw)
    return None


# URL 尾部粘连的全角标点/空白（ASCII 半角 ) ] 需配平判定，见 _trim_url_tail）
_URL_TAIL_PUNCT = "。，、；：！？…】」』〉》＞\u3000 \t"


def _trim_url_tail(url):
    """剪掉正文里 URL 尾部粘连的标点（中文帖子 URL 后几乎总跟句读）。

    全角标点直接剪；ASCII 的 ) ] 只在不成对时剪（保护 wiki 式 URL 内的
    合法括号）。"""
    url = url.rstrip(_URL_TAIL_PUNCT)
    while url.endswith(")") and url.count(")") > url.count("("):
        url = url[:-1]
    while url.endswith("]") and url.count("]") > url.count("["):
        url = url[:-1]
    return url


def find_manual_ext_link(url, limit=1000):
    """查重数据源③：该 URL 是否在某个 MANUAL（待人工）帖的外链里。

    大小写不敏感精确匹配；返回命中帖子 dict，没有则 None。"""
    low = str(url or "").strip().lower()
    if not low:
        return None
    for post in runtime_db.list_pawchive_posts(
            status=runtime_db.PAW_POST_MANUAL, limit=limit):
        for l in (post.get("ext_links") or []):
            if str(l.get("url") or "").strip().lower() == low:
                return post
    return None


def manual_posts_for_view(limit=100):
    """待人工帖视图数据（作者/日期/标题/原帖/外链），按行 id 倒序。"""
    try:
        return runtime_db.list_pawchive_posts(
            status=runtime_db.PAW_POST_MANUAL, limit=limit)
    except runtime_db.DbUnavailable:
        return []


def find_completed_ext_link(url, limit=1000):
    """查重第二数据源：该 URL 是否出现在某个 COMPLETED 帖子的外链里。

    大小写不敏感精确匹配（用户重发同链接时大小写可能有出入）；返回
    命中的帖子 dict（供通知里给 作者/#行id 上下文），没有则 None。"""
    low = str(url or "").strip().lower()
    if not low:
        return None
    for post in runtime_db.list_pawchive_posts(
            status=runtime_db.PAW_POST_COMPLETED, limit=limit):
        for l in (post.get("ext_links") or []):
            if str(l.get("url") or "").strip().lower() == low:
                return post
    return None


def extract_links(post):
    """从帖子 content HTML 与 embed 字段提取站外链接（MEGA/网盘等）。

    站内链接（pawchive.pw）剔除；同帖内按 URL 去重。MEGA 链接的解密密钥
    绝大多数在 URL #fragment 里，原样保留即可打开。

    三个来源、kind 区分：link = <a href>；text = 剥标签后正文裸写的 URL
    （尾部标点自动修剪）；embed = 帖子 embed 字段。
    """
    links, seen = [], set()
    for m in re.finditer(r'<a[^>]*href="([^"]+)"[^>]*>(.*?)</a>',
                         post.get("content") or "", re.S | re.I):
        url = html_mod.unescape(m.group(1)).strip()
        if not re.match(r"^https?://", url, re.I):
            continue
        host = urllib.parse.urlparse(url).netloc.lower()
        if not host or host.endswith("pawchive.pw"):
            continue
        if url.lower() in seen:
            continue
        seen.add(url.lower())
        text = re.sub(r"<[^>]+>", "", m.group(2) or "").strip()
        links.append({"kind": "link", "domain": host,
                      "url": url, "text": text[:200]})
    # ② 纯文本补扫：剥掉 HTML 标签后，正文里裸写（未被 <a> 包裹）的 URL。
    # href 在标签属性里随标签一起消失 → 与 ① 不会重复计数；<a> 锚点文本
    # 恰好是同一 URL 时按 URL 去重兜住。
    plain = html_mod.unescape(
        re.sub(r"<[^>]+>", " ", post.get("content") or ""))
    # 字符集按 RFC 3986 白名单：天然排除中文标点/汉字（URL 尾随句读不再
    # 被吞进 URL），MEGA 的 #fragment 与 -_.~ 都在集内。
    for m in re.finditer(
            r"https?://[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+", plain):
        url = _trim_url_tail(m.group(0))
        host = urllib.parse.urlparse(url).netloc.lower()
        if not host or host.endswith("pawchive.pw"):
            continue
        low = url.lower()
        if low in seen or any(u.startswith(low) for u in seen):
            # 去重含前缀形态：<a href="…#key"> 锚点文本常是不带 key 的同链接
            continue
        seen.add(low)
        links.append({"kind": "text", "domain": host,
                      "url": url, "text": ""})

    embed = post.get("embed") or {}
    if isinstance(embed, dict):
        url = str(embed.get("url") or "")
        if re.match(r"^https?://", url, re.I) and url.lower() not in seen:
            seen.add(url.lower())
            links.append({
                "kind": "embed",
                "domain": urllib.parse.urlparse(url).netloc.lower(),
                "url": url, "text": (embed.get("subject") or "")[:200]})
    return links


def _file_entry(att):
    """附件 → {url, filename}：直链指向 file 服务器原始文件（非缩略图）。

    2026-09-24 起站点 CDN 对**无扩展名**路径一律 404（此前曾返回不带扩展
    名的 path）——path 缺扩展名时从文件名补上，否则预检/下载全数误判死链。

    deferred 附件（2026-09-28 发现）：部分附件没有 path，只有签名的
    temp_url（t1.pawchive.pw/f/{token}，如帖 162189348 的未删减版 mp4）——
    直接用 temp_url 作为下载地址（GET 可下、支持 Range；HEAD 会 403，
    预检需跳过）。签名有有效期，扫描入队后应尽快下载。"""
    if not att.get("path") and att.get("temp_url"):
        return {"url": att["temp_url"], "filename": att.get("name")}
    path = att["path"]
    name = att.get("name") or os.path.basename(path)
    if "." not in os.path.basename(path):
        stem, dot, ext = name.rpartition(".")
        if dot and ext.isalnum() and len(ext) <= 5:
            path = f"{path}.{ext}"
    qname = urllib.parse.quote(name)
    return {"url": f"{config.PAWCHIVE_FILE_BASE}/data{path}?f={qname}",
            "filename": name}


def is_processable_ext_link(link):
    """常用网盘判定（owner 指令 2026-10-04）：白名单域名的链接才处理。

    host == 域名 或以「.域名」结尾（子域）即命中；其余域名（个人站/
    社媒/图床等）不处理——帖子仅含这类链接时不入队（连 MANUAL 都不进，
    避免无意义的人工清单）。
    """
    import urllib.parse as _up
    try:
        host = _up.urlparse(str((link or {}).get("url") or "")).netloc.lower()
    except ValueError:
        return False
    if not host:
        return False
    return any(host == d or host.endswith("." + d)
               for d in config.PAWCHIVE_EXT_LINK_HOSTS)


def is_noise_ext_link(link):
    """YouTube 预览外链判定（作者贴的宣传预览，非可处理网盘资源）。"""
    import urllib.parse as _up
    try:
        host = _up.urlparse(str((link or {}).get("url") or "")).netloc.lower()
    except ValueError:
        return False
    return (host == "youtube.com" or host == "youtu.be"
            or host.endswith(".youtube.com") or host == "youtu.be")


def build_scan_records(creator, posts, faved_ids=None, scope="notfaved",
                       since=None):
    """帖子列表 → 入库记录；只保留目标范围内**有可下载直链或有外链**的帖子。

    faved_ids=None（无 Cookie）时范围判断跳过（scope=notfaved 退化为全部）。
    since：可选日期（YYYY-MM-DD），只收 published ≥ 该日的帖子（含当天），
    更早的一律过滤——用于「只要某个日期之后的新帖」。date_override 与
    published 无关；纯文字/纯外站帖仍不进生命周期。subdir 决定落盘目录：
    CHROME_DOWNLOAD_DIR/Pawchive/<作者>/<日期>_<帖子ID>_<标题>/
    """
    from .naming import sanitize_filename

    creator_name = creator.get("name") or f"{creator['service']}/{creator['id']}"
    # 同名防混（2026-10-21）：名字在创作者缓存里撞车时，目录追加 #id——
    # 否则两个「愚者s」的文件混居同一目录。仅重名触发，单名作者布局不变。
    dir_base = sanitize_filename(creator_name) or "creator"
    try:
        same_name = [c for c in load_creators(refresh=False)
                     if (c.get("name") or "").lower()
                     == (creator_name or "").lower()]
        if len(same_name) > 1:
            dir_base = f"{dir_base}#{creator.get('id')}"
    except Exception as e:
        logger.warning(f"🐾 同名检测失败（目录不加 #id）：{e}")
    records = []
    for p in posts:
        pid = str(p["id"])
        if since is not None and (p.get("published") or "")[:10] < since:
            continue
        if faved_ids is not None:
            if scope == "notfaved" and pid in faved_ids:
                continue
            if scope == "faved" and pid not in faved_ids:
                continue
        files = [_file_entry(a) for a in (p.get("attachments") or [])
                 if a and (a.get("path") or a.get("temp_url"))]
        # 主文件字段（file）：部分帖（尤其 Patreon 导入）的封面/首图放在
        # 这里而非 attachments——页面画廊显示它，漏记就是「3 张图只下了
        # 2 个」（2026-09-25 帖 78212541 实测 twitter.png）。与附件按
        # path 去重后并入。
        fmain = p.get("file") or {}
        if fmain.get("path") and not any(
                a.get("path") == fmain["path"]
                for a in (p.get("attachments") or [])):
            files.insert(0, _file_entry({
                "path": fmain["path"],
                "name": fmain.get("name") or os.path.basename(fmain["path"]),
            }))
        # 外链白名单过滤（owner 指令 2026-10-04）：只有常用网盘链接才记录
        # 并可能触发 MANUAL；噪声链接（个人站/社媒等）直接丢弃——仅含噪声
        # 外链的帖子整体不入队
        all_ext = extract_links(p)
        ext_links = [l for l in all_ext if is_processable_ext_link(l)]
        if not files and not ext_links:
            continue
        title = p.get("title") or ""
        date = (p.get("published") or "")[:10] or "unknown"
        subdir = "Pawchive/{}/{}_{}_{}".format(
            dir_base,
            date, pid, sanitize_filename(title)[:60] or "untitled")
        records.append({
            "post_id": pid,
            "title": title,
            "published": p.get("published") or "",
            "post_url": (f"{config.PAWCHIVE_API_BASE}/{creator['service']}"
                         f"/user/{creator['id']}/post/{pid}"),
            "subdir": subdir,
            "files": files,
            "ext_links": ext_links,
        })
    return records


# ============================================================
# 扫描（后台任务）
# ============================================================
def _creator_label(creator):
    return (creator.get("name")
            or f"{creator.get('service')}/{creator.get('id')}")


async def start_scan(creator, scope="notfaved", since=None):
    """后台扫描一个创作者并落库；立即返回，结果经 notify 汇报。"""
    if state.PAW_SCAN_RUNNING is not None:
        label = _creator_label(creator)
        pending, displaced = enqueue_plan_pending(label)
        tip = f"\n{displaced}" if displaced else ""
        return (f"⏳ 已有扫描在进行（{state.PAW_SCAN_RUNNING}）\n"
                f"📌 已排队：结束后自动执行「{label}」{tip}")
    state.PAW_SCAN_RUNNING = _creator_label(creator)
    state.PAW_SCAN_PROGRESS = {
        "started": time.monotonic(), "stage": "准备中", "detail": ""}
    _restore_removed_author(creator)   # 扫描 = 加入扫描名单（移出过的加回）
    _mark_active_scan(creator, scope, since)
    task = asyncio.create_task(_scan_and_notify(creator, scope, since))
    _SPAWNED_SCANS.add(task)
    task.add_done_callback(_SPAWNED_SCANS.discard)
    return (f"🐾 开始扫描 {_creator_label(creator)}"
            + (f"，只收 {since} 之后" if since else "")
            + f"（范围：{'全部帖子' if scope == 'all' or not config.PAWCHIVE_COOKIE else '未收藏帖子'}）"
            "，完成后通知。期间可 /paw status 看进度")


def _scan_stage(stage):
    """扫描进度回调工厂：各阶段更新 state.PAW_SCAN_PROGRESS（线程池里跑，
    只做字典赋值无锁安全）。detail 为空串表示只切阶段。

    post_date：当前处理到的帖子发布日期（2026-11-27 owner：面板「当前
    执行」要显示"执行到哪一帖"，只有回填逐帖阶段拿得到，其它阶段不传。"""
    def cb(detail="", post_date=None):
        upd = {"stage": stage, "detail": detail}
        if post_date is not None:
            upd["post_date"] = str(post_date)[:10]
        state.PAW_SCAN_PROGRESS.update(upd)
    return cb


# 扫描失败自动重试队列（2026-11-19 owner：不要每次人工重发）。
# JSON 持久化（重启不丢），指数退避 10m→30m→90m，最多 3 次；重试仍失败
# 则通知放弃（下轮轮巡的 backfill 也会再覆盖到该作者的存量帖）。
_RETRY_FILE = os.path.join(config.RUNTIME_DIR, "paw_scan_retry.json")
_RETRY_MAX = 3
_RETRY_DELAYS = [600, 1800, 5400]


def _load_retry_queue():
    try:
        with open(_RETRY_FILE, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _save_retry_queue(q):
    tmp = _RETRY_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(q, f, ensure_ascii=False, indent=1)
    os.replace(tmp, _RETRY_FILE)


def _enqueue_scan_retry(creator, scope, since, reason):
    """扫描失败入重试队列；超过上限返回 False（调用方通知放弃）。"""
    q = _load_retry_queue()
    label = _creator_label(creator)
    prev = next((r for r in q if r.get("label") == label), None)
    attempts = (prev.get("attempts", 0) + 1) if prev else 1
    if attempts > _RETRY_MAX:
        q = [r for r in q if r.get("label") != label]
        _save_retry_queue(q)
        return False
    delay = _RETRY_DELAYS[min(attempts - 1, len(_RETRY_DELAYS) - 1)]
    entry = {"label": label, "attempts": attempts,
             "next_at": time.time() + delay,
             "creator": creator, "scope": scope, "since": since,
             "reason": str(reason)[:120]}
    q = [r for r in q if r.get("label") != label] + [entry]
    _save_retry_queue(q)
    return True


async def _scan_retry_loop():
    """扫描失败重试循环（每 60s 醒一次，到期的逐个重扫——串行，不与人工
    扫描并发：撞锁时跳过本轮，队列保留下轮再试）。"""
    logger.info("🐾 扫描失败重试循环已启动"
                f"（最多 {_RETRY_MAX} 次，退避 10m→30m→90m）")
    while True:
        await asyncio.sleep(60)
        try:
            q = _load_retry_queue()
            now = time.time()
            due = [r for r in q if r.get("next_at", 0) <= now]
            for r in due:
                if state.PAW_SCAN_RUNNING is not None:
                    break   # 人工扫描进行中——整轮让位，下轮再试
                q = _load_retry_queue()
                cur = next((x for x in q if x.get("label") == r["label"]), None)
                if cur is None or cur.get("next_at", 0) > time.time():
                    continue   # 队列已变（新失败覆盖/已成功清出）
                logger.info(f"🐾 扫描重试 {r['attempts']}/{_RETRY_MAX}："
                            f"{r['label']}")
                await _scan_and_notify(r["creator"], r.get("scope") or
                                       "notfaved", r.get("since"))
                # _scan_and_notify 成功后自己清队列？不——由 _notify_scan
                # 失败时入队/成功时移除。这里扫完检查：成功（队列无此
                # label）则不打扰；仍失败（attempts+1 已写回）继续退避。
        except Exception as e:
            logger.warning(f"🐾 扫描重试循环异常（忽略）：{e}")


async def _scan_and_notify(creator, scope, since=None):
    """扫描主体：帖子分页 + 收藏对比 + 落库。异常只通知，不炸后台。"""
    label = _creator_label(creator)
    try:
        cookie = config.PAWCHIVE_COOKIE or None
        _scan_stage("预载已知集")()
        # 增量扫描：预载已入库帖子 id，整页已知即提前停止（首扫为空集=全量）
        try:
            known_ids = await asyncio.to_thread(
                runtime_db.pawchive_known_post_ids,
                creator["service"], str(creator["id"]))
        except runtime_db.DbUnavailable as e:
            logger.warning(f"🐾 已知集预载失败（本次全量分页）：{e}")
            known_ids = None
        _scan_stage("拉取帖子")()
        posts = await asyncio.to_thread(
            fetch_creator_posts, creator["service"], creator["id"], cookie,
            progress=_scan_stage("拉取帖子"), known_ids=known_ids,
            until_date=since)
        if cookie:
            _scan_stage("收藏对比")(
                f"共 {len(posts)} 帖，拉取收藏清单（较慢）")
            # Cookie 过期时站点吐登录页，这里会炸——不能让整场扫描失败，
            # 降级为「无收藏对比」（PAW_LAST_SCAN 的 scope 会如实标注）
            try:
                faved_ids = await asyncio.to_thread(fetch_favorited_ids, cookie)
            except Exception as e:
                logger.warning(f"🐾 收藏对比拉取失败（本次按全量处理）：{e}")
                faved_ids = None
        else:
            faved_ids = None
        _scan_stage("入库")(
            f"共 {len(posts)} 帖"
            + (f"，收藏 {len(faved_ids)}" if faved_ids is not None else ""))
        records = build_scan_records(creator, posts, faved_ids, scope,
                                     since=since)
        created, skipped = runtime_db.enqueue_pawchive_posts(
            creator["service"], str(creator["id"]), label, records,
            scan_batch=time.strftime("%Y-%m-%d %H:%M:%S"))
        n_files = sum(len(r["files"]) for r in records)
        n_links = sum(len(r["ext_links"]) for r in records)
        state.PAW_LAST_SCAN = {
            "creator": label,
            "scope": scope if faved_ids is not None else "all(无Cookie)",
            "since": since,
            "fetched": len(posts),
            "created": created,
            "skipped": skipped,
            "files": n_files,
            "links": n_links,
            "at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        summary = (
            f"🐾 Pawchive 扫描完成：{label}\n"
            f"拉取帖子 {len(posts)} | 新入队 {created}（跳过已存在 {skipped}）\n"
            f"附件直链 {n_files} 个 | 站外链接 {n_links} 条"
            + (f"\n（只收 {since} 及之后的帖子）" if since else ""))
        if not cookie:
            summary += "\n⚠️ 未配置 Cookie，本次按全部帖子处理（无法对比收藏）"
        await notify_user(summary)
        # 扫描成功：清掉该作者的失败重试条目（若有）
        q = [r for r in _load_retry_queue() if r.get("label") != label]
        _save_retry_queue(q)
    except Exception as e:
        logger.exception(f"🐾 Pawchive 扫描失败：{label}")
        msg = str(e)
        # 自动重试（2026-11-19 owner：不要每次人工重发）——入重试队列，
        # 指数退避 10m→30m→90m，最多 3 次；重试仍失败则通知放弃
        will_retry = _enqueue_scan_retry(creator, scope, since, msg)
        retry_note = ("\n🔁 已入自动重试队列（10 分钟后第一次重试，"
                      "最多 3 次）" if will_retry else
                      "\n❌ 自动重试 3 次仍失败——放弃本次（下轮回填轮巡"
                      "会再覆盖该作者）")
        if "timed out" in msg or "403" in msg or "timeout" in msg.lower() \
                or "handshake" in msg.lower():
            await notify_user(
                f"❌ Pawchive 扫描失败（{label}）：站点临时不可达\n\n"
                f"原因：{msg[:120]}{retry_note}\n"
                "（pawchive.pw 的防护层抖动，cookie 无需改动）")
        else:
            await notify_user(f"❌ Pawchive 扫描失败（{label}）：{e}"
                              f"{retry_note}")
    finally:
        state.PAW_SCAN_RUNNING = None
        state.PAW_SCAN_PROGRESS = {}
        _clear_active_scan()      # 扫描结束（成功/失败/取消）清在飞登记
        await _kick_plan_pending()


_FILE_STATUS_MARK = {
    runtime_db.PAW_FILE_DONE: "✅",
    runtime_db.PAW_FILE_FAILED: "❌",
}


def _resolve_post_row(ref):
    """<URL|帖子ID|行id> → (帖子行, 全部同 post_id 行)。

    行 id 精确命中时 all_rows 只含它；URL/帖子ID 形态可能命中多条（不同
    创作者同名帖）——多匹配的消歧由调用方决定（att 列清单让用户选行 id，
    pr 同款）。找不到 row 为 None。"""
    q = str(ref or "").strip()
    if q.isdigit():
        row = runtime_db.get_pawchive_post_row(int(q))
        if row is not None:
            return row, [row]
        rows = runtime_db.find_pawchive_posts_by_post_id(q)
        return (rows[0], rows) if rows else (None, [])
    parsed = parse_post_ref(q)
    if parsed is None:
        return None, []
    _svc, _cid, pid = parsed
    rows = runtime_db.find_pawchive_posts_by_post_id(pid)
    return (rows[0], rows) if rows else (None, [])


def att_text(ref):
    """/paw att <URL|帖子ID|行id>：查帖子的全部附件与外链及其状态。

    附件行：状态符号 + 文件名（+ 大小/错误）；外链行：状态 + 域名 + URL。
    找不到帖子返回 ❌ 提示。"""
    row, all_rows = _resolve_post_row(ref)
    if row is None:
        return (f"{TEXT_PREFIX}\n❌ 找不到帖子：{ref or '（空）'}\n"
                "用法：/paw att <帖子URL | 帖子ID | 行id>")
    if len(all_rows) > 1:
        listing = "\n".join(
            f"  · #{r['id']} {r['creator_name']}（{r['status']}）"
            for r in all_rows)
        return (f"{TEXT_PREFIX}\n⚠️ 帖子 {row['post_id']} 对应多条记录，"
                f"请用行 id 精确指定：\n{listing}")
    try:
        files = runtime_db.list_pawchive_files(row["id"])
    except runtime_db.DbUnavailable:
        files = []

    lines = [f"{TEXT_PREFIX}：{row['creator_name']}｜"
             f"{(row['published'] or '')[:10]}｜{(row['title'] or '')[:40]}"
             f"（{row['status']}）", ""]
    if files:
        lines.append(f"📎 附件 {len(files)} 个：")
        for f in files:
            mark = _FILE_STATUS_MARK.get(f["status"], "⏳")
            size = (f"（{f['size_bytes'] // 1024 // 1024} MB）"
                    if f.get("size_bytes") else "")
            err = f"｜{f['error'][:40]}" if f.get("error") else ""
            lines.append(f"  {mark} {f['filename']}{size}{err}")
    else:
        lines.append("📎 无附件")
    ext = row.get("ext_links") or []
    if ext:
        shown = [l for l in ext if not is_noise_ext_link(l)]
        lines.append(f"🌐 外链 {len(shown)} 条：")
        for l in shown:
            st = "✅已处理" if row["status"] == "COMPLETED" else "👤未处理"
            lines.append(f"  {st} [{l.get('domain')}] {l.get('url')}")
    lines.append(f"原帖：{row.get('post_url') or '（无）'}")
    return "\n".join(lines)


async def att_reply(event, arg):
    """/paw att 分发：文本回复（纯查询，无按钮）。"""
    await event.reply(att_text(arg), link_preview=False)


# 帖子报告里逐附件最多列几行（超出的用「…其余 N 个」折叠，防 4096 截断）
_REPORT_MAX_FILE_LINES = 25


def post_report_text(ref):
    """/paw pr <URL|帖子ID|行id>：帖子执行详情报告。

    比 att 多三样：统计汇总（附件/外链的各状态数量与总大小）、执行轨迹
    （尝试次数/扫描批次/错误）、落盘目录实况（在不在、几个文件——
    「下载了吗、文件在哪」一眼可答）。失败/未完成的附件排前面。"""
    try:
        row, all_rows = _resolve_post_row(ref)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if row is None:
        return (f"{TEXT_PREFIX}\n❌ 找不到帖子：{ref or '（空）'}\n"
                "用法：/paw pr <帖子URL | 帖子ID | 行id>")
    if len(all_rows) > 1:
        listing = "\n".join(
            f"  · #{r['id']} {r['creator_name']}（{r['status']}）"
            for r in all_rows)
        return (f"{TEXT_PREFIX}\n⚠️ 帖子 {row['post_id']} 对应多条记录，"
                f"请用行 id 精确指定：\n{listing}")
    try:
        files = runtime_db.list_pawchive_files(row["id"])
    except runtime_db.DbUnavailable:
        files = []

    # 统计头
    from collections import Counter
    from .naming import format_size
    by_status = Counter(f["status"] for f in files)
    total_bytes = sum(f.get("size_bytes") or 0 for f in files)
    ext = [l for l in (row.get("ext_links") or [])
           if not is_noise_ext_link(l)]
    done = by_status.get(runtime_db.PAW_FILE_DONE, 0)

    status_disp = row["status"]
    attempts = row.get("attempts") or 0
    head = [
        f"📋 帖子报告 #{row['id']}",
        f"作者：{row['creator_name']}（{row['service']}）｜"
        f"发布：{(row['published'] or '')[:10]}",
        f"标题：{(row['title'] or '')[:50]}",
        f"状态：{status_disp}（尝试 {attempts} 次）",
    ]
    if row.get("last_error"):
        head.append(f"备注：{str(row['last_error'])[:70]}")
    if row.get("scan_batch"):
        head.append(f"扫描批次：{row['scan_batch']}")

    # 落盘目录实况（「文件在哪、下了几个」的直接答案）
    subdir = row.get("subdir") or ""
    if subdir:
        local_dir = os.path.join(config.DOWNLOAD_DIR, subdir)
        if os.path.isdir(local_dir):
            local_files = [n for n in os.listdir(local_dir)
                           if not n.startswith(".")]
            head.append(
                f"📁 本地：{subdir}（{len(local_files)} 个文件在盘上）")
        else:
            head.append(
                f"📁 本地：{subdir}（目录不在本地——可能已备份到 115 "
                "并删除源，或尚未下载）")

    lines = head + ["", f"📎 附件 {len(files)} 个｜✅ 完成 {done}｜"
                    f"未完成 {len(files) - done}｜共 {format_size(total_bytes)}"]
    if files:
        # 失败/未完成的排前面（行动项），完成的随后；超量折叠
        def _rank(f):
            order = {runtime_db.PAW_FILE_FAILED: 0,
                     runtime_db.PAW_FILE_SUBMITTED: 1,
                     runtime_db.PAW_FILE_PENDING: 2}
            return (order.get(f["status"], 3), str(f.get("filename") or ""))
        ranked = sorted(files, key=_rank)
        shown = ranked[:_REPORT_MAX_FILE_LINES]
        for f in shown:
            mark = _FILE_STATUS_MARK.get(f["status"], "⏳")
            size = (f"（{format_size(f['size_bytes'])}）"
                    if f.get("size_bytes") else "")
            err = f"｜{str(f['error'])[:36]}" if f.get("error") else ""
            lines.append(f"  {mark} {f['filename']}{size}{err}")
        if len(ranked) > len(shown):
            lines.append(f"  …其余 {len(ranked) - len(shown)} 个已完成附件略"
                         "（/paw csv 可导全量）")
    else:
        lines.append("  （无附件）")

    # 外链处理状态：外链没有独立状态机，跟帖子生命周期走
    lines.append(f"🌐 外链 {len(ext)} 条"
                 + ("｜✅ 已处理" if row["status"] == "COMPLETED"
                    else "｜👤 待人工处理" if ext else ""))
    for l in ext[:8]:
        st = "✅" if row["status"] == "COMPLETED" else "👤"
        lines.append(f"  {st} [{l.get('domain')}] {str(l.get('url'))[:70]}")
    if len(ext) > 8:
        lines.append(f"  …其余 {len(ext) - 8} 条略")
    if row.get("post_url"):
        lines.append(f"原帖：{row['post_url']}")
    out = "\n".join(lines)
    return out[:3900] + ("\n…（超长截断）" if len(out) > 3900 else "")


async def post_reply_text(text):
    """/paw post <URL|帖子ID> 的主体：入队单帖或重投已有失败帖，返回回执。

    裸帖子 ID 只能在**已扫描入库**的帖子上工作（库里才有 service/创作者）；
    URL 输入则随时可用（详情接口公开，创作者名即时补齐）。
    """
    ref = parse_post_ref(text)
    if ref is None:
        return (f"{TEXT_PREFIX}\n用法：/paw post <帖子URL 或 帖子ID>\n"
                "例：/paw post https://pawchive.pw/patreon/user/1/post/2")
    service, creator_id, post_id = ref

    # 已入库的帖子：按状态分流（重扫不会复活它——这里提供显式入口）
    existing = runtime_db.find_pawchive_posts_by_post_id(post_id)
    if service is None:
        if not existing:
            return (f"{TEXT_PREFIX}\n❌ 帖子 {post_id} 不在已扫描记录里，"
                    "且裸 ID 无法定位创作者——请粘贴完整帖子 URL")
        if len(existing) > 1:
            rows = "\n".join(
                f"  · #{r['id']} {r['creator_name']}（{r['status']}）"
                for r in existing)
            return f"{TEXT_PREFIX}\n⚠️ 帖子 {post_id} 对应多条记录，请用 URL 精确指定：\n{rows}"
        return _post_status_reply(existing[0])

    # URL 输入：命中已入库记录 → **刷新**（站点可能后来补了 file 字段或
    # 新附件——如帖 78212541 的 twitter.png）：重拉详情、按文件名差集补录
    # 新附件行并重新入队；没有新增则回落原状态回复
    for r in existing:
        if r["service"] == service and r["creator_id"] == str(creator_id):
            return await _refresh_existing_post(r, service, creator_id,
                                                post_id)

    try:
        detail = await asyncio.to_thread(
            fetch_post_detail, service, creator_id, post_id, config.PAWCHIVE_COOKIE or None)
        profile = None
        try:
            profile = await asyncio.to_thread(
                fetch_creator_profile, service, creator_id)
        except Exception as e:
            logger.warning(f"🐾 创作者资料拉取失败（用 ID 代替名字）：{e}")
    except Exception as e:
        return f"{TEXT_PREFIX}\n❌ 帖子详情拉取失败：{e}"
    creator_name = (profile or {}).get("name") or f"{service}/{creator_id}"
    creator = {"service": service, "id": str(creator_id), "name": creator_name}
    records = build_scan_records(creator, [detail], faved_ids=None, scope="all")
    if not records:
        return (f"{TEXT_PREFIX}\n该帖子没有可下载附件也没有外链（纯文字帖）。")
    rec = records[0]
    created, _skipped = runtime_db.enqueue_pawchive_posts(
        service, str(creator_id), creator_name, [rec],
        scan_batch="单帖 " + time.strftime("%Y-%m-%d %H:%M:%S"))
    if created:
        return (f"{TEXT_PREFIX}\n📌 帖子已入队：{creator_name} #{post_id}\n"
                f"直链 {len(rec['files'])} 个（死链会被预检秒判）"
                f"｜外链 {len(rec['ext_links'])} 条\n"
                f"worker 将自动下载，落盘 {rec['subdir']}")
    return _post_status_reply(runtime_db.find_pawchive_posts_by_post_id(post_id)[0])


async def _refresh_existing_post(row, service, creator_id, post_id):
    """/paw post 对已入库帖：重拉详情补录站点后来新增的附件（file 主文件
    字段、补传的附件），有新增就重新入队只下缺的；没有则回落状态回复。"""
    try:
        detail = await asyncio.to_thread(
            fetch_post_detail, service, creator_id, post_id,
            config.PAWCHIVE_COOKIE or None)
    except Exception as e:
        logger.warning(f"🐾 刷新帖子详情失败（回落状态回复）：{e}")
        return _post_status_reply(row)
    d = detail[0] if isinstance(detail, list) else detail
    # deferred 附件（仅 temp_url）与 path 附件同等收集——2026-10-05 生产
    # 实测：帖 161805432 的 4 个 MP4 全是 temp_url 形态，旧判定把它们
    # 静默漏掉（/paw_post 刷新「没有新附件」假象）
    files = [_file_entry(a) for a in (d.get("attachments") or [])
             if a and (a.get("path") or a.get("temp_url"))]
    fmain = d.get("file") or {}
    if fmain.get("path") and not any(
            a.get("path") == fmain["path"]
            for a in (d.get("attachments") or [])):
        files.insert(0, _file_entry({
            "path": fmain["path"],
            "name": fmain.get("name") or os.path.basename(fmain["path"]),
        }))
    existing_names = {f["filename"] for f in
                      runtime_db.list_pawchive_files(row["id"])}
    missing = [f for f in files if f["filename"] not in existing_names]
    if not missing:
        return _post_status_reply(row)
    added = runtime_db.add_missing_pawchive_files(row["id"], missing)
    # 终态帖显式重开（COMPLETED/ARCHIVED/MANUAL/FAILED → PENDING）；
    # PENDING 本就在队列不动；PROCESSING 执行中本轮拿不到新行，提示稍后
    if row["status"] == runtime_db.PAW_POST_PROCESSING:
        return (f"{TEXT_PREFIX}\n🔎 发现 {added} 个新附件，已补录；"
                "帖子正在下载中，完成后请再次 /paw post 补下新增部分")
    reopened = runtime_db.reopen_pawchive_post(row["id"])
    names = "、".join(str(f["filename"])[:30] for f in missing[:5])
    msg = (f"{TEXT_PREFIX}\n🔎 刷新发现 {added} 个此前没有的附件：{names}\n"
           + ("🔁 已重新入队（只下载新增的，已完成文件不动）"
              if reopened or row["status"] == runtime_db.PAW_POST_PENDING
              else "⚠️ 重新入队失败，稍后 /paw retry 重投"))
    logger.info(f"🐾 刷新补录 [{row['id']}] {added} 个新附件")
    return msg


def _post_status_reply(row):
    """已入库帖子的状态回执 + 对应动作提示。"""
    st = row["status"]
    label = _STATUS_LABELS.get(st, st)
    head = f"{TEXT_PREFIX}\n帖子 #{row['id']}（{row['creator_name']}）状态：{label}"
    if st == runtime_db.PAW_POST_FAILED:
        n = runtime_db.retry_pawchive_posts(row_ids=[row["id"]])
        if n:
            return (head + "\n🔁 之前失败，已重投队列"
                    "（死链文件会被预检再次跳过，其余文件重新下载）")
    if st == runtime_db.PAW_POST_COMPLETED:
        return head + "\n✅ 已下载完成，文件在 " + config.CHROME_DOWNLOAD_DIR
    if st == runtime_db.PAW_POST_MANUAL:
        return head + "\n👤 直链已下载，另有外链需人工处理：\n" + "\n".join(
            f"  · [{l.get('domain')}] {l['url']}"
            for l in (row.get("ext_links") or [])[:6])
    return head


def _search_local_files(term, root=None, max_results=15, max_depth=4):
    """在 /sh 当前工作目录下按名称搜文件（深度/条数有界，跳过临时文件）。"""
    import fnmatch
    root = os.path.expanduser(root or state.SHELL_CWD)
    if not os.path.isdir(root):
        return None, []
    hits, temp_suffixes = [], (".part", ".crdownload", ".download")
    for dirpath, dirnames, filenames in os.walk(root):
        depth = dirpath[len(root):].count(os.sep)
        if depth >= max_depth:
            dirnames[:] = []
        dirnames[:] = [d for d in dirnames if not d.startswith(".")]
        for name in filenames:
            if name.startswith(".") or name.lower().endswith(temp_suffixes):
                continue
            if fnmatch.fnmatch(name.lower(), f"*{term.lower()}*"):
                hits.append(os.path.join(dirpath, name))
                if len(hits) >= max_results:
                    return root, hits
    return root, hits


async def find_reply(term):
    """/paw find <关键词>：按名称查 Pawchive 记录 + /sh 当前目录下的文件。"""
    term = str(term or "").strip()
    if not term:
        return (f"{TEXT_PREFIX}\n用法：/paw find <关键词>\n"
                "（搜已扫描的帖子标题/作者 + 当前 /sh 工作目录下的文件名）")
    sections = [f'🐾 查询「{term}」', ""]

    # 1) 库内记录
    try:
        rows = runtime_db.search_pawchive_posts(term, limit=10)
    except runtime_db.DbUnavailable as e:
        rows = []
        sections.append(f"❌ Runtime DB 不可用：{e}")
    if rows:
        sections.append(f"📋 扫描记录（{len(rows)} 条）：")
        for p in rows:
            mark = _STATUS_LABELS.get(p["status"], p["status"])
            sections.append(
                f"  #{p['id']} {mark} {p['creator_name']}｜"
                f"{(p['title'] or '')[:36]}")
        sections.append("")

    # 2) 当前目录下的文件（/sh 工作目录）
    root, hits = await asyncio.to_thread(_search_local_files, term)
    if root is None:
        sections.append(f"📂 当前目录不存在：{state.SHELL_CWD}")
    elif hits:
        sections.append(f"📂 当前目录文件（{len(hits)} 个）：")
        sections += [f"  {h}" for h in hits]
    else:
        sections.append(f"📂 当前目录（{root}）下没有匹配的文件")
    return "\n".join(sections)


async def offline_reply(urls):
    """/paw offline <磁力|ED2K|HTTP 链接（\n 分隔）> [作者|/115open路径]。

    尾随裸 token 当作者 → 漫画/<作者>/（owner 2026-10-25）；给 /115open
    开头路径则原样。缺省仍 云下载/。"""
    from . import cd2_api
    from . import torrent_offline as to
    raw = str(urls or "").strip()
    lines_in = [u.strip() for u in raw.splitlines() if u.strip()]
    if not lines_in:
        return (f"{TEXT_PREFIX}\n用法：/paw offline <链接（可多行）> [作者]\n"
                "支持磁力/ED2K/HTTP 直链；尾随作者 → /115open/漫画/<作者>/，"
                "缺省 /115open/云下载")
    to_folder = to.DEFAULT_TO
    last = lines_in[-1]
    if not last.startswith(("magnet:", "http", "ed2k:")):
        to_folder = to.resolve_to_folder(last)
        lines_in = lines_in[:-1]
        if not lines_in:
            return f"{TEXT_PREFIX}\n❌ 没有链接可提交"
    joined = "\n".join(lines_in)
    to.ensure_remote_dir(to_folder)
    try:
        ok, err = await asyncio.to_thread(
            cd2_api.add_offline_download, joined, to_folder)
    except Exception as e:
        return f"{TEXT_PREFIX}\n❌ 提交失败：{e}"
    if ok:
        logger.info(f"🐾 Pawchive 离线下载已提交 {len(lines_in)} 条 → {to_folder}")
        to.spawn_watch(to_folder, label=f"离线 {len(lines_in)} 条")
        return (f"{TEXT_PREFIX}\n✅ 已提交 {len(lines_in)} 条离线下载到 "
                f"{to_folder}（完成后会通知）")
    return f"{TEXT_PREFIX}\n❌ 提交失败：{err}"


# deferred 补扫状态（/paw backfill on|off|status）
_BACKFILL = {"running": False, "stop": False, "scanned": 0,
             "posts_added": 0, "files_added": 0, "skipped_inflight": 0}


async def _fetch_post_detail_safe(service, creator_id, post_id):
    import urllib.error
    try:
        return _http_get_json(
            f"{config.PAWCHIVE_API_BASE}/api/v1/{service}/user/{creator_id}"
            f"/post/{post_id}", timeout=30)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return {"_gone": True}   # 帖子已从站点删除：视为无新数据
        raise
    except Exception as e:
        raise RuntimeError(f"{type(e).__name__}: {e}")


_BACKFILL_TASK = None


_BACKFILL_TASK = None


def backfill_start():
    """启动 deferred 补扫后台任务（单实例防重）。返回提示。"""
    global _BACKFILL_TASK
    if _BACKFILL.get("running"):
        return "🧩 deferred 补扫已在运行中"

    async def _runner():
        _BACKFILL["running"] = True
        try:
            await backfill_deferred_pass()
        finally:
            _BACKFILL["running"] = False

    _BACKFILL_TASK = asyncio.create_task(_runner())
    return "🧩 deferred 补扫已启动（后台逐帖补插，完成时通知）"


def backfill_stop():
    """请求停止补扫。"""
    if _BACKFILL_TASK and not _BACKFILL_TASK.done():
        _BACKFILL_TASK.cancel()
        return "🧩 已请求停止"
    return "本就未在运行"


def backfill_status_text():
    st = _BACKFILL
    if st["running"]:
        return f"🧩 deferred 补扫：运行中，已扫描 {st['scanned']} 帖"
    return "🧩 deferred 补扫：未运行"


async def backfill_deferred_pass():
    """deferred 补扫一遍：逐帖重调详情 API，把漏扫的 deferred 附件补插入库。

    游标存 schema_meta（可断点续跑）；PROCESSING 帖跳过（在途，下轮处理）。
    """
    last = int(runtime_db.get_schema_meta(
        "pawchive_deferred_backfill_last_row_id") or 0)
    _BACKFILL["scanned"] = 0
    logger.info(f"🧩 deferred 补扫启动：游标 {last}")
    while True:
        rows = runtime_db.list_pawchive_post_rows_after(last, 100)
        if not rows:
            runtime_db.set_schema_meta(
                "pawchive_deferred_backfill_last_row_id", "0")
            logger.info("🧩 deferred 补扫完成：全库已覆盖")
            try:
                await notify_user("🧩 Pawchive deferred 补扫完成：全库已覆盖")
            except Exception:
                pass
            return
        for row in rows:
            if _BACKFILL["stop"]:
                logger.info("🧩 deferred 补扫被停止")
                return
            if row["status"] == "PROCESSING":
                continue   # 在途帖：worker 正在处理，下轮再补
            _BACKFILL["scanned"] += 1
            try:
                detail = await asyncio.to_thread(
                    _fetch_post_detail_safe, row["service"],
                    row["creator_id"], row["post_id"])
            except Exception as e:
                logger.warning(
                    f"🧩 帖 {row['post_id']} 详情拉取失败（跳过）：{e}")
                last = row["id"]
                runtime_db.set_schema_meta(
                    "pawchive_deferred_backfill_last_row_id", str(last))
                continue
            if detail.get("_gone"):
                last = row["id"]
                runtime_db.set_schema_meta(
                    "pawchive_deferred_backfill_last_row_id", str(last))
                continue
            atts = detail.get("attachments") or []
            new_atts = [a for a in atts
                        if a.get("temp_url") and not a.get("path")]
            if not new_atts:
                last = row["id"]
                runtime_db.set_schema_meta(
                    "pawchive_deferred_backfill_last_row_id", str(last))
                continue
            added = await _insert_deferred_files(row["id"], new_atts)
            if added:
                _BACKFILL["posts_added"] += 1
                _BACKFILL["files_added"] += added
                await notify_user(
                    f"🧩 Pawchive 补扫：帖 {row['post_id']} 补入 {added} 个"
                    f"deferred 附件（将自动下载）")
            last = row["id"]
            runtime_db.set_schema_meta(
                "pawchive_deferred_backfill_last_row_id", str(last))
        await asyncio.sleep(0.5)   # API 礼貌节流


async def _insert_deferred_files(post_row, new_atts):
    """把新发现的 deferred 附件补插入库；返回插入数（帖重投自动发生）。"""
    added = 0
    for a in new_atts:
        try:
            inserted, _requeued = runtime_db.insert_pawchive_deferred_file(
                post_row, a["temp_url"], a.get("name"))
            if inserted:
                added += 1
        except runtime_db.DbUnavailable as e:
            logger.error(f"🧩 补插失败（DB 不可用）：{e}")
    return added


async def notify_user(text):
    """统一通知出口（bot 控制面板对话）。函数内导入避免 app↔本模块成环。"""
    from . import notify
    await notify.notify_user(text)


# ============================================================
# 状态视图 / CSV
# ============================================================
_STATUS_LABELS = {
    runtime_db.PAW_POST_PENDING: "⏳ 待处理",
    runtime_db.PAW_POST_PROCESSING: "🔄 处理中",
    runtime_db.PAW_POST_COMPLETED: "✅ 已完成",
    runtime_db.PAW_POST_MANUAL: "👤 待人工",
    runtime_db.PAW_POST_FAILED: "❌ 失败",
    runtime_db.PAW_POST_ARCHIVED: "🗄 已归档",
}


def _disk_free_gb():
    try:
        return shutil.disk_usage(config.CHROME_DOWNLOAD_DIR).free / 1024 ** 3
    except OSError:
        return None


def status_text():
    """/paw 与菜单的 📊 状态视图（只读聚合，无副作用）。"""
    from . import chrome_client          # 函数内导入：保持模块导入轻量
    from . import pawchive_worker

    lines = [TEXT_PREFIX, ""]
    if state.PAW_SCAN_RUNNING:
        lines.append(f"🔄 正在扫描：{state.PAW_SCAN_RUNNING}")
        prog = state.PAW_SCAN_PROGRESS or {}
        parts = [p for p in (prog.get("stage"), prog.get("detail")) if p]
        started = prog.get("started")
        if started:
            elapsed = int(max(0.0, time.monotonic() - float(started)))
            parts.append(f"已进行 {elapsed // 60} 分 {elapsed % 60} 秒")
        if parts:
            lines.append("   " + " · ".join(parts))
        lines.append("（📊 状态 按钮可随时刷新）")
    try:
        counts = runtime_db.pawchive_status_counts()
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if counts:
        lines.append(" | ".join(
            f"{_STATUS_LABELS.get(s, s)} {n}" for s, n in sorted(counts.items())))
    else:
        lines.append("（还没有扫描结果，/paw plan <作者名> 开始）")
    # 失败帖画像（2026-09-24）：把「❌ 失败」拆成可重投/纯死链，重投按钮
    # 才有决策依据（493 条失败里 464 条是死链，盲重投只空转）。
    failed_n = counts.get(runtime_db.PAW_POST_FAILED, 0)
    if failed_n:
        try:
            recoverable, dead = runtime_db.classify_pawchive_failed()
            lines.append(f"失败帖画像：♻️ 可重投 {recoverable} / "
                         f"🗄 纯死链 {dead}（/paw retry all 只重投前者）")
        except runtime_db.DbUnavailable:
            pass
    # 扫描时间下限（/paw since 设置的持久化默认）
    _default_since = get_default_since()
    if _default_since:
        lines.append(f"📅 扫描时间下限：{_default_since}"
                     "（/paw since off 取消）")
    # Cookie 健康（只读展示最近一次校验结论，这里绝不打站点网络请求）
    if config.PAWCHIVE_COOKIE:
        ck = state.PAW_COOKIE_CHECK
        if ck.get("detail"):
            mark = "✅" if ck.get("ok") else "⚠️"
            lines.append(f"{mark} Cookie：{ck['detail']}")
        else:
            lines.append("🍪 Cookie：已配置（🧪 校验 可验证有效性）")
    if state.PAW_LAST_SCAN:
        s = state.PAW_LAST_SCAN
        lines.append(
            f"上次扫描：{s['creator']}（{s['scope']}）→ 新入队 {s['created']}，"
            f"直链 {s['files']}，外链 {s['links']}（{s['at']}）")

    inflight = pawchive_worker.current_post_label()
    if inflight:
        lines.append(f"当前处理：{inflight}")
    lines.append(
        "Worker：" + pawchive_worker.worker_state_text()
        + f" | Chrome Agent：{'运行中' if chrome_client.agent_running() else '未运行'}")
    free = _disk_free_gb()
    if free is not None:
        lines.append(f"下载盘剩余：{free:.1f} GB（保护线 "
                     f"{config.PAWCHIVE_MIN_FREE_GB:.0f} GB）")
    lines += [
        "",
        "命令：/paw plan <作者|名字#id>｜/paw search <词>｜/paw manual [作者|名字#id]",
        "/paw retry <ID|all>｜/paw pause｜/paw resume｜/paw csv <作者>",
    ]
    return "\n".join(lines)


def paw_view_text():
    """菜单 🐾 视图：状态正文 + 按钮组（build 时共用 status_text）。"""
    return status_text()


def menu_buttons():
    """🐾 Pawchive 面板按钮组（覆盖全部 /paw 子命令）。"""
    from . import pawchive_worker
    from .menu import encode_menu_data   # 函数内导入避免 menu↔本模块成环

    toggle = (Button.inline("▶️ 恢复处理", encode_menu_data("paw_resume"))
              if pawchive_worker.paused()
              else Button.inline("⏸ 暂停处理", encode_menu_data("paw_pause")))
    return [
        [Button.inline("🔄 刷新", encode_menu_data("paw")),
         toggle],
        [Button.inline("📥 扫描作者", encode_menu_data("paw_search")),
         Button.inline("📄 导出CSV清单", encode_menu_data("paw_csv"))],
        [Button.inline("👤 待人工处理", encode_menu_data("paw_manual")),
         Button.inline("🔁 重投全部失败", encode_menu_data("paw_retry_all"))],
        [Button.inline("📌 指定帖子下载", encode_menu_data("paw_post")),
         Button.inline("🔎 按名称查询", encode_menu_data("paw_find")),
         Button.inline("📋 帖子报告", encode_menu_data("paw_pr"))],
        [Button.inline("🍪 设置 Cookie", encode_menu_data("paw_cookie")),
         Button.inline("🧪 校验 Cookie", encode_menu_data("paw_cookie_check"))],
        [Button.inline("🔙 返回主菜单", encode_menu_data("home"))],
    ]


async def csv_reply(creator=None):
    """导出最近扫描作者（或指定作者）的 CSV 清单并发收藏夹，返回回执文案。"""
    if creator is None:
        last = (state.PAW_LAST_SCAN or {}).get("creator")
        creator = await resolve_creator_async(last) if last else None
    if creator is None:
        return f"{TEXT_PREFIX}\n❌ 还没有扫描过作者（先 📥 扫描作者 或 /paw plan <作者>）"
    creator_name = _creator_label(creator)
    try:
        path, err = await asyncio.to_thread(
            write_csv, creator["service"], str(creator["id"]), creator_name)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if err:
        return f"{TEXT_PREFIX}\n{err}"
    await state.client.send_file("me", path)
    logger.info(f"🐾 Pawchive CSV 已发收藏夹：{path}")
    return f"{TEXT_PREFIX}\n📄 清单已发收藏夹：{os.path.basename(path)}"


async def retry_all_reply():
    """重投全部失败帖子（/paw retry all 的面板入口），返回回执文案。"""
    try:
        requeued, skipped = runtime_db.retry_pawchive_posts()
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if requeued:
        msg = f"🔁 已重投 {requeued} 条失败帖子"
        if skipped:
            msg += f"（跳过 {skipped} 条纯死链帖，重试无意义）"
    else:
        msg = "没有需要重投的失败帖子" + (
            f"（{skipped} 条纯死链帖已跳过）" if skipped else "")
    return f"{TEXT_PREFIX}\n{msg}"


def manual_view(limit=10, creator=None):
    """MANUAL（人工处理）视图：文本（作者/日期/帖子/外链清单）+ 按钮行。

    每帖一行按钮：✅ 完成（paw_done 回调，人工处理完外链后点它标记
    COMPLETED）+ 🔗 原帖（URL 按钮，直接打开帖子）。
    creator 给定时只看该作者——大小写不敏感的**包含**匹配（如
    /paw_manual silly 命中 SillyTeshii）；过滤在拉取后进行（拉取池放大到
    2000，不受默认 limit=10 截断影响漏帖）。"""
    from .menu import encode_menu_data   # 函数内导入避免 menu↔本模块成环
    name_part, id_part = parse_creator_ref(creator)
    low = (name_part or "").strip().lower() or None
    try:
        posts = runtime_db.list_pawchive_posts(
            status=runtime_db.PAW_POST_MANUAL,
            limit=2000 if (low or id_part) else limit)
    except runtime_db.DbUnavailable as e:
        return (f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}", [])
    if id_part:
        posts = [p for p in posts if str(p.get("creator_id")) == id_part]
        if not posts:
            return (f"{TEXT_PREFIX}\n👤 没有 id「{id_part}」的待人工帖子",
                    [])
    elif low:
        posts = [p for p in posts
                 if low in (p.get("creator_name") or "").lower()]
        if not posts:
            return (f"{TEXT_PREFIX}\n👤 没有作者名含「{name_part.strip()}」的"
                    "待人工帖子（/paw_manual 不带参数看全部）", [])
    if not posts:
        return (f"{TEXT_PREFIX}\n👤 没有待人工处理的帖子"
                "（外链帖会在直链下完后出现在这里）", [])
    # 同名防混提示：按名字过滤命中多个 creator_id 时明示（数据不合并，
    # 只是提醒用 名字#id 可只看其中一个）
    dup_note = ""
    if low and not id_part:
        ids = {str(p.get("creator_id")) for p in posts}
        if len(ids) > 1:
            dup_note = (f"⚠️ 该名下有 {len(ids)} 个同名创作者混列，"
                        "用 /paw_manual 名字#id 只看一个\n")
    head = ""
    if id_part:
        head = f"（作者#{id_part}）"
    elif low:
        head = f"（作者含「{name_part.strip()}」）"
    lines = [f"{TEXT_PREFIX}：👤 待人工处理{head} {len(posts)} 帖"
             "（处理完外链点 ✅ 标记完成）", dup_note]
    rows = []
    budget = 3500   # Telegram 单消息 4096 上限留余量：帖多时截断并给出口
    used = sum(len(x) for x in lines)
    for p in posts:
        block = []
        date = (p.get("published") or "")[:10] or "unknown"
        block.append(f"#{p['id']} {p['creator_name']}｜{date}｜"
                     f"{(p['title'] or '')[:40]}")
        block.append(p["post_url"])
        for l in (p.get("ext_links") or [])[:6]:
            block.append(f"  · [{l.get('domain')}] {l['url']}")
        if len(p.get("ext_links") or []) > 6:
            block.append(f"  … 等 {len(p['ext_links']) - 6} 条外链见帖子页")
        piece = "\n".join(block) + "\n\n"
        if rows and used + len(piece) > budget:
            lines.append(
                f"… 其余 {len(posts) - len(rows)} 帖未显示（消息长度受限）："
                "用 /paw_manual <作者> 收窄，或 /paw manual export 全量导出")
            break
        lines.extend(block)
        lines.append("")
        used += len(piece)
        row = [Button.inline(f"✅ 完成 #{p['id']}",
                             encode_menu_data("paw_done", str(p["id"])))]
        if p.get("post_url"):
            row.append(Button.url("🔗 原帖", p["post_url"]))
        rows.append(row)
    return "\n".join(lines), rows


def manual_view_full(limit=10):
    """面板 paw_manual 分支用：manual_view + 底部面板导航按钮。"""
    view_text, rows = manual_view(limit)
    return view_text, rows + menu_buttons()


def manual_done_reply(arg):
    """面板 ✅ 完成 / /paw done 共用：标记完成 + 返回刷新后的视图
    （面板流程原地 edit，命令流程作为回复发出）。"""
    reply = mark_manual_done(arg)
    view_text, rows = manual_view()
    return f"{reply}\n\n{view_text}", rows + menu_buttons()


def manual_export_text(limit=500):
    """A1：全部待处理（MANUAL）帖的外链工作清单——按作者分组、带帖子行
    id 与原帖链接，供用户集中打开处理；处理后 /paw done <区间|作者> 批量
    标记完成。"""
    try:
        posts = runtime_db.list_pawchive_posts(
            status=runtime_db.PAW_POST_MANUAL, limit=limit)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if not posts:
        return f"{TEXT_PREFIX}\n👤 没有待处理外链帖"
    lines = [f"{TEXT_PREFIX}：外链工作清单（{len(posts)} 帖，按作者）", ""]
    cur_author = None
    n_links = 0
    for p in posts:
        if p["creator_name"] != cur_author:
            cur_author = p["creator_name"]
            lines.append(f"━━ {cur_author}")
        date = (p.get("published") or "")[:10] or "unknown"
        lines.append(f"  #{p['id']} {date}｜{(p['title'] or '')[:44]}")
        lines.append(f"    原帖：{p.get('post_url') or '（无）'}")
        for l in (p.get("ext_links") or []):
            if is_noise_ext_link(l):
                continue
            n_links += 1
            lines.append(f"    🔗 [{l.get('domain')}] {l['url']}")
    lines.append("")
    lines.append(f"共 {len(posts)} 帖 / {n_links} 条外链。"
                 "处理完：/paw done <行id>、<起-止区间> 或 <作者名> 批量标记")
    return "\n".join(lines)


def archive_overview_text(limit=15):
    """/paw archive（无参）：归档明细——总数 + 按作者 + 最近条目（带原帖
    地址，Telegram 自动渲染成可点链接）。"""
    try:
        total, by_creator, recent = runtime_db.archived_posts_overview(limit)
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if not total:
        return (f"{TEXT_PREFIX}：归档明细\n\n"
                "归档区是空的（/paw archive failed 可把死链帖批量归档）")
    lines = [f"{TEXT_PREFIX}：🗄 归档明细（共 {total} 帖）", ""]
    if by_creator:
        lines.append("按作者：" + "｜".join(
            f"{name} {n}" for name, n in by_creator))
        lines.append("")
    for r in recent:
        err = f"｜{str(r['last_error'])[:36]}" if r["last_error"] else ""
        lines.append(
            f"#{r['id']} {r['creator_name']}｜"
            f"{(r['published'] or '')[:10]}｜{str(r['title'])[:26]}{err}")
        if r.get("post_url"):
            lines.append(f"    ↳ {r['post_url']}")
    if total > len(recent):
        lines.append(f"…其余 {total - len(recent)} 帖略（/sql 可查全量）")
    lines.append("")
    lines.append("单帖详情 /paw pr <行id>｜执行归档 /paw archive failed｜"
                 "彻底删除 /paw archive del <行id|起-止>")
    return "\n".join(lines)[:3900]


def archive_delete_reply(arg):
    """/paw archive del <行id|起-止>：彻底删除**归档态**帖（不可逆）。

    与 /paw done 同款形态解析（单条 / 区间）；只吃 ARCHIVED，其它状态
    如实报跳过（PENDING/FAILED/COMPLETED/MANUAL 另有生命周期出口，归档
    命令的删除路径绝不越过状态边界）。死链帖没有落盘文件，无需清磁盘。"""
    raw = str(arg or "").lstrip("#").strip()
    m = re.fullmatch(r"(\d+)\s*-\s*(\d+)", raw)
    if m:
        lo, hi = int(m.group(1)), int(m.group(2))
        if lo > hi:
            return f"{TEXT_PREFIX}\n❌ 区间起止写反了（{lo}-{hi}）"
        ids = range(lo, hi + 1)
    elif raw.isdigit():
        ids = [int(raw)]
    else:
        return (f"{TEXT_PREFIX}\n用法：/paw archive del <行id | 起-止>\n"
                "例：/paw archive del 2404　/paw archive del 100-150")
    deleted = skipped = 0
    for i in ids:
        try:
            if runtime_db.delete_archived_pawchive_post(i):
                deleted += 1
            else:
                skipped += 1
        except runtime_db.DbUnavailable as e:
            return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    msg = f"🗑 已彻底删除 {deleted} 个归档帖"
    if skipped:
        msg += f"；{skipped} 个行 id 非归档态或不存在，已跳过"
    return f"{TEXT_PREFIX}\n{msg}"


def archive_reply():
    """/paw archive failed：把 FAILED **死链帖**批量移入 ARCHIVED。
    帖内含可恢复文件的保持 FAILED（归档不得埋掉数据，2026-09-17 用户决策）。"""
    try:
        archived, kept = runtime_db.archive_pawchive_failed()
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if archived:
        msg = f"🗄 已归档 {archived} 个死链帖（不再干扰待办）"
        if kept:
            msg += f"；{kept} 帖含可恢复文件，保持 FAILED（/paw retry 重投）"
        return f"{TEXT_PREFIX}\n{msg}"
    return f"{TEXT_PREFIX}\nℹ️ 当前没有可归档的 FAILED 帖"


def manual_text(limit=10):
    """纯文本兼容形态（旧调用点）：只取 manual_view 的正文。"""
    return manual_view(limit)[0]


def mark_manual_done(arg):
    """/paw done：人工关账 MANUAL/FAILED 帖 → COMPLETED。

    三种形态：<#行id>（单条）/ <起-止区间>（批量行 id）/ <作者名>
    （该作者全部待关账帖）。FAILED 帖关账 = 人工确认不再重试（文件没
    下全也接受）；PENDING/PROCESSING 不吃。已完成的幂等提示。"""
    raw = str(arg or "").lstrip("#").strip()
    # 区间形态：105-120
    m = re.fullmatch(r"(\d+)\s*-\s*(\d+)", raw)
    if m:
        lo, hi = int(m.group(1)), int(m.group(2))
        if lo > hi:
            lo, hi = hi, lo
        done = skipped = 0
        try:
            for rid in range(lo, hi + 1):
                if runtime_db.complete_pawchive_manual_post(rid):
                    done += 1
                else:
                    skipped += 1
        except runtime_db.DbUnavailable as e:
            return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
        return (f"{TEXT_PREFIX}\n✅ 区间 {lo}-{hi}：标记完成 {done} 帖"
                + (f"（{skipped} 条非 MANUAL/不存在跳过）" if skipped else ""))
    # 作者形态：非数字 → 按作者名匹配
    if raw and not raw.isdigit():
        try:
            posts = runtime_db.list_pawchive_posts(
                status=runtime_db.PAW_POST_MANUAL, limit=1000)
        except runtime_db.DbUnavailable as e:
            return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
        targets = [p for p in posts if raw.lower() in
                   (p["creator_name"] or "").lower()]
        if not targets:
            return f"{TEXT_PREFIX}\n❌ 没有找到作者含「{raw}」的待人工帖"
        done = 0
        try:
            for p in targets:
                if runtime_db.complete_pawchive_manual_post(p["id"]):
                    done += 1
        except runtime_db.DbUnavailable as e:
            return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
        return (f"{TEXT_PREFIX}\n✅ 作者「{targets[0]['creator_name']}」："
                f"标记完成 {done}/{len(targets)} 帖")
    # 单条形态（原逻辑）
    if not raw.isdigit():
        return (f"{TEXT_PREFIX}\n❌ 用法：/paw done <行id | 起-止 | 作者名>"
                "（/paw manual 里 # 后面的数字）")
    try:
        ok = runtime_db.complete_pawchive_manual_post(int(raw))
    except runtime_db.DbUnavailable as e:
        return f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}"
    if ok:
        return (f"{TEXT_PREFIX}\n✅ #{raw} 外链帖已标记完成"
                "（MANUAL → COMPLETED）")
    row = runtime_db.get_pawchive_post_row(int(raw))
    if row and row["status"] == runtime_db.PAW_POST_COMPLETED:
        return f"{TEXT_PREFIX}\nℹ️ #{raw} 已经标记过了"
    if row and row["status"] in (runtime_db.PAW_POST_PENDING,
                                 runtime_db.PAW_POST_PROCESSING):
        return (f"{TEXT_PREFIX}\n❌ #{raw} 当前状态 "
                f"{row['status']}：还在处理中，等下完再关账"
                "（急停可用 /paw_pause）")
    return f"{TEXT_PREFIX}\n❌ #{raw} 不存在或状态不支持关账"



def pause_reply():
    from . import pawchive_worker
    msg = pawchive_worker.pause()
    return f"{TEXT_PREFIX}\n{msg}"


def resume_reply():
    from . import pawchive_worker
    msg = pawchive_worker.resume()
    return f"{TEXT_PREFIX}\n{msg}"


def write_csv(creator_service, creator_id, creator_name):
    """从 SQLite 生成某作者的 CSV（附件直链 + 外链），返回文件路径或 (None, 错误)。

    列与独立 CLI 脚本产出的记录一致；utf-8-sig 让 Excel 直接打开不乱码。
    """
    posts = [p for p in runtime_db.list_pawchive_posts(limit=100000)
             if p["service"] == str(creator_service)
             and p["creator_id"] == str(creator_id)]
    if not posts:
        return None, f"❌ 没有创作者 {creator_name} 的扫描记录（先 /paw plan）"
    out_dir = os.path.join(config.DOWNLOAD_DIR, "Pawchive",
                           creator_name or f"{creator_service}_{creator_id}")
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir,
                        f"清单_{time.strftime('%Y%m%d_%H%M%S')}.csv")
    rows = []
    for p in sorted(posts, key=lambda x: x["id"], reverse=True):
        for f in runtime_db.list_pawchive_files(p["id"]):
            rows.append([p["creator_name"], p["service"], p["post_id"],
                         p["published"], p["title"], p["post_url"],
                         "附件", f["filename"] or "", f["url"],
                         _STATUS_LABELS.get(p["status"], p["status"])])
        for l in (p.get("ext_links") or []):
            rows.append([p["creator_name"], p["service"], p["post_id"],
                         p["published"], p["title"], p["post_url"],
                         "外链", l.get("domain") or "", l["url"],
                         _STATUS_LABELS.get(p["status"], p["status"])])
    if len(rows) > config.PAWCHIVE_CSV_MAX_ROWS:
        return None, (f"❌ 行数 {len(rows)} 超过上限 "
                      f"{config.PAWCHIVE_CSV_MAX_ROWS}，请用独立 CLI 脚本导出")
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["作者", "平台", "帖子ID", "发布时间", "帖子标题",
                    "帖子页面", "类型", "附件文件名/外链域名", "链接", "帖子状态"])
        w.writerows(rows)
    return path, None


# ============================================================
# 命令解析
# ============================================================
_PAW_CMD_RE = re.compile(r"^/paw(?:_\w+)?(?:\s|$)", re.IGNORECASE)


def is_paw_command(text) -> bool:
    """/paw 开头（含裸命令）；/pawfoo 不算。"""
    return bool(_PAW_CMD_RE.match(str(text or "").strip()))


def parse_paw_command(text):
    """/paw 子命令 → (action, arg)。裸 /paw = status（最常用的默认页）。"""
    raw = str(text or "").strip()
    body = raw[len("/paw"):].strip()
    if not body:
        return ("status", None)
    head, _, rest = body.partition(" ")
    # 2026-09-25 指令重构：/paw_plan（标准）与 /paw plan（兼容）两种头
    head_l = head.lstrip("_").lower()
    if head_l in ("help", "status", "plan", "search", "retry", "pause",
                  "resume", "pause_author", "resume_author", "paused",
                  "cancel_queue", "remove_author",
                  "manual", "done", "archive", "att", "post",
                 "schedule",
                  "cookie", "csv", "find", "pr", "since", "fail",
                  "progress", "backfill", "notify", "offline"):
        return (head_l, rest.strip() or None)
    return ("help", None)


async def command_reply(event, cmd_text):
    """/paw 命令入口（commands.py 薄分发到这里）。每个分支自行回帖。"""
    action, arg = parse_paw_command(cmd_text)

    if action == "help":
        await event.reply(_help_text(), link_preview=False)
        return
    if action == "status":
        await event.reply(status_text(), link_preview=False)
        return
    if action == "pause":
        await event.reply(pause_reply(), link_preview=False)
        return
    if action == "resume":
        await event.reply(resume_reply(), link_preview=False)
        return
    if action == "pause_author":
        await event.reply(pause_author_reply(arg), link_preview=False)
        return
    if action == "resume_author":
        await event.reply(resume_author_reply(arg), link_preview=False)
        return
    if action == "paused":
        await event.reply(paused_authors_text(), link_preview=False)
        return
    if action == "cancel_queue":
        await event.reply(cancel_queue_reply(arg), link_preview=False)
        return
    if action == "remove_author":
        await event.reply(remove_scanned_author_reply(arg), link_preview=False)
        return
    if action == "manual":
        if (arg or "").strip().lower() == "export":
            await event.reply(manual_export_text(), link_preview=False)
            return
        # 带参数 = 按作者过滤（大小写不敏感包含匹配），如 /paw_manual silly
        view_text, buttons = manual_view(creator=arg)
        await event.reply(view_text, buttons=buttons, link_preview=False)
        return
    if action == "done":
        reply = mark_manual_done(arg)
        view_text, buttons = manual_view()
        await event.reply(f"{reply}\n\n{view_text}", buttons=buttons,
                          link_preview=False)
        return
    if action == "archive":
        # /paw archive（无参|list）= 明细视图；del <…> = 彻底删除归档帖；
        # /paw archive failed = 执行归档
        head, _, rest = (arg or "").strip().partition(" ")
        if head.lower() in ("", "list", "明细", "查看"):
            await event.reply(archive_overview_text(), link_preview=False)
        elif head.lower() == "del":
            await event.reply(archive_delete_reply(rest),
                              link_preview=False)
        else:
            await event.reply(archive_reply(), link_preview=False)
        return
    if action == "att":
        await event.reply(att_text(arg), link_preview=False)
        return
    if action == "since":
        await event.reply(since_reply(arg), link_preview=False)
        return
    if action == "fail":
        await event.reply(fail_text(), link_preview=False)
        return
    if action == "progress":
        await event.reply(author_progress_text(arg), link_preview=False)
        return
    if action == "backfill":
        # /paw_backfill on|off|status（无参/status）= deferred 补扫的开关与
        # 状态——与「按作者名回填」（backfill_author）是两件事。/paw_backfill
        # 被 _PAW_CMD_RE 抢先路由到这里（commands.py 的独立分支轮不到），
        # 所以子命令语义必须在此区分：特殊词走补扫，其余按作者名回填
        a = (arg or "").strip().lower()
        if a in ("status", "状态"):
            await event.reply(backfill_status_text(), link_preview=False)
            return
        if a in ("on", "开", "启动"):
            await event.reply(backfill_start(), link_preview=False)
            return
        if a in ("off", "停", "停止"):
            await event.reply(backfill_stop(), link_preview=False)
            return
        await event.reply(await backfill_author(arg), link_preview=False)
        return
    if action == "schedule":
        await event.reply(backfill_schedule_text(), link_preview=False)
        return
    if action == "notify":
        await event.reply(notify_toggle_reply(arg), link_preview=False)
        return
    if action == "pr":
        await event.reply(post_report_text(arg), link_preview=False)
        return

    if action == "search":
        await _reply_search(event, arg)
        return
    if action == "plan":
        await _reply_plan(event, arg)
        return
    if action == "retry":
        await _reply_retry(event, arg)
        return
    if action == "cookie":
        await _reply_cookie(event, arg)
        return
    if action == "csv":
        await _reply_csv(event, arg)
        return
    if action == "post":
        await event.reply(await post_reply_text(arg), link_preview=False)
        return
    if action == "find":
        await event.reply(await find_reply(arg), link_preview=False)
        return
    if action == "offline":
        await event.reply(await offline_reply(arg), link_preview=False)
        return
    await event.reply(_help_text(), link_preview=False)


def _help_text():
    return (
        f"{TEXT_PREFIX}\n\n"
        "用法：\n"
        "  /paw plan <作者名> [all] —— 扫描作者帖子入队（默认只收未收藏帖；"
        "  /paw plan <作者名> since <YYYY-MM-DD> —— 只收该日期之后的帖子"
        "带 Cookie 才能对比收藏，all=全部）\n"
        "  /paw search <关键词> —— 搜作者\n"
        "  /paw since <YYYY-MM-DD|off> —— 设默认时间下限（plan 自动只收"
        "该日之后的帖）\n"
        "  /paw post <帖子URL|ID> —— 单独获取指定帖子的附件\n"
        "  /paw find <关键词> —— 按名称查扫描记录与当前目录文件\n"
        "  /paw offline <链接> —— 磁力/直链丢给 CD2 离线到 115\n"
        "  /paw manual [作者|名字#id] —— 待人工帖子（可按作者过滤；重名用 #id 区分）\n"
        "  /paw manual export —— 全部待处理外链导出为工作清单\n"
        "  /paw att <URL|帖子ID|行id> —— 查帖子的附件与外链状态\n"
        "  /paw pr <URL|帖子ID|行id> —— 帖子执行详情报告（附件/外链统计、"
        "逐项状态、落盘目录实况）\n"
        "  /paw archive —— 归档明细（总数/按作者/最近条目含原帖地址）\n"
        "  /paw archive del <行id|起-止> —— 彻底删除归档帖（不可逆）\n"
        "  /paw archive failed —— FAILED 死链帖批量归档（不占待办）\n"
        "  /paw done <行id | 起-止 | 作者名> —— 批量标记完成\n"
        "  /paw retry <行ID|all> —— 失败帖子重投\n"
        "  /paw fail —— 非死链失败明细（404 死链不占版面）\n"
        "  /paw pause / resume —— 暂停/恢复下载 worker\n"
        "  /paw pause_author / resume_author <作者> —— 暂停/恢复某作者"
        "（暂停连排队帖一起拦）\n"
        "  /paw remove_author <作者> —— 移出扫描名单：以后不再扫他，不删数据；"
        "重新 /paw_plan 他即加回\n"
        "  /paw cancel_queue <作者> —— 取消其排队帖；/paw paused —— 已暂停作者\n"
        "  /paw cookie <Cookie> —— 保存会话 Cookie（用于收藏对比）\n"
        "  /paw csv <作者名> —— 导出直链清单 CSV 发到收藏夹\n"
        "  /paw 或 /paw status —— 状态总览\n\n"
        "下载由内置并发下载器执行，落盘 "
        f"{config.DOWNLOAD_DIR}/Pawchive/<作者>/<帖子>/"
    )


async def _reply_search(event, term):
    if not term:
        await event.reply(f"{TEXT_PREFIX}\n用法：/paw search <关键词>",
                          link_preview=False)
        return
    await ack_stale_creators(
        lambda t: event.reply(f"{TEXT_PREFIX}\n{t}", link_preview=False))
    try:
        hits = await asyncio.to_thread(search_creators, term, 5)
    except Exception as e:
        await event.reply(f"{TEXT_PREFIX}\n❌ 搜索失败：{e}", link_preview=False)
        return
    if not hits:
        await event.reply(
            f"{TEXT_PREFIX}\n没有叫「{term}」的创作者（试试更短的词）",
            link_preview=False)
        return
    state.PAW_SEARCH_CANDIDATES = {str(i): c for i, c in enumerate(hits, 1)}
    lines = [f"{TEXT_PREFIX}：🔍 「{term}」匹配 {len(hits)} 个", ""]
    buttons = []
    for i, c in enumerate(hits, 1):
        lines.append(
            f"{i}. {c['name']}（{c['service']}，收藏 {c.get('favorited', 0)}）")
        buttons.append([Button.inline(
            f"📌 扫描 {c['name']}", encode_pick(i))])
    lines += ["", "点按钮直接开始扫描（默认只收未收藏帖）。"]
    from .menu import encode_menu_data
    buttons.append([Button.inline("🔙 返回", encode_menu_data("paw"))])
    await event.reply("\n".join(lines), buttons=buttons, link_preview=False)


def encode_pick(index):
    """搜索候选按钮的回调数据：只带序号（64 字节限内），候选存 state。"""
    from .menu import encode_menu_data
    return encode_menu_data("paw_pick", str(index))


_CREATOR_URL_RE = re.compile(
    r"^https?://pawchive\.pw/(\w+)/user/(\d+)", re.I)


def plan_from_creator_url(url):
    """创作者页 URL → 直投 creator dict（绕过 creators 缓存解析）。

    背景（2026-11-13 生产案例）：/paw_plan Azur Lane BBC 走 creators 缓存
    解析报"找不到"——站点 creators API 全量列表与单创作者端点均查无此
    id，但用户手里的作者页 URL 是真实存在的。URL 里的 service/id 就是
    扫描所需的全部信息，无须缓存背书。返回 creator dict 或 None。"""
    m = _CREATOR_URL_RE.match(str(url or "").strip())
    if not m:
        return None
    service, cid = m.group(1).lower(), m.group(2)
    return {"service": service, "id": int(cid),
            "name": f"{service} {cid}", "favorited": 0}


async def _reply_plan(event, arg):
    if state.PAW_SCAN_RUNNING is not None:
        # 撞锁 → 自动排队：把参数记下，锁释放后按 /paw_plan 真实链路执行
        name = (arg or "").strip()
        if not name:
            # 裸指令撞锁：给用法提示，别把空串塞进 FIFO（2026-11-27 实测
            # 空条目白耗一次锁释放的 kick）
            await event.reply(
                f"{TEXT_PREFIX}\n用法：/paw plan <作者名|名字#id|数字id> [all]"
                "\n　　/paw plan <…> since <YYYY-MM-DD> [all]"
                "\n重名作者用 名字#id 或纯数字 id 指定（候选见提示）",
                link_preview=False)
            return
        pending, displaced = enqueue_plan_pending(name)
        tip = f"\n{displaced}" if displaced else ""
        name = pending
        await event.reply(
            f"{TEXT_PREFIX}\n⏳ 已有扫描在进行（{state.PAW_SCAN_RUNNING}）\n"
            f"📌 已排队：结束后自动执行「{name}」",
            link_preview=False)
        return
    await ack_stale_creators(
        lambda t: event.reply(f"{TEXT_PREFIX}\n{t}", link_preview=False))
    # owner 指令（2026-10-25）：不再过滤已收藏帖子——默认全收
    scope = "all"
    since = None
    parts = (arg or "").split()
    if parts and parts[-1].lower() == "all":
        scope = "all"
        parts = parts[:-1]
    if len(parts) >= 2 and parts[-2].lower() == "since":
        since = parts[-1]
        parts = parts[:-2]
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", since):
            await event.reply(
                f"{TEXT_PREFIX}\n❌ 日期格式：YYYY-MM-DD"
                "（例：/paw plan 作者 since 2026-09-01）",
                link_preview=False)
            return
    if since is None:
        # 未显式给 since → 应用 /paw since 设置的持久化默认
        since = get_default_since()
    name = " ".join(parts).strip()
    if not name:
        await event.reply(
            f"{TEXT_PREFIX}\n用法：/paw plan <作者名|名字#id|数字id> [all]"
            "\n　　/paw plan <…> since <YYYY-MM-DD> [all]"
            "\n重名作者用 名字#id 或纯数字 id 指定（候选见提示）",
            link_preview=False)
        return
    try:
        # 创作者页 URL 直投（2026-11-13）：URL 自带 service/id，无须
        # creators 缓存背书——缓存查无此作者但 URL 真实存在的场景
        url_creator = plan_from_creator_url(name)
        if url_creator is not None:
            await event.reply(
                f"{TEXT_PREFIX}\n🔗 创作者页链接识别：{url_creator['service']} "
                f"#{url_creator['id']}\n开始扫描（不查创作者缓存，直接投）…",
                link_preview=False)
            await start_scan(url_creator, scope="all")
            return
        # 名字→id 映射极少变动：禁联网走旧缓存（2026-10-18 实测联网刷新
        # 在站点慢时挂起 20 分钟）
        # refresh_on_miss：缓存未命中（新收录创作者）时刷新一次再试
        # （120s 超时 + stale 回落；39 天未刷导致"明明有却找不到"的教训）
        res = await asyncio.to_thread(resolve_creators, name,
                                      False, True)
    except Exception as e:
        await event.reply(f"{TEXT_PREFIX}\n❌ 解析作者失败：{e}",
                          link_preview=False)
        return
    note = ""
    if res["kind"] == "none":
        # 区分"真没有"与"站点拉不动没法确认"（2026-11-13：refresh_on_miss
        # 的刷新失败回落旧缓存时，none 可能只是旧缓存缺数据）
        recent_fail = False
        try:
            import runtime_db as _rtdb
            fail_at = _rtdb.get_schema_meta("creators_refresh_fail_at")
            recent_fail = bool(fail_at and time.time() - float(fail_at) < 3600)
        except Exception:
            pass
        tail = ("\n⚠️ 站点拉取失败——以上结果基于过期缓存，"
                "站点恢复后重发可复核" if recent_fail else
                "\n先 /paw search <词> 模糊搜索")
        await event.reply(
            f"{TEXT_PREFIX}\n没有叫「{name}」的创作者{tail}",
            link_preview=False)
        return
    if res["kind"] == "exact":
        creator, note = pick_favorited_creator(res["hits"])
        if creator is None:
            await event.reply(
                f"{TEXT_PREFIX}\n⚠️ 「{parse_creator_ref(name)[0]}」有 "
                f"{len(res['hits'])} 个同名创作者，请指定：\n"
                + format_creator_candidates(res["hits"])
                + "\n用法：/paw plan 名字#id [all]",
                link_preview=False)
            return
    else:   # id 直投或唯一子串命中
        creator = res["hits"][0]
    if not config.PAWCHIVE_COOKIE and scope == "notfaved":
        scope = "all"   # 无 Cookie 无从对比，直接按全部处理（摘要里会提示）
    msg = await start_scan(creator, scope, since=since)
    if note:
        msg += f"\nℹ️ {note}"
    await event.reply(f"{TEXT_PREFIX}\n{msg}", link_preview=False)


async def _reply_retry(event, arg):
    if not arg:
        await event.reply(f"{TEXT_PREFIX}\n用法：/paw retry <行ID|all>",
                          link_preview=False)
        return
    try:
        if arg.lower() == "all":
            requeued, skipped = runtime_db.retry_pawchive_posts()
            if requeued:
                msg = f"🔁 已重投 {requeued} 条失败帖子"
                if skipped:
                    msg += f"（跳过 {skipped} 条纯死链帖，重试无意义）"
            else:
                msg = "没有需要重投的失败帖子" + (
                    f"（{skipped} 条纯死链帖已跳过）" if skipped else "")
            await event.reply(f"{TEXT_PREFIX}\n{msg}", link_preview=False)
            return
        requeued, _skipped = runtime_db.retry_pawchive_posts(row_ids=[int(arg)])
        await event.reply(
            f"{TEXT_PREFIX}\n🔁 已重投 #{arg}" if requeued
            else f"{TEXT_PREFIX}\n❌ #{arg} 不在失败状态（或全部是已确认死链）",
            link_preview=False)
    except ValueError:
        await event.reply(f"{TEXT_PREFIX}\n❌ 行ID 须为数字（/paw status 查看）",
                          link_preview=False)
    except runtime_db.DbUnavailable as e:
        await event.reply(f"{TEXT_PREFIX}\n❌ Runtime DB 不可用：{e}",
                          link_preview=False)


async def _reply_cookie(event, arg):
    if arg:
        err = config.save_pawchive_cookie(arg)
        if err:
            await event.reply(f"{TEXT_PREFIX}\n❌ {err}", link_preview=False)
            return
        await event.reply(
            f"{TEXT_PREFIX}\n🍪 Cookie 已保存（{config.mask_douyin_cookie(arg)}）",
            link_preview=False)
        return
    # 无参数：bot 对话里开输入窗口（与抖音 cookie 同款交互）
    from . import bot as bot_mod
    if state.bot_client is not None:
        bot_mod.open_input_window("paw_cookie")
        await event.reply(
            f"{TEXT_PREFIX}\n🍪 请直接发送 Cookie 内容"
            f"（{config.PAWCHIVE_INPUT_WINDOW_SECONDS} 秒内有效，"
            "发 / 开头的命令取消）",
            link_preview=False)
        return
    await event.reply(f"{TEXT_PREFIX}\n用法：/paw cookie <Cookie 字符串>",
                      link_preview=False)


async def _resolve_creator_for_ops(name):
    """csv/backfill 共用的作者解析：id 直投、唯一/单一收藏自动选定、
    同名多候选 → (None, 消歧文案)。禁联网（名字→id 走旧缓存）。"""
    try:
        res = await asyncio.to_thread(resolve_creators, name, False)
    except Exception as e:
        return None, f"❌ 解析作者失败：{e}"
    if res["kind"] == "none":
        return None, None
    if res["kind"] == "exact":
        creator, note = pick_favorited_creator(res["hits"])
        if creator is None:
            return None, (
                f"⚠️ 「{parse_creator_ref(name)[0]}」有 {len(res['hits'])} "
                f"个同名创作者，请指定：\n"
                + format_creator_candidates(res["hits"])
                + "\n用法：名字#id 或纯数字 id")
        return creator, (f"ℹ️ {note}" if note else None)
    return res["hits"][0], None


async def _reply_csv(event, arg):
    name = (arg or "").strip()
    creator, err = (None, None)
    if name:
        creator, err = await _resolve_creator_for_ops(name)
    elif state.PAW_LAST_SCAN:
        # 缺省用最近一次扫描的作者
        last = state.PAW_LAST_SCAN.get("creator")
        if last:
            creator, err = await _resolve_creator_for_ops(last)
    if err:
        await event.reply(f"{TEXT_PREFIX}\n{err}", link_preview=False)
        return
    if creator is None:
        await event.reply(
            f"{TEXT_PREFIX}\n用法：/paw csv <作者名|名字#id|数字id>"
            "（先 /paw plan 扫描过）",
            link_preview=False)
        return
    await event.reply(f"{TEXT_PREFIX}\n{await csv_reply(creator)}",
                      link_preview=False)
