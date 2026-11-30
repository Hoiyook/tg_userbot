"""CloudDrive2 API 客户端 —— 备份对账（2026-09-17，场景 1）。

**为什么**：此前"媒体是否真的搬到了 115"只能靠解析 CD2 日志行
（``backup_records_text`` 认 ``delete file and remove from all dests``）——
日志轮转/丢失/CD2 异常退出都会让判断失真。有了 API 令牌（tg_secrets.json
``cd2.api_token``），可以直接查 115 远端：文件是否存在、大小是否一致。

**协议**：CD2 的 gRPC 服务 ``clouddrive.CloudDriveFileSrv``：
  - gRPC 明文端口 127.0.0.1:19798（本机直连，不走代理——localhost 例外于
    系统代理，且 grpc 的 trust_env 行为与 httpx 不同，这里显式 local）
  - 认证：metadata ``("authorization", "Bearer <api_token>")``（令牌在
    CD2 网页 → 设置 → API 令牌 创建）
  - proto：官方 clouddrive.proto（v1.0.17）生成桩在 ``cd2_proto/``

**路径映射**：备份任务 ``sourcePath → destinations[0].destinationPath``
（实测 /V1/downloads → /115open/Nekogram）。对账即：本地成品文件在远端
镜像路径下存在且大小一致 = 已备份；缺失/大小不符 = 备份未完成。

**懒加载纪律**：grpcio 与桩都是 import 期零副作用（与 chrome_client 的
纯函数约定一致）；未配置令牌时所有函数返回 None/报错文案，不影响主流程。
"""
import os

# gRPC 的 C 核心会在 fork 出的子进程（/sh 子命令等）里打印初始化日志污染输出，
# 并需要显式开启 fork 支持——必须在 import grpc 之前设置这两个环境变量
os.environ.setdefault("GRPC_ENABLE_FORK_SUPPORT", "1")
os.environ.setdefault("GRPC_VERBOSITY", "ERROR")
# macOS 15.4+ 已知崩溃（2026-11-04 定位）：gRPC 默认的 c-ares 解析器在后台线程
# 初始化时调 dns_configuration_copy()，其内部 os_log 懒加载撞上 libxpc 的
# strict-close 断言 → EXC_BREAKPOINT(SIGTRAP)，进程秒死（48 份崩溃报告同一签名，
# 见 crash 报告 Python-*.ips）。目标固定是 127.0.0.1:19798（IP 直连，无需 DNS），
# 切 native 解析器（getaddrinfo 路径）完全绕开 c-ares，功能无损。
# 顺带被所有子进程继承——uv 里由 python 父进程拉起的 python 子进程同样受益。
os.environ.setdefault("GRPC_DNS_RESOLVER", "native")

from . import config
from .log import logger

# 本地成品文件的临时后缀（与 Pawchive/普通下载一致）
_TEMP_SUFFIXES = (".part", ".download", ".crdownload")


def cd2_api_token():
    """tg_secrets.json 的 cd2.api_token；未配置返回 None。

    属性访问 config.CD2_API_TOKEN（与抖音 cookie 同款纪律：改密钥文件即时生效）。
    """
    return (config.CD2_API_TOKEN or "").strip() or None


def _stub():
    """懒建 gRPC channel + stub（import 期零副作用；连接按调用缓存）。
    token 缺失抛 RuntimeError（调用方转用户文案）。"""
    global _STUB_CACHE
    token = cd2_api_token()
    if not token:
        raise RuntimeError("未配置 CD2 API 令牌（tg_secrets.json 的 cd2.api_token）")
    if _STUB_CACHE is None:
        import grpc
        from .cd2_proto import clouddrive_pb2_grpc as pbg
        channel = grpc.insecure_channel("127.0.0.1:19798")
        _STUB_CACHE = (pbg.CloudDriveFileSrvStub(channel), token)
    return _STUB_CACHE


_STUB_CACHE = None

_AUTH_MD = None


def _md():
    stub, token = _stub()
    return stub, (("authorization", "Bearer " + token),)


def _grpc_path(path):
    """远端路径 → gRPC 路径（2026-12-01 修复：/115x watch 每小时全灭、
    报告对账永远"未见"的根因）。

    项目内部统一用 "/115open/..." 表示 115 远端路径（与挂载映射同源），
    但本机 CloudDrive2 的 gRPC 把 "/115open" 当**存储名**，请求里的 path
    必须是 115 根相对路径：传 "/115open/云下载" 报
    ``not found "115open" under "/115open"``，传 "/云下载" 正常。
    实测：GetSubFiles("") 列出存储名 ['115open','V1',...]；
    GetSubFiles("/") 才是 115 根（含 云下载/声音）。此处在 gRPC 边界归一，
    业务层继续用 /115open 语义不变。"""
    p = str(path or "").strip()
    if p == "/115open":
        return "/"
    if p.startswith("/115open/"):
        return p[len("/115open"):] or "/"
    return p


def backup_tasks():
    """备份任务列表 [{source, destination, enabled}]；CD2 未运行/异常返回 None。"""
    from google.protobuf import empty_pb2
    try:
        stub, md = _md()
    except RuntimeError as e:
        raise RuntimeError(str(e)) from e
    try:
        bk = stub.BackupGetAll(empty_pb2.Empty(), metadata=md, timeout=20)
    except Exception as e:
        logger.warning(f"_cd2 BackupGetAll 失败：{e}")
        return None
    out = []
    for bs in bk.backups:
        b = getattr(bs, "backup", bs)   # BackupGetAll 返回 BackupStatus 包 Backup
        dests = [d.destinationPath for d in b.destinations if d.isEnabled]
        if not dests:
            continue
        out.append({"source": b.sourcePath, "destination": dests[0],
                    "enabled": b.isEnabled})
    return out


def local_to_remote_root():
    """本地媒体根（DOWNLOAD_DIR）→ 远端镜像根；取第一个启用备份任务。

    返回 (remote_root, local_root) 或 (None, None)（无任务/CD2 不可用）。
    """
    from . import state
    tasks = backup_tasks()
    if not tasks:
        return None, None
    for t in tasks:
        src = os.path.normpath(t["source"])
        local = os.path.normpath(config.DOWNLOAD_DIR)
        if src == local or src in local or local in src:
            return t["destination"], config.DOWNLOAD_DIR
    # 没有精确匹配就拿第一个任务（单任务部署即正确）
    return tasks[0]["destination"], config.DOWNLOAD_DIR


def local_to_remote(local_path, remote_root, local_root):
    """本地文件 → 远端镜像路径（相对路径平移）。"""
    rel = os.path.relpath(local_path, local_root)
    return remote_root.rstrip("/") + "/" + rel.replace(os.sep, "/")


def find_remote(remote_path, force_refresh=False):
    """远端文件/目录信息（存在返回 CloudDriveFile，不存在/不可达返回 None）。"""
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    try:
        return stub.FindFileByPath(
            pb.FindFileByPathRequest(path=_grpc_path(remote_path)),
            metadata=md, timeout=20)
    except Exception as e:
        if "not found" in str(e):
            return None
        logger.warning(f"_cd2 查询远端失败 {remote_path}：{e}")
        return None


def get_space_info(remote_root="/115open"):
    """网盘容量 (total, used, free) 字节；失败返回 None。"""
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    try:
        sp = stub.GetSpaceInfo(pb.FileRequest(path=_grpc_path(remote_root)),
                               metadata=md, timeout=30)
        return (sp.totalSpace, sp.usedSpace, sp.freeSpace)
    except Exception as e:
        logger.warning(f"_cd2 容量查询失败：{e}")
        return None


def list_remote_dir(remote_path, limit=50):
    """列远端目录 [(name, size, is_dir)]；失败返回 None。"""
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    try:
        sub = stub.GetSubFiles(
            pb.ListSubFileRequest(path=_grpc_path(remote_path)),
                               metadata=md, timeout=60)
    except Exception as e:
        logger.warning(f"_cd2 列目录失败 {remote_path}：{e}")
        return None
    out = []
    for reply in sub:
        for f in reply.subFiles:
            out.append((f.name, f.size, f.fileType == 0))
            if len(out) >= limit:
                return out
    return out


def iter_local_files(local_root, max_files=500):
    """遍历本地成品文件（跳过临时/隐藏），返回绝对路径列表（有界）。"""
    out = []
    for dirpath, dirnames, filenames in os.walk(local_root):
        dirnames[:] = [d for d in dirnames if not d.startswith(".")]
        for name in filenames:
            if name.startswith(".") or name.lower().endswith(_TEMP_SUFFIXES):
                continue
            out.append(os.path.join(dirpath, name))
            if len(out) >= max_files:
                return out
    return out


def reconcile(limit=30, min_age_minutes=10):
    """备份对账：本地成品文件逐个核对远端镜像。

    只对账"下载后静置 ≥ min_age_minutes"的文件——刚完成的文件 CD2 还在
    排队/上传，查了也是未完成。返回 dict（供命令渲染）：
    {checked, ok, missing: [(local, remote)], size_mismatch: [...], ...}
    """
    remote_root, local_root = local_to_remote_root()
    if not remote_root:
        return {"error": "没有可用的 CD2 备份任务"}
    import time as _time
    now = _time.time()
    checked = ok = 0
    missing, mismatch, too_new = [], [], 0
    for lp in iter_local_files(local_root, max_files=limit * 3):
        if checked >= limit:
            break
        try:
            age_min = (now - os.path.getmtime(lp)) / 60
        except OSError:
            continue
        if age_min < min_age_minutes:
            too_new += 1
            continue
        size = os.path.getsize(lp)
        rp = local_to_remote(lp, remote_root, local_root)
        f = find_remote(rp)
        if f is None:
            missing.append((lp, rp))
        elif f.size != size:
            mismatch.append((lp, rp, f.size, size))
        else:
            ok += 1
        checked += 1
    return {"checked": checked, "ok": ok, "missing": missing,
            "mismatch": mismatch, "too_new": too_new,
            "remote_root": remote_root, "local_root": local_root}


async def tasks_reply(limit=10):
    """/cd2tasks：CD2 上传任务视图（在途/失败明细 + 任务计数）。"""
    import asyncio
    from .naming import format_size
    try:
        total, files = await asyncio.to_thread(upload_files_summary, limit)
        counts = await asyncio.to_thread(tasks_count)
    except RuntimeError as e:
        return f"☁ CD2 上传任务\n❌ {e}"
    lines = ["☁ CD2 上传任务"]
    if counts:
        lines.append(f"计数：⬇️下载 {counts['download']} | "
                     f"⬆️上传 {counts['upload']} | 复制 {counts['copy']}")
    if not files:
        lines.append("（没有在途/失败的上传任务）")
        return "\n".join(lines)
    lines.append(f"在途/失败 {len(files)} 个（失败优先，按进度排序）：")
    for f in files:
        lines.append(f"  [{f['status']}] {f['pct']}% {f['name']}")
        if "Error" in f["status"] or "Fatal" in f["status"]:
            lines.append(f"     → {f['dest']}")
    if total and total > len(files):
        lines.append(f"  … 其余 {total - len(files)} 个略")
    lines.append("完整列表看 CD2 网页（127.0.0.1:19799）")
    return "\n".join(lines)


async def reconcile_reply(limit=20):
    """/cd2check：对账 + 容量的人话报告（阻塞 gRPC 下放线程）。"""
    import asyncio
    from .naming import format_size
    try:
        r = await asyncio.to_thread(reconcile, limit=limit)
    except RuntimeError as e:
        return f"☁ CD2 对账\n❌ {e}"
    if r.get("error"):
        return f"☁ CD2 对账\n❌ {r['error']}"
    lines = [f"☁ CD2 备份对账（{r['remote_root']}）", ""]
    lines.append(
        f"检查 {r['checked']} 个 | ✅已备份 {r['ok']} | "
        f"⚠️远端缺失 {len(r['missing'])} | 大小不符 {len(r['mismatch'])} | "
        f"过新跳过 {r['too_new']}")
    exts = sorted({os.path.splitext(f)[1].lower()
                   for f, _r in r["missing"]})
    if r["missing"] and exts:
        lines.append(f"缺失文件的扩展名：{','.join(exts)}")
        lines.append("（若为 .jpeg/.html 等白名单外扩展，CD2 备份规则本就不搬运它们）")
    if r["mismatch"]:
        lines.append("大小不符（疑似远端截断）：")
        for lp, rp, rs, ls in r["mismatch"][:5]:
            lines.append(f"  · {os.path.basename(rp)}：远端 {format_size(rs)} ≠ 本地 {format_size(ls)}")
    sp = await asyncio.to_thread(get_space_info)
    if sp:
        total, used, free = sp
        lines.append(f"115 容量：已用 {format_size(used)} / {format_size(total)}"
                     f"（余 {format_size(free)}）")
    counts = await asyncio.to_thread(tasks_count)
    if counts and (counts["upload"] or counts["copy"]):
        lines.append(f"CD2 任务：⬆️上传 {counts['upload']} | 复制 {counts['copy']}（/cd2tasks 看明细）")
    lines.append("说明：本地文件静置 ≥10 分钟才对账（刚完成的还在备份队列）")
    return "\n".join(lines)


def restart_backup_walkthrough(source="/V1/downloads"):
    """重启备份遍历（自愈：CD2 卡在扫描时让任务重新走一遍）。返回是否成功。"""
    from google.protobuf import wrappers_pb2
    stub, md = _md()
    try:
        stub.BackupRestartWalkingThrough(
            wrappers_pb2.StringValue(value=source), metadata=md, timeout=20)
        logger.info(f"_cd2 已重启备份遍历：{source}")
        return True
    except Exception as e:
        logger.warning(f"_cd2 重启备份遍历失败：{e}")
        return False


def upload_files_summary(limit=10):
    """上传任务摘要（正在进行/排队，含进度）。

    返回 (total, [ {dest, name, pct, done, size, status} ])；失败 (None, [])。
    """
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    try:
        resp = stub.GetUploadFileList(
            pb.GetUploadFileListRequest(getAll=True), metadata=md, timeout=30)
    except Exception as e:
        logger.warning(f"_cd2 上传列表查询失败：{e}")
        return None, []
    files = []
    for f in resp.uploadFiles if hasattr(resp, "uploadFiles") else []:
        if f.status in ("Finish", "Skipped", "Cancelled", "Ignored"):
            continue   # 只看在途/失败
        total = f.size or 0
        done = f.transferedBytes or 0
        pct = min(int(done * 100 / total), 100) if total else 0
        files.append({
            "dest": (f.destPath or "")[:80],
            "name": (f.key or "").rsplit("/", 1)[-1][:60],
            "pct": pct, "done": done, "size": total,
            "status": f.status,
        })
    # 排序：失败/错误优先，其次进行中
    # 失败优先展示，其次按进度倒序
    files.sort(key=lambda x: (not ("Error" in x["status"]
                                   or "Fatal" in x["status"]), -x["pct"]))
    return len(files), files[:limit]


def tasks_count():
    """全任务计数（download/upload/copy）；失败 None。"""
    from google.protobuf import empty_pb2
    stub, md = _md()
    try:
        c = stub.GetAllTasksCount(empty_pb2.Empty(), metadata=md, timeout=20)
        return {"download": c.downloadCount, "upload": c.uploadCount,
                "copy": c.copyTaskCount}
    except Exception as e:
        logger.warning(f"_cd2 任务计数查询失败：{e}")
        return None


def add_offline_download(urls, to_folder="/115open/云下载"):
    """离线下载：磁力/ED2K/HTTP 直链（\n 分隔）丢给 CD2 下到网盘目录。"""
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    try:
        r = stub.AddOfflineFiles(
            pb.AddOfflineFileRequest(urls=urls,
                                      toFolder=_grpc_path(to_folder)),
            metadata=md, timeout=30)
        return r.success, (r.errorMessage or "")[:120]
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


# ============================================================
# 115 全盘查重（2026-10-23，/115dup）
# ============================================================
# CloudDriveFile.fileHashes 的键是 uint32 算法号：2 = SHA1（实测 115 文件
# 值为 40 位大写十六进制；115 开放平台 API 2026-08-09 起暂停，这条路只
# 依赖本机 CD2，不新增账号风险面）
HASH_KEY_SHA1 = 2


def scan_remote(root="/115open", progress=None, deadline_s=None):
    """递归遍历远端目录树，返回 (files, stats)。

    files: [(full_path, size, sha1, write_time_s)]——sha1 为大写十六进制，
    无哈希/空文件为 ""；write_time 缺失为 0
    stats: {dirs, files, no_hash, errors: [(path, msg)], aborted, elapsed_s}

    **不读文件内容**：SHA1 是 115 服务端算好的（秒传基础），GetSubFiles
    列表直接带出——热缓存下全盘是本地操作，冷目录由 CD2 内部限速拉取。
    单目录失败记 error 继续走（不因一个坏目录放弃全盘）。
    progress(stats) 每列完一个目录回调一次（命令层报进度用）。
    deadline_s 软超时：列完当前目录即停并置 stats["aborted"]=True——
    宁可半份明确的结果，也不要无限挂着。
    """
    import time as _time
    from collections import deque
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    started = _time.monotonic()
    stats = {"dirs": 0, "files": 0, "no_hash": 0, "errors": [],
             "errors_total": 0, "empty_dirs": [], "aborted": False,
             "elapsed_s": 0.0}
    out = []
    queue = deque([_grpc_path(root).rstrip("/") or "/"])
    while queue:
        dir_path = queue.popleft()
        aborted_mid = False
        try:
            entries = []
            stream = stub.GetSubFiles(
                pb.ListSubFileRequest(path=_grpc_path(dir_path)),
                metadata=md, timeout=120)
            for reply in stream:
                entries.extend(reply.subFiles)
                # 软时限的流内检查（2026-10-24 实测教训）：时限只在目录间
                # 检查时，巨目录冷缓存的流式列举可以无限拖（每页<120s 就
                # 不超时），全盘查重卡死 34 分钟零进度。页粒度判停：cancel
                # 流、弃本目录已收条目（半份目录数据会污染判重口径）。
                if deadline_s and _time.monotonic() - started > deadline_s:
                    try:
                        stream.cancel()
                    except Exception:
                        pass   # 假流/已结束流没有 cancel——break 即弃用
                    stats["errors_total"] += 1
                    stats["errors"].append(
                        (dir_path, "时限到，该目录整目录未计（下次重扫）"))
                    stats["aborted"] = True
                    aborted_mid = True
                    break
        except Exception as e:
            msg = f"{type(e).__name__}: {e}"
            logger.warning(f"_cd2 列目录失败 {dir_path}：{msg}")
            stats["errors_total"] += 1   # 全量计数；errors 列表只留样本
            if len(stats["errors"]) < 50:
                stats["errors"].append((dir_path, msg[:120]))
            stats["dirs"] += 1
            continue
        if aborted_mid:
            break
        if not entries:
            stats["empty_dirs"].append(dir_path)
        for f in entries:
            if f.isDirectory:
                full = f.fullPathName or (dir_path + "/" + f.name)
                queue.append(full)
                continue
            full = f.fullPathName or (dir_path + "/" + f.name)
            hashes = getattr(f, "fileHashes", None)
            sha1 = ""
            if hashes is not None:
                sha1 = str(hashes.get(HASH_KEY_SHA1) or "").upper()
            wtime = int(getattr(f.writeTime, "seconds", 0) or 0)
            if not sha1:
                stats["no_hash"] += 1
            out.append((full, int(f.size), sha1, wtime))
        stats["dirs"] += 1
        stats["files"] = len(out)
        stats["elapsed_s"] = round(_time.monotonic() - started, 1)
        if progress is not None:
            try:
                progress(stats)
            except Exception:
                pass   # 进度回调绝不影响扫描本身
        if deadline_s and _time.monotonic() - started > deadline_s:
            stats["aborted"] = True
            break
    stats["elapsed_s"] = round(_time.monotonic() - started, 1)
    return out, stats


def delete_remotes(paths):
    """逐个删除远端文件（**回收站**，可恢复；不是永久删）。

    返回 [(path, ok, err)]。逐条而非 DeleteFiles 批量：批量接口失败时
    不指明具体哪个文件失败，逐条能把失败精确到文件（一组通常就 2-3 个）。
    """
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    out = []
    for p in paths:
        try:
            r = stub.DeleteFile(pb.FileRequest(path=_grpc_path(p)),
                                metadata=md, timeout=60)
            ok = bool(r.success)
            err = "" if ok else (r.errorMessage or "未知错误")[:120]
        except Exception as e:
            ok, err = False, f"{type(e).__name__}: {e}"[:120]
        if not ok:
            logger.warning(f"_cd2 删除远端失败 {p}：{err}")
        out.append((p, ok, err))
    return out


def upload_to_115(local_paths, target_dir, verify_tries=5, verify_gap_s=3.0,
                  upload_wait_tries=3, upload_wait_gap_s=2.0,
                  name_prefix=None):
    """本地文件批量写 CD2 挂载（=上传 115）→ gRPC 尺寸对账 → 等上传任务清空。

    dup_scan.export_report 与 ops_report 共用的导出尾段（extract_worker
    解压回传同款「写挂载 + 对账」思路的小文件版）。返回 (ok, note)：
    任何一步失败即停，note 说明原因；已写挂载但未对账通过也算失败
    （note 提示稍后自查，CD2 后台大概率仍在传）。
    name_prefix：上传任务清空判定的文件名前缀（默认取首个文件名）。
    """
    import time as _time
    from .extract_worker import mount_of
    paths = [str(p) for p in local_paths if os.path.exists(str(p))]
    if not paths:
        return False, "没有可上传的本地文件"
    mount_dir = mount_of(str(target_dir))
    if mount_dir is None:
        return False, f"目标目录不在 /115open/ 下：{target_dir}"
    try:
        os.makedirs(mount_dir, exist_ok=True)
        for lp in paths:
            with open(lp, "rb") as src, \
                    open(os.path.join(mount_dir, os.path.basename(lp)),
                         "wb") as dst:
                dst.write(src.read())
    except OSError as e:
        return False, f"挂载写入失败（CD2/挂载不可用？）：{e}"
    for lp in paths:
        remote = f"{str(target_dir).rstrip('/')}/{os.path.basename(lp)}"
        ok_size = False
        for _ in range(verify_tries):
            f = find_remote(remote)
            if f is not None and int(f.size) == os.path.getsize(lp):
                ok_size = True
                break
            _time.sleep(verify_gap_s)
        if not ok_size:
            return False, (f"已写挂载但 gRPC 对账未见 {remote}"
                           "——CD2 可能在传，稍后自查")
    # CD2 后台上传任务清空（KB 级秒传，通常第一轮就过；超时不算失败）
    prefix = name_prefix or os.path.basename(paths[0])
    for _ in range(upload_wait_tries):
        _total, uploading = upload_files_summary(50)
        if not any(str(u.get("name", "")).startswith(str(prefix))
                   for u in uploading):
            break
        _time.sleep(upload_wait_gap_s)
    return True, ""


def move_remote(path, dest_dir, expected_size=None):
    """移动单个远端文件到 dest_dir。**防丢失三保险**：
    ① ConflictPolicy=Rename（同名冲突时 CD2 自动改名保留双方，绝不
    Overwrite——proto 默认值就是 Overwrite，必须显式覆盖）；
    ② 事后校验：新路径存在且尺寸一致（给了 expected_size 时）；
    ③ 反丢失断言：新旧路径都不存在 = 硬错误（文件失踪，立即上报）。
    返回 (ok, msg)。"""
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    src = str(path).rstrip("/")
    dest = str(dest_dir).rstrip("/")
    new_path = f"{dest}/{src.rsplit('/', 1)[-1]}"
    try:
        r = stub.MoveFile(
            pb.MoveFileRequest(theFilePaths=[_grpc_path(src)],
                               destPath=_grpc_path(dest),
                               conflictPolicy=1,   # Rename：冲突保双方
                               moveAcrossClouds=False,
                               handleConflictRecursively=True),
            metadata=md, timeout=120)
        if not r.success:
            return False, (r.errorMessage or "移动失败")[:120]
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"[:120]
    # 事后校验（移动是元数据操作，立即可见）
    f_new = find_remote(new_path)
    if f_new is None:
        if find_remote(src) is not None:
            return False, "移动后新路径不可见（旧路径仍在，未丢失，请重试）"
        return False, "⚠️ 新旧路径都不存在——文件可能失踪，请立即核查！"
    if expected_size is not None and int(f_new.size) != int(expected_size):
        return False, (f"移动后尺寸不符（新 {f_new.size} ≠ 期望 "
                       f"{expected_size}）——请核查")
    return True, ""


def rename_remote(path, new_name, expected_size=None):
    """重命名单个远端文件。防丢失：先预检目标名不存在（RenameFile 无冲突
    策略参数，同名行为未知——绝不冒险），事后校验新路径存在且旧路径消失。
    返回 (ok, msg)。"""
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    src = str(path).rstrip("/")
    name = str(new_name).strip()
    if not name or "/" in name or name in (".", ".."):
        return False, f"非法新文件名：{new_name!r}"
    directory = src.rsplit("/", 1)[0]
    new_path = f"{directory}/{name}"
    if find_remote(new_path) is not None:
        return False, f"目标名已存在：{new_path}（跳过防覆盖）"
    try:
        r = stub.RenameFile(pb.RenameFileRequest(
                                theFilePath=_grpc_path(src), newName=name),
                            metadata=md, timeout=60)
        if not r.success:
            return False, (r.errorMessage or "重命名失败")[:120]
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"[:120]
    f_new = find_remote(new_path)
    if f_new is None:
        return False, ("⚠️ 重命名后新路径不可见"
                       + ("（旧路径仍在）" if find_remote(src) is not None
                          else "，旧路径也消失——请立即核查！"))
    if expected_size is not None and int(f_new.size) != int(expected_size):
        return False, f"重命名后尺寸不符（{f_new.size} ≠ {expected_size})"
    return True, ""


def read_remote_text(path, timeout=5.0):
    """读远端文本文件（经挂载；utf-8-sig → utf-8 → gbk 三路兜底——
    Excel 存 CSV 的编码坑）。返回文本或 None。

    FUSE 冻结时 open/read 都会无限卡死线程（v13 实测），to_thread 又
    不可取消——open+read **整体**放进 future 限时执行；超时后
    shutdown(wait=False) 弃线程返回 None。绝不能用 with 块：
    Executor.__exit__ 是 shutdown(wait=True)，会等卡死线程结束，
    等于没有超时（2026-10-25 评审实测抓出）。被弃线程在挂载恢复后
    自行退出；若一直冻着，进程退出由 run.sh 的 30s 强杀兜底。"""
    from .extract_worker import mount_of
    mp = mount_of(str(path))
    if mp is None or not os.path.exists(mp):
        return None
    import concurrent.futures

    def _read_all():
        with open(mp, "rb") as f:
            return f.read()

    ex = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        raw = ex.submit(_read_all).result(float(timeout))
    except concurrent.futures.TimeoutError:
        logger.warning(f"_cd2 挂载读取超时（可能冻结）：{path}")
        return None
    finally:
        ex.shutdown(wait=False)
    for enc in ("utf-8-sig", "utf-8", "gbk"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def list_dir_index(remote_dir):
    """列一个远端目录 → {文件名: (size, sha1大写)}；失败返回 None。

    ops_apply 批量执行用：一次目录列表替代 N 次逐文件 find_remote
    （后者每次都可能触发 CD2 的父目录回源刷新——实测单行分钟级）。
    """
    from .cd2_proto import clouddrive_pb2 as pb
    stub, md = _md()
    try:
        entries = []
        for reply in stub.GetSubFiles(
                pb.ListSubFileRequest(path=_grpc_path(str(remote_dir))),
                metadata=md, timeout=120):
            entries.extend(reply.subFiles)
    except Exception as e:
        logger.warning(f"_cd2 目录索引失败 {remote_dir}：{type(e).__name__}: {e}")
        return None
    out = {}
    for f in entries:
        if f.isDirectory:
            continue
        hashes = getattr(f, "fileHashes", None)
        sha1 = ""
        if hashes is not None:
            sha1 = str(hashes.get(HASH_KEY_SHA1) or "").upper()
        out[f.name] = (int(f.size), sha1)
    return out


def space_text():
    """/paw status 附加行：115 容量（无令牌/不可用返回空串）。"""
    try:
        sp = get_space_info()
    except RuntimeError:
        return ""
    if not sp:
        return ""
    from .naming import format_size
    total, used, free = sp
    return (f"☁ 115 网盘：已用 {format_size(used)} / "
            f"{format_size(total)}（余 {format_size(free)}）")
