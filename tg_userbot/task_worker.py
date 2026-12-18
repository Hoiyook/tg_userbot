"""统一串行任务 Worker 框架（2026-10-26 定档，缺陷一修复）。

**背景**：领任务→租约→处理→取消放回→过期恢复的外层协议曾在
extract/wnacg/listener/pawchive/cmdq 各复制一份，细节漂移出两类实测
事故（E43485 停机取消不放回白等 10 分钟；E24388 幽灵任务无人回收）。
本框架把协议收进一处，各 worker 只实现域钩子：

- ``claim()``          领一条任务（runtime_db 域访问器），无任务返回 None
- ``process(task)``    业务处理；**停机取消必须上抛**（框架负责在取消时
                       调 release 放回，再上抛停机）。例外：``request_user_stop``
                       （/xxx stop）引发的取消——process 落 FAILED 终态后
                       **正常返回**，worker 继续消费队列（2026-12-07）
- ``release(task)``    把在途任务放回 PENDING（同步 DB 调用；幂等——
                       process 内部若已放过，这里 rowcount=0 无害）
- ``recover_startup()``启动恢复过期租约（各自 DB 访问器）
- ``extras_start()``   附加常驻循环（如 extract 的目录扫描/租约回收）

框架保证：
1. 主循环永不退出（任何一轮异常吞掉记日志）；
2. 优雅停机取消 process 时**先 release 再上抛**——彻底消灭「app 层
   兜底读不到 task_id」的顺序坑（E43485 根因）；
3. 暂停/停止/空转节奏统一可测。

**纪律**：import 期零副作用；loop 协程由 app 层 create_task 并持强引用。
"""
import asyncio

from .log import logger


class SerialTaskWorker:
    """串行一次一条的 worker 外壳。子类实现钩子后实例化即用。"""

    name = "?"                    # 日志前缀（如 "📖 wnacg"）
    poll_seconds = 5.0            # 空转/暂停轮询间隔（__init__ 可被 config 覆盖）
    idle_sleep = 0.0              # 每完成一条的节流间隔（防风控）
    error_sleep = 10.0            # 轮内异常后的冷却
    recover_seconds = 0.0         # >0：框架自带周期租约回收循环（秒）
    lease_renew_seconds = 120.0   # 在途续租心跳间隔（900s 租约 × 1/3 内）

    def __init__(self):
        self._current = None      # 在途任务（release/状态视图用）
        self._stop = False
        self._extra_tasks = set()   # 附加循环的强引用（§35）
        # 用户停止单条任务（/xxx stop）的三件套：inner_task 是在途的线程
        # 包装任务；_stop_flag 置位时 process 收到的取消是「用户停止」而
        # 非停机；stop_evt 传给线程体，整跑重试环据此退出
        self.inner_task = None
        self._stop_flag = False
        self.stop_evt = None

    # ── 子类钩子 ──────────────────────────────────────────
    def claim(self):
        """领一条任务；无任务返回 None。"""
        raise NotImplementedError

    async def process(self, task):
        """处理一条任务。CancelledError 上抛（框架接管释放）。"""
        raise NotImplementedError

    def release(self, task):
        """把 task 放回 PENDING（幂等）。默认无操作。"""
        return None

    def recover_startup(self):
        """启动恢复过期租约。默认无操作。"""

    def recover_periodic(self):
        """周期恢复过期租约（recover_seconds>0 时由框架调度）。默认无操作。"""

    def renew_lease(self, task):
        """在途任务续租（可选钩子，长任务防租约过期被周期回收误放回）。

        默认无操作；有 DB 租约域的 worker 覆写（DomainWorker / bili）。"""
        return False

    def extras_start(self):
        """附加常驻循环（子类自建 task 并持强引用）。默认无操作。"""

    def paused(self):
        """暂停判定（/xxx stop 类命令）。默认否。"""
        return False

    def startup_banner(self):
        """启动日志行（含限速/租约参数）。"""

    # ── 框架主体 ──────────────────────────────────────────
    def _safe_release(self, task):
        """release 的兜底包装：释放失败只记日志（转租约自愈）。"""
        try:
            return self.release(task)
        except Exception as e:
            logger.warning(
                f"{self.name} 放回 PENDING 失败（转租约自愈）：{e}")
            return None

    async def run(self):
        """常驻主循环：启动恢复 → 附加循环 → 轮询领取处理。"""
        banner = self.startup_banner()
        if banner:
            logger.info(banner)
        try:
            self.recover_startup()
        except Exception as e:
            logger.warning(f"{self.name} 启动租约恢复失败：{e}")
        try:
            self.extras_start()
        except Exception as e:
            logger.warning(f"{self.name} 附加循环启动失败：{e}")
        if self.recover_seconds > 0:
            # 周期租约回收（框架级——asmr 曾只有启动恢复，挂死任务要等
            # 下次进程重启才回 PENDING，E24388 同款幽灵）
            rt = asyncio.ensure_future(self._periodic_recover_loop())
            self._extra_tasks.add(rt)
            rt.add_done_callback(self._extra_tasks.discard)
        while not self._stop:
            try:
                if self.paused():
                    await asyncio.sleep(self.poll_seconds)
                    continue
                task = self.claim()
                if task is None:
                    await asyncio.sleep(self.poll_seconds)
                    continue
                self._current = task
                heartbeat = None
                # 在途续租心跳（2026-12-18）：长任务（B站合集等）跑超
                # 900s 租约时，周期回收会把 PROCESSING 行放回 PENDING。
                # 有续租钩子的 worker 处理期间定时续租；进程崩溃停止
                # 续租，租约自然过期照样能被回收。
                if (self.recover_seconds > 0
                        and type(self).renew_lease
                        is not SerialTaskWorker.renew_lease):
                    heartbeat = asyncio.ensure_future(
                        self._lease_heartbeat(task))
                try:
                    await self.process(task)
                except asyncio.CancelledError:
                    # 优雅停机：先放回（幂等）再上抛——这是本框架存在的
                    # 全部理由（E43485：停机后白等租约+恢复扫描 10 分钟）
                    self._safe_release(task)
                    # 与用户停止撞车时 process 按停机上抛（见
                    # _cancel_is_shutdown）：停止意图作废，别留给下一条
                    self._stop_flag = False
                    logger.info(f"{self.name} 停机取消：已放回待处理")
                    raise
                finally:
                    if heartbeat is not None:
                        heartbeat.cancel()
                    self._current = None
                if self.idle_sleep > 0:
                    await asyncio.sleep(self.idle_sleep)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"{self.name} worker 轮询异常：{e}")
                await asyncio.sleep(self.error_sleep)

    async def _lease_heartbeat(self, task):
        """处理期间定时续租（协程异常不影响任务本身）。"""
        try:
            while True:
                await asyncio.sleep(max(0.01, float(self.lease_renew_seconds)))
                try:
                    self.renew_lease(task)
                except Exception as e:
                    logger.warning(f"{self.name} 在途任务续租失败（忽略）：{e}")
        except asyncio.CancelledError:
            raise

    async def _periodic_recover_loop(self):
        """周期租约回收：过期的在途（挂死/SIGKILL 遗留）回 PENDING。"""
        try:
            while True:
                await asyncio.sleep(self.recover_seconds)
                try:
                    self.recover_periodic()
                except Exception as e:
                    logger.warning(f"{self.name} 周期租约回收失败：{e}")
        except asyncio.CancelledError:
            raise

    def request_stop(self):
        """请求停止（/xxx stop 类命令）。返回是否有在途。"""
        self._stop = True
        return self._current is not None

    def stop_children(self):
        """terminate 在跑的子进程（**不阻塞**）。有外部下载器的站点覆写；
        返回发出信号的进程数。默认无事可做。"""
        return 0

    def request_user_stop(self):
        """/xxx stop：只取消在途这一条，worker 继续消费队列。

        顺序有讲究——先给线程侧停止信号（整跑重试环据此退出：否则子进程
        被杀后线程睡几分钟又把它拉起来），再 terminate 子进程（不阻塞
        事件循环），最后取消包装任务。process 把「_stop_flag 置位下的
        取消」落 FAILED 终态后**正常返回**。

        2026-12-07：此前 stop 只做取消，process 把 CancelledError 原样
        上抛，被框架当成停机 → worker 整个退出，死到下次进程重启；回执里
        的「队列剩 N 条继续自动跑」是假的，子进程还成了孤儿继续下载。
        """
        self._stop_flag = True
        if self.stop_evt is not None:
            self.stop_evt.set()
        self.stop_children()
        if self.inner_task is not None:
            self.inner_task.cancel()

    def _cancel_is_shutdown(self):
        """process 里收到的这次 CancelledError 是不是打给 worker 本身的。

        /xxx stop 取消的是 inner_task，worker 自己的任务没被 cancel
        （``Task.cancelling()==0``）；停机时外层 cancel 的是 worker 任务
        本身（``cancelling()>0``）。两者撞在同一瞬间时按停机处理——用户
        停止少收一次尾无妨，停机取消不能吞：吞了 worker 退不出去，进程
        退不掉 → run.sh 30s 后 SIGKILL（2026-12-07 修 stop 时实测卡死）。
        拿不到 cancelling()（Python < 3.11）一律按停机，保守。"""
        task = asyncio.current_task()
        cancelling = getattr(task, "cancelling", None)
        return True if cancelling is None else cancelling() > 0

    def release_inflight(self):
        """停机兜底：外层（app.py）在协程取消后再调一次。幂等。"""
        if self._current is None:
            return False
        released = self._safe_release(self._current)
        return bool(released)


class DomainWorker(SerialTaskWorker):
    """TaskDomain 域的通用串行 worker 基类（2026-11-05 队列统一）。

    claim/release/recover 全部接 runtime_db.TaskDomain——wnacg/bili 各自
    手写三钩子的形态到此收敛；子类只需 process(task)（业务执行 +
    complete/fail + 通知）与 startup_banner。key_field 是行里业务键的
    列名（bili=url，x/pixiv=target）。"""

    def __init__(self, domain, key_field="target"):
        super().__init__()
        self.domain = domain
        self.key_field = key_field

    def claim(self):
        return self.domain.claim_next()

    def release(self, task):
        return self.domain.release(task[self.key_field])

    def recover_startup(self):
        self.domain.recover_expired()

    def recover_periodic(self):
        # 周期回收（recover_seconds>0 时由框架调度）：硬杀（run.sh 重启超时
        # 30s 即 SIGKILL）遗留的 PROCESSING 行，租约一过期就放回 PENDING，
        # 不必等下次进程重启（2026-12-07）
        self.domain.recover_expired()

    def renew_lease(self, task):
        # 长任务在途续租（2026-12-18）：B站/ X / pixiv 跑超 900s 租约时
        # 避免周期回收把在途 PROCESSING 误放回 PENDING
        return self.domain.renew_lease(task[self.key_field])

    def queue_rows(self, limit=12):
        """队列行（状态文本/看板用）；DB 不可用返回空（不炸状态页）。"""
        try:
            return self.domain.list(limit=limit)
        except Exception:
            return []


def retry_tail(domain, key, outcome, limit=5, retry_cmd="retry"):
    """TaskDomain 任务失败通知的结尾文案（bili/x/pixiv 三处共用）。

    还会重试 → 「——已转自动重试（第 n/limit 次）」；到上限 →
    「——已重试 n 次仍失败，不再自动重试（<retry_cmd> <id> 可重投）」。

    attempts 必须在 domain.fail() **之后**读（fail 内自增）。三个 worker
    此前都先读后写，首次失败显示「第 0/N 次」；到上限的那次还写「已转
    自动重试」（2026-12-05 owner 实测）。outcome 是 fail() 的返回值
    （PENDING=已重投 / FAILED=终态）。"""
    row = domain.get(key) or {}
    n = row.get("attempts", "?")
    if outcome == domain.FAILED:
        return (f"——已重试 {n} 次仍失败，不再自动重试"
                f"（{retry_cmd} {row.get('id', '?')} 可重投）")
    return f"——已转自动重试（第 {n}/{limit} 次）"


async def download_with_watchdog(url, dest, expected=None, check=30.0,
                                 stall=240.0, download_fn=None, label="下载",
                                 executor=None):
    """下载 + .part 增长看门狗（协程侧，兜住同步层一切无超时挂死）。

    download_file_blocking 的读超时/流速看门狗只覆盖「连接已建立后」；
    getaddrinfo/连接建立阶段挂死时线程永远不返回（2026-10-26 生产实测：
    .part 冻结 13 分钟、进程无 CDN socket、零日志）。本包装在协程侧
    监控 .part 文件增长：连续 stall 秒零增长 → 弃线程抛 TimeoutError
    （含 "Timeout" 走瞬时退避，不烧尝试额度）。被弃线程泄漏由进程重启
    兜底（罕见事件）。stall 必须大于 download_fn 内部「重试 sleep+读
    超时×次数+重连」的合法静默窗口（默认 60×3+≈200s → 240s 起步）。
    """
    import os
    if download_fn is None:
        raise ValueError("download_fn required")
    part = dest + ".part"
    loop = asyncio.get_event_loop()
    job = asyncio.ensure_future(
        loop.run_in_executor(executor, download_fn, url, dest, expected))
    last = -1
    stall_acc = 0.0
    while True:
        try:
            return await asyncio.wait_for(asyncio.shield(job),
                                          timeout=check)
        except asyncio.TimeoutError:
            cur = os.path.getsize(part) if os.path.exists(part) else 0
            if cur != last:
                last = cur
                stall_acc = 0.0
            else:
                stall_acc += check
            if stall_acc >= stall:
                job.cancel()   # 尽力通知；线程可能仍挂着——弃之不管
                raise TimeoutError(
                    f"下载无进展超过 {int(stall_acc)}s（.part 停在 "
                    f"{last} 字节，疑似 DNS/连接挂死），弃线程转重试")
        except asyncio.CancelledError:
            job.cancel()
            raise


async def copy_with_watchdog(src, dst, expected=None, check=60.0,
                             stall=900.0, copy_fn=None, label="拷贝",
                             executor=None):
    """挂载拷贝 + 无进展看门狗（extract 实战版泛化，2026-10-26）。

    FUSE 冻结时 read/write 会永久阻塞线程且 to_thread 不可取消——
    实测任务卡同一字节 12 小时。每 check 秒查一次 dst 增长，连续
    stall 秒无增长 → 抛 TimeoutError 走重试（底层线程可能仍阻塞，
    但 worker 不再被拖死）。expected 给定时完成后校验总字节数
    （短读抛 IOError，绝不把残缺副本当成功）。copy_fn(src, dst)。
    executor：专用线程池（与 download_with_watchdog 同参）——默认池被
    pawchive 慢 HTTP 占满时拷贝在队列里排不上，看门狗要陪等满 stall
    才报"冻结"（2026-11-30 实测：25MB 文件下完 4 分钟没开始拷）。
    """
    import os
    if copy_fn is None:
        def _plain(s, d):
            with open(s, "rb") as fi, open(d, "wb") as fo:
                while True:
                    b = fi.read(4 * 1024 * 1024)
                    if not b:
                        break
                    fo.write(b)
        copy_fn = _plain
    if executor is not None:
        copied = asyncio.ensure_future(
            asyncio.get_event_loop().run_in_executor(executor, copy_fn, src, dst))
    else:
        copied = asyncio.ensure_future(asyncio.to_thread(copy_fn, src, dst))
    stall_acc = 0.0
    last = -1
    logged = 0
    result = None
    try:
        while True:
            try:
                result = await asyncio.wait_for(
                    asyncio.shield(copied), timeout=check)
                break
            except asyncio.TimeoutError:
                cur = os.path.getsize(dst) if os.path.exists(dst) else 0
                if cur != last:
                    # 对比「上次已记录」水位：check 内增量常不足大阈值，
                    # 对比上次轮询会永远够不到（进度全程静默）
                    if cur - logged >= 256 * 1024 * 1024:
                        logger.info(
                            f"[{label}] 拷贝进度：{cur} / {expected or '?'}"
                            " 字节")
                        logged = cur
                    last = cur
                    stall_acc = 0.0
                else:
                    stall_acc += check
                if stall_acc >= stall:
                    copied.cancel()   # 尽力通知底层线程（阻塞中则弃）
                    raise TimeoutError(
                        f"拷贝无进度超过 {int(stall_acc)}s（挂载冻结），"
                        "转重试")
    except asyncio.CancelledError:
        copied.cancel()
        raise
    if expected is not None:
        actual = os.path.getsize(dst) if os.path.exists(dst) else -1
        if actual != int(expected):
            raise IOError(
                f"拷贝后尺寸不一致（本地 {actual} ≠ 期望 {expected}）")
    return result
