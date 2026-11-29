"""主客户端保活心跳的隧道半死踢醒测试（2026-11-28 全天事故）。

场景：代理进程活着但上游死透——TCP 连接看似还在，Telethon 收包无读
超时，run_until_disconnected 永不返回，_main_serve 醒不来，bot 静默
直到人工重启（实测 3.5h）。此前的 ping 失败被静默吞掉、从不计数，
「落后四轮断开」要求 ping 成功才能检测落后，僵尸模式永远走不到。
修复：连续 ping 失败计数，到阈值强制 disconnect 踢醒重连守护。

    .venv/bin/python -m unittest tests.test_ping_zombie_kick -v
"""
import asyncio
import itertools
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import conftest as _btn_shim  # noqa: F401,E402

_TMP = tempfile.mkdtemp(prefix="tg_userbot_ping_kick_test_")
os.environ.setdefault("TG_SAVE_FOLDER", _TMP)

from tg_userbot import app, config, state  # noqa: E402


class PingZombieKickTest(unittest.IsolatedAsyncioTestCase):
    """连续 ping 失败到阈值 → 强制 disconnect 踢醒 _main_serve。"""

    def _make_client(self, ping_ok=False):
        """is_connected=True 的假客户端；_ping_caller 按开关成功/失败。"""
        client = mock.MagicMock()
        client.is_connected.return_value = True
        client.disconnect = mock.AsyncMock()
        old = state.client
        state.client = client
        self.addCleanup(setattr, state, "client", old)
        self._ping = self._always_fail
        return client

    async def _always_fail(self, client_):
        raise TimeoutError("tunnel dead")

    async def _drive(self, client, min_ping_calls, expect_kicks=0):
        """跑到 ping 轮数达标或踢次数达标即取消，返回 disconnect 次数。

        立即取消（不留宽限窗）——宽限期内 0.005s/轮会再踢几次污染断言。"""
        counter = {"ping": 0}

        async def counting_ping(client_):
            counter["ping"] += 1
            return await self._ping(client_)

        with mock.patch.object(app, "_ping_caller",
                               side_effect=counting_ping), \
                mock.patch.object(app, "KEEPALIVE_PING_SECONDS", 0.005), \
                mock.patch.object(config, "KEEPALIVE_PING_FAIL_KICK_ROUNDS",
                                  4):
            task = asyncio.create_task(app._keepalive_ping_loop())
            deadline = asyncio.get_event_loop().time() + 8.0
            while asyncio.get_event_loop().time() < deadline:
                if counter["ping"] >= min_ping_calls:
                    break
                if client.disconnect.call_count >= expect_kicks:
                    break
                await asyncio.sleep(0.02)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            return client.disconnect.call_count

    async def test_four_failures_kick_disconnect(self):
        client = self._make_client()
        kicks = await self._drive(client, 4, expect_kicks=1)
        self.assertEqual(kicks, 1, "第 4 轮连续失败应踢一次 disconnect")

    async def test_transient_failure_does_not_kick(self):
        """失败一次就成功（抖动）→ 不踢。"""
        client = self._make_client()
        flapped = [False]

        async def _ping(client_):
            if not flapped[0]:
                flapped[0] = True
                raise TimeoutError("blip")
            return mock.MagicMock(pts=0)

        self._ping = _ping
        with mock.patch.object(app, "_heal_update_gap",
                               new=mock.AsyncMock(return_value=0)):
            kicks = await self._drive(client, 6)
        self.assertEqual(kicks, 0, "单次抖动不得踢（防误断好连接）")

    async def test_success_resets_counter(self):
        """失败 3 轮 → 成功 → 再失败 3 轮：都不踢（计数被成功清零）。"""
        client = self._make_client()
        import itertools as _it
        pattern = itertools.cycle(
            [TimeoutError("x")] * 3 + [mock.MagicMock(pts=0)])

        async def _ping(client_):
            try:
                r = next(pattern)
            except StopIteration:
                return mock.MagicMock(pts=0)   # 模式耗尽后一直成功
            if isinstance(r, Exception):
                raise r
            return r

        self._ping = _ping
        with mock.patch.object(app, "_heal_update_gap",
                               new=mock.AsyncMock(return_value=0)):
            kicks = await self._drive(client, 9)
        self.assertEqual(kicks, 0, "计数被成功清零后不踢")

    async def test_disconnected_state_resets_counter(self):
        """掉线已交给 _main_serve 时计数清零（不叠加踢已断的连接）。"""
        client = self._make_client()
        client.is_connected.side_effect = itertools.chain(
            [True, False, False, False, True], itertools.repeat(True))
        self._ping = self._always_fail
        kicks = await self._drive(client, 4)
        self.assertEqual(kicks, 0,
                         "掉线轮次清零计数——掉线后重新数满 4 轮才踢")


if __name__ == "__main__":
    unittest.main()
