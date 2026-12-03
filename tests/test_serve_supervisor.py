"""主客户端守护看门狗回归（2026-12-04 事故）。

_main_serve 因网络层取消静默死亡后，进程还活着但主客户端断连 3 小时
无人重连（bot 全程无响应）。看门狗必须：非停服时重启、停服时退出。
"""
import asyncio
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import conftest as _btn_shim  # noqa: F401,E402

from tg_userbot import app, state  # noqa: E402


class _Ev:
    def __init__(self, set_=False):
        self._s = set_

    def is_set(self):
        return self._s


class ServeSupervisorTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._old = getattr(state, "STOP_EVENT", None)
        self.addCleanup(setattr, state, "STOP_EVENT", self._old)

    def test_stopping_helper(self):
        state.STOP_EVENT = _Ev(False)
        self.assertFalse(app._stopping())
        state.STOP_EVENT = _Ev(True)
        self.assertTrue(app._stopping())

    async def test_restarts_after_unexpected_exit(self):
        calls = []
        never = asyncio.Event()

        async def fake_serve():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("boom")      # 第一次异常退出
            await never.wait()                  # 第二次长期在线

        state.STOP_EVENT = _Ev(False)
        with mock.patch.object(app, "_main_serve", new=fake_serve), \
             mock.patch.object(app, "SERVE_RECONNECT_BASE_DELAY", 0.01):
            task = asyncio.create_task(app._serve_supervisor())
            for _ in range(200):
                if len(calls) >= 2:
                    break
                await asyncio.sleep(0.01)
            self.assertGreaterEqual(len(calls), 2,
                                    "守护退出后必须被看门狗重启")
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_stops_when_shutdown(self):
        """停服时子任务的取消不再被当成「意外死亡」重启，看门狗退出。"""
        async def fake_serve():
            raise asyncio.CancelledError()

        state.STOP_EVENT = _Ev(True)
        with mock.patch.object(app, "_main_serve", new=fake_serve), \
             mock.patch.object(app, "SERVE_RECONNECT_BASE_DELAY", 0.01):
            task = asyncio.create_task(app._serve_supervisor())
            with self.assertRaises(app.ChildCancelledError):
                await asyncio.wait_for(task, timeout=2)


if __name__ == "__main__":
    unittest.main()
