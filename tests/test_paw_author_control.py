"""作者级暂停 / 取消排队（2026-12-17）。

- 暂停作者：不再领取其 PENDING 帖、回填轮巡跳过；恢复后继续；
- 取消排队：把某作者 PENDING 帖标 CANCELLED（误扫后清队列）；
- worker 领取时把暂停集合传给 SQL 排除。
"""
import os as _os, sys as _sys  # noqa: E402
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
import conftest as _btn_shim  # noqa: F401,E402
import atexit
import asyncio
import os
import shutil
import tempfile
import unittest
from unittest import mock

_TMP = tempfile.mkdtemp(prefix="tg_userbot_paw_author_test_")
atexit.register(shutil.rmtree, _TMP, ignore_errors=True)
os.environ["TG_SAVE_FOLDER"] = _TMP

from tg_userbot import config  # noqa: E402
from tg_userbot import pawchive  # noqa: E402
from tg_userbot import pawchive_worker  # noqa: E402
from tg_userbot import runtime_db  # noqa: E402


def _post(post_id="1", source_id="x"):
    return {
        "post_id": post_id,
        "title": "T",
        "published": "2026-09-13T04:57:26",
        "post_url": f"https://pawchive.pw/patreon/user/1/post/{post_id}",
        "subdir": f"Pawchive/A/{post_id}",
        "files": [{"url": f"https://file.pawchive.pw/data/{source_id}{post_id}.mp4",
                   "filename": f"{source_id}{post_id}.mp4"}],
        "ext_links": [],
    }


class _DbCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="pawauth_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        self._rt = mock.patch.object(config, "RUNTIME_DIR", self.dir)
        self._rt.start()
        self.addCleanup(self._rt.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def enqueue(self, creator_id, name, ids):
        runtime_db.enqueue_pawchive_posts(
            "patreon", creator_id, name, [_post(i, creator_id) for i in ids])


class ClaimExcludeTest(_DbCase):
    def test_claim_skips_excluded_creator(self):
        self.enqueue("A", "Alpha", ["1", "2"])
        self.enqueue("B", "Beta", ["3"])
        got = runtime_db.claim_next_pawchive_post(now=1000,
                                                  exclude_creator_ids={"A"})
        self.assertEqual(got["creator_id"], "B")
        self.assertIsNone(runtime_db.claim_next_pawchive_post(
            now=1000, exclude_creator_ids={"A"}))

    def test_empty_exclude_claims_normally(self):
        self.enqueue("A", "Alpha", ["1"])
        got = runtime_db.claim_next_pawchive_post(now=1000,
                                                  exclude_creator_ids=set())
        self.assertEqual(got["creator_id"], "A")


class CancelPendingTest(_DbCase):
    def test_cancel_marks_only_target_creator_pending(self):
        self.enqueue("A", "Alpha", ["1", "2"])
        self.enqueue("B", "Beta", ["3"])
        n = runtime_db.cancel_pawchive_pending_posts("A")
        self.assertEqual(n, 2)
        rows = runtime_db.list_pawchive_posts(limit=10)
        by_creator = {}
        for r in rows:
            by_creator.setdefault(r["creator_id"], set()).add(r["status"])
        self.assertEqual(by_creator["A"], {runtime_db.PAW_POST_CANCELLED})
        self.assertEqual(by_creator["B"], {runtime_db.PAW_POST_PENDING})
        # 取消后不会被领取
        got = runtime_db.claim_next_pawchive_post(now=1000)
        self.assertEqual(got["creator_id"], "B")

    def test_cancel_does_not_touch_processing(self):
        self.enqueue("A", "Alpha", ["1"])
        claimed = runtime_db.claim_next_pawchive_post(now=1000)
        self.assertIsNotNone(claimed)
        n = runtime_db.cancel_pawchive_pending_posts("A")
        self.assertEqual(n, 0)


class PauseAuthorTest(_DbCase):
    def setUp(self):
        super().setUp()
        self._list = mock.patch.object(
            pawchive, "list_scanned_creators",
            return_value=[
                {"creator_id": "A", "creator_name": "Alpha", "posts": 2},
                {"creator_id": "B", "creator_name": "Beta", "posts": 1}])
        self._list.start()
        self.addCleanup(self._list.stop)

    def test_pause_and_resume_roundtrip(self):
        out = pawchive.pause_author_reply("Alpha")
        self.assertIn("已暂停", out)
        self.assertIn("A", pawchive.paused_author_ids())
        self.assertIn("Alpha", pawchive.paused_authors_text())
        out2 = pawchive.resume_author_reply("Alpha")
        self.assertIn("已恢复", out2)
        self.assertNotIn("A", pawchive.paused_author_ids())

    def test_pause_by_id_and_unknown(self):
        out = pawchive.pause_author_reply("A")
        self.assertIn("已暂停", out)
        out2 = pawchive.pause_author_reply("不存在的人")
        self.assertIn("❌", out2)

    def test_cancel_queue_reply(self):
        self.enqueue("A", "Alpha", ["1", "2"])
        out = pawchive.cancel_queue_reply("Alpha")
        self.assertIn("2", out)
        rows = runtime_db.list_pawchive_posts(limit=10)
        self.assertTrue(all(r["status"] == runtime_db.PAW_POST_CANCELLED
                            for r in rows if r["creator_id"] == "A"))

    def test_parse_new_subcommands(self):
        self.assertEqual(pawchive.parse_paw_command("/paw pause_author Alpha"),
                         ("pause_author", "Alpha"))
        self.assertEqual(pawchive.parse_paw_command("/paw resume_author A"),
                         ("resume_author", "A"))
        self.assertEqual(pawchive.parse_paw_command("/paw cancel_queue Alpha"),
                         ("cancel_queue", "Alpha"))
        self.assertEqual(pawchive.parse_paw_command("/paw paused"),
                         ("paused", None))


class BackfillSkipPausedTest(_DbCase):
    def test_backfill_round_skips_paused_author_and_advances_cursor(self):
        creators = [
            {"creator_id": "A", "creator_name": "Alpha", "posts": 2},
            {"creator_id": "B", "creator_name": "Beta", "posts": 1},
            {"creator_id": "C", "creator_name": "Gamma", "posts": 1},
        ]
        calls = []

        async def fake_backfill(name, months=None):
            calls.append(name)
            return f"已回填 {name}"

        async def no_sleep(_):
            return None

        with mock.patch.object(pawchive, "list_scanned_creators",
                               return_value=creators), \
                mock.patch.object(pawchive, "paused_author_ids",
                                  return_value={"A"}), \
                mock.patch.object(pawchive, "backfill_author",
                                  side_effect=fake_backfill), \
                mock.patch.object(pawchive, "PAWB_MAX_AUTHORS_PER_ROUND", 2), \
                mock.patch.object(pawchive.asyncio, "sleep", new=no_sleep):
            done, text, next_cursor = asyncio.run(pawchive.backfill_round(0))
        self.assertEqual(done, 2)
        self.assertNotIn("Alpha", " ".join(calls))
        self.assertEqual(len(calls), 2)
        # 游标越过 3 个（2 个跑 + 1 个跳过）→ 回绕到 0
        self.assertEqual(next_cursor, 0)


class WorkerClaimExcludeTest(unittest.TestCase):
    def test_claim_next_post_passes_paused_ids(self):
        fake_post = {"id": 1, "creator_id": "A"}
        with mock.patch.object(pawchive, "paused_author_ids",
                               return_value={"A"}), \
                mock.patch.object(runtime_db, "claim_next_pawchive_post",
                                  return_value=fake_post) as claim, \
                mock.patch.object(pawchive_worker, "_PAUSED", False):
            got = pawchive_worker.claim_next_post()
        self.assertEqual(got, fake_post)
        self.assertEqual(claim.call_args.kwargs.get("exclude_creator_ids"),
                         {"A"})


if __name__ == "__main__":
    unittest.main()
