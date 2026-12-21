"""作者级暂停 / 取消排队 / 移出扫描（2026-12-17、2026-12-20）。

- 暂停作者：不再领取其 PENDING 帖、回填轮巡跳过；恢复后继续；
- 取消排队：把某作者 PENDING 帖标 CANCELLED（误扫后清队列）；
- 移出扫描：作者从扫描名单消失、轮巡跳过，帖子与排队下载不动；重新
  扫描即加回；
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
from tg_userbot import state  # noqa: E402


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


class RemoveScannedAuthorTest(_DbCase):
    """移出扫描（2026-12-20 owner：「删」= 以后不再扫描该作者，不删数据；
    「增」= 扫描他，自动回到名单）。

    真库 + 真名单文件（RUNTIME_DIR 已指到临时目录），不 mock 列表——
    列表、轮巡、计划文本必须同时看不到被移出的作者。
    """

    def setUp(self):
        super().setUp()
        self.enqueue("A", "Alpha", ["1", "2"])
        self.enqueue("B", "Beta", ["3"])
        self.enqueue("C", "Gamma", ["4"])
        self._saved_running = state.PAW_SCAN_RUNNING
        state.PAW_SCAN_RUNNING = None

    def tearDown(self):
        state.PAW_SCAN_RUNNING = self._saved_running
        super().tearDown()

    def _ids(self):
        return [c["creator_id"] for c in pawchive.list_scanned_creators()]

    def test_removed_author_leaves_list_and_stays_removed(self):
        out = pawchive.remove_scanned_author_reply("Beta")
        self.assertIn("已移出扫描", out)
        self.assertIn("Beta", out)
        self.assertEqual(self._ids(), ["A", "C"])
        self.assertEqual(pawchive.removed_author_ids(), {"B"},
                         "名单落盘：重启后仍然移出")
        self.assertEqual(pawchive.removed_authors_view(),
                         [{"id": "B", "name": "Beta"}])

    def test_accepts_name_hash_id_and_pure_id(self):
        # 站点创作者 id 是纯数字——「名字#id」语法只认数字 id
        self.enqueue("1001", "Delta", ["5"])
        self.enqueue("1002", "Epsilon", ["6"])
        self.assertIn("已移出扫描",
                      pawchive.remove_scanned_author_reply("Epsilon#1002"))
        self.assertIn("已移出扫描",
                      pawchive.remove_scanned_author_reply("1001"))
        self.assertNotIn("1001", self._ids())
        self.assertNotIn("1002", self._ids())
        self.assertEqual(len(self._ids()), 3)

    def test_unknown_author_and_empty_usage(self):
        self.assertIn("❌", pawchive.remove_scanned_author_reply("不存在的人"))
        self.assertIn("用法", pawchive.remove_scanned_author_reply(""))
        self.assertEqual(len(self._ids()), 3)

    def test_keeps_posts_and_queue_downloadable(self):
        """移出只管扫描：帖子记录一条不动，排队帖照常被 worker 领取。"""
        pawchive.remove_scanned_author_reply("Alpha")
        self.assertNotIn("A", pawchive.paused_author_ids(),
                         "移出 ≠ 暂停：不得拦住他排队帖的下载")
        got = runtime_db.claim_next_pawchive_post(
            now=1000, exclude_creator_ids=pawchive.paused_author_ids())
        self.assertEqual(got["creator_id"], "A")
        self.assertEqual(len(runtime_db.list_pawchive_posts(limit=100)), 4)

    def test_removing_lifts_pause(self):
        """移出时顺手解暂停——否则以后加回来会被一条看不见的暂停记录拦住。"""
        pawchive.pause_author_reply("Alpha")
        pawchive.remove_scanned_author_reply("Alpha")
        self.assertNotIn("A", pawchive.paused_author_ids())

    def test_overview_and_schedule_skip_removed_author(self):
        pawchive.remove_scanned_author_reply("Beta")
        hist = os.path.join(self.dir, "h.jsonl")      # 不存在 = 无历史
        with mock.patch.object(pawchive, "PAWB_HISTORY_FILE", hist), \
                mock.patch.object(pawchive, "_load_pawb_state",
                                  return_value={"cursor": 0}), \
                mock.patch.object(pawchive, "_load_author_last",
                                  return_value={}):
            ov = pawchive.backfill_status_overview()
            text = pawchive.backfill_schedule_text()
        self.assertEqual([a["id"] for a in ov["authors"]], ["A", "C"])
        self.assertEqual(ov["current"]["total_creators"], 2)
        self.assertEqual([n["name"] for n in ov["next_batch"]],
                         ["Alpha", "Gamma"])
        self.assertEqual(ov["removed"], [{"id": "B", "name": "Beta"}])
        self.assertNotIn("Beta", text)

    def test_backfill_round_never_visits_removed_author(self):
        pawchive.remove_scanned_author_reply("Beta")
        calls = []

        async def fake_backfill(name, months=None):
            calls.append(name)
            return f"已回填 {name}"

        async def no_sleep(_):
            return None

        with mock.patch.object(pawchive, "backfill_author",
                               side_effect=fake_backfill), \
                mock.patch.object(pawchive, "PAWB_MAX_AUTHORS_PER_ROUND", 3), \
                mock.patch.object(pawchive.asyncio, "sleep", new=no_sleep):
            asyncio.run(pawchive.backfill_round(0))
        self.assertNotIn("Beta", calls)

    def test_scan_start_brings_removed_author_back(self):
        """重新扫描（/paw_plan，TG 里发也算）= 加回名单。"""
        pawchive.remove_scanned_author_reply("Beta")
        self.assertEqual(self._ids(), ["A", "C"])
        seen = []

        async def fake_scan(creator, scope, since):
            seen.append(creator["id"])

        async def go():
            await pawchive.start_scan(
                {"id": "B", "name": "Beta", "service": "patreon"})
            await asyncio.sleep(0)

        with mock.patch.object(pawchive, "_scan_and_notify", new=fake_scan):
            asyncio.run(go())
        self.assertEqual(seen, ["B"])
        self.assertEqual(self._ids(), ["A", "B", "C"])
        self.assertEqual(pawchive.removed_author_ids(), set())

    def test_scan_of_other_author_keeps_removed_list(self):
        pawchive.remove_scanned_author_reply("Beta")

        async def fake_scan(creator, scope, since):
            return None

        async def go():
            await pawchive.start_scan(
                {"id": "Z", "name": "New", "service": "patreon"})
            await asyncio.sleep(0)

        with mock.patch.object(pawchive, "_scan_and_notify", new=fake_scan):
            asyncio.run(go())
        self.assertEqual(pawchive.removed_author_ids(), {"B"})

    def test_parse_remove_author_subcommand(self):
        self.assertEqual(
            pawchive.parse_paw_command("/paw remove_author Beta#B"),
            ("remove_author", "Beta#B"))
        self.assertEqual(pawchive.parse_paw_command("/paw_remove_author B"),
                         ("remove_author", "B"))


class PerAuthorInflightCapTest(_DbCase):
    """单作者在途上限（2026-12-20 owner：总量 8 个在途名额时，单个作者最多
    占 3 个，其余留给别的作者）。

    领取顺序仍是按 id 先来后到，只多一条规则：触顶的作者先让位——别的
    作者有帖可领时，下一个名额给别的作者；别的作者无帖可领时，闲置名额
    借回给触顶作者（不浪费带宽）。在途数按 _INFLIGHT 里的帖子 id 现查，
    不另记平行账本（2026-09-18 漏清一处 _INFLIGHT 就是并发槽死锁）。
    """

    def setUp(self):
        super().setUp()
        for target, attr, value in (
                (config, "PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR", 3),
                (pawchive_worker, "_PAUSED", False)):
            p = mock.patch.object(target, attr, value)
            p.start()
            self.addCleanup(p.stop)
        pawchive_worker._INFLIGHT.clear()
        self.addCleanup(pawchive_worker._INFLIGHT.clear)

    def _claim(self, n):
        return [pawchive_worker.claim_next_post() for _ in range(n)]

    @staticmethod
    def _creators(posts):
        return [p["creator_id"] for p in posts if p is not None]

    @staticmethod
    def _ten(prefix=""):
        return [f"{prefix}{i}" for i in range(1, 11)]

    def test_inflight_rows_by_creator(self):
        self.enqueue("A", "Alpha", ["1", "2", "3"])
        self.enqueue("B", "Beta", ["4", "5"])
        a1 = runtime_db.find_pawchive_posts_by_post_id("1")[0]["id"]
        a3 = runtime_db.find_pawchive_posts_by_post_id("3")[0]["id"]
        b4 = runtime_db.find_pawchive_posts_by_post_id("4")[0]["id"]
        # 多的在前；带作者名（面板「下载名额」行要显示名字）
        self.assertEqual(runtime_db.pawchive_inflight_by_creator(
            [b4, a3, a1]),
            [{"creator_id": "A", "creator_name": "Alpha", "n": 2},
             {"creator_id": "B", "creator_name": "Beta", "n": 1}])
        self.assertEqual(runtime_db.pawchive_inflight_by_creator([]), [])
        self.assertEqual(
            runtime_db.pawchive_inflight_by_creator([99999999]), [])

    def test_worker_inflight_by_author(self):
        self.enqueue("A", "Alpha", self._ten())
        self.enqueue("B", "Beta", ["b1"])
        self._claim(4)                       # A×3（上限）+ B×1
        self.assertEqual(pawchive_worker.inflight_by_author(),
                         [{"id": "A", "name": "Alpha", "n": 3},
                          {"id": "B", "name": "Beta", "n": 1}])

    def test_overview_reports_slot_usage(self):
        """面板「下载名额」行的数据源：总数/上限/单作者上限 + 按作者明细；
        作者表每行带在途数。"""
        self.enqueue("A", "Alpha", self._ten())
        self.enqueue("B", "Beta", ["b1"])
        self._claim(4)
        hist = os.path.join(self.dir, "h.jsonl")
        with mock.patch.object(pawchive, "PAWB_HISTORY_FILE", hist), \
                mock.patch.object(pawchive, "_load_pawb_state",
                                  return_value={"cursor": 0}), \
                mock.patch.object(pawchive, "_load_author_last",
                                  return_value={}):
            ov = pawchive.backfill_status_overview()
        infl = ov["current"]["inflight"]
        self.assertEqual((infl["total"], infl["max"], infl["cap"]),
                         (4, config.PAWCHIVE_MAX_INFLIGHT_POSTS, 3))
        self.assertEqual(infl["per_author"],
                         [{"id": "A", "name": "Alpha", "n": 3},
                          {"id": "B", "name": "Beta", "n": 1}])
        by = {a["id"]: a for a in ov["authors"]}
        self.assertEqual((by["A"]["inflight"], by["B"]["inflight"]), (3, 1))

    def test_author_yields_slots_after_three(self):
        self.enqueue("A", "Alpha", self._ten())
        self.enqueue("B", "Beta", ["b1", "b2"])
        self.assertEqual(self._creators(self._claim(8)),
                         ["A", "A", "A", "B", "B", "A", "A", "A"])

    def test_borrowed_slots_go_back_to_others_first(self):
        self.enqueue("A", "Alpha", self._ten())
        self.assertEqual(self._creators(self._claim(8)), ["A"] * 8,
                         "没有别的作者时闲置名额全部借给 A")
        self.enqueue("B", "Beta", ["b1", "b2"])
        for row in sorted(pawchive_worker._INFLIGHT)[:2]:
            pawchive_worker.release_inflight(row)        # 两帖下完，腾出名额
        self.assertEqual(self._creators(self._claim(2)), ["B", "B"],
                         "腾出的名额先给等着的 B，而不是继续给 A")

    def test_author_alone_uses_every_slot(self):
        # 总名额由 worker_loop 管；这里验证的是上限规则不会饿死独跑的作者
        self.enqueue("A", "Alpha", self._ten())
        self.assertEqual(self._creators(self._claim(9)), ["A"] * 9)

    def test_two_big_authors_split_then_oldest_borrows(self):
        self.enqueue("A", "Alpha", self._ten())
        self.enqueue("B", "Beta", self._ten("b"))
        self.assertEqual(self._creators(self._claim(8)),
                         ["A", "A", "A", "B", "B", "B", "A", "A"])

    def test_finishing_a_post_lifts_the_cap(self):
        self.enqueue("A", "Alpha", self._ten())
        self.enqueue("B", "Beta", ["b1", "b2"])
        got = self._claim(3)
        pawchive_worker.release_inflight(got[0]["id"])    # 一帖完成，回到 PENDING
        self.assertEqual(self._creators(self._claim(1)), ["A"],
                         "A 在途降到 2，不再触顶 → 按 id 仍先领 A 最老的那帖")

    def test_cap_zero_disables_the_rule(self):
        self.enqueue("A", "Alpha", self._ten())
        self.enqueue("B", "Beta", ["b1"])
        with mock.patch.object(config, "PAWCHIVE_MAX_INFLIGHT_PER_AUTHOR", 0):
            self.assertEqual(self._creators(self._claim(5)), ["A"] * 5)

    def test_counting_failure_does_not_block_claiming(self):
        self.enqueue("A", "Alpha", self._ten())
        self._claim(3)
        with mock.patch.object(
                pawchive_worker, "inflight_by_author",
                side_effect=runtime_db.DbUnavailable("库忙")):
            self.assertEqual(self._creators(self._claim(1)), ["A"])


if __name__ == "__main__":
    unittest.main()
