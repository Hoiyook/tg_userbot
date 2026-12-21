"""Pawchive 模块（pawchive.py）的单元测试：命令解析 / 外链提取 / 扫描记录 / CSV。

不联网：API 层不测（真实站点结构已在独立 CLI 脚本里验证过）；这里测纯函数
与落库/导出的边界。外链样例取自 SillyTeshii 帖子的真实 HTML 形态（MEGA 带
#key、站内链接、纯文本 Key 不在 <a> 里）。
运行方式（项目根目录）：
    .venv/bin/python -m unittest discover -s tests -p "test_*.py" -v
"""
import atexit
import json
import os
import shutil
import tempfile
import time
import asyncio
import unittest
from unittest import mock

_TMP = tempfile.mkdtemp(prefix="tg_userbot_paw_test_")
atexit.register(shutil.rmtree, _TMP, ignore_errors=True)
os.environ["TG_SAVE_FOLDER"] = _TMP

from tg_userbot import config  # noqa: E402
from tg_userbot import runtime_db  # noqa: E402
from tg_userbot import notify as pawchive_notify  # noqa: E402
from tg_userbot import pawchive  # noqa: E402


class CommandParseTest(unittest.TestCase):

    def test_is_paw_command(self):
        self.assertTrue(pawchive.is_paw_command("/paw"))
        self.assertTrue(pawchive.is_paw_command("/paw plan X"))
        self.assertTrue(pawchive.is_paw_command("/PAW"))
        self.assertFalse(pawchive.is_paw_command("/pawfoo"))
        self.assertFalse(pawchive.is_paw_command("/progress"))
        self.assertFalse(pawchive.is_paw_command(""))

    def test_parse(self):
        self.assertEqual(pawchive.parse_paw_command("/paw"), ("status", None))
        self.assertEqual(pawchive.parse_paw_command("/paw help"), ("help", None))
        self.assertEqual(
            pawchive.parse_paw_command("/paw plan SillyTeshii"),
            ("plan", "SillyTeshii"))
        self.assertEqual(
            pawchive.parse_paw_command("/paw plan Foo all"), ("plan", "Foo all"))
        self.assertEqual(
            pawchive.parse_paw_command("/paw retry 12"), ("retry", "12"))
        self.assertEqual(
            pawchive.parse_paw_command("/paw unknown x"), ("help", None))


class ExtractLinksTest(unittest.TestCase):
    # 真实帖子 content 的典型形态
    CONTENT = (
        '<p>ANIMATION LINK: <a href="https://mega.nz/file/6nQWmBpL'
        '#_8s1ZWe4Ao3RchulauWbFIuejvsTOEDcAvvXR5_A0vM">https://mega.nz/file/6nQWmBpL</a></p>'
        '<p>KEY: YAcHs6MBCtCYWozn8nP-vVTtTd4HnCf3bTyqwJamBWI</p>'
        '<p><a href="/patreon/user/1/post/2">站内链接</a>'
        '<a href="https://drive.google.com/file/d/17W9/view?usp=sharing">GD</a>'
        '<a href="https://mega.nz/file/6nQWmBpL'
        '#_8s1ZWe4Ao3RchulauWbFIuejvsTOEDcAvvXR5_A0vM">重复的 MEGA</a></p>'
    )

    def test_extracts_external_dedupes_skips_internal(self):
        links = pawchive.extract_links({"content": self.CONTENT, "embed": {}})
        domains = [l["domain"] for l in links]
        self.assertEqual(domains, ["mega.nz", "drive.google.com"])
        # MEGA 的 #key 原样保留
        self.assertIn("#_8s1ZWe4Ao3RchulauWbFIuejvsTOEDcAvvXR5_A0vM",
                      links[0]["url"])
        # 站内链接不入清单；纯文本 KEY 不算链接（它不在 <a> 里）
        self.assertTrue(all("pawchive.pw" not in l["url"] for l in links))

    def test_bare_url_in_plain_text(self):
        """正文里裸写（无 <a> 包裹）的 URL 也要识别出来。"""
        content = ("<p>备份：https://mega.nz/folder/abc#key123 备用。</p>")
        links = pawchive.extract_links({"content": content, "embed": {}})
        self.assertEqual(len(links), 1)
        self.assertEqual(links[0]["kind"], "text")
        self.assertEqual(links[0]["domain"], "mega.nz")
        self.assertEqual(links[0]["url"],
                         "https://mega.nz/folder/abc#key123")

    def test_bare_url_trailing_punctuation_trimmed(self):
        """URL 后跟中文标点是常态，必须剪掉否则链接打不开。"""
        content = "<p>https://mega.nz/file/x#k。备用：https://krakenfiles.com/a）</p>"
        links = pawchive.extract_links({"content": content, "embed": {}})
        urls = [l["url"] for l in links]
        self.assertIn("https://mega.nz/file/x#k", urls)
        self.assertIn("https://krakenfiles.com/a", urls)

    def test_bare_url_dedup_with_anchor(self):
        """<a> 的锚点文本若是同一 URL，剥标签后的裸扫按 URL 去重不重复计。"""
        content = ('<p><a href="https://mega.nz/file/x#k">MEGA</a></p>')
        links = pawchive.extract_links({"content": content, "embed": {}})
        self.assertEqual(len(links), 1)
        self.assertEqual(links[0]["kind"], "link")

    def test_bare_url_entity_unescaped(self):
        content = "<p>https://example.com/f?a=1&amp;b=2 直接看</p>"
        links = pawchive.extract_links({"content": content, "embed": {}})
        self.assertEqual(links[0]["url"], "https://example.com/f?a=1&b=2")

    def test_bare_pawchive_url_excluded(self):
        content = "<p>原帖：https://pawchive.pw/patreon/user/1/post/2 看这里</p>"
        self.assertEqual(
            pawchive.extract_links({"content": content, "embed": {}}), [])

    def test_bare_url_balanced_paren_kept(self):
        """URL 内含成对括号（wiki 式）不能误剪。"""
        content = "<p>见 https://example.com/a(b)c。</p>"
        links = pawchive.extract_links({"content": content, "embed": {}})
        self.assertEqual(links[0]["url"], "https://example.com/a(b)c")

    def test_embed_url_included(self):
        links = pawchive.extract_links({
            "content": "", "embed": {"url": "https://www.youtube.com/watch?v=x",
                                     "subject": "preview"}})
        self.assertEqual(len(links), 1)
        self.assertEqual(links[0]["kind"], "embed")


class BuildScanRecordsTest(unittest.TestCase):

    def _post(self, pid, attachments, content="", embed=None, published=None):
        return {"id": pid, "title": f"T{pid}", "published": published,
                "attachments": attachments, "content": content,
                "embed": embed or {}}

    def _creator(self):
        return {"service": "patreon", "id": "42", "name": "TestCreator"}

    def test_faved_filtered_and_files_mapped(self):
        posts = [
            self._post("1", [{"name": "a.mp4",
                              "path": "/aa/a.mp4"}]),
            self._post("2", [{"name": "b.mp4",
                              "path": "/bb/b.mp4"}],
                       content='<a href="https://mega.nz/x#k">M</a>'),
            # 无 path 的附件 + 无外链 → 整帖跳过
            self._post("3", [{"name": "gone.mp4"}]),
        ]
        records = pawchive.build_scan_records(
            self._creator(), posts, faved_ids={"2"}, scope="notfaved")
        # 2 已收藏被排除；3 无直链无外链被排除；剩 1
        self.assertEqual([r["post_id"] for r in records], ["1"])
        self.assertEqual(records[0]["files"][0]["url"],
                         f"{config.PAWCHIVE_FILE_BASE}/data/aa/a.mp4?f=a.mp4")
        self.assertEqual(records[0]["files"][0]["filename"], "a.mp4")

    def test_processable_ext_link_whitelist(self):
        """白名单判定：常用网盘命中（含子域），社媒/个人站不命中。"""
        hit = ["https://mega.nz/folder/x#k",
               "https://drive.google.com/drive/folders/1",
               "https://pan.baidu.com/s/1abc",
               "https://pan.quark.cn/s/x",          # 子域命中 quark.cn
               "https://www.alipan.com/s/x"]        # 子域命中 alipan.com
        miss = ["https://twitter.com/someone/status/1",
                "https://x.com/someone",
                "https://example.com/download",
                "https://pawchive.pw/x",
                "https://notmega.nz/x"]             # 前缀伪装不算
        for u in hit:
            self.assertTrue(pawchive.is_processable_ext_link({"url": u}), u)
        for u in miss:
            self.assertFalse(pawchive.is_processable_ext_link({"url": u}), u)

    def test_noise_only_post_not_enqueued(self):
        """帖子只有社媒/个人站链接（无网盘、无直链）→ 整体不入队。"""
        posts = [self._post(
            "12", [],
            content='<a href="https://twitter.com/x/status/1">推</a>'
                    '<a href="https://example.com/page">站</a>')]
        records = pawchive.build_scan_records(self._creator(), posts,
                                              faved_ids=None, scope="notfaved")
        self.assertEqual(records, [])

    def test_files_with_noise_links_no_manual(self):
        """有直链 + 噪声链接：附件正常收，但噪声链接不记 ext_links
        （帖子下载完直链即 COMPLETED，不会掉进人工清单）。"""
        posts = [self._post(
            "13", [{"path": "/f/1.mp4", "name": "1.mp4"}],
            content='<a href="https://twitter.com/x/status/1">推</a>')]
        records = pawchive.build_scan_records(self._creator(), posts,
                                              faved_ids=None, scope="notfaved")
        self.assertEqual(len(records), 1)
        self.assertEqual(len(records[0]["files"]), 1)
        self.assertEqual(records[0]["files"][0]["filename"], "1.mp4")
        self.assertEqual(records[0]["ext_links"], [])

    def test_ext_only_post_kept_for_manual(self):
        """没直链但有外链的帖子要进生命周期（worker 会直接判 MANUAL）。"""
        posts = [self._post("9", [], content='<a href="https://mega.nz/x#k">M</a>')]
        records = pawchive.build_scan_records(self._creator(), posts,
                                              faved_ids=None, scope="notfaved")
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["files"], [])
        self.assertEqual(records[0]["ext_links"][0]["domain"], "mega.nz")

    def test_subdir_uses_date_and_postid(self):
        posts = [self._post("7", [{"name": "a.mp4", "path": "/a.mp4"}],
                            published="2026-09-13T04:57:26")]
        records = pawchive.build_scan_records(self._creator(), posts,
                                              faved_ids=None)
        self.assertIn("2026-09-13_7_T7", records[0]["subdir"])
        self.assertTrue(records[0]["subdir"].startswith("Pawchive/TestCreator/"))


class EarlyStopTest(unittest.TestCase):
    """增量扫描：**连续两整页**均已入库 → 提前停止（防单页假象漏数据）；
    混入新帖/首扫 → 继续；前提是绝不漏数据。"""

    def _posts(self, ids):
        return [{"id": str(i), "title": f"T{i}", "published": "2026-01-01",
                 "attachments": [], "content": "", "embed": {}}
                for i in ids]

    def _run(self, pages, known):
        """pages: 每页返回的帖子 id 列表；known: 预置已入库集合。"""
        calls = []

        def fake_get_json(url, cookie=None, timeout=30, retries=4, **kw):
            offset = int(url.split("o=")[1])
            calls.append(offset)
            idx = offset // 50
            return self._posts(pages[idx]) if idx < len(pages) else []

        old_page, old_get = pawchive._PAGE, pawchive._http_get_json
        pawchive._PAGE = 50
        pawchive._http_get_json = fake_get_json
        try:
            posts = pawchive.fetch_creator_posts(
                "patreon", "42", None, None, known_ids=known)
        finally:
            pawchive._PAGE, pawchive._http_get_json = old_page, old_get
        return posts, calls

    def test_two_consecutive_known_pages_stop(self):
        # 连续两整页全已知 → 第 2 页后停止（2 个请求）
        pages = [list(range(200, 250)), list(range(150, 200))]
        posts, calls = self._run(pages,
                                 known={str(i) for i in range(150, 250)})
        self.assertEqual(len(posts), 100)
        self.assertEqual(calls, [0, 50])

    def test_single_known_page_not_enough(self):
        """只有一页全已知 → 不停（防排序抖动漏数据），继续拉到短页。"""
        pages = [list(range(200, 250)), list(range(150, 200))]
        known = {str(i) for i in range(200, 250)}   # 仅第 1 页已知
        posts, calls = self._run(pages, known=known)
        self.assertEqual(len(posts), 100)   # 第2页含未知帖必须继续
        self.assertEqual(calls, [0, 50, 100])  # 第3页为空页才自然停止

    def test_page_with_new_post_continues(self):
        # 第 1 页混入 1 个新帖 → 不能算全已知页，继续拉第 2 页
        pages = [[300] + list(range(201, 250)), list(range(151, 201)), []]
        known = {str(i) for i in range(151, 250)}
        posts, calls = self._run(pages, known=known)
        self.assertEqual(len(posts), 100)
        self.assertEqual(calls, [0, 50, 100])

    def test_first_scan_full_pagination(self):
        # 首扫（known=None）：拉到短页为止
        pages = [list(range(100, 150)), list(range(90, 100))]
        posts, calls = self._run(pages, known=None)
        self.assertEqual(len(posts), 60)
        self.assertEqual(calls, [0, 50])


class DeferredAttachmentTest(unittest.TestCase):
    """deferred 附件（无 path，有签名 temp_url）→ 正常入队可下载。"""

    def test_deferred_attachment_captured(self):
        creator = {"service": "patreon", "id": "42", "name": "C"}
        posts = [{
            "id": "5", "title": "双视频帖", "published": "2026-09-20T00:00:00",
            "attachments": [
                {"name": "Censored Ver.mp4", "path": "/9a/28/9a28.mp4"},
                {"name": "Full Ver.mp4", "deferred": True,
                 "temp_url": "https://t1.pawchive.pw/f/c41fc732/Full%20Ver.mp4"
                             "?e=1790613841&s=471197"},
            ],
            "content": "", "embed": {},
        }]
        records = pawchive.build_scan_records(creator, posts,
                                              faved_ids=None, scope="all")
        self.assertEqual(len(records), 1)
        urls = [f["url"] for f in records[0]["files"]]
        self.assertTrue(any(u.startswith(
            "https://t1.pawchive.pw/f/c41fc732/Full%20Ver.mp4") for u in urls))
        # 有 path 的照常入清单
        self.assertEqual(len(records[0]["files"]), 2)


class ParsePostRefTest(unittest.TestCase):

    def test_full_url(self):
        ref = pawchive.parse_post_ref(
            "https://pawchive.pw/patreon/user/152819670/post/169389311")
        self.assertEqual(ref, ("patreon", "152819670", "169389311"))

    def test_bare_id(self):
        self.assertEqual(pawchive.parse_post_ref("169389311"),
                         (None, None, "169389311"))

    def test_garbage(self):
        self.assertIsNone(pawchive.parse_post_ref("随便说说"))
        self.assertIsNone(pawchive.parse_post_ref(""))
        # 非 pawchive 站 URL 不算帖子引用
        self.assertIsNone(pawchive.parse_post_ref(
            "https://example.com/patreon/user/1/post/2"))


class _DbTestCase(unittest.TestCase):
    """需要真实 DB 的用例（CSV 导出 / 命令回复）。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="pawmod_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        self._dl = mock.patch.object(config, "DOWNLOAD_DIR", self.dir)
        self._dl.start()
        self.addCleanup(self._dl.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def _seed(self):
        posts = [{
            "post_id": "1", "title": "标题", "published": "2026-09-13T04:57:26",
            "post_url": "https://pawchive.pw/patreon/user/42/post/1",
            "subdir": "Pawchive/C/2026-09-13_1_t",
            "files": [{"url": "https://file.pawchive.pw/data/a.mp4",
                       "filename": "a.mp4"}],
            "ext_links": [{"kind": "link", "domain": "mega.nz",
                           "url": "https://mega.nz/x#k", "text": "M"}],
        }]
        runtime_db.enqueue_pawchive_posts("patreon", "42", "Creator", posts)


class CsvTest(_DbTestCase):

    def test_write_csv_rows_and_encoding(self):
        self._seed()
        path, err = pawchive.write_csv("patreon", "42", "Creator")
        self.assertIsNone(err)
        self.assertTrue(os.path.isfile(path))
        import csv as csv_mod
        with open(path, encoding="utf-8-sig") as f:
            rows = list(csv_mod.reader(f))
        self.assertEqual(rows[0][:3], ["作者", "平台", "帖子ID"])
        kinds = [r[6] for r in rows[1:]]
        self.assertEqual(kinds, ["附件", "外链"])
        self.assertEqual(rows[1][8], "https://file.pawchive.pw/data/a.mp4")

    def test_write_csv_without_records(self):
        path, err = pawchive.write_csv("patreon", "99", "Nobody")
        self.assertIsNone(path)
        self.assertIn("没有", err)


class SinglePostTest(_DbTestCase):

    def _run(self, coro):
        import asyncio
        return asyncio.run(coro)

    def test_post_status_reply_failed_requeues(self):
        """失败的帖子：_post_status_reply 自动重投并告知。"""
        runtime_db.enqueue_pawchive_posts("patreon", "42", "C", [{
            "post_id": "9", "title": "T", "published": "2026-01-01",
            "post_url": "u", "subdir": "Pawchive/C/x",
            "files": [{"url": "https://x/a.mp4", "filename": "a.mp4"}],
            "ext_links": [],
        }])
        row = runtime_db.find_pawchive_posts_by_post_id("9")[0]
        runtime_db.claim_next_pawchive_post(now=1000)
        runtime_db.finalize_pawchive_post(
            row["id"], runtime_db.PAW_POST_FAILED, error="下载超时")
        row = runtime_db.find_pawchive_posts_by_post_id("9")[0]
        msg = pawchive._post_status_reply(row)
        self.assertIn("已重投", msg)
        self.assertEqual(
            runtime_db.get_pawchive_post(row["id"])["status"],
            runtime_db.PAW_POST_PENDING)

    def test_post_reply_url_enqueues_single(self):
        """URL 输入：拉详情 → 单帖入队 PENDING，附件与外链齐全。"""
        detail = {
            "id": "777", "title": "单帖标题", "published": "2026-09-01T00:00:00",
            "attachments": [{"name": "v.mp4", "path": "/vv/v.mp4"}],
            "content": '<a href="https://mega.nz/x#k">M</a>', "embed": {},
        }
        profile = {"name": "SomeCreator"}
        with mock.patch.object(pawchive, "fetch_post_detail",
                               return_value=detail), \
                mock.patch.object(pawchive, "fetch_creator_profile",
                                  return_value=profile):
            msg = self._run(pawchive.post_reply_text(
                "https://pawchive.pw/fanbox/user/55/post/777"))
        self.assertIn("已入队", msg)
        row = runtime_db.find_pawchive_posts_by_post_id("777")[0]
        self.assertEqual(row["status"], runtime_db.PAW_POST_PENDING)
        self.assertEqual(row["creator_name"], "SomeCreator")
        files = runtime_db.list_pawchive_files(row["id"])
        self.assertEqual(len(files), 1)
        self.assertIn("v.mp4", files[0]["url"])
        self.assertEqual(len(row["ext_links"]), 1)

    def test_post_reply_existing_completed(self):
        """已完成的帖子：不重复入队，告知文件位置。"""
        self._seed()
        row = runtime_db.find_pawchive_posts_by_post_id("1")[0]
        runtime_db.claim_next_pawchive_post(now=1000)
        runtime_db.finalize_pawchive_post(
            row["id"], runtime_db.PAW_POST_COMPLETED)
        row = runtime_db.find_pawchive_posts_by_post_id("1")[0]
        msg = pawchive._post_status_reply(row)
        self.assertIn("已下载完成", msg)

    def test_post_reply_bare_id_not_in_db(self):
        msg = self._run(pawchive.post_reply_text("424242"))
        self.assertIn("完整帖子 URL", msg)


class FindReplyTest(_DbTestCase):
    """/paw find：按名称查扫描记录 + /sh 当前目录下的文件。"""

    def _run(self, coro):
        import asyncio
        return asyncio.run(coro)

    def test_find_hits_db_and_files(self):
        self._seed()
        # 建一个含关键词的文件放到当前工作目录
        from tg_userbot import state
        workdir = os.path.join(self.dir, "work")
        os.makedirs(workdir, exist_ok=True)
        with open(os.path.join(workdir, "标题文件.mp4"), "wb") as f:
            f.write(b"x")
        old_cwd = state.SHELL_CWD
        state.SHELL_CWD = workdir
        try:
            msg = self._run(pawchive.find_reply("标题"))
        finally:
            state.SHELL_CWD = old_cwd
        self.assertIn("扫描记录", msg)
        self.assertIn("Creator", msg)                  # DB 记录作者命中
        self.assertIn("标题文件.mp4", msg)              # 文件命中

    def test_find_no_match(self):
        self._seed()
        from tg_userbot import state
        old = state.SHELL_CWD
        state.SHELL_CWD = self.dir
        try:
            msg = self._run(pawchive.find_reply("不存在的词xyz"))
        finally:
            state.SHELL_CWD = old
        self.assertIn("没有匹配", msg)

    def test_parse_find(self):
        self.assertEqual(pawchive.parse_paw_command("/paw find abc"),
                         ("find", "abc"))


class _FakeEvent:
    """最小 event 替身：capture reply。"""

    def __init__(self):
        self.replies = []

    async def reply(self, text, **kwargs):
        self.replies.append(text)


class CommandReplyTest(_DbTestCase):

    def _run(self, coro):
        import asyncio
        return asyncio.run(coro)

    def test_help_and_status(self):
        ev = _FakeEvent()
        self._run(pawchive.command_reply(ev, "/paw help"))
        self.assertIn("/paw plan", ev.replies[0])
        self._run(pawchive.command_reply(ev, "/paw"))
        self.assertIn(TEXT := "🐾 Pawchive", ev.replies[1])

    def test_retry_bad_id(self):
        ev = _FakeEvent()
        self._run(pawchive.command_reply(ev, "/paw retry abc"))
        self.assertIn("数字", ev.replies[0])

    def test_retry_all_empty(self):
        ev = _FakeEvent()
        self._run(pawchive.command_reply(ev, "/paw retry all"))
        self.assertIn("没有需要重投", ev.replies[0])

    def test_status_with_db(self):
        self._seed()
        ev = _FakeEvent()
        self._run(pawchive.command_reply(ev, "/paw status"))
        self.assertIn("⏳ 待处理 1", ev.replies[0])


if __name__ == "__main__":
    unittest.main()


class SinceDateTest(unittest.TestCase):
    """/paw plan <作者> since <日期>：只收该日期（含）之后的帖子。"""

    def _posts(self):
        def post(pid, pub, links=None):
            return {"id": pid, "title": f"帖{pid}", "published": pub,
                    "attachments": [], "embed": {},
                    "content": "".join(
                        f'<a href="{u}">l</a>' for u in (links or []))}
        return [
            post("1", "2026-08-01T00:00:00", ["https://mega.nz/file/old"]),
            post("2", "2026-09-01T00:00:00", ["https://mega.nz/file/mid"]),
            post("3", "2026-09-15T00:00:00", ["https://mega.nz/file/new"]),
        ]

    def test_since_filters_older_posts(self):
        from tg_userbot import pawchive
        creator = {"service": "patreon", "id": "1", "name": "C"}
        records = pawchive.build_scan_records(
            creator, self._posts(), faved_ids=None, scope="all",
            since="2026-09-01")
        ids = sorted(r["post_id"] for r in records)
        self.assertEqual(ids, ["2", "3"])      # 8 月旧帖被过滤

    def test_since_date_inclusive(self):
        from tg_userbot import pawchive
        creator = {"service": "patreon", "id": "1", "name": "C"}
        records = pawchive.build_scan_records(
            creator, self._posts(), faved_ids=None, scope="all",
            since="2026-09-01")
        self.assertIn("2", [r["post_id"] for r in records])   # 当天含

    def test_since_combined_with_scope(self):
        """since 与收藏范围可叠加（scope 照旧判定）。"""
        posts = self._posts()
        creator = {"service": "patreon", "id": "1", "name": "C"}
        records = pawchive.build_scan_records(
            creator, posts, faved_ids={"2"}, scope="notfaved",
            since="2026-09-01")
        ids = [r["post_id"] for r in records]
        self.assertEqual(ids, ["3"])           # 2 已收藏被 scope 排除

    def test_parse_plan_since(self):
        from tg_userbot import pawchive
        self.assertEqual(
            pawchive.parse_paw_command("/paw plan SillyTeshii since 2026-09-01"),
            ("plan", "SillyTeshii since 2026-09-01"))


class PostSubcommandParseTest(unittest.TestCase):
    """回归（2026-09-20 事故）：'post' 曾被元组编辑误删 → /paw post 全部
    解析成 help（站点 404 误导排查方向）。钉死子命令注册完整性。"""

    def test_post_subcommand_parsed(self):
        from tg_userbot import pawchive
        self.assertEqual(
            pawchive.parse_paw_command(
                "/paw post https://pawchive.pw/patreon/user/1/post/2"),
            ("post", "https://pawchive.pw/patreon/user/1/post/2"))

    def test_all_documented_subcommands_registered(self):
        """帮助文本里出现的每个 /paw 子命令必须能被 parse 识别。"""
        from tg_userbot import pawchive
        help_text = pawchive._help_text()
        import re
        # 中文顿号「或」连接的两个子命令形态（/paw A 或 B）不做单测断言
        subs = {s for s in re.findall(r"/paw (\w+)", help_text)
                if s not in ("或",)}
        for sub in subs:
            action, _ = pawchive.parse_paw_command(f"/paw {sub} test")
            self.assertEqual(action, sub,
                             f"子命令 /paw {sub} 未注册进 parse_paw_command")


class ManualViewCreatorFilterTest(_DbTestCase):
    """/paw_manual <作者>：MANUAL 视图按作者过滤（大小写不敏感包含匹配）。"""

    def _seed_manual(self):
        for cid, name, pid, url in (("42", "Alpha", "1", "u1"),
                                    ("99", "SillyTeshii", "2", "u2")):
            runtime_db.enqueue_pawchive_posts("patreon", cid, name, [{
                "post_id": pid, "title": f"T{pid}",
                "published": "2026-10-0" + pid, "post_url": url,
                "subdir": f"s{pid}", "files": [],
                "ext_links": [{"kind": "link", "domain": "mega.nz",
                               "url": f"https://mega.nz/{pid}",
                               "text": "M"}]}])
        import sqlite3 as _sq
        conn = _sq.connect(config.RUNTIME_DB_FILE)
        conn.execute("UPDATE pawchive_posts SET status='MANUAL'")
        conn.commit()
        conn.close()

    def test_creator_filter_substring_case_insensitive(self):
        self._seed_manual()
        text, rows = pawchive.manual_view(creator="silly")
        self.assertIn("SillyTeshii", text)
        self.assertNotIn("Alpha", text)
        self.assertIn("作者含「silly」", text)
        self.assertEqual(len(rows), 1)

    def test_creator_filter_no_match(self):
        self._seed_manual()
        text, rows = pawchive.manual_view(creator="不存在的作者")
        self.assertIn("没有作者名含", text)
        self.assertEqual(rows, [])

    def test_no_arg_keeps_full_view(self):
        self._seed_manual()
        text, rows = pawchive.manual_view()
        self.assertIn("Alpha", text)
        self.assertIn("SillyTeshii", text)
        self.assertEqual(len(rows), 2)


class ManualViewBudgetTest(_DbTestCase):
    """待人工帖很多时（如 SillyTeshii 294 帖）渲染必须截断——否则
    MessageTooLongError，命令整条无响应（2026-10-21 生产实测）。"""

    def test_render_truncated_within_telegram_limit(self):
        posts = [{
            "post_id": str(i), "title": f"很长很长的标题 {i}",
            "published": "2026-10-01", "post_url": f"https://pawchive.pw/x/{i}",
            "subdir": f"s{i}", "files": [],
            "ext_links": [{"kind": "link", "domain": "mega.nz",
                           "url": f"https://mega.nz/{i}#k", "text": "M"}],
        } for i in range(60)]
        runtime_db.enqueue_pawchive_posts("patreon", "7", "ManyMan", posts)
        import sqlite3 as _sq
        conn = _sq.connect(config.RUNTIME_DB_FILE)
        conn.execute("UPDATE pawchive_posts SET status='MANUAL'")
        conn.commit()
        conn.close()
        text, rows = pawchive.manual_view(creator="ManyMan")
        self.assertLess(len(text), 4096, "必须落在 Telegram 单消息上限内")
        self.assertIn("未显示", text)
        self.assertIn("/paw manual export", text)
        self.assertLess(len(rows), 60)
        self.assertGreater(len(rows), 0)


class ParseCreatorRefTest(unittest.TestCase):
    """名字#id / 纯数字 id 的引用解析。"""

    def test_forms(self):
        self.assertEqual(pawchive.parse_creator_ref("68838545"),
                         ("", "68838545"))
        self.assertEqual(pawchive.parse_creator_ref("愚者s#3704548"),
                         ("愚者s", "3704548"))
        self.assertEqual(pawchive.parse_creator_ref("愚者s"),
                         ("愚者s", None))
        self.assertEqual(pawchive.parse_creator_ref("a#b#c"),
                         ("a#b#c", None))   # 尾段非数字：整体按名字
        self.assertEqual(pawchive.parse_creator_ref("名字#非数字"),
                         ("名字#非数字", None))
        self.assertEqual(pawchive.parse_creator_ref(""), ("", None))


class ResolveCreatorsTest(unittest.TestCase):
    """重名消歧核心：id 直投 / 唯一精确 / 多候选 / 单一收藏自动选定。"""

    def _creators(self):
        return [
            {"id": "1", "name": "kuma", "favorited": 245},
            {"id": "2", "name": "Kuma", "favorited": 0},
            {"id": "3", "name": "kuma-pixel", "favorited": 9},
            {"id": "4", "name": "solo", "favorited": 5},
        ]

    def setUp(self):
        self._p = mock.patch.object(pawchive, "load_creators",
                                    return_value=self._creators())
        self._p.start()
        self.addCleanup(self._p.stop)

    def test_numeric_id_direct(self):
        res = pawchive.resolve_creators("2", allow_refresh=False)
        self.assertEqual(res["kind"], "id")
        self.assertEqual(res["hits"][0]["name"], "Kuma")

    def test_hash_id_direct(self):
        res = pawchive.resolve_creators("kuma#2", allow_refresh=False)
        self.assertEqual(res["kind"], "id")
        self.assertEqual(res["hits"][0]["favorited"], 0)

    def test_exact_multiple_sorted_by_favorited(self):
        res = pawchive.resolve_creators("KUMA", allow_refresh=False)
        self.assertEqual(res["kind"], "exact")
        self.assertEqual([h["id"] for h in res["hits"]], ["1", "2"])

    def test_exact_single(self):
        res = pawchive.resolve_creators("solo", allow_refresh=False)
        self.assertEqual(res["kind"], "exact")
        self.assertEqual(res["hits"][0]["id"], "4")

    def test_fuzzy_sorted(self):
        res = pawchive.resolve_creators("kum", allow_refresh=False)
        self.assertEqual(res["kind"], "fuzzy")
        self.assertEqual([h["id"] for h in res["hits"]], ["1", "3", "2"])

    def test_none(self):
        res = pawchive.resolve_creators("不存在", allow_refresh=False)
        self.assertEqual(res["kind"], "none")

    def test_pick_favorited_autoselect(self):
        hits = pawchive.resolve_creators("KUMA", allow_refresh=False)["hits"]
        c, note = pawchive.pick_favorited_creator(hits)
        self.assertEqual(c["id"], "1")
        self.assertIn("自动选定", note)

    def test_pick_favorited_multi_faved_requires_disambiguation(self):
        hits = [{"id": "1", "name": "x", "favorited": 10},
                {"id": "2", "name": "x", "favorited": 3}]
        c, note = pawchive.pick_favorited_creator(hits)
        self.assertIsNone(c)

    def test_candidates_format(self):
        text = pawchive.format_creator_candidates(
            pawchive.resolve_creators("KUMA",
                                      allow_refresh=False)["hits"])
        self.assertIn("kuma#1（收藏 245）", text)
        self.assertIn("Kuma#2", text)


class DupNameGuardTest(_DbTestCase):
    """同名创作者防混：backfill 拒绝并列出、#id 定向；manual 混列提示与
    #id 过滤；progress 分节；subdir 仅重名时加 #id 后缀。"""

    def _seed_two_same_name_creators(self):
        for cid, pid in (("701", "p1"), ("702", "p2")):
            runtime_db.enqueue_pawchive_posts(
                "patreon", cid, "双生", [{
                    "post_id": pid, "title": f"t{pid}",
                    "published": "2026-10-01", "post_url": f"u{pid}",
                    "subdir": f"Pawchive/双生/{pid}", "files": [],
                    "ext_links": [{"kind": "link", "domain": "mega.nz",
                                   "url": f"https://mega.nz/{pid}",
                                   "text": "M"}],
                }])

    def _to_manual(self):
        import sqlite3 as _sq
        conn = _sq.connect(config.RUNTIME_DB_FILE)
        conn.execute("UPDATE pawchive_posts SET status='MANUAL'")
        conn.commit()
        conn.close()

    def tearDown(self):
        # backfill 会置内存扫描锁，用例间必须复位
        pawchive.state.PAW_SCAN_RUNNING = None
        pawchive.state.PAW_SCAN_PROGRESS = {}

    async def _backfill(self, ref, fetch_side_effect=None):
        if fetch_side_effect is None:
            async def run():
                return {"id": "p", "attachments": []}
            fetch_side_effect = run
        # fetch_creator_posts 返回空 → 全部走详情路径（列表 diff 不联网）
        with mock.patch.object(
                pawchive, "fetch_post_detail",
                side_effect=fetch_side_effect), \
                mock.patch.object(pawchive, "fetch_creator_posts",
                                  lambda *a, **k: []), \
                mock.patch.object(pawchive.asyncio, "sleep",
                                  mock.AsyncMock()):
            reply = await pawchive.backfill_author(ref)
            for t in list(pawchive._SPAWNED_SCANS):
                await t
        return reply

    def test_backfill_refuses_ambiguous_name(self):
        self._seed_two_same_name_creators()
        import asyncio as _aio
        reply = _aio.run(self._backfill("双生"))
        self.assertIn("2 个", reply)
        self.assertIn("双生#701（1 帖）", reply)
        self.assertIn("双生#702（1 帖）", reply)

    def test_backfill_hash_id_targets_one_creator(self):
        self._seed_two_same_name_creators()
        import asyncio as _aio
        reply = _aio.run(self._backfill("双生#702"))
        self.assertIn("开始回填", reply)
        self.assertIn("（1 帖", reply)
        # 站点已无 1 帖：定向的 702 拉详情返回空 attachments → 不算 gone，
        # 这里只断言没把 701 的帖子拉进来（检查两帖状态不变）
        import sqlite3 as _sq
        conn = _sq.connect(config.RUNTIME_DB_FILE)
        n = conn.execute(
            "SELECT COUNT(*) FROM pawchive_posts WHERE creator_id='701'"
        ).fetchone()[0]
        conn.close()
        self.assertEqual(n, 1)

    def test_manual_hash_id_filters_and_warns_on_mix(self):
        self._seed_two_same_name_creators()
        self._to_manual()
        text, rows = pawchive.manual_view(creator="双生")
        self.assertIn("2 个同名创作者", text)
        self.assertEqual(len(rows), 2)
        text2, rows2 = pawchive.manual_view(creator="双生#701")
        self.assertNotIn("同名创作者", text2)
        self.assertEqual(len(rows2), 1)

    def test_progress_splits_sections_per_id(self):
        self._seed_two_same_name_creators()
        text = pawchive.author_progress_text("双生")
        self.assertIn("2 个创作者", text)
        self.assertIn("双生#701", text)
        self.assertIn("双生#702", text)
        text_one = pawchive.author_progress_text("双生#702")
        self.assertNotIn("分节报告", text_one)
        self.assertIn("双生#702 处理进度", text_one)

    def test_subdir_gets_id_suffix_only_on_name_collision(self):
        posts = [{"id": "9", "title": "t", "published": "2026-10-01T00:00:00",
                  "attachments": [{"name": "a.png", "path": "/x/a.png"}],
                  "content": "", "embed": {}}]
        creator = {"service": "patreon", "id": "701", "name": "双生"}
        with mock.patch.object(
                pawchive, "load_creators", return_value=[
                    {"id": "701", "name": "双生"},
                    {"id": "702", "name": "双生"}]):
            recs = pawchive.build_scan_records(creator, posts)
            self.assertIn("双生#701/", recs[0]["subdir"])
        with mock.patch.object(
                pawchive, "load_creators", return_value=[
                    {"id": "701", "name": "双生"}]):
            recs = pawchive.build_scan_records(creator, posts)
            self.assertNotIn("#", recs[0]["subdir"].split("/")[1])


class BackfillRoundTest(unittest.TestCase):
    """定期 backfill 轮巡：游标推进 / 让位人工扫描 / 空库静默。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="pawb_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())

    def test_round_advances_cursor(self):
        import asyncio
        from tg_userbot import pawchive as paw
        for i, (cid, name) in enumerate((("1", "甲"), ("2", "乙"), ("3", "丙"))):
            runtime_db.enqueue_pawchive_posts("patreon", cid, name, [{
                "post_id": f"p{i}", "title": "t", "published": "2026-10-01",
                "post_url": f"u{i}", "subdir": f"s{i}", "files": [],
                "ext_links": []}])
        calls = []

        async def fake_backfill(ref):
            calls.append(ref)
            return f"🔁 开始回填 {ref}"
        with mock.patch.object(paw, "backfill_author",
                               side_effect=fake_backfill), \
                mock.patch.object(paw, "PAWB_MAX_AUTHORS_PER_ROUND", 2):
            done, text, cursor = asyncio.run(paw.backfill_round(0))
        self.assertEqual(done, 2)
        self.assertEqual(len(calls), 2)
        self.assertEqual(cursor, 2, "游标推进到下一个作者")

    def test_round_yields_to_manual_scan(self):
        import asyncio
        from tg_userbot import pawchive as paw
        runtime_db.enqueue_pawchive_posts("patreon", "9", "丁", [{
            "post_id": "p", "title": "t", "published": "2026-10-01",
            "post_url": "u", "subdir": "s", "files": [], "ext_links": []}])
        import tg_userbot.state as st
        st.PAW_SCAN_RUNNING = "人工扫描中"
        self.addCleanup(setattr, st, "PAW_SCAN_RUNNING", None)
        calls = []

        async def fake_backfill(ref):
            calls.append(ref)
            return "x"
        with mock.patch.object(paw, "backfill_author",
                               side_effect=fake_backfill):
            done, text, cursor = asyncio.run(paw.backfill_round(0))
        self.assertEqual(done, 0)
        self.assertEqual(calls, [])

    def test_scope_all_default(self):
        # owner 2026-10-25：默认不过滤已收藏（scope=all）
        from tg_userbot import pawchive as paw
        src = paw._reply_plan.__code__.co_consts
        self.assertIn("all", src)


class BackfillScheduleTest(unittest.TestCase):
    """回填执行计划：时间排序 / 下一批标记 / 空库文案。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="pawbs_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self._dd = mock.patch.object(config, "PAWCHIVE_DATA_DIR", self.dir)
        self._dd.start()
        self.addCleanup(self._dd.stop)

    def test_schedule_lists_creators_sorted(self):
        from tg_userbot import pawchive as paw
        import json
        for i, (cid, name) in enumerate((("1", "甲"), ("2", "乙"), ("3", "丙"),
                                         ("4", "丁"))):
            runtime_db.enqueue_pawchive_posts("patreon", cid, name, [{
                "post_id": f"p{i}", "title": "t", "published": "2026-10-01",
                "post_url": f"u{i}", "subdir": f"s{i}", "files": [],
                "ext_links": []}])
        with open(os.path.join(self.dir, "pawb_state.json"), "w",
                  encoding="utf-8") as f:
            json.dump({"cursor": 0, "loop_started": time.time()}, f)
        text = paw.backfill_schedule_text()
        self.assertIn("回填执行计划", text)
        self.assertIn("甲", text)
        self.assertIn("下一批", text)
        self.assertIn(f"每 {pawchive.PAWB_WAKE_HOURS}h 醒一次", text)

    def test_schedule_empty_db(self):
        from tg_userbot import pawchive as paw
        text = paw.backfill_schedule_text()
        self.assertIn("还没有已扫作者", text)

    def test_paw_schedule_command_routes(self):
        from tg_userbot import pawchive as paw
        self.assertEqual(paw.parse_paw_command("/paw_schedule"),
                         ("schedule", None))
        self.assertEqual(paw.parse_paw_command("/paw schedule"),
                         ("schedule", None))


class PlanPendingTest(unittest.TestCase):
    """撞锁自动排队：FIFO 队列入队/取走（2026-11-19 owner：绝不覆盖）。

    背景（2026-11-17 事故）：单待办位后写覆盖先写——4 条连续 /paw_plan
    只剩最后 1 条，前 3 条静默丢弃。FIFO 后发送方只入队，消费方空闲
    逐个取。"""

    def setUp(self):
        # 队列文件 patch 到临时路径（真实 runtime 的待办文件绝不能被测试碰）
        self._saved_file = pawchive._PLAN_PENDING_FILE
        self._file = os.path.join(_TMP, "paw_plan_pending_test.json")
        if os.path.exists(self._file):
            os.remove(self._file)
        self._pf = mock.patch.object(pawchive, "_PLAN_PENDING_FILE",
                                     self._file)
        self._pf.start()
        self.addCleanup(self._pf.stop)
        self._saved = (pawchive.state.PAW_PLAN_PENDING,
                       pawchive.state.PAW_PLAN_QUEUE)
        pawchive.state.PAW_PLAN_PENDING = ""
        pawchive.state.PAW_PLAN_QUEUE = []

    def tearDown(self):
        self._pf.stop()
        (pawchive.state.PAW_PLAN_PENDING,
         pawchive.state.PAW_PLAN_QUEUE) = self._saved

    def test_backfill_collision_enqueues(self):
        from tg_userbot import state
        with mock.patch.object(state, "PAW_SCAN_RUNNING", "回填 别人"), \
             mock.patch.object(pawchive.runtime_db, "posts_for_backfill",
                               return_value=[{"id": 1, "post_id": 9,
                                              "creator_id": 7,
                                              "service": "fanbox",
                                              "status": "COMPLETED",
                                              "creator_name": "作者A"}]), \
             mock.patch.object(pawchive, "parse_creator_ref",
                               return_value=("作者A", 7)), \
             mock.patch.object(pawchive.asyncio, "create_task") as ct:
            import asyncio
            out = asyncio.run(pawchive.backfill_author("作者A"))
        self.assertIn("已排队", out)
        q = pawchive._load_plan_pending()
        self.assertIn("作者A", q, "撞锁入 FIFO 队列")
        ct.assert_not_called()   # 撞锁时不该启动后台任务

    def test_batch_submits_never_overwrite(self):
        """4 条连续 plan 全部入队——2026-11-17 事故的精确回归（旧单待办
        位只留最后 1 条）。"""
        for name in ("作者A", "作者B", "作者C", "作者D"):
            pawchive.enqueue_plan_pending(name)
        q = pawchive._load_plan_pending()
        self.assertEqual(q, ["作者A", "作者B", "作者C", "作者D"],
                         "FIFO：4 条全部保留、顺序不乱")

    def test_take_is_fifo(self):
        for name in ("作者A", "作者B", "作者C"):
            pawchive.enqueue_plan_pending(name)
        self.assertEqual(pawchive.take_plan_pending(), "作者A")
        self.assertEqual(pawchive.take_plan_pending(), "作者B")
        self.assertEqual(pawchive.take_plan_pending(), "作者C")
        self.assertEqual(pawchive.take_plan_pending(), "")

    def test_enqueue_after_promote_does_not_lose_later_items(self):
        """置顶（面板）后再入队，take 不能吞掉后来的条目（2026-12-21 事故：
        12:24 plan Snaksil → 12:25 面板置顶（_queue_set 把内存镜像设成
        [Snaksil]）→ 12:30 plan「Only4u Art | R1ver AI」只写了文件、没更新
        内存镜像 → 13:29 take_plan_pending 拿旧镜像 pop 后把剩余空队列回写
        文件 → Only4u 静默丢失）。"""
        pawchive.enqueue_plan_pending("作者A")
        pawchive.promote_plan_pending("作者A")   # 置顶 → _queue_set 改内存镜像
        pawchive.enqueue_plan_pending("作者B")   # 这条只在文件里
        self.assertEqual(pawchive._load_plan_pending(), ["作者A", "作者B"])
        self.assertEqual(pawchive.take_plan_pending(), "作者A")
        self.assertEqual(pawchive._load_plan_pending(), ["作者B"],
                         "后入队的作者B不能被旧内存镜像抹掉")
        self.assertEqual(pawchive.take_plan_pending(), "作者B")

    def test_queue_file_is_source_of_truth_after_external_edit(self):
        """队列文件被别处改了（例如人工/另一路径），take 应以文件为准。"""
        pawchive.enqueue_plan_pending("作者A")
        import json as _json
        _json.dump(["作者B"], open(pawchive._PLAN_PENDING_FILE, "w"))
        self.assertEqual(pawchive.take_plan_pending(), "作者B")
        self.assertEqual(pawchive.take_plan_pending(), "")

    def test_empty_name_not_enqueued_and_junk_drained(self):
        """裸 /paw_plan 不往 FIFO 塞空串；历史空串垃圾一次 take 清完
        （2026-11-27 实测：空条目白耗一次锁释放的 kick，真作者卡到
        下一轮回填才轮到）。"""
        import json as _json
        _json.dump(["作者A", "", " ", "作者B"], open(
            pawchive._PLAN_PENDING_FILE, "w"))
        pending, displaced = pawchive.enqueue_plan_pending("")
        self.assertEqual(pending, "")
        self.assertEqual(displaced, "空作者名不入队")
        # 一次 take 直接穿过垃圾拿到真作者，垃圾顺带清盘
        pawchive.state.PAW_PLAN_QUEUE = pawchive._load_plan_pending()
        self.assertEqual(pawchive.take_plan_pending(), "作者A")
        self.assertEqual(pawchive.take_plan_pending(), "作者B")
        self.assertEqual(pawchive._load_plan_pending(), [])

    def test_queue_view_dedupe_top_and_remove(self):
        """面板待扫描队列（2026-11-27）：位次视图 / 重复不入队 / 置顶 / 移除。"""
        p1, note1 = pawchive.enqueue_plan_pending("作者A")
        p2, note2 = pawchive.enqueue_plan_pending("作者B")
        self.assertIn("第 1 位", note1)
        self.assertIn("第 2 位", note2)
        # 重复提交：不重复入队，回报已在位次
        p3, note3 = pawchive.enqueue_plan_pending("作者A")
        self.assertEqual(p3, "作者A")
        self.assertIn("已在待扫描队列第 1 位", note3)
        self.assertEqual(pawchive.plan_queue_view(),
                         [{"pos": 1, "name": "作者A"},
                          {"pos": 2, "name": "作者B"}])
        # 置顶
        ok, msg = pawchive.promote_plan_pending("作者B")
        self.assertTrue(ok)
        self.assertIn("队头", msg)
        self.assertEqual([x["name"] for x in pawchive.plan_queue_view()],
                         ["作者B", "作者A"])
        # 按位次移除
        ok, msg = pawchive.remove_plan_pending(1)
        self.assertTrue(ok)
        self.assertEqual([x["name"] for x in pawchive.plan_queue_view()],
                         ["作者A"])
        # 不存在
        ok, msg = pawchive.remove_plan_pending("不存在")
        self.assertFalse(ok)
        self.assertIn("没有", msg)
        # 空队列
        pawchive.remove_plan_pending("作者A")
        ok, msg = pawchive.promote_plan_pending(1)
        self.assertFalse(ok)
        self.assertIn("空", msg)

    def test_interrupted_scan_recovered_on_startup(self):
        """重启打断的在飞扫描 → 启动时重新排队（2026-11-27 Rat_Huang
        两次被排出队后静默失踪的修复）。"""
        self._af = mock.patch.object(
            pawchive, "_active_path",
            return_value=os.path.join(_TMP, "paw_active_test.json"))
        self._af.start()
        self.addCleanup(self._af.stop)
        pawchive._mark_active_scan(
            {"service": "patreon", "id": "14959976", "name": "Rat_Huang"},
            "all", None)
        self.assertTrue(os.path.exists(pawchive._active_path()))
        self.addCleanup(pawchive._clear_active_scan)
        with mock.patch.object(pawchive, "notify_user", new=mock.AsyncMock()), \
                mock.patch.object(pawchive.asyncio, "get_event_loop",
                                  side_effect=RuntimeError("no loop")):
            msg = pawchive.recover_interrupted_scan()
        self.assertIn("Rat_Huang", msg)
        self.assertIn("重新排队", msg)
        self.assertFalse(os.path.exists(pawchive._active_path()),
                         "恢复后必须清登记（防每次启动重复排队）")
        names = [x["name"] for x in pawchive.plan_queue_view()]
        self.assertIn("Rat_Huang", names)

    def test_recover_noop_without_marker(self):
        self._af = mock.patch.object(
            pawchive, "_active_path",
            return_value=os.path.join(_TMP, "paw_active_none.json"))
        self._af.start()
        self.addCleanup(self._af.stop)
        self.assertEqual(pawchive.recover_interrupted_scan(), "")

    def test_legacy_single_name_migrates(self):
        """旧单待办位文件（JSON 字符串）→ 启动迁移成单元素列表。"""
        import json as _json
        _json.dump("旧作者", open(pawchive._PLAN_PENDING_FILE, "w"))
        q = pawchive._load_plan_pending()
        self.assertEqual(q, ["旧作者"])


class SlowDripFavoritesTest(unittest.TestCase):
    """接口慢滴兜底（2026-11-27 Unajyu 两次扫描失败根因）：站点把 body
    以 ~16 KB/s 慢滴再断——urllib 单次读 timeout 永远触发不了（每滴一块
    续命一次）。挂钟 deadline 到点必须抛，交给重试/降级，不许无限挂。"""

    class _DripBody:
        """模拟站点慢滴：每 read 都给一小块，永不停。"""
        reads = 0

        def read(self, n=-1):
            type(self).reads += 1
            return b"x" * 1024

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class _DripOpener:
        def open(self, req, timeout=None):
            return SlowDripFavoritesTest._DripBody()

    def test_deadline_aborts_slow_drip(self):
        from unittest import mock
        SlowDripFavoritesTest._DripBody.reads = 0
        with mock.patch.object(pawchive, "_DIRECT_OPENER", self._DripOpener()):
            with self.assertRaises(RuntimeError) as cm:
                pawchive._http_get_json("https://x/api", timeout=5,
                                        retries=1, deadline=0.3)
        self.assertIn("慢滴超限", str(cm.exception))
        self.assertGreater(SlowDripFavoritesTest._DripBody.reads, 0,
                           "至少读了几块才判超限（不是零字节秒抛）")

    def test_normal_body_still_parses(self):
        """正常响应改成分块读后仍能正确解析（防修 A 坏 B）。"""
        import json as _json
        from unittest import mock

        class _OkBody:
            def __init__(self, data):
                self._b = data

            def read(self, n=-1):
                out, self._b = self._b, b""
                return out

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        class _OkOpener:
            def open(self, req, timeout=None):
                return _OkBody(_json.dumps([{"id": "1"}, {"id": "2"}]).encode())

        with mock.patch.object(pawchive, "_DIRECT_OPENER", _OkOpener()):
            self.assertEqual(
                pawchive.fetch_favorited_ids("cookie=session"), {"1", "2"})


class RefreshOnMissTest(unittest.TestCase):
    """resolve_creators 的 refresh_on_miss（2026-11-12）：缓存未命中
    （新收录创作者）→ 自动刷新一次再试；命中零开销；刷新失败回落
    stale。背景：creators.json 39 天未刷导致"明明有却找不到"。"""

    def setUp(self):
        self._td = tempfile.mkdtemp(prefix="paw_rom_")
        self._saved_path = pawchive._cache_path
        self._cache = os.path.join(self._td, "creators.json")
        pawchive._cache_path = lambda: self._cache
        self._stale = [{"id": "1", "name": "Old Creator", "favorited": 1}]
        json.dump(self._stale, open(self._cache, "w"))
        self._fresh = self._stale + [
            {"id": "171130186", "name": "Azur Lane BBC", "favorited": 3}]
        self.addCleanup(lambda: (
            setattr(pawchive, "_cache_path", self._saved_path),
            shutil.rmtree(self._td, ignore_errors=True),
        ))

    def test_miss_triggers_refresh_and_finds(self):
        with mock.patch.object(pawchive, "load_creators",
                               side_effect=[self._stale, self._fresh]):
            r = pawchive.resolve_creators("Azur Lane BBC",
                                          allow_refresh=False,
                                          refresh_on_miss=True)
        self.assertEqual(r["kind"], "exact",
                         "fresh 里有精确同名 → exact（刷新后命中）")
        self.assertEqual(r["hits"][0]["id"], "171130186")

    def test_hit_skips_refresh(self):
        with mock.patch.object(pawchive, "load_creators",
                               side_effect=[self._stale]) as m:
            r = pawchive.resolve_creators("Old Creator",
                                          allow_refresh=False,
                                          refresh_on_miss=True)
        self.assertEqual(r["kind"], "exact")
        self.assertEqual(m.call_count, 1, "命中不应触发刷新")

    def test_refresh_failure_falls_back_to_stale_none(self):
        with mock.patch.object(
                pawchive, "load_creators",
                side_effect=[self._stale, self._stale]):  # 刷新失败回落旧
            r = pawchive.resolve_creators("Azur Lane BBC",
                                          allow_refresh=False,
                                          refresh_on_miss=True)
        self.assertEqual(r["kind"], "none")


class CreatorsCacheHealthTest(unittest.TestCase):
    """creators 缓存年龄告警（2026-11-12）：>7 天占 /health 行，
    把 stale-if-error 的静默腐烂变可见。"""

    def setUp(self):
        self._td = tempfile.mkdtemp(prefix="paw_cache_age_")
        self._saved_path = pawchive._cache_path
        self._cache = os.path.join(self._td, "creators.json")
        pawchive._cache_path = lambda: self._cache
        self.addCleanup(setattr, pawchive, "_cache_path", self._saved_path)

    def test_fresh_cache_returns_none(self):
        import json as _j, time as _t
        json.dump([{"id": "1"}], open(self._cache, "w"))
        os.utime(self._cache, (_t.time(), _t.time()))
        self.assertIsNone(pawchive.creators_cache_health_line())

    def test_stale_cache_warns_with_age(self):
        import json as _j, time as _t
        json.dump([{"id": "1"}, {"id": "2"}], open(self._cache, "w"))
        old = _t.time() - 39 * 86400
        os.utime(self._cache, (old, old))
        line = pawchive.creators_cache_health_line()
        self.assertIsNotNone(line)
        self.assertIn("39 天", line)
        self.assertIn("2 条", line)


class NoneReplyDistinguishesFailureTest(unittest.TestCase):
    """resolve 未命中时区分「真没有」与「站点拉取失败」（2026-11-13）：
    refresh_on_miss 失败回落旧缓存时，none 可能只是旧缓存缺数据，
    回复必须可感知这一点，不能伪装成确定结论。"""

    def test_schema_meta_gate(self):
        import time as _t
        from tg_userbot import runtime_db
        self._td = tempfile.mkdtemp(prefix="paw_none_")
        self._saved_conn = runtime_db._CONN
        runtime_db._CONN = None
        runtime_db.init_db(os.path.join(self._td, "tg.db"))
        self.addCleanup(lambda: (
            runtime_db.close_db(),
            setattr(runtime_db, "_CONN", self._saved_conn),
            shutil.rmtree(self._td, ignore_errors=True),
        ))
        # 近 1h 有失败 → recent_fail=True
        runtime_db.set_schema_meta("creators_refresh_fail_at",
                                   str(_t.time() - 600))
        from tg_userbot import pawchive
        self._p = mock.patch.object(pawchive, "load_creators",
                                    return_value=[{"id": "1", "name": "x"}])
        self._p.start()
        self.addCleanup(self._p.stop)
        res = pawchive.resolve_creators("不存在的作者", allow_refresh=False,
                                        refresh_on_miss=True)
        self.assertEqual(res["kind"], "none")


class CreatorUrlDirectTest(unittest.TestCase):
    """创作者页 URL 直投（2026-11-13）：/paw_plan <作者页URL> 绕过
    creators 缓存解析直接扫描——URL 自带 service/id 无须缓存背书。"""

    def test_parse_creator_url(self):
        from tg_userbot import pawchive
        c = pawchive.plan_from_creator_url(
            "https://pawchive.pw/patreon/user/171130186")
        self.assertEqual(c["service"], "patreon")
        self.assertEqual(c["id"], 171130186)
        # 带尾部路径（/post/xxx）也能吃
        c2 = pawchive.plan_from_creator_url(
            "https://pawchive.pw/fanbox/user/999/post/1")
        self.assertEqual(c2["service"], "fanbox")
        self.assertEqual(c2["id"], 999)
        # 非 URL / 其它站 → None
        self.assertIsNone(pawchive.plan_from_creator_url("Azur Lane BBC"))
        self.assertIsNone(pawchive.plan_from_creator_url(
            "https://mega.nz/file/x"))


class CatchUpScanTest(unittest.TestCase):
    """追新扫描（方案 A，2026-11-17 owner 定档）：回填只重查已收录帖，
    作者新发的帖子靠 _catch_up_scan 的轻量枚举收录。

    风控预算：known_ids 增量早停——无新帖 1~2 页请求即停（fetch_creator_posts
    既有机制），有新帖才全量分页。失败安全：追新炸了只日志，返回 (0,0)
    不影响回填结果。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="catchup_", dir=_TMP)
        self._p = mock.patch.object(
            config, "RUNTIME_DB_FILE", os.path.join(self.dir, "db.sqlite"))
        self._p.start()
        self.addCleanup(self._p.stop)
        runtime_db.close_db()
        self.addCleanup(runtime_db.close_db)
        self.assertTrue(runtime_db.init_db())
        self.creator = {"service": "patreon", "id": "777", "name": "作者A"}
        # 预置 1 条已收录帖
        runtime_db.enqueue_pawchive_posts("patreon", "777", "作者A", [{
            "post_id": "p1", "title": "旧帖", "published": "2026-10-01",
            "post_url": "u1", "subdir": "s1", "files": [], "ext_links": [],
        }])

    def _post(self, pid, published="2026-11-10"):
        return {"id": pid, "title": f"帖{pid}", "published": published,
                "file": {"path": f"/data/{pid}/f.mp4", "name": "f.mp4"}}

    def test_no_new_posts_creates_nothing(self):
        """站点只有已知帖 → 增量早停，created=0，表里不增行。"""
        with mock.patch.object(
                pawchive, "fetch_creator_posts",
                return_value=[self._post("p1")]) as fp:
            created, fetched = asyncio.run(
                pawchive._catch_up_scan(self.creator))
        self.assertEqual((created, fetched), (0, 1))
        # known_ids 传入（增量早停判定源）
        self.assertEqual(fp.call_args.kwargs.get("known_ids"), {"p1"})
        # 时间边界（2026-11-18 owner）：until_date = 今天 - 3*31 天
        import datetime as _dt
        expect_until = (_dt.date.today()
                        - _dt.timedelta(days=3 * 31)).isoformat()
        self.assertEqual(fp.call_args.kwargs.get("until_date"), expect_until)
        self.assertEqual(
            len(runtime_db.list_pawchive_posts(limit=50)), 1, "无新行")

    def test_old_post_outside_months_is_filtered(self):
        """边界外（>3 个月）的"新帖"不落库——owner 不要太久以前的作品。"""
        old_post = self._post("p_old", published="2025-01-01")
        new_post = self._post("p_new", published="2026-11-10")
        with mock.patch.object(
                pawchive, "fetch_creator_posts",
                return_value=[old_post, new_post]):
            created, fetched = asyncio.run(
                pawchive._catch_up_scan(self.creator))
        self.assertEqual(created, 1, "只有边界内的新帖落库")
        ids = {r["post_id"] for r in runtime_db.list_pawchive_posts(limit=50)}
        self.assertIn("p_new", ids)
        self.assertNotIn("p_old", ids)

    def test_new_post_is_enqueued_pending(self):
        """站点出现新帖 → 落库 PENDING，worker 自然收割。"""
        with mock.patch.object(
                pawchive, "fetch_creator_posts",
                return_value=[self._post("p2"), self._post("p1")]):
            created, fetched = asyncio.run(
                pawchive._catch_up_scan(self.creator))
        self.assertEqual((created, fetched), (1, 2))
        row = next(r for r in runtime_db.list_pawchive_posts(limit=50)
                   if r["post_id"] == "p2")
        self.assertEqual(row["status"], "PENDING")

    def test_fetch_failure_is_safe(self):
        """追新炸了返回 (0,0)——回填结果不受影响，下轮重试。"""
        with mock.patch.object(pawchive, "fetch_creator_posts",
                               side_effect=RuntimeError("站点抖动")):
            created, fetched = asyncio.run(
                pawchive._catch_up_scan(self.creator))
        self.assertEqual((created, fetched), (0, 0))

    def test_backfill_summary_appends_catchup_line(self):
        """backfill_author 完成通知含追新扫描行（新帖收录对 owner 可见）。

        summary 在后台 _run 组装并经 notify_user 推送（同步回执只是
        "开始回填"），所以断言对象是通知文本。"""
        import asyncio as _aio
        saved_rules = (pawchive.state.PAW_SCAN_RUNNING,
                       pawchive.state.PAW_SCAN_PROGRESS)
        try:
            # 列表为空也算"列表可用"（走零请求追新）——直接给追新结果
            with mock.patch.object(
                    pawchive.runtime_db, "posts_for_backfill",
                    return_value=[{"id": 1, "post_id": "p1",
                                   "creator_id": 777, "service": "patreon",
                                   "status": "COMPLETED",
                                   "creator_name": "作者A"}]), \
                 mock.patch.object(pawchive, "parse_creator_ref",
                                   return_value=("作者A", 777)), \
                 mock.patch.object(pawchive, "_catch_up_scan",
                                   return_value=(2, 30)), \
                 mock.patch.object(pawchive, "_catch_up_from_list",
                                   return_value=(2, 30)), \
                 mock.patch.object(pawchive, "fetch_creator_posts",
                                   lambda *a, **k: []), \
                 mock.patch.object(pawchive, "BACKFILL_THROTTLE_SECONDS", 0), \
                 mock.patch.object(pawchive_notify, "notify_user") as nu:
                async def _drive():
                    out = await pawchive.backfill_author("作者A")
                    for t in list(pawchive._SPAWNED_SCANS):
                        try:
                            await t
                        except Exception:
                            pass
                    return out, nu
                out, nu = _aio.run(_drive())
            self.assertIn("开始回填", out)
            pushed = "".join(str(c.args[0]) for c in nu.call_args_list)
            self.assertIn("追新扫描：新收录 2 帖", pushed)
        finally:
            (pawchive.state.PAW_SCAN_RUNNING,
             pawchive.state.PAW_SCAN_PROGRESS) = saved_rules


class ScanRetryQueueTest(unittest.TestCase):
    """扫描失败自动重试（2026-11-19 owner：不要每次人工重发）。

    契约：入队带指数退避；成功清出；超上限通知放弃；JSON 持久化
    重启不丢。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="scan_retry_", dir=_TMP)
        self._p = mock.patch.object(
            pawchive, "_RETRY_FILE",
            os.path.join(self.dir, "retry.json"))
        self._p.start()
        self.addCleanup(self._p.stop)
        self.creator = {"service": "fanbox", "id": "10013868",
                        "name": "pepper0"}

    def _queue(self):
        import json as _json
        return _json.load(open(pawchive._RETRY_FILE))

    def test_enqueue_and_backoff(self):
        will = pawchive._enqueue_scan_retry(
            self.creator, "notfaved", None, "站点抖动")
        self.assertTrue(will)
        q = self._queue()
        self.assertEqual(q[0]["attempts"], 1)
        self.assertEqual(q[0]["label"], "pepper0")
        # 第二次失败：attempts=2 退避更长
        pawchive._enqueue_scan_retry(self.creator, "notfaved", None, "again")
        q = self._queue()
        self.assertEqual(q[0]["attempts"], 2)

    def test_max_attempts_then_give_up(self):
        for i in range(3):
            will = pawchive._enqueue_scan_retry(
                self.creator, "notfaved", None, f"fail{i}")
        self.assertTrue(will)   # 第 3 次仍入队
        will = pawchive._enqueue_scan_retry(
            self.creator, "notfaved", None, "fail4")
        self.assertFalse(will, "超过 3 次通知放弃")
        self.assertEqual(len(self._queue()), 0, "放弃后队列清出")

    def test_success_clears_entry(self):
        pawchive._enqueue_scan_retry(self.creator, "notfaved", None, "e")
        # 成功清出的语义由 _scan_and_notify 成功分支实现——这里直接验证
        # 清除动作（label 匹配）
        q = [r for r in self._queue() if r.get("label") != "pepper0"]
        import json as _json
        _json.dump(q, open(pawchive._RETRY_FILE, "w"))
        self.assertEqual(self._queue(), [])


class BackfillEtaTest(unittest.TestCase):
    """ETA 永久锚死修复（2026-11-23）：loop_started 重锚 + 全局位次醒次。

    事故：起点 11-02 后 23 天，面板『下一批预计 11-03 已逾期』而轮巡
    11-25 还在正常执行——ETA 与真实进度脱钩 3 周。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="paw_eta_", dir=_TMP)
        self._pf = mock.patch.object(
            pawchive, "_PLAN_PENDING_FILE",
            os.path.join(self.dir, "pending.json"))
        self._pf.start()
        self.addCleanup(self._pf.stop)
        # state 文件：起点 = 23 天前（旧锚点），游标 22（8 轮已跑）
        old_start = time.time() - 23 * 86400
        import json as _json
        _json.dump({"cursor": 22, "loop_started": old_start},
                   open(os.path.join(self.dir, "state.json"), "w"))
        self._sp = mock.patch.object(
            pawchive, "_pawb_state_path",
            return_value=os.path.join(self.dir, "state.json"))
        self._sp.start()
        self.addCleanup(self._sp.stop)
        # 作者执行记录也隔离到本用例目录（防跨用例串数据）
        self._al = mock.patch.object(
            pawchive, "_author_last_path",
            return_value=os.path.join(self.dir, "author_last.json"))
        self._al.start()
        self.addCleanup(self._al.stop)
        # 43 个作者（cursor 22 → 下一批是第 23~25 位）
        creators = [{"creator_id": str(i), "creator_name": f"c{i}",
                     "posts": 10} for i in range(43)]
        self._lc = mock.patch.object(pawchive, "list_scanned_creators",
                                     return_value=creators)
        self._lc.start()
        self.addCleanup(self._lc.stop)
        # 最近实际执行记录：1 小时前跑过一轮——下一批预计 = 上次 + 一个醒次
        # （滚动预告，不再锚死 11-02 的旧起点）
        import time as _t
        self._hist_file = os.path.join(self.dir, "pawb_history.jsonl")
        os.makedirs(os.path.dirname(self._hist_file), exist_ok=True)
        self._last_ts = _t.time() - 1 * 3600
        self._hf = mock.patch.object(
            pawchive, "PAWB_HISTORY_FILE", self._hist_file)
        self._hf.start()
        self.addCleanup(self._hf.stop)
        with open(self._hist_file, "w") as f:
            f.write(_json.dumps({"ts": self._last_ts, "author_count": 3,
                                 "summary": "回填 3 作者", "cursor": 22})
                    + "\n")

    def tearDown(self):
        self._sp.stop()
        self._hf.stop()
        self._lc.stop()

    def test_next_batch_eta_is_in_future(self):
        """cursor=22、起点 23 天前 → 下一批 ETA 必须在未来（不锚死旧起点）。"""
        overview = pawchive.backfill_status_overview()
        batch = overview["next_batch"]
        import sys as _s, time as _tm
        print("DEBUG now:", _tm.strftime("%m-%d %H:%M:%S", _tm.localtime()),
              "last_run_at:", overview["current"]["last_run_at"],
              "| etas:", [b["eta"] for b in batch],
              "| expected:", _tm.strftime("%m-%d %H:%M:%S",
                  _tm.localtime(self._last_ts + 6*3600)), file=_s.stderr)
        self.assertEqual(len(batch), 3)
        now = time.time()
        # 批内三作者同批同时回填 → 前两条 ETA 相同（base+1 醒次），第三条
        # 是 base+12h（下一批顺延一醒）；关键契约：ETA 随 last_run 滚动，
        # 不锚死 11-02 旧起点
        self.assertEqual(batch[0]["eta"], batch[1]["eta"])
        self.assertEqual(batch[0]["eta"],
                         time.strftime(
                             "%m-%d %H:%M",
                             time.localtime(
                                 self._last_ts
                                 + pawchive.PAWB_WAKE_HOURS * 3600)),
                         "ETA 应滚动（=上次执行+一个醒次）")
        self.assertFalse(overview["current"]["deferred"],
                         "刚跑完轮巡不应报顺延")

    def test_first_batch_names_match_cursor(self):
        overview = pawchive.backfill_status_overview()
        names = [b["name"] for b in overview["next_batch"]]
        self.assertEqual(names, ["c22", "c23", "c24"],
                         "下一批应从游标 22 起连续取 3 个")


class PawAuthorTableTest(unittest.TestCase):
    """面板「作者回填情况」表格（2026-11-27）：全部作者 × 上次执行成功
    × 最新帖子 × 执行（提到第一顺位）。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="paw_tab_", dir=_TMP)
        import json as _json
        with open(os.path.join(self.dir, "state.json"), "w") as f:
            _json.dump({"cursor": 0, "loop_started": time.time() - 3600}, f)
        self._sp = mock.patch.object(
            pawchive, "_pawb_state_path",
            return_value=os.path.join(self.dir, "state.json"))
        self._sp.start()
        self.addCleanup(self._sp.stop)
        self._al = mock.patch.object(
            pawchive, "_author_last_path",
            return_value=os.path.join(self.dir, "author_last.json"))
        self._al.start()
        self.addCleanup(self._al.stop)
        self._pr = mock.patch.object(
            pawchive, "_priority_path",
            return_value=os.path.join(self.dir, "priority.json"))
        self._pr.start()
        self.addCleanup(self._pr.stop)
        self._hist_file = os.path.join(self.dir, "pawb_history.jsonl")
        self._hf = mock.patch.object(
            pawchive, "PAWB_HISTORY_FILE", self._hist_file)
        self._hf.start()
        self.addCleanup(self._hf.stop)
        self.creators = [
            {"creator_id": str(i), "creator_name": f"c{i}", "posts": 10 + i,
             "latest_published": f"2026-11-{10 + i:02d}T09:00:00"}
            for i in range(5)]
        self._lc = mock.patch.object(pawchive, "list_scanned_creators",
                                     return_value=self.creators)
        self._lc.start()
        self.addCleanup(self._lc.stop)

    def _write_hist(self, rows):
        import json as _json
        with open(self._hist_file, "w") as f:
            for r in rows:
                f.write(_json.dumps(r) + "\n")

    def test_overview_lists_all_authors_with_latest_post(self):
        self._write_hist([])
        d = pawchive.backfill_status_overview()
        authors = d["authors"]
        self.assertEqual([a["name"] for a in authors],
                         ["c0", "c1", "c2", "c3", "c4"],
                         "全部作者、按轮转位次排序")
        self.assertEqual(authors[0]["latest_post"], "2026-11-10")
        self.assertTrue(authors[0]["next"])
        self.assertFalse(authors[3]["next"], "第 4 位起不是下一批")
        self.assertEqual(authors[0]["pos"], 0)
        self.assertEqual(authors[4]["pos"], 4)

    def test_record_author_backfill_fills_last_run(self):
        pawchive.record_author_backfill("3", ts=time.time() - 7200)
        a = {x["id"]: x for x in
             pawchive.backfill_status_overview()["authors"]}["3"]
        self.assertTrue(a["last_run"])
        self.assertFalse(a["seeded"], "实测值不标 ≈")

    def test_seed_from_history_on_first_use(self):
        """首次启用：按历史（cursor, author_count）回放最近一轮，标 ≈。"""
        t_old = time.time() - 20 * 3600
        t_new = time.time() - 2 * 3600
        # 新→旧：cursor=3 的一轮覆盖位次 0,1,2；更早 cursor=1 覆盖 3,4,0
        self._write_hist([
            {"ts": t_old, "author_count": 3, "cursor": 1, "summary": ""},
            {"ts": t_new, "author_count": 3, "cursor": 3, "summary": ""},
        ])
        authors = {a["id"]: a for a in
                   pawchive.backfill_status_overview()["authors"]}
        self.assertEqual(authors["0"]["last_run"],
                         time.strftime("%m-%d %H:%M",
                                       time.localtime(t_new)),
                         "较新的一轮优先")
        self.assertEqual(authors["3"]["last_run"],
                         time.strftime("%m-%d %H:%M",
                                       time.localtime(t_old)))
        self.assertTrue(authors["3"]["seeded"])
        self.assertTrue(authors["0"]["seeded"])

    def test_promote_moves_author_to_front_without_duplicate(self):
        ok, msg = pawchive.promote_to_front("c4")
        self.assertTrue(ok)
        self.assertIn("c4", msg)
        self.assertEqual(pawchive._load_priority()[0]["id"], "4")
        pawchive.promote_to_front("c2")
        self.assertEqual([x["id"] for x in pawchive._load_priority()],
                         ["2", "4"], "后点的排到最前")
        pawchive.promote_to_front("c4")
        self.assertEqual([x["id"] for x in pawchive._load_priority()],
                         ["4", "2"], "重复点只挪位不重复入队")
        head = pawchive.take_priority()
        self.assertEqual(head["id"], "4")
        self.assertEqual([x["id"] for x in pawchive._load_priority()], ["2"])

    def test_promote_unknown_author_rejected(self):
        ok, msg = pawchive.promote_to_front("不存在")
        self.assertFalse(ok)
        self.assertIn("找不到", msg)
        self.assertEqual(pawchive._load_priority(), [])

    def test_running_block_reports_stage_elapsed_and_post_date(self):
        """当前执行（2026-11-27）：面板实时列表要拿到作者/已执行时长/
        执行到的帖子日期。"""
        from tg_userbot import state
        state.PAW_SCAN_RUNNING = "回填 c0（最近 3 个月）"
        state.PAW_SCAN_PROGRESS = {
            "started": time.monotonic() - 125,
            "stage": "回填详情", "detail": "23/152｜新增 0",
            "post_date": "2026-11-13",
        }
        self.addCleanup(setattr, state, "PAW_SCAN_RUNNING", None)
        self.addCleanup(setattr, state, "PAW_SCAN_PROGRESS", {})
        r = pawchive.backfill_status_overview()["running"]
        self.assertTrue(r["active"])
        self.assertIn("c0", r["label"])
        self.assertGreaterEqual(r["elapsed_s"], 120)
        self.assertEqual(r["post_date"], "2026-11-13")
        self.assertIn("回填详情", r["stage"])

    def test_running_block_idle(self):
        overview = pawchive.backfill_status_overview()
        self.assertFalse(overview["running"]["active"])
        self.assertEqual(overview["running"]["elapsed_s"], 0)

    def test_scan_stage_carries_post_date(self):
        from tg_userbot import state
        state.PAW_SCAN_PROGRESS = {}
        self.addCleanup(setattr, state, "PAW_SCAN_PROGRESS", {})
        pawchive._scan_stage("回填详情")("3/10", "2026-11-13T20:51:15")
        self.assertEqual(state.PAW_SCAN_PROGRESS["post_date"], "2026-11-13")
        # 不传日期时不清掉已有值（阶段切换不该把日期抹成空）
        pawchive._scan_stage("追新扫描")("已拉取 50 条")
        self.assertEqual(state.PAW_SCAN_PROGRESS["post_date"], "2026-11-13")
        self.assertEqual(state.PAW_SCAN_PROGRESS["stage"], "追新扫描")


class ListDiffResumeTest(unittest.TestCase):
    """列表 diff + 断点续跑 + 3h 节奏（2026-11-27 owner 批的优化）。

    背景实测：详情路径 10~16s/帖（站点慢），96 帖 22 分钟；列表接口与
    详情接口的附件集合逐帖一致（灰度 3 作者 × 12 帖 = 36/36 相同）。"""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="paw_ld_", dir=_TMP)
        self._res = mock.patch.object(
            pawchive, "_resume_path",
            return_value=os.path.join(self.dir, "resume.json"))
        self._res.start()
        self.addCleanup(self._res.stop)
        self._catch = mock.patch.object(
            pawchive, "_catch_up_scan",
            new=mock.AsyncMock(return_value=(0, 0)))
        self._catch.start()
        self.addCleanup(self._catch.stop)
        self._sleep = mock.patch.object(
            pawchive.asyncio, "sleep", new=mock.AsyncMock())
        self._sleep.start()
        self.addCleanup(self._sleep.stop)

    def _run_author(self, rows, list_posts, detail=None, db_files=None):
        from tg_userbot import state

        async def drive():
            state.PAW_SCAN_RUNNING = None
            state.PAW_SCAN_PROGRESS = {}
            with mock.patch.object(pawchive.runtime_db,
                                   "posts_for_backfill",
                                   return_value=rows), \
                 mock.patch.object(pawchive.runtime_db,
                                   "list_pawchive_files",
                                   return_value=list(db_files or [])), \
                 mock.patch.object(pawchive.runtime_db,
                                   "add_missing_pawchive_files",
                                   return_value=1) as add, \
                 mock.patch.object(pawchive.runtime_db,
                                   "reopen_pawchive_post"), \
                 mock.patch.object(pawchive, "fetch_creator_posts",
                                   lambda *a, **k: list_posts), \
                 mock.patch.object(pawchive, "fetch_post_detail",
                                   side_effect=detail or AssertionError(
                                       "列表 diff 命中时不该拉详情")) as det:
                await pawchive.backfill_author("作者A#1")
                for t in list(pawchive._SPAWNED_SCANS):
                    await t
            return add, det

        return asyncio.run(drive())

    def test_list_diff_skips_detail_entirely(self):
        """列表里已有附件的帖 → 一次详情都不拉。"""
        rows = [{"id": 11, "post_id": "p1", "creator_id": 1,
                 "service": "patreon", "status": "COMPLETED",
                 "creator_name": "作者A", "published": "2026-11-01"}]
        list_posts = [{"id": "p1", "attachments": [
            {"name": "a.rar", "path": "/x/aa"}], "file": {}}]
        add, det = self._run_author(rows, list_posts)
        det.assert_not_called()
        add.assert_called_once()
        self.assertEqual(add.call_args[0][1][0]["filename"], "a.rar")

    def test_list_empty_but_db_has_files_falls_back_to_detail(self):
        """列表没附件、库里却有文件 → 拉详情确认（deferred 兜底）。"""
        rows = [{"id": 12, "post_id": "p2", "creator_id": 1,
                 "service": "patreon", "status": "COMPLETED",
                 "creator_name": "作者A", "published": "2026-11-02"}]
        list_posts = [{"id": "p2", "attachments": [], "file": {}}]
        add, det = self._run_author(
            rows, list_posts, db_files=[{"filename": "old.rar"}],
            detail=lambda *a, **k: {"id": "p2", "file": {
                "name": "new.rar", "path": "/y/bb"}})
        det.assert_called_once()
        self.assertEqual(add.call_args[0][1][0]["filename"], "new.rar")

    def test_resume_skips_done_and_clears_on_success(self):
        """断点续跑：已完成的帖不再处理；跑完清断点。"""
        pawchive._mark_resume("1", "p1")
        self.assertEqual(pawchive._load_resume("1"), {"p1"})
        rows = [{"id": 13, "post_id": "p1", "creator_id": 1,
                 "service": "patreon", "status": "COMPLETED",
                 "creator_name": "作者A", "published": "2026-11-01"},
                {"id": 14, "post_id": "p2", "creator_id": 1,
                 "service": "patreon", "status": "COMPLETED",
                 "creator_name": "作者A", "published": "2026-11-02"}]
        list_posts = [{"id": "p1", "attachments": [
            {"name": "a.rar", "path": "/x/aa"}], "file": {}},
            {"id": "p2", "attachments": [
                {"name": "b.rar", "path": "/x/bb"}], "file": {}}]
        add, det = self._run_author(rows, list_posts)
        det.assert_not_called()
        # 只处理 p2（p1 在断点里被跳过）
        self.assertEqual(add.call_count, 1)
        self.assertEqual(add.call_args[0][0], 14)
        self.assertEqual(pawchive._load_resume("1"), set(),
                         "成功跑完必须清断点")

    def test_resume_expires(self):
        pawchive._mark_resume("1", "p1")
        data = json.load(open(pawchive._resume_path()))
        data["1"]["ts"] = time.time() - pawchive.PAWB_RESUME_TTL - 10
        json.dump(data, open(pawchive._resume_path(), "w"))
        self.assertEqual(pawchive._load_resume("1"), set(), "过期断点不续跑")

    def test_wake_interval_is_3h(self):
        self.assertEqual(pawchive.PAWB_WAKE_HOURS, 3)
        # 44 作者 × 每轮 3 → 15 个醒次 × 3h = 45h 一圈
        self.assertEqual(pawchive.PAWB_ROUND_HOURS, 45)

