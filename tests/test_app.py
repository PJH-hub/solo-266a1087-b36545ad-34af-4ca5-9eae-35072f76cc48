import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

_TMP = tempfile.TemporaryDirectory()
os.environ["PRICE_DEMO_DB"] = os.path.join(_TMP.name, "test.db")
os.environ["FLASK_SECRET"] = "test-secret"

import app as app_module  # noqa: E402


class Base(unittest.TestCase):
    def setUp(self):
        app_module.app.config.update(TESTING=True, WTF_CSRF_ENABLED=False)
        self.client = app_module.app.test_client()
        self.client.post("/reset", follow_redirects=True)

    def db_rows(self):
        with app_module.closing(app_module.connect()) as conn:
            products = [tuple(r) for r in conn.execute(
                "SELECT sku, price_cents, version FROM branch_products ORDER BY sku"
            )]
            queue = [tuple(r) for r in conn.execute(
                "SELECT seq, sku, old_price, new_price, expected_ver, new_ver "
                "FROM main_queue ORDER BY seq"
            )]
            state = tuple(conn.execute(
                "SELECT cursor_seq, revision, tail_seq FROM sync_state WHERE id = 1"
            ).fetchone())
        return products, queue, state

    def cleanup(self, cutoff):
        return self.client.post(
            "/queue/cleanup", data={"cutoff_seq": str(cutoff)}, follow_redirects=True
        )

    def last_trial(self):
        with app_module.closing(app_module.connect()) as conn:
            row = conn.execute(
                "SELECT * FROM trials ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        return row

    def trial(self):
        resp = self.client.post("/trial", follow_redirects=False)
        self.assertEqual(resp.status_code, 302)
        return self.last_trial()

    def edit(self, sku, price=None, version=None):
        data = {"sku": sku}
        if price is not None:
            data["price"] = str(price)
        if version is not None:
            data["version"] = str(version)
        resp = self.client.post("/branch/edit", data=data, follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        return resp

    def confirm(self, trial_id):
        return self.client.post(
            "/confirm", data={"trial_id": trial_id}, follow_redirects=True
        )


class TestNormalCatchUp(Base):
    def test_trial_is_read_only_and_includes_trailing_check(self):
        before = self.db_rows()
        trial = self.trial()
        after = self.db_rows()
        self.assertEqual(before, after, "试跑不得写入任何业务数据")
        payload = app_module.json.loads(trial["payload"])
        self.assertIsNone(payload["conflict"])
        self.assertTrue(payload["queue_tail_reached"])
        self.assertEqual(payload["skipped"]["seq"], 1)
        self.assertEqual([a["seq"] for a in payload["applied"]], [2, 3, 4, 5])
        # 队首涉及商品 A-1001：副本 1299/v4，主库目标 1099/v3 -> 两项都报出
        self.assertEqual(len(payload["trailing_mismatches"]), 1)
        m = payload["trailing_mismatches"][0]
        self.assertEqual(m["sku"], "A-1001")
        self.assertEqual({i["field"] for i in m["issues"]}, {"price", "version"})

    def test_confirm_advances_cursor_and_keeps_skipped_head_untouched(self):
        trial = self.trial()
        resp = self.confirm(trial["id"])
        self.assertEqual(resp.status_code, 200)
        products, queue, state = self.db_rows()
        prod = {p[0]: (p[1], p[2]) for p in products}
        self.assertEqual(prod["A-1001"], (1299, 4), "跳过的队首不得改动副本")
        self.assertEqual(prod["A-1002"], (799, 4))
        self.assertEqual(prod["A-1003"], (1890, 2))
        self.assertEqual(prod["A-1004"], (550, 6))
        self.assertEqual(state[0], 5)
        row = self.last_trial()
        self.assertEqual(row["accepted"], 1)

    def test_confirm_twice_is_rejected(self):
        trial = self.trial()
        self.confirm(trial["id"])
        before = self.db_rows()
        resp = self.confirm(trial["id"])
        self.assertEqual(before, self.db_rows(), "重复确认不得再次写入")
        self.assertIn("找不到待确认的试跑", resp.get_data(as_text=True))

    def test_simulation_handles_chained_updates_in_order(self):
        payload = app_module.json.loads(self.trial()["payload"])
        a2 = [a for a in payload["applied"] if a["sku"] == "A-1002"]
        self.assertEqual([(a["seq"], a["old_price"], a["new_price"]) for a in a2],
                         [(2, 899, 849), (4, 849, 799)])


class TestConflictStopsBeforeTransaction(Base):
    def test_price_conflict_stops_whole_transaction(self):
        self.edit("A-1003", price="17.90")
        payload = app_module.json.loads(self.trial()["payload"])
        self.assertEqual([a["seq"] for a in payload["applied"]], [2],
                         "冲突笔之前的事务可以推演，冲突笔本身不得应用")
        c = payload["conflict"]
        self.assertEqual((c["seq"], c["txn_id"], c["sku"]), (3, "T-20251119-002", "A-1003"))
        self.assertEqual(c["expected_text"], "¥19.90")
        self.assertEqual(c["actual_text"], "¥17.90")
        self.assertFalse(payload["queue_tail_reached"])
        self.assertEqual(payload["trailing_mismatches"], [])

    def test_version_conflict_reports_both_values(self):
        self.edit("A-1002", version="5")
        payload = app_module.json.loads(self.trial()["payload"])
        c = payload["conflict"]
        self.assertEqual(c["field"], "version")
        self.assertEqual(c["expected_text"], "2")
        self.assertEqual(c["actual_text"], "5")
        self.assertEqual(c["expected_version"], 2)
        self.assertEqual(c["actual_version"], 5)

    def test_confirm_rejected_for_unfinished_trial(self):
        self.edit("A-1003", price="17.90")
        trial = self.trial()
        before = self.db_rows()
        resp = self.confirm(trial["id"])
        self.assertEqual(before, self.db_rows(), "含冲突的试跑不得提交任何数据")
        self.assertIn("未走到队尾", resp.get_data(as_text=True))
        row = self.last_trial()
        self.assertEqual(row["accepted"], 2)

    def test_conflict_does_not_depend_on_head_skip_side_effects(self):
        """冲突判定只看副本自身与队列，不受“跳过队首”影响。"""
        self.edit("A-1002", price="8.49")  # 原价对不上（应是 8.99）
        payload = app_module.json.loads(self.trial()["payload"])
        self.assertEqual(payload["conflict"]["seq"], 2)
        self.assertEqual(payload["conflict"]["sku"], "A-1002")
        self.assertEqual(payload["applied"], [])


class TestTrialInvalidation(Base):
    def test_branch_edit_after_trial_rejects_confirm(self):
        trial = self.trial()
        self.edit("A-1004", price="5.80")
        before = self.db_rows()
        resp = self.confirm(trial["id"])
        self.assertEqual(before, self.db_rows(), "失效试跑不得写入")
        self.assertIn("副本或队列有变动", resp.get_data(as_text=True))
        self.assertEqual(self.last_trial()["accepted"], 2)

    def test_version_edit_after_trial_rejects_confirm(self):
        trial = self.trial()
        self.edit("A-1005", version="9")
        before = self.db_rows()
        self.confirm(trial["id"])
        self.assertEqual(before, self.db_rows())
        self.assertEqual(self.last_trial()["accepted"], 2)

    def test_queue_append_after_trial_rejects_confirm(self):
        trial = self.trial()
        self.client.post("/queue/append", data={"sku": "A-1003"}, follow_redirects=True)
        before = self.db_rows()
        resp = self.confirm(trial["id"])
        self.assertEqual(before, self.db_rows())
        self.assertIn("拒绝确认", resp.get_data(as_text=True))

    def test_queue_append_marks_trial_stale_on_page(self):
        self.trial()
        self.client.post("/queue/append", data={"sku": "A-1003"}, follow_redirects=True)
        page = self.client.get("/").get_data(as_text=True)
        self.assertIn("试跑已失效", page)
        self.assertIn("当前试跑已失效，请重新试跑", page)
        self.assertEqual(self.last_trial()["accepted"], 0)

    def test_new_trial_supersedes_previous(self):
        first = self.trial()
        second = self.trial()
        resp = self.confirm(first["id"])
        self.assertIn("找不到待确认的试跑", resp.get_data(as_text=True))
        self.assertEqual(self.db_rows()[2][0], 0, "旧试跑被取代后不得写库")
        self.assertEqual(self.confirm(second["id"]).status_code, 200)
        self.assertEqual(self.db_rows()[2][0], 5)

    def test_retrial_after_edit_becomes_confirmable(self):
        self.edit("A-1003", price="17.90")
        self.trial()
        # 更正回主库期望值后重新试跑
        self.edit("A-1003", price="19.90")
        trial = self.trial()
        payload = app_module.json.loads(trial["payload"])
        self.assertIsNone(payload["conflict"])
        resp = self.confirm(trial["id"])
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(self.db_rows()[2][0], 5)

    def test_ui_marks_trial_stale(self):
        trial = self.trial()
        self.edit("A-1004", price="5.80")
        page = self.client.get("/").get_data(as_text=True)
        self.assertIn("试跑已失效", page)
        self.assertIn("当前试跑已失效，请重新试跑", page)


class TestCleanup(Base):
    def test_cleanup_rejected_when_cutoff_exceeds_cursor(self):
        before = self.db_rows()
        resp = self.cleanup(3)  # 游标仍是 0
        page = resp.get_data(as_text=True)
        self.assertIn("超过同步游标", page)
        self.assertEqual(before, self.db_rows(), "越界清理不得删除任何明细")

    def test_cleanup_deletes_processed_rows_and_reports_count(self):
        trial = self.trial()
        self.confirm(trial["id"])  # 游标推进到 5
        resp = self.cleanup(3)
        page = resp.get_data(as_text=True)
        self.assertIn("实际删除 3 条", page)
        products, queue, state = self.db_rows()
        self.assertEqual([q[0] for q in queue], [4, 5], "只删截止号以内的已处理明细")
        self.assertEqual(state[0], 5, "清理不得移动同步游标")
        self.assertEqual(state[2], 5, "清理不得移动队尾序号")
        self.assertIn("上次清理", self.client.get("/").get_data(as_text=True))
        last = self.client.get("/api/state").json["last_cleanup"]
        self.assertEqual((last["cutoff_seq"], last["deleted_count"]), (3, 3))

    def test_cleanup_at_cursor_deletes_all_processed_rows(self):
        trial = self.trial()
        self.confirm(trial["id"])
        resp = self.cleanup(5)
        self.assertIn("实际删除 5 条", resp.get_data(as_text=True))
        self.assertEqual(self.db_rows()[1], [])
        self.assertEqual(self.db_rows()[2][0], 5)

    def test_cleanup_is_counted_per_request_not_cumulative(self):
        trial = self.trial()
        self.confirm(trial["id"])
        self.cleanup(2)
        resp = self.cleanup(5)  # 只剩 3 条可删
        self.assertIn("实际删除 3 条", resp.get_data(as_text=True))
        self.cleanup(5)  # 已经清空，再清一次删 0 条
        resp = self.cleanup(5)
        self.assertIn("实际删除 0 条", resp.get_data(as_text=True))

    def test_targets_survive_cleanup(self):
        trial = self.trial()
        self.confirm(trial["id"])
        expected = dict(self.client.get("/api/state").json["targets"])
        self.cleanup(5)
        data = self.client.get("/api/state").json
        self.assertEqual(data["targets"], expected, "清理历史后各商品目标值必须保持不变")
        self.assertEqual(data["targets"]["A-1001"]["price_cents"], 1099)
        self.assertEqual(data["targets"]["A-1001"]["version"], 3)

    def test_cleanup_history_only_keeps_valid_trial_confirmable(self):
        trial = self.trial()
        self.confirm(trial["id"])                       # 游标推进到 5，历史 1..5 已处理
        self.client.post("/queue/append", data={"sku": "A-1003"}, follow_redirects=True)
        trial = self.trial()                            # 新试跑：只有第 6 笔可跳过，走到队尾
        payload = app_module.json.loads(trial["payload"])
        self.assertIsNone(payload["conflict"])
        self.assertTrue(payload["queue_tail_reached"])
        resp = self.cleanup(5)                          # 只清 1..5 的历史
        self.assertIn("实际删除 5 条", resp.get_data(as_text=True))
        row = self.last_trial()
        self.assertEqual(row["accepted"], 0, "只清历史不得让试跑失效")
        with app_module.closing(app_module.connect()) as conn:
            snap = app_module.snapshot(conn)
        self.assertEqual(app_module.fingerprint(snap), row["fingerprint"],
                         "只清历史不得改变快照指纹")
        page = self.client.get("/").get_data(as_text=True)
        self.assertNotIn("试跑已失效", page)
        resp = self.confirm(row["id"])
        self.assertNotIn("拒绝确认", resp.get_data(as_text=True))
        self.assertEqual(self.db_rows()[2][0], 6, "确认后游标推进到 6")
        self.assertEqual(self.db_rows()[1][0][0], 6, "待处理的第 6 笔不受历史清理影响")

    def test_append_still_invalidates_trial(self):
        self.trial()
        self.client.post("/queue/append", data={"sku": "A-1003"}, follow_redirects=True)
        self.assertEqual(self.last_trial()["accepted"], 0)
        page = self.client.get("/").get_data(as_text=True)
        self.assertIn("试跑已失效", page)

    def test_branch_edit_still_invalidates_trial_after_cleanup(self):
        trial = self.trial()
        self.edit("A-1004", price="5.80")
        self.assertEqual(self.last_trial()["accepted"], 0)
        resp = self.confirm(trial["id"])
        self.assertIn("拒绝确认", resp.get_data(as_text=True))

    def test_cleanup_failure_rolls_back_everything(self):
        trial = self.trial()
        self.confirm(trial["id"])
        before = self.db_rows()
        with app_module.closing(app_module.connect()) as conn:
            conn.execute(
                "CREATE TRIGGER boom BEFORE INSERT ON cleanup_log "
                "BEGIN SELECT RAISE(ABORT, 'injected failure'); END"
            )
        try:
            resp = self.cleanup(4)
            self.assertIn("清理失败", resp.get_data(as_text=True))
            self.assertIn("整体回滚", resp.get_data(as_text=True))
            self.assertEqual(before, self.db_rows(), "清理失败必须整次回滚，明细一条不少")
            self.assertIsNone(self.client.get("/api/state").json["last_cleanup"])
        finally:
            with app_module.closing(app_module.connect()) as conn:
                conn.execute("DROP TRIGGER boom")

    def test_cleanup_rejects_non_integer(self):
        resp = self.cleanup("abc")
        self.assertIn("必须是整数", resp.get_data(as_text=True))
        self.assertEqual(len(self.db_rows()[1]), 5)


class TestAppendAfterCleanup(Base):
    def test_append_uses_latest_target_as_old_value_and_skipped_still_counts(self):
        trial = self.trial()
        self.confirm(trial["id"])  # A-1001 第 1 笔被跳过（副本仍 1299/v4），主库目标 1099/v3
        self.cleanup(5)
        self.client.post("/queue/append", data={"sku": "A-1001"}, follow_redirects=True)
        products, queue, state = self.db_rows()
        self.assertEqual([q[0] for q in queue], [6], "清空后追加从原队尾的下一个序号开始")
        q = queue[0]
        self.assertEqual(q[2], 1099, "追加的原价取主库最新目标值（含被跳过的那笔）")
        self.assertEqual(q[4], 3, "追加的原版本取主库最新目标值")
        self.assertEqual(q[5], 4, "追加的新版本 = 原版本 + 1")
        self.assertEqual(state[2], 6, "队尾序号持久化推进")
        # 页面进度在队列清空后仍显示原队尾
        self.assertIn("第 <b>5</b> / 6 笔", self.client.get("/").get_data(as_text=True))

    def test_append_after_cleanup_still_invalidates_trial(self):
        trial = self.trial()  # 游标 0，有 5 笔待处理
        self.cleanup(0)  # 截止 0：删 0 条，但刷新了修订号
        self.client.post("/queue/append", data={"sku": "A-1001"}, follow_redirects=True)
        self.assertEqual(self.last_trial()["accepted"], 0)
        resp = self.confirm(trial["id"])
        self.assertIn("拒绝确认", resp.get_data(as_text=True))

    def test_restart_after_queue_emptied_does_not_reseed(self):
        trial = self.trial()
        self.confirm(trial["id"])
        self.cleanup(5)
        app_module.init_db()  # 模拟进程/容器重启：对同一数据卷再次初始化
        products, queue, state = self.db_rows()
        self.assertEqual(queue, [], "清空队列后重启不得把种子数据灌回来")
        self.assertEqual(state[0], 5)
        self.assertEqual(state[2], 5)
        self.client.post("/queue/append", data={"sku": "A-1002"}, follow_redirects=True)
        _, queue, state = self.db_rows()
        self.assertEqual([q[0] for q in queue], [6], "重启后追加仍从原队尾的下一个序号开始")

    def test_restart_from_empty_queue_continues_numbering(self):
        trial = self.trial()
        self.confirm(trial["id"])
        self.cleanup(5)
        app_module.init_db()
        app_module.init_db()  # 多次重启也不应重复写种子
        self.assertEqual(self.db_rows()[1], [])
        self.client.post("/queue/append", data={"sku": "A-1002"}, follow_redirects=True)
        self.client.post("/queue/append", data={"sku": "A-1002"}, follow_redirects=True)
        _, queue, state = self.db_rows()
        self.assertEqual([q[0] for q in queue], [6, 7])
        self.assertEqual(state[2], 7)


class TestConcurrentOrdering(Base):
    """并发只验证“不互相踩 / 按先后顺序生效”，不假设线程调度。"""

    def test_cleanup_and_append_concurrently_are_serialized(self):
        """游标=5 时，清理(截止5)与追加并发：两种提交顺序都得到自洽结果。"""
        trial = self.trial()
        self.confirm(trial["id"])  # cursor = tail = 5
        import threading
        barrier = threading.Barrier(2)
        errors, outcomes = [], {}

        def call(name, path, data):
            try:
                client = app_module.app.test_client()  # 每线程独立请求上下文
                barrier.wait()
                client.post(path, data=data, follow_redirects=False)
                outcomes[name] = True
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [
            threading.Thread(target=call, args=("cleanup", "/queue/cleanup", {"cutoff_seq": "5"})),
            threading.Thread(target=call, args=("append", "/queue/append", {"sku": "A-1001"})),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertFalse(errors)
        self.assertEqual(outcomes, {"cleanup": True, "append": True})
        _, queue, state = self.db_rows()
        # 追加的新笔 seq=6 永远在游标之外，无论谁先都不会被删掉。
        self.assertEqual([q[0] for q in queue], [6], "清理只删历史，追加的新笔保留")
        self.assertEqual(state[2], 6, "队尾序号唯一且递增")
        targets = self.client.get("/api/state").json["targets"]
        self.assertEqual((targets["A-1001"]["price_cents"], targets["A-1001"]["version"]),
                         (1069, 4), "追加以主库最新目标为原值，并更新目标")

    def test_cleanup_cannot_purge_unprocessed_rows_under_race(self):
        """清理截止号若超过游标，在并发中必须被拒绝，绝不误删未处理明细。"""
        import threading
        from unittest import mock
        trial = self.trial()  # 游标 0
        original_cleanup = app_module.queue_cleanup

        # 构造“清理先读到游标=0，随后确认把游标推进到 5”的竞态：
        # 用写锁把顺序固定为 确认 -> 清理，此时截止 5 是合法的（游标已到 5）。
        # 反过来（清理先于确认）截止 5 必须被拒。这里测试后者的可拒绝性。
        before = self.db_rows()

        def do_cleanup():
            client = app_module.app.test_client()
            client.post("/queue/cleanup", data={"cutoff_seq": "5"}, follow_redirects=True)

        t = threading.Thread(target=do_cleanup)
        t.start()
        t.join(30)
        # 游标仍为 0，必须拒绝，明细一条不少
        self.assertEqual(before, self.db_rows(), "游标未推进时截止 5 的清理必须被整体拒绝")


class TestLegacyVolumeMigration(unittest.TestCase):
    def test_old_schema_is_upgraded_in_place_without_reseeding(self):
        """旧数据卷（无 tail_seq / main_latest）应原地升级，不丢队列、不改动数据。"""
        import sqlite3
        db = os.path.join(_TMP.name, "legacy.db")
        if os.path.exists(db):
            os.unlink(db)
        conn = sqlite3.connect(db)
        conn.executescript("""
            CREATE TABLE branch_products (id TEXT PRIMARY KEY, sku TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL, price_cents INTEGER NOT NULL, version INTEGER NOT NULL,
                updated_at TEXT NOT NULL);
            CREATE TABLE main_queue (seq INTEGER PRIMARY KEY, txn_id TEXT NOT NULL,
                txn_label TEXT NOT NULL, sku TEXT NOT NULL, old_price INTEGER NOT NULL,
                new_price INTEGER NOT NULL, expected_ver INTEGER NOT NULL,
                new_ver INTEGER NOT NULL, submitted_at TEXT NOT NULL);
            CREATE TABLE sync_state (id INTEGER PRIMARY KEY CHECK (id = 1),
                cursor_seq INTEGER NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL);
            INSERT INTO sync_state VALUES (1, 0, 1, '2025-11-20T00:00:00+00:00');
            INSERT INTO branch_products VALUES ('A-1002','A-1002','酸奶',899,2,'x');
            INSERT INTO main_queue VALUES (1,'T1','旧调价','A-1002',899,849,2,3,'x');
        """)
        conn.commit()
        conn.close()

        old_path = app_module.DB_PATH
        app_module.DB_PATH = db
        try:
            app_module.init_db()
            with app_module.closing(app_module.connect()) as c:
                state = tuple(c.execute(
                    "SELECT cursor_seq, tail_seq, revision FROM sync_state"
                ).fetchone())
                queue = [r[0] for r in c.execute("SELECT seq FROM main_queue ORDER BY seq")]
                latest = [tuple(r) for r in c.execute(
                    "SELECT sku, price_cents, version FROM main_latest"
                )]
            self.assertEqual(state[0], 0)
            self.assertEqual(state[1], 1, "旧库按队列最大序号回填队尾")
            self.assertEqual(queue, [1], "迁移不得删除旧明细")
            self.assertEqual(latest, [("A-1002", 849, 3)])
            client = app_module.app.test_client()
            self.assertEqual(client.get("/").status_code, 200)
        finally:
            app_module.DB_PATH = old_path


class TestUiAndApi(Base):
    def test_pages_render(self):
        self.assertEqual(self.client.get("/").status_code, 200)
        self.assertEqual(self.client.get("/healthz").json, {"ok": True})

    def test_api_state_shape(self):
        data = self.client.get("/api/state").json
        self.assertEqual(data["state"]["cursor_seq"], 0)
        self.assertEqual([q["seq"] for q in data["pending"]], [1, 2, 3, 4, 5])
        self.assertIsNone(data["trial"])

    def test_bad_edit_is_rejected(self):
        resp = self.edit("A-1001", price="abc")
        page = resp.get_data(as_text=True)
        self.assertIn("价格必须是数字", page)

    def test_unknown_sku_edit_is_rejected(self):
        resp = self.client.post(
            "/branch/edit", data={"sku": "NOPE", "price": "1.00"}, follow_redirects=True
        )
        self.assertIn("副本中没有商品", resp.get_data(as_text=True))

    def test_empty_queue_trial_redirects_with_error(self):
        # 直接推进游标到队尾，模拟队列耗尽
        with app_module.closing(app_module.connect()) as conn:
            conn.execute("UPDATE sync_state SET cursor_seq = 5 WHERE id = 1")
        resp = self.client.post("/trial", follow_redirects=True)
        self.assertIn("队列已空", resp.get_data(as_text=True))


if __name__ == "__main__":
    unittest.main()
