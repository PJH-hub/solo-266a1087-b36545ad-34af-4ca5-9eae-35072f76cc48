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
                "SELECT cursor_seq, revision FROM sync_state WHERE id = 1"
            ).fetchone())
        return products, queue, state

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
