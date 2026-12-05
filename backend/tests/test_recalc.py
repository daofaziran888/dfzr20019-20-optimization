"""待复算批次场景测试：检索口径、幂等转交、按桥段核查。

运行前把 WORKBENCH_DB / RECALC_DB 指到临时目录，避免污染运行数据；
每个用例前把两个库重置回种子状态。
"""

from contextlib import closing
import json
import os
from pathlib import Path
import tempfile
import unittest

_TMP = tempfile.mkdtemp(prefix="recalc_test_")
os.environ.setdefault("WORKBENCH_DB", str(Path(_TMP) / "workbench.sqlite3"))
os.environ.setdefault("RECALC_DB", str(Path(_TMP) / "recalc.sqlite3"))

from fastapi import HTTPException

from app import recalc_feature
from app.recalc_feature import RecheckPayload, VerifyPayload
from app.seed import SEED_ROWS
from app.store import store

W1 = "2026-09-01T00:00:00/2026-09-01T06:00:00"
W3 = "2026-09-03T00:00:00/2026-09-03T06:00:00"


def reset_stores():
    with recalc_feature.database() as conn:
        conn.execute("DELETE FROM recalc_cards")
    with closing(store.connect()) as db, db:
        for name, rows in SEED_ROWS.items():
            db.execute(
                "UPDATE modules SET records=? WHERE name=?",
                (json.dumps(rows, ensure_ascii=False), name),
            )


def transfer_b17():
    return recalc_feature.transfer_recheck(
        RecheckPayload(批次编号="B17", 桥段="S1", 原窗口=W1, 阈值版本="TH-V1", 评估员="评估员甲")
    )


class RecalcSearchTests(unittest.TestCase):
    def setUp(self):
        reset_stores()

    def test_old_threshold_members_found_after_version_change(self):
        result = recalc_feature.search_batches(桥段="S1", 阈值版本="TH-V1")
        refs = {(item["登记编号"], item["批次版本"]) for item in result["items"]}
        self.assertIn(("B17", 1), refs)
        batch = next(
            item for item in result["items"]
            if item["登记编号"] == "B17" and item["批次版本"] == 1
        )
        self.assertTrue(batch["冻结"] and batch["送审"])
        members = {m["读数"]: m for m in batch["成员"]}
        self.assertEqual(set(members), {"R19", "R21"})
        # 换版后曾采用旧上限的成员仍可按 TH-V1 查到
        self.assertEqual(members["R21"]["阈值版本"], "TH-V1")
        # R19 新一版已更正到 S2，但快照原依据仍可追
        self.assertEqual(members["R19"]["当前桥段"], "S2")
        self.assertIn("原所属桥段S1", members["R19"]["可追溯"])

    def test_same_name_threshold_other_segment_excluded(self):
        result = recalc_feature.search_batches(桥段="S1", 阈值版本="TH-V1")
        refs = {(item["登记编号"], item["批次版本"]) for item in result["items"]}
        self.assertNotIn(("B23", 1), refs)  # 另一桥段的同名阈值
        self.assertNotIn(("B17", 2), refs)  # 新一版的别段时段
        other = recalc_feature.search_batches(桥段="S2", 阈值版本="TH-V1")
        other_refs = {(item["登记编号"], item["批次版本"]) for item in other["items"]}
        self.assertIn(("B23", 1), other_refs)

    def test_window_intersection_tracks_actual_members(self):
        result = recalc_feature.search_batches(
            桥段="S1", 窗口起="2026-09-01T01:00:00", 窗口止="2026-09-01T03:00:00"
        )
        batch = next(item for item in result["items"] if item["登记编号"] == "B17")
        self.assertEqual([m["读数"] for m in batch["成员"]], ["R19"])  # R21 在交集外
        empty = recalc_feature.search_batches(
            桥段="S1", 窗口起="2026-09-05T00:00:00", 窗口止="2026-09-05T06:00:00"
        )
        self.assertEqual(empty["total"], 0)

    def test_pagination(self):
        first = recalc_feature.search_batches(page=1, size=2)
        self.assertEqual(len(first["items"]), 2)
        self.assertGreaterEqual(first["total"], 3)
        second = recalc_feature.search_batches(page=2, size=2)
        self.assertNotEqual(
            [item["id"] for item in first["items"]],
            [item["id"] for item in second["items"]],
        )

    def test_bad_window_param_rejected(self):
        with self.assertRaises(HTTPException) as ctx:
            recalc_feature.search_batches(窗口起="not-a-time")
        self.assertEqual(ctx.exception.status_code, 422)


class RecalcTransferTests(unittest.TestCase):
    def setUp(self):
        reset_stores()

    def test_transfer_records_card_with_gaps_and_members(self):
        result = transfer_b17()
        self.assertFalse(result["已存在"])
        card = result["复算案"]
        self.assertEqual(card["登记编号"], "RECALC-0001")
        self.assertEqual(card["原事件编号"], "ANOM-B17-1")
        self.assertEqual(card["状态"], "待核查")
        members = {m["读数"]: m for m in card["成员"]}
        # 只含原窗口原桥段成员，B17 新一版新增的别段时段不并入
        self.assertEqual(set(members), {"R19", "R21"})
        for member in card["成员"]:
            self.assertTrue(member["采集时刻"].startswith("2026-09-01"))
        # R21 进入带缺项的复算案，作为可补核成员
        self.assertEqual(members["R21"]["核查角色"], "可补核成员")
        self.assertFalse(members["R21"]["随原申请待确认"])
        # R19 已迁出本段：保留原历史依据，作为缺项
        self.assertEqual(members["R19"]["核查角色"], "历史成员")
        self.assertEqual(members["R19"]["原依据"]["快照桥段"], "S1")
        self.assertEqual(members["R19"]["原依据"]["阈值版本"], "TH-V1")
        self.assertEqual([g["读数"] for g in card["缺项"]], ["R19"])

    def test_recheck_event_separate_from_origin(self):
        transfer_b17()
        rows = store.rows("anomaly_detect")
        origin = next(r for r in rows if r.get("登记编号") == "ANOM-B17-1")
        recheck = next(r for r in rows if r.get("登记编号") == "ANOM-RE-0001")
        self.assertEqual(origin["status"], "已确认")  # 原事件未被改动
        self.assertEqual(recheck["异常类型"], "复算核查")
        self.assertEqual(recheck["status"], "待确认")
        self.assertEqual(recheck["原事件编号"], "ANOM-B17-1")
        self.assertEqual(recheck["复算桥段"], "S1")
        self.assertEqual(recheck["复算卡号"], "RECALC-0001")

    def test_duplicate_transfer_idempotent(self):
        first = transfer_b17()["复算案"]
        again = transfer_b17()
        self.assertTrue(again["已存在"])
        self.assertEqual(again["复算案"]["id"], first["id"])
        rechecks = [
            r for r in store.rows("anomaly_detect") if r.get("异常类型") == "复算核查"
        ]
        self.assertEqual(len(rechecks), 1)  # 同一旧窗口最多一个复算案

    def test_pending_member_stays_with_origin_application(self):
        result = recalc_feature.transfer_recheck(
            RecheckPayload(批次编号="B31", 桥段="S1", 原窗口=W3, 阈值版本="TH-V1")
        )
        member = result["复算案"]["成员"][0]
        self.assertEqual(member["读数"], "R25")
        self.assertEqual(member["核查角色"], "可补核成员")
        self.assertTrue(member["随原申请待确认"])  # 随原申请待确认
        self.assertEqual(result["复算案"]["缺项"], [])

    def test_unknown_batch_rejected(self):
        with self.assertRaises(HTTPException) as ctx:
            recalc_feature.transfer_recheck(
                RecheckPayload(批次编号="B99", 桥段="S1", 原窗口=W1, 阈值版本="TH-V1")
            )
        self.assertEqual(ctx.exception.status_code, 404)

    def test_unused_threshold_rejected(self):
        with self.assertRaises(HTTPException) as ctx:
            recalc_feature.transfer_recheck(
                RecheckPayload(批次编号="B17", 桥段="S1", 原窗口=W1, 阈值版本="TH-V9")
            )
        self.assertEqual(ctx.exception.status_code, 422)


class RecalcVerifyTests(unittest.TestCase):
    def setUp(self):
        reset_stores()

    def test_cards_listing(self):
        transfer_b17()
        cards = recalc_feature.list_cards()
        self.assertEqual(cards["total"], 1)
        self.assertEqual(cards["items"][0]["登记编号"], "RECALC-0001")
        pending = recalc_feature.list_cards(状态="待核查")
        self.assertEqual(pending["total"], 1)

    def test_verify_by_segment(self):
        card = transfer_b17()["复算案"]
        updated = recalc_feature.verify_card(
            card["id"], VerifyPayload(桥段="S1", 核查人="核查员乙")
        )
        self.assertEqual(updated["状态"], "已核查")
        conclusions = {c["读数"]: c for c in updated["核查结论"]["结论"]}
        self.assertEqual(conclusions["R21"]["结论"], "适用")
        self.assertIn("不适用", conclusions["R19"]["结论"])
        # R19 的原历史依据仍可追
        self.assertEqual(conclusions["R19"]["原依据"]["快照桥段"], "S1")
        rows = store.rows("anomaly_detect")
        recheck = next(r for r in rows if r.get("登记编号") == "ANOM-RE-0001")
        self.assertIn("按桥段核查", recheck["备注说明"])
        origin = next(r for r in rows if r.get("登记编号") == "ANOM-B17-1")
        self.assertNotIn("按桥段核查", origin["备注说明"])  # 原事件与新结果分别核对

    def test_verify_missing_card(self):
        with self.assertRaises(HTTPException) as ctx:
            recalc_feature.verify_card(999, VerifyPayload(桥段="S1"))
        self.assertEqual(ctx.exception.status_code, 404)


if __name__ == "__main__":
    unittest.main()
