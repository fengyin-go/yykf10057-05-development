"""B17 / RULESET-6 批量逐项回执场景的回归测试。

覆盖验收故事的不变量：
* B17 三件来件中仅 LAB-7402 查不到登记，LAB-7401/7403 仍开验并各生一个任务；
* 同批次同吃件并发续送凭同一回执找回原 task_id，绝不重复开验；
* 核验员按 task_id 登记的失败明细在恢复后原样保留；
* 凭原退件号单独补正 LAB-7402，补正回执同时链到旧退件与新任务；
* 补正幂等，且 LAB-7401/7403 的任务、报告与回执始终不变。

测试通过切换 ``store.path`` 到临时库完成隔离，不依赖外部服务或 HTTP 客户端。
"""
from __future__ import annotations

import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from app.schemas import ActionResult
from app.store import store
from app.services import service_for
from app.services import batch_flow
from app.routers.batch import CorrectBody, submit_batch as http_submit_batch
from app.intake_fields import BatchInput


class BatchReceiptScenarioTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="b17-unittest-")
        self._old_db_env = os.environ.get("WORKBENCH_DB")
        os.environ["WORKBENCH_DB"] = str(Path(self._tmp.name) / "workbench.sqlite3")
        # Store.__init__ 从 WORKBENCH_DB 取路径；在临时库上重建表与种子数据。
        store.__init__()  # type: ignore[misc]

        rule_svc = service_for("rule")
        rs_svc = service_for("ruleset")
        ds_svc = service_for("dataset")

        # RULESET-6 落到数字主键 6（种子占 1..3，再建 3 个规则集）。
        rule_svc.create_entry({
            "规则名称": "RULE-CHECK-6",
            "校验类型": "not_null",
            "阈值参数": "0",
            "适用字段": "数据集名称",
        })
        for code in ("RS-4", "RS-5", "RULESET-6"):
            rs_svc.create_entry({
                "规则集名称": code,
                "包含规则": "RULE-CHECK-6",
                "执行顺序": "sequential",
                "登记编号": code,
            })
        # 只登记 LAB-7401、LAB-7403；LAB-7402 故意缺登记。
        for code in ("LAB-7401", "LAB-7403"):
            ds_svc.create_entry({
                "数据集名称": code,
                "来源系统": "车间主机",
                "行数估计": "12",
                "登记编号": code,
                "负责人": "车间",
            })

    def tearDown(self) -> None:
        # 恢复进程内默认库，避免影响同进程后续测试模块。
        if self._old_db_env is None:
            os.environ.pop("WORKBENCH_DB", None)
        else:
            os.environ["WORKBENCH_DB"] = self._old_db_env
        store.__init__()  # type: ignore[misc]
        self._tmp.cleanup()

    def _submit_b17(self) -> ActionResult:
        payload = BatchInput(
            **{
                "批次编号": "B17",
                "数据集列表": "LAB-7401,LAB-7402,LAB-7403",
                "规则集编号": "RULESET-6",
                "负责人": "车间主机-A",
            }
        )
        return http_submit_batch(payload)

    def test_full_story(self) -> None:
        # 1) 首次批量提交：两件受理、一件退件。
        result = self._submit_b17()
        self.assertIsInstance(result, ActionResult)
        self.assertTrue(result.ok, result.message)
        view = result.entry
        self.assertEqual(view["summary"], {"items": 3, "accepted": 2, "rejected": 1,
                                          "corrected": 0, "task_count": 2})
        by_code = {item["数据集编号"]: item for item in view["receipts"]}

        self.assertEqual(by_code["LAB-7401"]["状态"], "受理")
        self.assertEqual(by_code["LAB-7403"]["状态"], "受理")
        t7401 = by_code["LAB-7401"]["task_id"]
        t7403 = by_code["LAB-7403"]["task_id"]
        self.assertIsInstance(t7401, int)
        self.assertIsInstance(t7403, int)
        self.assertNotEqual(t7401, t7403)

        rej = by_code["LAB-7402"]
        self.assertEqual(rej["状态"], "退件")
        self.assertIsNone(rej["task_id"])
        self.assertTrue(rej["退件号"].startswith("TJ-B17-LAB-7402"))
        self.assertIn("查不到", rej["退件原因"])
        rej_no = rej["退件号"]

        # 任务确实由管道生成，并回链批次编号（班长可按批次查任务）。
        task_svc = service_for("task")
        self.assertEqual(task_svc.get_entry(t7401)["批次编号"], "B17")
        self.assertEqual(task_svc.get_entry(t7403)["批次编号"], "B17")
        b17_tasks = [t for t in task_svc.list_entries(size=200)[0]
                     if t.get("批次编号") == "B17"]
        self.assertEqual(sorted(t["id"] for t in b17_tasks), sorted([t7401, t7403]))

        # 2) 两台车间主机并发续送 LAB-7403：全部找回同一原任务。
        def redeliver(_: int):
            return batch_flow.redeliver_item("B17", "LAB-7403")["entry"]["task_id"]

        with ThreadPoolExecutor(max_workers=8) as pool:
            recovered = list(pool.map(redeliver, range(16)))
        self.assertEqual(set(recovered), {t7403})
        self.assertEqual(
            len([t for t in task_svc.list_entries(size=200)[0]
                 if t.get("数据集编号") == "LAB-7403"]),
            1,
        )

        # 3) 核验员已按 task_id 登记失败明细；恢复不得退回/破坏它。
        report_svc = service_for("report")
        anomaly_svc = service_for("anomaly")
        report_7403 = next(
            r for r in report_svc.list_entries(size=200)[0]
            if str(r.get("任务编号")) == str(t7403)
        )
        verifier_anomaly, missing = anomaly_svc.create_entry({
            "报告编号": str(report_7403["id"]),
            "行号": "3",
            "字段名": "col_lab",
            "异常原因": f"核验人员按 task_id={t7403} 登记的失败明细",
        })
        self.assertEqual(missing, [])
        anomaly_before = {a["id"] for a in anomaly_svc.list_entries(size=200)[0]}

        # 整批重投与单件续送都只是回放。
        replay = self._submit_b17()
        replay_by = {item["数据集编号"]: item for item in replay.entry["receipts"]}
        self.assertEqual(replay_by["LAB-7401"]["task_id"], t7401)
        self.assertEqual(replay_by["LAB-7403"]["task_id"], t7403)
        self.assertEqual(
            {a["id"] for a in anomaly_svc.list_entries(size=200)[0]},
            anomaly_before | {verifier_anomaly["id"]},
        )
        snapshot_7403 = service_for("task").pipeline_snapshot(t7403)
        self.assertEqual([r["id"] for r in snapshot_7403["reports"]], [report_7403["id"]])
        self.assertTrue(any(a["id"] == verifier_anomaly["id"] for a in snapshot_7403["anomalies"]))

        # 4) 登记员补好 LAB-7402，凭原退件号单独补正。
        ds_svc = service_for("dataset")
        ds_svc.create_entry({
            "数据集名称": "LAB-7402",
            "来源系统": "登记员补录",
            "行数估计": "12",
            "登记编号": "LAB-7402",
            "负责人": "登记员",
        })
        correction = batch_flow.correct_rejection(rej_no, node="登记员-01")
        cv = correction["entry"]
        corr_no = cv["回执号"]
        t7402 = cv["task_id"]
        self.assertEqual(cv["状态"], "受理")
        self.assertNotIn(t7402, (t7401, t7403))
        # 补正回执同时能查到旧退件与新任务。
        self.assertEqual(cv["old_rejection"]["退件号"], rej_no)
        self.assertIn("查不到", cv["old_rejection"]["退件原因"])
        self.assertEqual(cv["new_task"]["数据集编号"], "LAB-7402")
        self.assertEqual(cv["new_task"]["批次编号"], "B17")
        self.assertEqual(cv["new_task"]["批次回执号"], corr_no)

        # 5) 补正幂等：同一退件号再补一次返回同一张补正回执/同一个新任务。
        again = batch_flow.correct_rejection(rej_no, node="登记员-02")
        self.assertEqual(again["entry"]["回执号"], corr_no)
        self.assertEqual(again["entry"]["task_id"], t7402)
        self.assertEqual(
            len([t for t in task_svc.list_entries(size=200)[0]
                 if t.get("数据集编号") == "LAB-7402"]),
            1,
        )

        # 6) 批次终态：三件各一任务；7401/7403 原样保留；旧退件仍可查且挂补正链。
        final = batch_flow.build_batch_view("B17")
        tasks_by_code = {t["数据集编号"]: t["id"] for t in final["tasks"]}
        self.assertEqual(
            tasks_by_code,
            {"LAB-7401": t7401, "LAB-7402": t7402, "LAB-7403": t7403},
        )
        self.assertEqual(final["summary"]["task_count"], 3)
        self.assertEqual(final["summary"]["corrected"], 1)

        final_by = {item["数据集编号"]: item for item in final["receipts"]}
        self.assertEqual(final_by["LAB-7401"]["回执号"], by_code["LAB-7401"]["回执号"])
        self.assertEqual(final_by["LAB-7401"]["task_id"], t7401)
        self.assertEqual(final_by["LAB-7403"]["回执号"], by_code["LAB-7403"]["回执号"])
        self.assertEqual(final_by["LAB-7403"]["task_id"], t7403)
        old = final_by["LAB-7402"]
        self.assertEqual(old["状态"], "退件")
        self.assertEqual(old["退件号"], rej_no)
        self.assertEqual(old["correction"]["task_id"], t7402)

        # 单张回执查询：补正回执与旧退件双向可查。
        detail_corr = batch_flow.get_receipt_detail(corr_no)
        self.assertEqual(detail_corr["old_rejection"]["退件号"], rej_no)
        detail_rej = batch_flow.get_receipt_detail(rej_no)
        self.assertEqual(detail_rej["correction"]["回执号"], corr_no)

    def test_first_claim_race_creates_one_task(self) -> None:
        """10 个线程同时首次提交同一新条目，唯一键保证只开一个任务。"""
        service_for("dataset").create_entry({
            "数据集名称": "LAB-7409", "来源系统": "车间", "行数估计": "1",
            "登记编号": "LAB-7409",
        })

        def submit(_: int):
            return batch_flow.submit_item(
                "B17R", "LAB-7409", "RULESET-6", node=f"race-{_}"
            )["entry"]["task_id"]

        with ThreadPoolExecutor(max_workers=10) as pool:
            task_ids = list(pool.map(submit, range(10)))
        self.assertEqual(len(set(task_ids)), 1)
        race_tid = task_ids[0]
        tasks = [t for t in service_for("task").list_entries(size=200)[0]
                 if t.get("数据集编号") == "LAB-7409"]
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["id"], race_tid)
        receipts = service_for("batch_receipt").list_entries(size=200)[0]
        self.assertEqual(
            sum(
                1 for r in receipts
                if r.get("数据集编号") == "LAB-7409" and r.get("类型") == "item"
            ),
            1,
        )

    def test_correct_guard_and_unknown_lookup(self) -> None:
        # 未登记的退件在补正前应被拒绝（409 语义由 BatchFlowError 表达）。
        result = batch_flow.submit_batch({
            "批次编号": "B19",
            "数据集列表": "LAB-9999",
            "规则集编号": "RULESET-6",
        })
        rej_no = result["entry"]["receipts"][0]["退件号"]
        with self.assertRaises(batch_flow.BatchFlowError) as ctx:
            batch_flow.correct_rejection(rej_no)
        self.assertEqual(ctx.exception.status_code, 409)

        with self.assertRaises(batch_flow.BatchFlowError) as ctx2:
            batch_flow.correct_rejection("TJ-NOPE")
        self.assertEqual(ctx2.exception.status_code, 404)

        with self.assertRaises(batch_flow.BatchFlowError) as ctx3:
            batch_flow.redeliver_item("B17", "LAB-NOPE")
        self.assertEqual(ctx3.exception.status_code, 404)

    def test_router_correct_body_accepts_chinese_rejection_no(self) -> None:
        result = self._submit_b17()
        rej_no = next(
            item["退件号"] for item in result.entry["receipts"]
            if item["数据集编号"] == "LAB-7402"
        )
        # 补登记后通过路由模型直接调用补正处理器。
        service_for("dataset").create_entry({
            "数据集名称": "LAB-7402", "来源系统": "登记员", "行数估计": "12",
            "登记编号": "LAB-7402",
        })
        response = CorrectBody(**{"退件号": rej_no, "节点": "登记员"})
        from app.routers.batch import correct_rejection
        action_result = correct_rejection(body=response)
        self.assertTrue(action_result.ok)
        self.assertEqual(action_result.entry["old_rejection"]["退件号"], rej_no)


if __name__ == "__main__":
    unittest.main()
