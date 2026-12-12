"""校验管道编排的可复用入口。

``POST /api/pipeline/run-task`` 与批量逐项回执（``app.services.batch_flow``）
共用同一条 task→claim→rule→report→anomaly 链路，保证批次交验与单笔提交
生成的任务、报告、异常完全同构。
"""
from __future__ import annotations

import time
from typing import Any


def _result(ok: bool, message: str, entry: dict[str, Any] | None) -> dict[str, Any]:
    """构造与 ``app.schemas.ActionResult`` 同构的普通字典。"""
    return {"ok": ok, "message": message, "entry": entry}


def run_pipeline(
    dataset_ref: str,
    ruleset_id: int,
    node: str = "pipeline-worker",
) -> dict[str, Any]:
    """提交并执行一次完整校验管道。

    返回与 ``ActionResult`` 同构的字典：``{"ok": bool, "message": str,
    "entry": dict | None}``。业务性失败（缺字段、规则集缺失等）以
    ``ok=False`` 返回，而不是抛异常，方便批量流程逐件记录回执。
    """
    # 延迟导入：服务注册表在包初始化完成后才可用，避免循环导入。
    from app.services import service_for

    task_svc = service_for("task")
    claim_svc = service_for("claim")
    rule_svc = service_for("rule")
    ruleset_svc = service_for("ruleset")
    report_svc = service_for("report")
    anomaly_svc = service_for("anomaly")
    progress_svc = service_for("progress")
    retry_svc = service_for("retry")

    ts = time.strftime("%Y-%m-%d %H:%M:%S")

    # 1. task：提交校验任务
    task_entry, missing = task_svc.create_entry({
        "数据集编号": dataset_ref,
        "规则集编号": str(ruleset_id),
        "提交时间": ts,
        "优先级": "normal",
        "登记编号": f"TASK-{dataset_ref}-{int(time.time())}",
        "负责人": node,
        "生效版本": "1.0",
    })
    if missing:
        return _result(False, f"缺少必填字段：{'、'.join(missing)}", None)

    task_id = task_entry.get("id")
    task_ref = str(task_id)
    # 确认任务
    task_svc.run_action(task_id, "提交任务")

    # 阶段 1
    progress_svc.update_pipeline_progress(task_ref, "task_submitted", 1, 5)

    # 2. claim：分配执行租约
    lease = claim_svc.acquire_lease(task_ref, node)
    if not lease.get("ok"):
        return _result(False, f"租约分配失败: {lease.get('message')}", None)

    # 阶段 2
    progress_svc.update_pipeline_progress(task_ref, "claim_acquired", 2, 5)

    # 3. ruleset：获取规则集编排
    rs_info = ruleset_svc.get_ruleset_pipeline(ruleset_id)
    if not rs_info.get("found"):
        return _result(False, f"规则集 {ruleset_id} 不存在", None)
    rule_ids = [int(r.get("id", 0)) for r in rs_info.get("rules", []) if r.get("id")]
    if not rule_ids:
        return _result(False, "规则集中无有效规则", None)

    # 3. rule：逐条执行规则
    rule_results = rule_svc.execute_rule_batch(rule_ids, dataset_ref)

    # 阶段 3
    progress_svc.update_pipeline_progress(task_ref, "rules_executing", 3, 5)

    # 4. report：生成校验报告
    report_result = report_svc.generate_pipeline_report(task_ref, rule_results)
    report_ref = str(report_result.get("report", {}).get("id", ""))

    # 阶段 4
    progress_svc.update_pipeline_progress(task_ref, "report_generating", 4, 5)

    # 5. anomaly：记录异常明细
    anomaly_result = anomaly_svc.record_pipeline_anomalies(report_ref, rule_results)

    # 如果有失败，检查是否需要重试
    retry_hint = None
    if report_result.get("failed", 0) > 0:
        retry_info = retry_svc.assess_retry_viability(task_ref)
        retry_hint = {
            "should_retry": not retry_info.get("exceeded"),
            "retry_count": retry_info.get("retry_count"),
            "max_retry": retry_info.get("max_retry"),
        }

    # 阶段 5
    progress_svc.update_pipeline_progress(
        task_ref,
        "completed" if report_result.get("failed", 0) == 0 else "failed",
        5,
        5,
    )

    task_svc.mark_executed(task_id)

    return _result(
        True,
        f"管道执行完成: {report_result.get('passed')}/{report_result.get('passed', 0) + report_result.get('failed', 0)} 通过",
        {
            "task_id": task_id,
            "report": report_result,
            "anomalies": anomaly_result.get("count", 0),
            "retry_hint": retry_hint,
            "lease": lease,
        },
    )
