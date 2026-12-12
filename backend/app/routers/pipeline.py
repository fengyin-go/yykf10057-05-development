"""校验管道端点：跨模块调度 task→claim→rule→report→anomaly，
失败经 retry→quarantine，进度实时跟踪，质量汇总统计。"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query

from app.schemas import ActionResult
from app.services import service_for
from app.services.pipeline_runner import run_pipeline

router = APIRouter(prefix="/api/pipeline", tags=["校验管道"])


@router.post("/run-task")
def run_task(
    dataset_ref: str = Query(..., description="数据集编号"),
    ruleset_id: int = Query(..., ge=1, description="规则集ID"),
    node: str = Query(default="pipeline-worker", description="执行节点"),
) -> ActionResult:
    """
    提交校验任务并执行完整管道：
    task(提交) → claim(租约) → rule(逐条执行) → report(报告) → anomaly(异常记录)
    失败任务记录后可在 /retry-task 重试。

    编排逻辑抽在 ``app.services.pipeline_runner``，批量逐项回执复用同一入口。
    """
    result = run_pipeline(dataset_ref, ruleset_id, node)
    return ActionResult(ok=result["ok"], message=result["message"], entry=result.get("entry"))


@router.get("/task-status")
def task_status(task_id: int = Query(..., ge=1, description="任务ID")) -> ActionResult:
    """查询任务完整管道状态：进度、报告、异常、重试、隔离情况。"""
    task_svc = service_for("task")
    snapshot = task_svc.pipeline_snapshot(task_id)
    if not snapshot.get("found"):
        return ActionResult(ok=False, message=f"任务 {task_id} 不存在")
    return ActionResult(ok=True, message="查询成功", entry=snapshot)


@router.post("/retry-task")
def retry_task(
    task_id: int = Query(..., ge=1, description="任务ID"),
    node: str = Query(default="pipeline-worker"),
) -> ActionResult:
    """对失败任务执行重试；超限则自动移入隔离队列。"""
    task_svc = service_for("task")
    retry_svc = service_for("retry")
    quarantine_svc = service_for("quarantine")
    claim_svc = service_for("claim")
    progress_svc = service_for("progress")

    task_ref = str(task_id)
    task_entry = task_svc.get_entry(task_id)
    if task_entry is None:
        return ActionResult(ok=False, message=f"任务 {task_id} 不存在")

    retry_info = retry_svc.assess_retry_viability(task_ref)
    if retry_info.get("exceeded"):
        # 移入隔离队列
        iso = quarantine_svc.isolate_task(
            task_ref,
            f"重试 {retry_info.get('retry_count')}/{retry_info.get('max_retry')} 超限",
        )
        progress_svc.update_pipeline_progress(task_ref, "quarantined", 5, 5)
        return ActionResult(
            ok=True,
            message=f"重试超限，已隔离",
            entry={"quarantine": iso, "retry_info": retry_info},
        )

    # 重新分配租约
    lease = claim_svc.acquire_lease(task_ref, node)
    progress_svc.update_pipeline_progress(
        task_ref, "retrying", retry_info.get("retry_count", 0) + 1, 5,
    )
    return ActionResult(
        ok=True,
        message=f"重试已启动，当前第 {retry_info.get('retry_count', 0) + 1} 次",
        entry={"lease": lease, "retry_info": retry_info},
    )


@router.get("/quality-stats")
def quality_stats(
    task_id: int | None = Query(default=None, description="可选，指定任务ID获取单任务质量"),
) -> ActionResult:
    """质量统计：通过率、异常率、隔离率汇总；支持指定任务ID查看单任务统计。"""
    quality_svc = service_for("quality")
    if task_id is not None:
        reports = [
            r for r in service_for("report").list_entries()[0]
            if str(r.get("任务编号")) == str(task_id)
        ]
        if not reports:
            return ActionResult(ok=False, message=f"任务 {task_id} 无关联报告")
        result = quality_svc.compute_report_quality(reports[0].get("id", 0))
        return ActionResult(ok=True, message="单任务质量统计", entry=result)

    stats = quality_svc.aggregate_pipeline_stats()
    return ActionResult(ok=True, message="全局质量统计", entry=stats)


@router.get("/pipeline-overview")
def pipeline_overview() -> ActionResult:
    """管道全貌：所有模块的概览状态，包括任务、报告、异常、隔离的汇总。"""
    tasks = service_for("task").list_entries(size=200)[0]
    reports = service_for("report").list_entries(size=200)[0]
    anomalies = service_for("anomaly").list_entries(size=200)[0]
    quarantines = service_for("quarantine").list_quarantined()
    retries = service_for("retry").list_entries(size=200)[0]
    rulesets = service_for("ruleset").list_entries(size=200)[0]

    overview = {
        "pipeline_stages": [
            {"stage": "task", "entity": "校验任务", "count": len(tasks)},
            {"stage": "claim", "entity": "执行租约", "count": len(service_for("claim").list_entries(size=200)[0])},
            {"stage": "rule", "entity": "校验规则", "count": len(service_for("rule").list_entries(size=200)[0])},
            {"stage": "report", "entity": "校验报告", "count": len(reports)},
            {"stage": "anomaly", "entity": "异常明细", "count": len(anomalies)},
            {"stage": "retry", "entity": "重试策略", "count": len(retries)},
            {"stage": "quarantine", "entity": "隔离队列", "count": len(quarantines)},
            {"stage": "progress", "entity": "执行进度", "count": len(service_for("progress").list_entries(size=200)[0])},
            {"stage": "quality", "entity": "质量统计", "count": len(service_for("quality").list_entries(size=200)[0])},
        ],
        "task_count": len(tasks),
        "report_count": len(reports),
        "anomaly_count": len(anomalies),
        "quarantine_count": len(quarantines),
        "ruleset_count": len(rulesets),
    }
    return ActionResult(ok=True, message="管道全貌", entry=overview)


@router.post("/quarantine-review")
def quarantine_review(
    task_id: int = Query(..., ge=1, description="隔离任务ID"),
    action: str = Query(..., description="release 或 reject"),
) -> ActionResult:
    """复查隔离任务：释放回管道，或永久拒绝。"""
    quarantine_svc = service_for("quarantine")
    entries = [
        q for q in quarantine_svc.list_quarantined()
        if str(q.get("任务编号")) == str(task_id)
    ]
    if not entries:
        return ActionResult(ok=False, message=f"任务 {task_id} 不在隔离队列中")

    entry = entries[0]
    if action == "release":
        quarantine_svc.run_action(entry.get("id"), "撤回记录")
        return ActionResult(ok=True, message=f"任务 {task_id} 已从隔离中释放")
    elif action == "reject":
        quarantine_svc.run_action(entry.get("id"), "确认隔离")
        return ActionResult(ok=True, message=f"任务 {task_id} 已永久隔离")
    return ActionResult(ok=False, message=f"未知动作: {action}，可选 release/reject")