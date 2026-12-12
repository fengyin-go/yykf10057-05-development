"""质检批量提交 → 逐项回执 → 管道任务的编排领域。

业务约束（对应批次 B17 / RULESET-6 的验收场景）：

1. ``POST /api/intake/batch`` 登记批次后，把数据集列表逐件交给与
   ``/api/pipeline/run-task`` 相同的管道入口，每件生成一张逐项回执，
   回执只把管道实际接手的件标为 ``受理`` 并列出 ``task_id``；
2. 数据集登记中查不到的来件（如 LAB-7402）不开验，落 ``退件`` 终态并
   生成稳定的 ``退件号`` 与退件原因；
3. 同批次同吃件（如两台车间主机并发续送 LAB-7403）凭同一回执号/唯一键
   找回原任务，重复请求绝不新建任务、不重跑管道，因此核验员已按 task_id
   登记的失败明细不会被退回或破坏；
4. 登记员补好退件数据集后，可凭原退件号单独补正这一件；补正生成新任务与
   补正回执，回执同时链到旧退件和新任务，其他件的校验与回执原样保留。
"""
from __future__ import annotations

import json
import re
import threading
import time
from typing import Any

from app.store import store
from app.services import service_for
from app.services.batch_receipt import (
    BatchFlowError,
    correction_no_for,
    item_key,
    receipt_repo,
    receipt_no_for,
    rejection_no_for,
)
from app.services.pipeline_runner import run_pipeline
from app.services.rule import RuleService


STATUS_PENDING = "受理中"
STATUS_ACCEPTED = "受理"
STATUS_REJECTED = "退件"
STATUS_FAILED = "受理失败"

# 数据集列表允许的分隔：逗号（中英文）、分号、顿号、空白、换行。
_SPLIT_RE = re.compile(r"[\s,，;；、]+")
_RULESET_CODE_RE = re.compile(r"RULESET[-_ ]?0*(\d+)\s*$", re.IGNORECASE)

# 同进程内并发提交同一新批次时，批次登记行的 check-then-create 串行化。
_batch_create_lock = threading.Lock()


# ---------------------------------------------------------------------------
# 解析与查找
# ---------------------------------------------------------------------------

def parse_dataset_list(raw: Any) -> list[str]:
    """把批次的 ``数据集列表`` 解析成去重后的来件编号列表。"""
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        items = [str(x) for x in raw]
    else:
        text = str(raw).strip()
        if text.startswith("["):
            try:
                parsed = json.loads(text)
            except (json.JSONDecodeError, ValueError):
                parsed = None
            if isinstance(parsed, list):
                items = [str(x) for x in parsed]
            else:
                items = _SPLIT_RE.split(text)
        else:
            items = _SPLIT_RE.split(text)
    result: list[str] = []
    for item in items:
        code = item.strip().strip("\"'“”‘’")
        if code and code not in result:
            result.append(code)
    return result


def find_batch_row(batch_no: str) -> dict[str, Any] | None:
    """按批次编号找批次登记记录（同一批次编号复用同一条登记）。"""
    target = str(batch_no or "").strip()
    if not target:
        return None
    return next(
        (row for row in store.rows("batch")
         if str(row.get("批次编号") or "").strip() == target),
        None,
    )


def find_dataset(code: str) -> dict[str, Any] | None:
    """按来件编号查数据集登记；匹配登记编号 / 数据集名称 / 数据集编号 / 主键。"""
    ref = str(code or "").strip()
    if not ref:
        return None
    return next(
        (row for row in store.rows("dataset") if RuleService._dataset_matches(row, ref)),
        None,
    )


def resolve_ruleset(ref: Any) -> dict[str, Any] | None:
    """把批次上的规则集引用解析成规则集记录。

    支持：数字主键（``"6"``）、业务编号/名称（``RULESET-6``）、
    以及 ``RULESET-6`` 这类编号尾部数字对应主键的编排方式。
    先按业务编号/名称精确匹配，再回退数字主键，避免把业务编码误当 id。
    """
    text = str(ref if ref is not None else "").strip()
    if not text:
        return None

    for field in ("登记编号", "规则集名称"):
        for row in store.rows("ruleset"):
            if str(row.get(field) or "").strip() == text:
                return row

    if text.isdigit():
        row = store.find("ruleset", int(text))
        if row is not None:
            return row

    match = _RULESET_CODE_RE.search(text)
    if match:
        row = store.find("ruleset", int(match.group(1)))
        if row is not None:
            return row

    # 最后宽松匹配：登记编号或名称以该引用结尾（如 "S6/RULESET-6"）。
    for row in store.rows("ruleset"):
        for field in ("登记编号", "规则集名称"):
            value = str(row.get(field) or "").strip()
            if value and (value.endswith(text) or text.endswith(value)):
                return row
    return None


def _resolve_ruleset_strict(ref: Any) -> dict[str, Any]:
    ruleset = resolve_ruleset(ref)
    if ruleset is None and str(ref or "").strip().isdigit():
        ruleset = store.find("ruleset", int(str(ref).strip()))
    if ruleset is None:
        raise BatchFlowError(
            404,
            f"批次对应的规则集 {ref if ref not in (None, '') else '（未提供）'} 不存在或未编排有效规则",
        )
    return ruleset


# ---------------------------------------------------------------------------
# 回执视图
# ---------------------------------------------------------------------------

def receipt_view(row: dict[str, Any] | None) -> dict[str, Any]:
    """把回执表行转成对外回执字典（中英文键并存，方便不同调用方核对）。"""
    if row is None:
        return {}
    try:
        view: dict[str, Any] = json.loads(row.get("payload") or "{}")
    except (json.JSONDecodeError, TypeError):
        view = {}
    task_id = row.get("task_id")
    view.update({
        "id": row.get("id"),
        "回执号": row.get("receipt_no"),
        "receipt_no": row.get("receipt_no"),
        "类型": row.get("kind"),
        "kind": row.get("kind"),
        "批次编号": row.get("batch_no"),
        "batch_no": row.get("batch_no"),
        "数据集编号": row.get("dataset_ref"),
        "dataset_ref": row.get("dataset_ref"),
        "状态": row.get("status"),
        "status": row.get("status"),
        "受理": bool(row.get("accepted")),
        "accepted": bool(row.get("accepted")),
        "task_id": task_id,
        "任务号": str(task_id) if task_id is not None else None,
        "任务编号": task_id,
        "规则集编号": row.get("ruleset_ref"),
        "ruleset_ref": row.get("ruleset_ref"),
        "规则集ID": row.get("ruleset_id"),
        "ruleset_id": row.get("ruleset_id"),
        "节点": row.get("node"),
        "node": row.get("node"),
        "退件号": row.get("rejection_no"),
        "rejection_no": row.get("rejection_no"),
        "退件原因": row.get("reason"),
        "reason": row.get("reason"),
        "原退件号": row.get("original_receipt_no") if row.get("kind") == "correction" else None,
        "original_receipt_no": row.get("original_receipt_no"),
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
    })
    return view


def _wait_terminal(batch_no: str, code: str, timeout: float = 30.0) -> dict[str, Any] | None:
    """并发重复请求遇到「受理中」占位时，等待赢家把任务号写回回执。"""
    deadline = time.time() + timeout
    row = receipt_repo.get_by_item_key(batch_no, code)
    while row is not None and row.get("status") == STATUS_PENDING and time.time() < deadline:
        time.sleep(0.05)
        row = receipt_repo.get_by_item_key(batch_no, code)
    return row


def _correction_link_for(old_receipt_no: str) -> dict[str, Any] | None:
    corr = receipt_repo.get_correction(old_receipt_no)
    if corr is None:
        return None
    view = receipt_view(corr)
    return {
        "回执号": view.get("回执号"),
        "correction_no": view.get("回执号"),
        "状态": view.get("状态"),
        "task_id": view.get("task_id"),
        "新任务号": view.get("task_id"),
    }


# ---------------------------------------------------------------------------
# 单件受理（幂等核心）
# ---------------------------------------------------------------------------

def accept_item(
    batch_no: str,
    code: str,
    ruleset: dict[str, Any],
    node: str | None,
) -> dict[str, Any]:
    """受理批次中的一个数据集条目，返回逐项回执视图。

    已存在同键回执时一律回放原回执（必要时等待并发赢家写完 task_id），
    绝不重新开验。
    """
    batch_no = str(batch_no).strip()
    code = str(code).strip()
    rs_id = int(ruleset["id"])
    rs_ref = str(ruleset.get("登记编号") or ruleset.get("规则集名称") or rs_id)
    effective_node = str(node or f"batch-{batch_no}")

    existing = receipt_repo.get_by_item_key(batch_no, code)
    if existing is not None:
        if existing.get("status") == STATUS_PENDING:
            existing = _wait_terminal(batch_no, code) or existing
        return receipt_view(existing)

    dataset = find_dataset(code)

    # 查不到登记：落退件终态，不接触管道。
    if dataset is None:
        rej_no = rejection_no_for(batch_no, code)
        reason = f"数据集登记中查不到编号为「{code}」的登记资料，批次 {batch_no} 该件不予开验"
        row, created = receipt_repo.insert_claim(
            receipt_no=rej_no,
            kind="item",
            batch_no=batch_no,
            dataset_ref=code,
            key=item_key(batch_no, code),
            status=STATUS_REJECTED,
            accepted=False,
            ruleset_ref=rs_ref,
            ruleset_id=rs_id,
            node=effective_node,
            rejection_no=rej_no,
            reason=reason,
            payload={"dataset_registered": False, "退件原因": reason},
        )
        if not created and row is not None and row.get("status") == STATUS_PENDING:
            row = _wait_terminal(batch_no, code) or row
        return receipt_view(row)

    # 已登记：先抢占受理占位（唯一键保证并发只开一件），再跑管道。
    rcpt_no = receipt_no_for(batch_no, code)
    row, created = receipt_repo.insert_claim(
        receipt_no=rcpt_no,
        kind="item",
        batch_no=batch_no,
        dataset_ref=code,
        key=item_key(batch_no, code),
        status=STATUS_PENDING,
        accepted=False,
        ruleset_ref=rs_ref,
        ruleset_id=rs_id,
        node=effective_node,
        payload={
            "dataset_registered": True,
            "dataset_id": dataset.get("id"),
            "dataset_name": dataset.get("数据集名称"),
        },
    )
    if not created and row is not None:
        if row.get("status") == STATUS_PENDING:
            row = _wait_terminal(batch_no, code) or row
        return receipt_view(row)

    # 本请求是赢家：驱动与 /api/pipeline/run-task 完全相同的管道。
    try:
        result = run_pipeline(code, rs_id, node=effective_node)
    except Exception as exc:  # 管道异常也要留下可查回执，而不是裸 500
        finalized = receipt_repo.finalize(
            row["id"],
            status=STATUS_FAILED,
            accepted=False,
            task_id=None,
            reason=f"管道执行异常: {exc}",
            payload={"error": str(exc)},
        )
        return receipt_view(finalized or row)

    if not result.get("ok"):
        message = str(result.get("message") or "管道执行失败")
        finalized = receipt_repo.finalize(
            row["id"],
            status=STATUS_FAILED,
            accepted=False,
            task_id=None,
            reason=message,
            payload={"pipeline_message": message},
        )
        return receipt_view(finalized or row)

    entry = result.get("entry") or {}
    task_id = int(entry["task_id"])
    task_svc = service_for("task")
    # 回链批次与回执；只补链接字段，不动任务办理状态。
    task_svc.link_batch(task_id, batch_no, rcpt_no)
    task_row = task_svc.get_entry(task_id)
    report_info = entry.get("report") or {}
    payload = {
        "dataset_registered": True,
        "dataset_id": dataset.get("id"),
        "dataset_name": dataset.get("数据集名称"),
        "task": task_row,
        "task_id": task_id,
        "report_id": (report_info.get("report") or {}).get("id"),
        "pipeline_message": result.get("message"),
        "anomaly_count": entry.get("anomalies"),
        "retry_hint": entry.get("retry_hint"),
    }
    finalized = receipt_repo.finalize(
        row["id"],
        status=STATUS_ACCEPTED,
        accepted=True,
        task_id=task_id,
        payload=payload,
    )
    return receipt_view(finalized or row)


# ---------------------------------------------------------------------------
# 批次提交（POST /api/intake/batch）
# ---------------------------------------------------------------------------

def submit_batch(values: dict[str, Any]) -> dict[str, Any]:
    """登记批次并逐件交验，返回 ActionResult 同构结果。"""
    batch_no = str(values.get("批次编号") or values.get("batch_no") or "").strip()
    if not batch_no:
        raise BatchFlowError(422, "缺少批次编号（批次编号）")

    codes = parse_dataset_list(
        values.get("数据集列表")
        or values.get("dataset_list")
        or values.get("datasets")
    )
    if not codes:
        raise BatchFlowError(422, "数据集列表为空，无法生成逐项回执")

    ruleset_ref = values.get("规则集编号") or values.get("ruleset_ref") or values.get("ruleset_id")
    ruleset = _resolve_ruleset_strict(ruleset_ref)

    node = str(
        values.get("负责人")
        or values.get("节点")
        or values.get("node")
        or "batch-intake"
    ).strip()

    # 批次登记幂等：同一批次编号复用原登记行，重复提交不产生第二条批次。
    batch_row = find_batch_row(batch_no)
    if batch_row is None:
        with _batch_create_lock:
            batch_row = find_batch_row(batch_no)
            if batch_row is None:
                batch_svc = service_for("batch")
                batch_row, missing = batch_svc.create_entry(values)
                if missing:
                    raise BatchFlowError(422, f"批次登记缺少必填字段：{'、'.join(missing)}")

    receipts = [accept_item(batch_no, code, ruleset, node) for code in codes]
    view = build_batch_view(batch_no, batch_row=batch_row)
    attach_summary_to_batch(batch_no, view)

    accepted = sum(1 for item in receipts if item.get("受理"))
    rejected = sum(1 for item in receipts if item.get("状态") == STATUS_REJECTED)
    failed = sum(1 for item in receipts if item.get("状态") == STATUS_FAILED)
    message = f"批次 {batch_no} 逐项回执：受理 {accepted} 件"
    if rejected:
        message += f"，退件 {rejected} 件"
    if failed:
        message += f"，受理失败 {failed} 件"
    return {"ok": failed == 0, "message": message, "entry": view}


def submit_item(
    batch_no: str,
    dataset_ref: str,
    ruleset_ref: Any = None,
    node: str | None = None,
) -> dict[str, Any]:
    """单件提交/续送（POST /api/intake/batch/items）。

    对已受理条目这是幂等回放：返回同一回执与同一 task_id。
    """
    batch_no = str(batch_no or "").strip()
    code = str(dataset_ref or "").strip()
    if not batch_no or not code:
        raise BatchFlowError(422, "批次编号与数据集编号均必填")

    batch_row = find_batch_row(batch_no)
    if ruleset_ref in (None, "") and batch_row is not None:
        ruleset_ref = batch_row.get("规则集编号")
    ruleset = _resolve_ruleset_strict(ruleset_ref)

    effective_node = str(node or (batch_row or {}).get("负责人") or "batch-host").strip()
    view = accept_item(batch_no, code, ruleset, effective_node)

    if view.get("状态") == STATUS_REJECTED:
        message = f"条目 {code} 已退件：{view.get('退件原因')}"
        ok = True
    elif view.get("状态") == STATUS_ACCEPTED:
        message = f"条目 {code} 已受理，回执 {view.get('回执号')}，task_id={view.get('task_id')}（重复提交将凭同一回执找回）"
        ok = True
    else:
        message = f"条目 {code} 状态：{view.get('状态')}（{view.get('退件原因') or ''}）"
        ok = view.get("状态") != STATUS_FAILED
    return {"ok": ok, "message": message, "entry": view}


def redeliver_item(batch_no: str, dataset_ref: str) -> dict[str, Any]:
    """车间主机续送已受理条目：严格按原回执找回原任务，不做任何重新办理。"""
    batch_no = str(batch_no or "").strip()
    code = str(dataset_ref or "").strip()
    row = receipt_repo.get_by_item_key(batch_no, code)
    if row is None:
        raise BatchFlowError(404, f"批次 {batch_no} 下没有数据集 {code} 的回执，无法凭回执找回")
    if row.get("status") == STATUS_PENDING:
        row = _wait_terminal(batch_no, code) or row
    view = receipt_view(row)
    link = _correction_link_for(row["receipt_no"]) if row.get("status") == STATUS_REJECTED else None
    if link:
        view["correction"] = link
    if view.get("状态") == STATUS_ACCEPTED:
        message = f"凭回执 {view['回执号']} 找回原任务 task_id={view['task_id']}，未重新开验"
    elif view.get("状态") == STATUS_REJECTED:
        message = f"凭回执 {view['回执号']} 找回原退件：{view.get('退件原因')}"
    else:
        message = f"凭回执 {view['回执号']} 找回原办理，状态 {view.get('状态')}"
    return {"ok": True, "message": message, "entry": view}


# ---------------------------------------------------------------------------
# 凭原退件号单独补正
# ---------------------------------------------------------------------------

def correct_rejection(rejection_no: str, node: str | None = None) -> dict[str, Any]:
    """登记员补好数据集后，凭原退件号对这一件单独补正。

    补正生成新任务与补正回执；旧退件行保持原样，LAB-7401/7403 等其他
    条目完全不受影响。重复调用同一退件号返回同一张补正回执（幂等）。
    """
    old = receipt_repo.get_by_receipt_no(str(rejection_no or "").strip())
    if old is None:
        raise BatchFlowError(404, f"查无退件号/回执号：{rejection_no}")

    # 传入的本身就是补正回执号：直接回放补正结果。
    if old.get("kind") == "correction":
        return {"ok": True, "message": f"补正回执 {old['receipt_no']} 已存在，回原补正结果",
                "entry": receipt_view(old)}

    if old.get("status") != STATUS_REJECTED:
        raise BatchFlowError(
            409,
            f"{old.get('receipt_no')} 是{old.get('status')}回执，不是退件号，不能用于退件补正",
        )

    existing_corr = receipt_repo.get_correction(old["receipt_no"])
    if existing_corr is not None:
        return {"ok": True,
                "message": f"该退件已补正：补正回执 {existing_corr['receipt_no']}，新任务 task_id={existing_corr.get('task_id')}",
                "entry": receipt_view(existing_corr)}

    batch_no = old["batch_no"]
    code = old["dataset_ref"]

    dataset = find_dataset(code)
    if dataset is None:
        raise BatchFlowError(
            409,
            f"退件 {old.get('rejection_no')} 对应的数据集 {code} 仍查不到登记，"
            "请登记员先补好该件登记，再凭原退件号补正",
        )

    ruleset = None
    if old.get("ruleset_id") is not None:
        ruleset = store.find("ruleset", int(old["ruleset_id"]))
    if ruleset is None:
        ruleset = resolve_ruleset(old.get("ruleset_ref"))
    if ruleset is None:
        raise BatchFlowError(409, f"原批次 {batch_no} 的规则集已不可用，无法补正 {code}")

    corr_no = correction_no_for(old["rejection_no"])
    effective_node = str(node or old.get("node") or "clerk-correction")

    crow, created = receipt_repo.insert_claim(
        receipt_no=corr_no,
        kind="correction",
        batch_no=batch_no,
        dataset_ref=code,
        key=f"CORR-ITEM-{old['receipt_no']}",
        status=STATUS_PENDING,
        accepted=False,
        ruleset_ref=str(ruleset.get("登记编号") or old.get("ruleset_ref") or ruleset["id"]),
        ruleset_id=int(ruleset["id"]),
        node=effective_node,
        original_receipt_no=old["receipt_no"],
        corr_key=f"CORR:{old['receipt_no']}",
        payload={"original_rejection_no": old["receipt_no"]},
    )
    if not created and crow is not None:
        existing = receipt_repo.get_correction(old["receipt_no"]) or crow
        return {"ok": True,
                "message": f"补正已在处理/已完成：补正回执 {existing.get('receipt_no')}",
                "entry": receipt_view(existing)}

    try:
        result = run_pipeline(code, int(ruleset["id"]), node=effective_node)
    except Exception as exc:
        receipt_repo.finalize(
            crow["id"], status=STATUS_FAILED, accepted=False, task_id=None,
            reason=f"补正管道异常: {exc}", payload={"error": str(exc)},
        )
        raise BatchFlowError(502, f"补正 {code} 时管道异常：{exc}") from exc

    if not result.get("ok"):
        message = str(result.get("message") or "补正管道执行失败")
        receipt_repo.finalize(
            crow["id"], status=STATUS_FAILED, accepted=False, task_id=None,
            reason=message, payload={"pipeline_message": message},
        )
        raise BatchFlowError(502, message)

    task_id = int((result.get("entry") or {})["task_id"])
    task_svc = service_for("task")
    task_svc.link_batch(task_id, batch_no, corr_no, extra={"补正自退件号": old["receipt_no"]})
    task_row = task_svc.get_entry(task_id)

    old_view = receipt_view(old)
    view = receipt_view(crow)
    view.update({
        "状态": STATUS_ACCEPTED,
        "status": STATUS_ACCEPTED,
        "受理": True,
        "accepted": True,
        "task_id": task_id,
        "任务号": str(task_id),
        "任务编号": task_id,
        "补正回执号": corr_no,
        "correction_no": corr_no,
        "原退件号": old["rejection_no"],
        "old_rejection_no": old["rejection_no"],
        "旧退件": old_view,
        "old_rejection": old_view,
        "新任务号": task_id,
        "new_task_id": task_id,
        "新任务": task_row,
        "new_task": task_row,
        "pipeline_message": result.get("message"),
    })
    receipt_repo.finalize(
        crow["id"],
        status=STATUS_ACCEPTED,
        accepted=True,
        task_id=task_id,
        payload=view,
    )
    fresh = receipt_repo.get_by_id(crow["id"])
    return {
        "ok": True,
        "message": f"补正完成：旧退件 {old['rejection_no']}（{code}）已关联新任务 task_id={task_id}",
        "entry": receipt_view(fresh),
    }


# ---------------------------------------------------------------------------
# 批次视图 / 回执详情
# ---------------------------------------------------------------------------

def attach_summary_to_batch(batch_no: str, view: dict[str, Any]) -> None:
    """把逐项回执摘要回写到批次登记行，使通用 ``GET /api/batch`` 也能看到回执。

    只追加链接/摘要字段，不改动批次状态与原始登记字段。
    """
    summary = view.get("summary") or {}
    compact = [
        {
            "回执号": item.get("回执号"),
            "数据集编号": item.get("数据集编号"),
            "状态": item.get("状态"),
            "受理": item.get("受理"),
            "task_id": item.get("task_id"),
            "退件号": item.get("退件号"),
            "退件原因": item.get("退件原因"),
            "补正": (item.get("correction") or {}).get("回执号") if item.get("correction") else None,
        }
        for item in view.get("receipts", [])
    ]
    task_ids = [int(t["id"]) for t in view.get("tasks", []) if t.get("id") is not None]
    with store.edit("batch"):
        for row in store.rows("batch"):
            if str(row.get("批次编号") or "").strip() != batch_no:
                continue
            row["逐项回执"] = compact
            row["回执总数"] = summary.get("items", len(compact))
            row["受理数量"] = summary.get("accepted", 0)
            row["退件数量"] = summary.get("rejected", 0)
            row["补正数量"] = summary.get("corrected", 0)
            row["task_ids"] = task_ids
            row["回执查询"] = f"/api/intake/batch/receipts?批次编号={batch_no}"
            return


def build_batch_view(batch_no: str, batch_row: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """班长按批次编号查询：逐项回执 + 实际生成的校验任务。"""
    batch_no = str(batch_no or "").strip()
    rows = receipt_repo.list_by_batch(batch_no)
    if not rows:
        return None
    if batch_row is None:
        batch_row = find_batch_row(batch_no)

    original_rows = [r for r in rows if r.get("kind") == "item"]
    correction_rows = [r for r in rows if r.get("kind") == "correction"]
    corr_by_old = {
        r["original_receipt_no"]: r
        for r in correction_rows if r.get("original_receipt_no")
    }

    receipts: list[dict[str, Any]] = []
    for row in original_rows:
        view = receipt_view(row)
        corr = corr_by_old.get(row["receipt_no"])
        if corr is not None:
            view["correction"] = _correction_link_for(row["receipt_no"])
            view["补正回执"] = view["correction"]
        receipts.append(view)

    corrections = [receipt_view(r) for r in correction_rows]

    # 实际生成的任务：以回执上的 task_id 为准，再补扫任务表的批次链接。
    task_svc = service_for("task")
    tasks: list[dict[str, Any]] = []
    seen_task_ids: set[int] = set()
    for row in rows:
        if row.get("task_id") is None:
            continue
        tid = int(row["task_id"])
        if tid in seen_task_ids:
            continue
        task = task_svc.get_entry(tid)
        if task is not None:
            tasks.append(task)
            seen_task_ids.add(tid)
    for task in store.rows("task"):
        if str(task.get("批次编号") or "").strip() == batch_no and task.get("id") not in seen_task_ids:
            tasks.append(task)
            seen_task_ids.add(int(task["id"]))

    accepted = sum(1 for item in receipts if item.get("受理"))
    rejected = sum(1 for item in receipts if item.get("状态") == STATUS_REJECTED)
    view: dict[str, Any] = {
        "批次编号": batch_no,
        "batch_no": batch_no,
        "batch": batch_row,
        "批次记录": batch_row,
        "规则集编号": (batch_row or {}).get("规则集编号"),
        "receipts": receipts,
        "items": receipts,
        "corrections": corrections,
        "补正回执": corrections,
        "all_receipts": [receipt_view(r) for r in rows],
        "tasks": tasks,
        "校验任务": tasks,
        "summary": {
            "items": len(receipts),
            "accepted": accepted,
            "rejected": rejected,
            "corrected": len(corrections),
            "task_count": len(tasks),
        },
    }
    # 把批次登记行的字段平铺到视图顶层，保持与旧 /api/intake/batch 响应兼容。
    if batch_row:
        for key, value in batch_row.items():
            view.setdefault(key, value)
    return view


def get_receipt_detail(no: str) -> dict[str, Any] | None:
    """按回执号/退件号/数字 id 查单张回执，并带上旧退件↔补正链。"""
    row = receipt_repo.get_by_receipt_no(str(no or "").strip())
    if row is None:
        return None
    view = receipt_view(row)
    if row.get("kind") == "item" and row.get("status") == STATUS_REJECTED:
        link = _correction_link_for(row["receipt_no"])
        if link:
            view["correction"] = link
    if row.get("kind") == "correction" and row.get("original_receipt_no"):
        old = receipt_repo.get_by_receipt_no(row["original_receipt_no"])
        if old is not None:
            view["old_rejection"] = receipt_view(old)
            view["旧退件"] = view["old_rejection"]
    return view
