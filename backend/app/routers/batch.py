"""质检批量提交的逐项回执接口。

主入口 ``POST /api/intake/batch`` 沿用既有 BatchInput 字段契约（中文别名、
禁止多余字段），在登记批次的同时把数据集列表逐件交给共享管道，返回/落库
逐项回执。其余端点覆盖班长按批次查任务、车间主机凭回执续送找回、
登记员凭原退件号单独补正。

为兼容仓库既有的通用资源约定，回执服务注册在 ``app.services.SERVICES``
（key 为 ``batch_receipt``），因此 ``GET /api/batch_receipt``、
``GET /api/batch_receipt/{id}`` 与 ``POST /api/batch_receipt/{id}/actions``
（动作 ``补正``）同样可用。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from app.intake_fields import BatchInput
from app.schemas import ActionResult
from app.services import batch_flow
from app.services.batch_receipt import BatchFlowError

router = APIRouter(tags=["批量逐项回执"])


class ItemBody(BaseModel):
    """单件提交/续送请求：同时接受中文字段与英文字段名。"""

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    batch_no: str | None = Field(default=None, alias="批次编号")
    dataset_ref: str | None = Field(default=None, alias="数据集编号")
    ruleset_ref: str | None = Field(default=None, alias="规则集编号")
    node: str | None = Field(default=None, alias="节点")


class CorrectBody(BaseModel):
    """凭原退件号补正请求。"""

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    rejection_no: str | None = Field(default=None, alias="退件号")
    receipt_no: str | None = Field(default=None, alias="回执号")
    node: str | None = Field(default=None, alias="节点")


def _body_dict(body: BaseModel) -> dict[str, Any]:
    return body.model_dump(by_alias=True, exclude_none=True)


def _first(data: dict[str, Any], *keys: str) -> str | None:
    for key in keys:
        value = data.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    return None


def _result(result: dict[str, Any]) -> ActionResult:
    return ActionResult(
        ok=bool(result.get("ok")),
        message=str(result.get("message") or ""),
        entry=result.get("entry"),
    )


# ---------------------------------------------------------------------------
# 主入口：POST /api/intake/batch（替换 intake 通用注册的同名路由）
# ---------------------------------------------------------------------------

@router.post(
    "/api/intake/batch",
    response_model=ActionResult,
    status_code=201,
    name="intake_batch_with_receipts",
    summary="批量提交并生成逐项回执（逐件交验管道）",
)
def submit_batch(payload: BatchInput) -> ActionResult:
    """登记批次 B17 这类批量提交，并把数据集列表逐件交给 /api/pipeline/run-task
    的同一编排：

    - 已登记数据集 → 回执状态 ``受理`` 并附管道实际 task_id；
    - 查不到登记的件 → 回执状态 ``退件``，附稳定退件号与退件原因；
    - 同批次同吃件重复提交/并发续送 → 凭同一回执找回原任务，不重复开验。
    """
    values = payload.model_dump(by_alias=True, exclude_none=True)
    try:
        result = batch_flow.submit_batch(values)
    except BatchFlowError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    return _result(result)


@router.post(
    "/api/batch/submit",
    response_model=ActionResult,
    status_code=201,
    name="batch_submit_alias",
    summary="批量提交（灵活字段别名入口）",
)
@router.post(
    "/api/intake/batch/submit",
    response_model=ActionResult,
    status_code=201,
    name="intake_batch_submit_alias",
    summary="批量提交（灵活字段别名入口）",
)
def submit_batch_flexible(payload: dict[str, Any]) -> ActionResult:
    """与 ``POST /api/intake/batch`` 同一编排，但接受中英文键名与列表形态。"""
    data = payload or {}
    values = {
        "批次编号": _first(data, "批次编号", "batch_no", "batchNo", "batch"),
        "数据集列表": data.get("数据集列表")
        or data.get("数据集")
        or data.get("dataset_list")
        or data.get("datasets")
        or data.get("dataset_refs"),
        "规则集编号": _first(data, "规则集编号", "ruleset_ref", "ruleset_id", "rulesetId", "ruleset"),
        "负责人": _first(data, "负责人", "节点", "node"),
        "提交时间": data.get("提交时间"),
        "登记编号": data.get("登记编号"),
        "生效版本": data.get("生效版本"),
        "附注": data.get("附注"),
    }
    values = {k: v for k, v in values.items() if v is not None}
    try:
        result = batch_flow.submit_batch(values)
    except BatchFlowError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    return _result(result)


# ---------------------------------------------------------------------------
# 班长：按批次编号查逐项回执与实际校验任务
# ---------------------------------------------------------------------------

@router.get(
    "/api/intake/batch/receipts",
    response_model=ActionResult,
    name="batch_receipts_query",
    summary="按批次编号查询逐项回执与实际生成的校验任务",
)
@router.get(
    "/api/intake/batch/{batch_no}/receipts",
    response_model=ActionResult,
    name="batch_receipts_query_path",
    summary="按批次编号（路径参数）查询逐项回执",
)
@router.get(
    "/api/batch-receipts",
    response_model=ActionResult,
    name="batch_receipts_alias",
    summary="按批次编号查询逐项回执（别名路径）",
)
@router.get(
    "/api/batch/receipts",
    response_model=ActionResult,
    name="batch_receipts_alias2",
    summary="按批次编号查询逐项回执（别名路径）",
)
@router.get(
    "/api/batch/{batch_no}/receipts",
    response_model=ActionResult,
    name="batch_receipts_alias_path",
    summary="按批次编号路径查询逐项回执（别名路径）",
)
def query_batch_receipts(request: Request, batch_no: str | None = None) -> ActionResult:
    key = (
        batch_no
        or request.query_params.get("batch_no")
        or request.query_params.get("批次编号")
        or request.query_params.get("batch")
    )
    if not key or not str(key).strip():
        raise HTTPException(
            status_code=422,
            detail="缺少批次编号：请使用 ?batch_no=B17 或 ?批次编号=B17",
        )
    view = batch_flow.build_batch_view(str(key).strip())
    if view is None:
        raise HTTPException(status_code=404, detail=f"批次 {key} 尚无逐项回执")
    return ActionResult(ok=True, message=f"批次 {key} 的逐项回执与校验任务", entry=view)


@router.get(
    "/api/intake/batch/tasks",
    response_model=ActionResult,
    name="batch_tasks_query",
    summary="按批次编号查询管道实际生成的校验任务",
)
def query_batch_tasks(request: Request) -> ActionResult:
    key = request.query_params.get("batch_no") or request.query_params.get("批次编号") or request.query_params.get("batch")
    if not key or not str(key).strip():
        raise HTTPException(status_code=422, detail="缺少批次编号（batch_no / 批次编号）")
    view = batch_flow.build_batch_view(str(key).strip())
    if view is None:
        raise HTTPException(status_code=404, detail=f"批次 {key} 尚无校验任务回执")
    return ActionResult(
        ok=True,
        message=f"批次 {key} 实际生成 {view['summary']['task_count']} 个校验任务",
        entry={"批次编号": key, "tasks": view["tasks"], "summary": view["summary"]},
    )


# ---------------------------------------------------------------------------
# 单张回执 / 退件详情
# ---------------------------------------------------------------------------

@router.get(
    "/api/intake/batch/receipts/{receipt_no}",
    response_model=ActionResult,
    name="batch_receipt_detail",
    summary="按回执号/退件号查询单张逐项回执（含补正链）",
)
@router.get(
    "/api/intake/batch/rejections/{rejection_no}",
    response_model=ActionResult,
    name="batch_rejection_detail",
    summary="按原退件号查询退件及后续补正回执",
)
def receipt_detail(receipt_no: str) -> ActionResult:
    view = batch_flow.get_receipt_detail(receipt_no)
    if view is None:
        raise HTTPException(status_code=404, detail=f"查无回执或退件号：{receipt_no}")
    return ActionResult(ok=True, message="回执查询成功", entry=view)


# ---------------------------------------------------------------------------
# 车间主机：单件提交（幂等）与凭回执续送找回
# ---------------------------------------------------------------------------

@router.post(
    "/api/intake/batch/items",
    response_model=ActionResult,
    status_code=201,
    name="batch_item_submit",
    summary="提交/续送批次中的单个数据集条目（同键幂等）",
)
@router.post(
    "/api/intake/batch/items/{batch_no}/{dataset_ref}",
    response_model=ActionResult,
    status_code=201,
    name="batch_item_submit_path",
    summary="提交/续送单个条目（路径参数形式，同键幂等）",
)
@router.post(
    "/api/batch/items",
    response_model=ActionResult,
    status_code=201,
    name="batch_item_submit_alias",
    summary="提交/续送单个条目（别名路径，同键幂等）",
)
@router.post(
    "/api/batch/items/{batch_no}/{dataset_ref}",
    response_model=ActionResult,
    status_code=201,
    name="batch_item_submit_alias_path",
    summary="提交/续送单个条目（别名路径，同键幂等）",
)
def submit_item(request: Request, body: ItemBody | None = None, batch_no: str | None = None, dataset_ref: str | None = None) -> ActionResult:
    data = _body_dict(body) if body is not None else {}
    bn = batch_no or _first(data, "批次编号", "batch_no") or request.query_params.get("batch_no")
    ds = dataset_ref or _first(data, "数据集编号", "dataset_ref", "dataset") or request.query_params.get("dataset_ref")
    rs = _first(data, "规则集编号", "ruleset_ref", "ruleset_id")
    node = _first(data, "节点", "负责人", "node")
    if not bn or not ds:
        raise HTTPException(status_code=422, detail="必须提供批次编号与数据集编号")
    try:
        result = batch_flow.submit_item(bn, ds, rs, node)
    except BatchFlowError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    return _result(result)


@router.post(
    "/api/intake/batch/redeliver",
    response_model=ActionResult,
    name="batch_item_redeliver",
    summary="续送已受理条目：凭同一回执找回原任务（不重新开验）",
)
@router.post(
    "/api/intake/batch/items/{batch_no}/{dataset_ref}/redeliver",
    response_model=ActionResult,
    name="batch_item_redeliver_path",
    summary="凭批次与数据集续送找回原回执（路径参数形式）",
)
@router.post(
    "/api/batch/redeliver",
    response_model=ActionResult,
    name="batch_item_redeliver_alias",
    summary="续送已受理条目（别名路径）",
)
@router.post(
    "/api/batch/items/{batch_no}/{dataset_ref}/redeliver",
    response_model=ActionResult,
    name="batch_item_redeliver_alias_path",
    summary="凭批次与数据集续送找回原回执（别名路径）",
)
def redeliver_item(request: Request, body: ItemBody | None = None, batch_no: str | None = None, dataset_ref: str | None = None) -> ActionResult:
    data = _body_dict(body) if body is not None else {}
    bn = batch_no or _first(data, "批次编号", "batch_no") or request.query_params.get("batch_no")
    ds = dataset_ref or _first(data, "数据集编号", "dataset_ref", "dataset") or request.query_params.get("dataset_ref")
    if not bn or not ds:
        raise HTTPException(status_code=422, detail="必须提供批次编号与数据集编号")
    try:
        result = batch_flow.redeliver_item(bn, ds)
    except BatchFlowError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    return _result(result)


# ---------------------------------------------------------------------------
# 登记员：凭原退件号单独补正这一件
# ---------------------------------------------------------------------------

@router.post(
    "/api/intake/batch/correct",
    response_model=ActionResult,
    status_code=201,
    name="batch_rejection_correct",
    summary="凭原退件号对单个退件条目补正（生成新任务与补正回执）",
)
@router.post(
    "/api/intake/batch/rejections/{rejection_no}/correct",
    response_model=ActionResult,
    status_code=201,
    name="batch_rejection_correct_path",
    summary="凭原退件号补正（路径参数形式）",
)
@router.post(
    "/api/batch/correct",
    response_model=ActionResult,
    status_code=201,
    name="batch_rejection_correct_alias",
    summary="凭原退件号补正（别名路径）",
)
@router.post(
    "/api/batch/rejections/{rejection_no}/correct",
    response_model=ActionResult,
    status_code=201,
    name="batch_rejection_correct_alias_path",
    summary="凭原退件号补正（别名路径）",
)
def correct_rejection(body: CorrectBody | None = None, rejection_no: str | None = None) -> ActionResult:
    data = _body_dict(body) if body is not None else {}
    no = rejection_no or _first(data, "退件号", "rejection_no", "receipt_no", "回执号")
    node = _first(data, "节点", "负责人", "node")
    if not no:
        raise HTTPException(status_code=422, detail="必须提供原退件号（退件号 / rejection_no）")
    try:
        result = batch_flow.correct_rejection(no, node)
    except BatchFlowError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    return _result(result)
