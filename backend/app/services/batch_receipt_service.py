"""把逐项回执表适配到通用资源接口（``GET /api/batch_receipt`` 等）。

专用批量路由（``app.routers.batch``）承载提交/续送/补正动作；本服务让回执
同时符合仓库既有的模块资源约定：列表过滤、分页、按数字 id 取详情、
以及 ``POST /api/batch_receipt/{id}/actions`` 的「补正」动作。
"""
from __future__ import annotations

from typing import Any

from app.services import batch_flow
from app.services.batch_receipt import receipt_repo
from app.services.base import BaseModuleService


class BatchReceiptModuleService(BaseModuleService):
    MODULE = "batch_receipt"
    ENTITY = "批量逐项回执"
    LIST_FIELDS = [
        "回执号", "批次编号", "数据集编号", "状态", "退件号", "类型", "task_id",
        "receipt_no", "batch_no", "dataset_ref", "status", "rejection_no", "kind",
    ]
    # 业务编号类过滤在本服务中一律精确（大小写不敏感），避免 B17 子串命中 B17R。
    REQUIRED_FIELDS: list[str] = []
    STATUS_ORDER = ["受理中", "受理", "退件", "受理失败"]
    ACTION_RULES: dict[str, str] = {}

    def list_entries(
        self,
        *,
        filters: dict[str, str] | None = None,
        keyword: str | None = None,
        status: str | None = None,
        page: int = 1,
        size: int = 20,
    ) -> tuple[list[dict[str, Any]], int]:
        rows = [batch_flow.receipt_view(r) for r in receipt_repo.list_all(limit=100_000)]
        for field, expected in (filters or {}).items():
            if field not in self.LIST_FIELDS or not expected.strip():
                continue
            wanted = expected.strip().casefold()
            rows = [
                row for row in rows
                if str(row.get(field, "") if row.get(field) is not None else "").strip().casefold() == wanted
            ]
        if keyword:
            needle = keyword.casefold()
            rows = [
                row for row in rows
                if needle in str(row.get("回执号", "")).casefold()
                or needle in str(row.get("数据集编号", "")).casefold()
                or needle in str(row.get("批次编号", "")).casefold()
            ]
        if status:
            rows = [row for row in rows if row.get("状态") == status]
        total = len(rows)
        start = (page - 1) * size
        return rows[start:start + size], total

    def get_entry(self, entry_id: int) -> dict[str, Any] | None:
        row = receipt_repo.get_by_id(int(entry_id))
        return batch_flow.receipt_view(row) if row else None

    def create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        # 通用登记口收到的是批次字段时，直接走批次交验编排。
        result = batch_flow.submit_batch(values)
        return result.get("entry"), []

    def run_action(self, entry_id: int, action: str) -> tuple[dict[str, Any] | None, str]:
        row = receipt_repo.get_by_id(int(entry_id))
        if row is None:
            return None, f"{self.ENTITY} {entry_id} 不存在"
        if action in ("补正", "补正这一件", "单独补正", "correction", "correct"):
            result = batch_flow.correct_rejection(row["receipt_no"])
            return result.get("entry"), result.get("message", "补正完成")
        return None, f"动作「{action}」不属于{self.MODULE}可执行范围"
