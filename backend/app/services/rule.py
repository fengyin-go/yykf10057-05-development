"""校验规则领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：逐条执行规则，返回通过/失败/异常明细。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class RuleService(BaseModuleService):
    MODULE = "rule"
    ENTITY = "校验规则"
    OPERATION_TERM = "发布规则"
    ACTION_HOLD = None
    LIST_FIELDS = ["规则名称", "校验类型", "阈值参数", "适用字段", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["规则名称", "校验类型", "阈值参数"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"发布规则": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def execute_rule_batch(self, rule_ids: list[int], dataset_ref: str) -> list[dict[str, Any]]:
        """对指定数据集执行一组规则，返回每行检验结果。"""
        results = []
        rules = [
            store.find(self.MODULE, rid)
            for rid in rule_ids
        ]
        rules = [r for r in rules if r is not None]
        dataset_rows = [
            row for row in store.rows("dataset")
            if self._dataset_matches(row, dataset_ref)
        ]
        for idx, row in enumerate(dataset_rows, start=1):
            row_issues = []
            for rule in rules:
                check_type = rule.get("校验类型", "")
                threshold = self._parse_threshold(str(rule.get("阈值参数", "")))
                field = rule.get("适用字段", "")
                passed = self._simulate_check(row, field, check_type, threshold)
                if not passed:
                    row_issues.append({
                        "rule_name": rule.get("规则名称"),
                        "rule_id": rule.get("id"),
                        "check_type": check_type,
                        "field": field,
                    })
            results.append({
                "row_index": idx,
                "passed": len(row_issues) == 0,
                "issues": row_issues,
            })
        return results

    @staticmethod
    def _dataset_matches(row: dict[str, Any], dataset_ref: str) -> bool:
        """数据集引用可以是数字主键，也可以是登记编号 / 数据集名称 / 数据集编号。

        批量来件（如 LAB-7401）通常以登记编号进入，不能只按数字 id 匹配，
        否则已登记数据集会被当成空集、产生 0 行报告。
        """
        ref = str(dataset_ref or "").strip()
        if not ref:
            return False
        if str(row.get("id", "")) == ref:
            return True
        for field in ("数据集编号", "登记编号", "数据集名称"):
            if str(row.get(field, "") or "").strip() == ref:
                return True
        return False

    @staticmethod
    def _parse_threshold(raw: str) -> float:
        try:
            return float(raw)
        except (ValueError, TypeError):
            return 0.0

    @staticmethod
    def _simulate_check(row: dict, field: str, check_type: str, threshold: float) -> bool:
        value = row.get(field) if field else list(row.values())[1] if len(row) > 1 else ""
        try:
            num_val = float(value) if value else 0.0
        except (ValueError, TypeError):
            num_val = 0.0
        if check_type in ("range", "范围"):
            return num_val >= threshold
        if check_type in ("not_null", "非空"):
            return bool(value)
        if check_type in ("length", "长度"):
            return len(str(value)) <= threshold if threshold > 0 else True
        if check_type in ("regex", "正则"):
            import re
            pattern = str(threshold).replace(".", r".")
            return bool(re.search(pattern, str(value)))
        if check_type in ("enum", "枚举"):
            options = str(threshold).split(",")
            return str(value) in options
        return True
