"""领域服务注册表：通用资源路由按模块 key 分派到独立业务服务。"""
from __future__ import annotations

from app.services.base import BaseModuleService
from app.services.dataset import DatasetService
from app.services.rule import RuleService
from app.services.ruleset import RulesetService
from app.services.task import TaskService
from app.services.claim import ClaimService
from app.services.report import ReportService
from app.services.anomaly import AnomalyService
from app.services.retry import RetryService
from app.services.quarantine import QuarantineService
from app.services.replay import ReplayService
from app.services.progress import ProgressService
from app.services.window import WindowService
from app.services.batch import BatchService
from app.services.retention import RetentionService
from app.services.quality import QualityService
from app.services.audit import AuditService
from app.services.notice import NoticeService
from app.services.handover import HandoverService
from app.services.fieldmap import FieldmapService
from app.services.threshold import ThresholdService

SERVICES: dict[str, BaseModuleService] = {
    "dataset": DatasetService(),
    "rule": RuleService(),
    "ruleset": RulesetService(),
    "task": TaskService(),
    "claim": ClaimService(),
    "report": ReportService(),
    "anomaly": AnomalyService(),
    "retry": RetryService(),
    "quarantine": QuarantineService(),
    "replay": ReplayService(),
    "progress": ProgressService(),
    "window": WindowService(),
    "batch": BatchService(),
    "retention": RetentionService(),
    "quality": QualityService(),
    "audit": AuditService(),
    "notice": NoticeService(),
    "handover": HandoverService(),
    "fieldmap": FieldmapService(),
    "threshold": ThresholdService(),
}


def service_for(module: str) -> BaseModuleService | None:
    return SERVICES.get(module)


# 批量逐项回执服务依赖 batch_flow，而 batch_flow 顶部需要本包的 service_for，
# 因此放在注册表与 service_for 定义完成之后再导入登记，避免循环导入。
from app.services.batch_receipt_service import BatchReceiptModuleService  # noqa: E402

_batch_receipt_service = BatchReceiptModuleService()
SERVICES["batch_receipt"] = _batch_receipt_service
SERVICES["batch-receipt"] = _batch_receipt_service
