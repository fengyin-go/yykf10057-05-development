"""数据校验规则引擎 后端服务入口。

启动：uvicorn app.main:app --host 127.0.0.1 --port 8000
健康检查：GET /api/health
"""
from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.dispatch_feature import router as feature_router
from app.intake import router as intake_router
from app.routers.batch import router as batch_receipt_router
from app.config import settings
from app.routers import ROUTERS
from app.services.batch_receipt import BatchFlowError
from app.store import store

app = FastAPI(title="数据校验规则引擎", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(BatchFlowError)
async def batch_flow_error_handler(request: Request, exc: BatchFlowError) -> JSONResponse:
    """批量回执领域的业务错误（退件仍未登记、查无退件号等）映射为对应状态。"""
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

@app.get("/api/health")
def health() -> dict[str, object]:
    """健康检查：确认服务已经监听、示例数据已经就绪。"""
    return {"ok": True, "app": settings.app_name, "modules": len(store.module_names())}


@app.get("/api/overview")
def overview() -> dict[str, object]:
    """运营概览：把各业务模块的待处理量汇总成看板卡片。"""
    return store.overview()


# 资源路由含 /api/{module}，必须放在 health / overview 之后注册，
# 否则固定路径会被动态路径抢先匹配。
app.include_router(feature_router)
app.include_router(intake_router)
# 批量逐项回执：POST /api/intake/batch 的增强实现与回执查询/续送/补正。
app.include_router(batch_receipt_router)
for module in ROUTERS:
    app.include_router(module.router)
