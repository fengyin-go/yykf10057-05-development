"""业务路由汇总：所有模块共用一套资源路由，由领域服务完成分派。"""
from __future__ import annotations

from app.routers import pipeline, resource

# 具体前缀路由（/api/pipeline/...）必须先于通用资源的动态路由
# （GET /api/{module}/{entry_id}）注册，否则 /api/pipeline/task-status
# 这类两段路径会被当成 module=pipeline、entry_id="task-status" 而 422。
ROUTERS = [pipeline, resource]
