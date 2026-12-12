# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 质检批量提交与逐项回执

`POST /api/intake/batch` 在登记批次（如 `B17`，`规则集编号` 可写 `RULESET-6` 或数字 `6`）后，会把 `数据集列表`（逗号/顿号/空白分隔，如 `LAB-7401,LAB-7402,LAB-7403`）逐件交给与 `POST /api/pipeline/run-task` 相同的管道编排，并返回**逐项回执**：

- 数据集登记中查得到的件标为 `受理`，回执含管道实际接手的 `task_id`（如 `LAB-7401`、`LAB-7403` 各开一件）；
- 查不到登记的件（如 `LAB-7402`）不开验，回执标为 `退件`，返回稳定 `退件号`（形如 `TJ-B17-LAB-7402`）与退件原因；
- 同批次同吃件重复提交或多节点并发续送时，凭同一回执号/唯一键找回原任务，不重复开验，核验员已按 `task_id` 登记的失败明细不受影响。

```sh
# 批次提交（响应 entry.receipts 即逐项回执）
curl -X POST http://127.0.0.1:8000/api/intake/batch -H 'Content-Type: application/json' \
  -d '{"批次编号":"B17","数据集列表":"LAB-7401,LAB-7402,LAB-7403","规则集编号":"RULESET-6","负责人":"车间主机"}'

# 班长按批次编号查逐项回执与实际生成的校验任务（路径形式无需编码中文）
curl http://127.0.0.1:8000/api/intake/batch/B17/receipts
curl 'http://127.0.0.1:8000/api/intake/batch/tasks?batch_no=B17'
# 通用任务资源也支持中文过滤参数（客户端会自动 percent-encode）：
curl 'http://127.0.0.1:8000/api/task?%E6%89%B9%E6%AC%A1%E7%BC%96%E5%8F%B7=B17'

# 车间主机凭回执续送 LAB-7403（返回原 task_id，不重新开验）
curl -X POST http://127.0.0.1:8000/api/intake/batch/redeliver -H 'Content-Type: application/json' \
  -d '{"批次编号":"B17","数据集编号":"LAB-7403"}'

# 登记员补好 LAB-7402 后，凭原退件号单独补正这一件
curl -X POST http://127.0.0.1:8000/api/intake/batch/correct -H 'Content-Type: application/json' \
  -d '{"退件号":"TJ-B17-LAB-7402"}'
```

补正回执（形如 `BZ-TJ-B17-LAB-7402`）同时包含 `old_rejection`（旧退件号与原因）与 `new_task`（新任务及 `task_id`）；重复补正返回同一张补正回执。回执也可通过通用资源口 `GET /api/batch_receipt?batch_no=B17`（或 `?批次编号=B17`）、`GET /api/batch_receipt/{id}` 查询，并支持 `POST /api/batch_receipt/{id}/actions`（`{"action":"补正"}`）。
