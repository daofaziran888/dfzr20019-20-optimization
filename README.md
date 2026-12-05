# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

复算检索与转交：评估员按桥段、覆盖时段和实际用过的阈值版本查找应复算的归集批次；选中后从异常检测接口再次提交核查，系统记录关联的待复算批次卡并生成独立复算案（与原事件分别核对）。冻结的送审批次只按成员真实用过的阈值版本匹配，同一批次同一旧窗口重复转交幂等。

```sh
curl 'http://127.0.0.1:8000/api/recalc/batches?%E6%A1%A5%E6%AE%B5=S1&%E9%98%88%E5%80%BC%E7%89%88%E6%9C%AC=TH-V1&page=1&size=20'
curl -X POST http://127.0.0.1:8000/api/recalc/recheck -H 'Content-Type: application/json' -d '{"批次编号":"B17","桥段":"S1","原窗口":"2026-09-01T00:00:00/2026-09-01T06:00:00","阈值版本":"TH-V1","评估员":"评估员甲"}'
curl http://127.0.0.1:8000/api/recalc/cards
curl -X POST http://127.0.0.1:8000/api/recalc/cards/1/verify -H 'Content-Type: application/json' -d '{"桥段":"S1","核查人":"核查员乙"}'
```
