> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 山脊滑翔伞起飞场精排与风向打散及热气流窗口重排引擎 (`paraglider_ridge_rank`)

面向山脊与越野滑翔伞飞手及场地调度台的纯 Python 3.11 标准库后端排序与重排服务。系统基于飞手伞翼认证等级（`EN-A` / `EN-B` / `EN-C` / `EN-D`）、候选起飞场气象遥测、单趟 Welford 特征标准化、批不变安全精排（含 ±500 平移 LogSumExp/Softmax 稳定计算与 Helmholtz 自由能 OOD 拒识）、山脊风向与地形滑动窗打散（配合 Hamilton 最大余额法配额守恒）、UTC 半开区间 `[start, end)` 风切变/阵风预警窗剔除、SQLite WAL `BEGIN IMMEDIATE` 乐观锁策略发布与缓存失效传播、SHA-256 哈希链审计日志以及空集安全离线评测指标，生成可验证的飞场终排单。

## 核心子系统

1. `pilot_ctx_prep`：飞手伞翼等级（`EN-A`..`EN-D`）、起飞朝向方位角与多单位风速边界规整。
2. `thermal_welford_norm`：基于单趟 Welford 在线算法的气象特征均值/方差/Z-Score 标准化，处理 `1e5` 量级大常数偏移与零方差常量向量。
3. `launch_safety_ranker`：批不变候选打分、`±500` 平移 LogSumExp/Softmax 稳健算子、Helmholtz 自由能分布外（OOD）拒识及配置哈希缓存。
4. `aspect_div_mixer`：山脊风向与地形类型滑动窗打散（抑制同朝向连续刷屏）与 Hamilton 最大余额法分类配额守恒分配。
5. `shear_win_rerank`：UTC 半开区间 `[start, end)` 风切变/阵风预警窗口拦截、热气流上升率时间衰减重排及配置哈希缓存。
6. `ridge_policy_vault`：基于 SQLite WAL `BEGIN IMMEDIATE` 乐观版本锁的风向配额与切变规则发布/回滚库，变更时更新 `config_hash` 并联动失效下游缓存。
7. `glider_rank_journal`：SHA-256 哈希链防篡改排位审计日志、配置哈希查询缓存与临时文件 `fsync` + `os.replace` 原子 JSON 导出。
8. `thermal_rank_eval`：离线排序评测（`NDCG@k`、`MRR`、列表内多样性 ILD、最大连屏长度）及零命中/空相关集安全处理。
9. `dispatch_orders`：起飞调度排单生命周期（`POST /api/dispatch/orders` 发出/幂等重试）、已确认锁定席位与待确认可重排席位、候补名单、晚到阵风预警按修订号单调仲裁的即时撤场（旧通报/乱序更正不得恢复已撤场地）、以及保住已确认席位的热气流窗口候补补位与风向碰撞约束重排；排单、事件与预警游标持久化于同一 SQLite WAL 库。

## 快速运行

仅依赖 Python 3.11 标准库，无需安装任何第三方运行时包。

```bash
# 运行完整单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行端到端演示（正常调度链路）
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli demo

# 运行退化与风切变剔除场景（含不可写路径内存降级）
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli degraded

# 执行指定请求重排
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli rerank --rating EN-B --orientation NE --wind-speed 6.5

# 发布/查看策略版本
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli policy show

# 运行离线评测套件
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli eval

# 起飞调度：发出排单（同一 request_id 重试认回原单与当前状态，不新增派单记录）
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli dispatch issue --file order.json
# 摄入晚到阵风预警（同一 warning_id 带 revision；旧修订/并发乱序更正被抑制，不得恢复已撤场地）
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli dispatch warning --file gust.json
# 趁热气流窗口从候补补位（已确认席位锁定；仅待确认/候补席位可被系统重排）
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli dispatch replenish --request-id DISP-001
# 查询原单不可变快照 + 当前单 + 调度事件
PYTHONPATH=src python3 -m paraglider_ridge_rank.cli dispatch show --request-id DISP-001

# 启动 HTTP 服务（默认监听 0.0.0.0:8000，容器映射 20013:8000）
PYTHONPATH=src python3 -m paraglider_ridge_rank.server --host 0.0.0.0 --port 8000
```

## HTTP 接口清单

- `GET /healthz`：服务健康检查与当前生效策略版本、配置哈希及数据库运行模式。
- `GET /routes`：返回已注册 HTTP 路由清单。
- `POST /api/pilot/normalize`：规范化飞手伞翼等级、起飞方位角与风速上限。
- `POST /api/norm/welford`：执行单趟 Welford 气象特征标准化。
- `POST /api/rank/score`：执行批不变精排打分与 Helmholtz OOD 拒识。
- `POST /api/mix/aspect`：执行风向/地形滑动窗打散与 Hamilton 最大余额配额分配。
- `POST /api/rerank/shear`：执行 UTC 半开区间风切变窗口拦截与热气流衰减重排。
- `GET /api/policy/current`、`POST /api/policy/publish`、`POST /api/policy/rollback`：策略查询、乐观锁发布与版本回滚。
- `GET /api/journal/entries`、`POST /api/journal/verify`、`POST /api/journal/export`：哈希链日志查询、篡改核验与原子 JSON 导出。
- `POST /api/eval/metrics`：运行离线排序与多样性指标评测。
- `POST /api/pipeline/rerank`：串联全流程生成飞场终排单并写入审计日志。
- `POST /api/dispatch/orders`（别名 `/api/dispatch/order`、`/api/dispatch/create`、`/api/dispatch/issue`、`/api/dispatch/retry`）：发出起飞调度排单；顶层 `request_id` 为幂等键，同一请求重试直接认回原单及其最新状态，不新增派单记录。请求可直接给 `seats`（每席 `status` 为 `confirmed`/`pending`，或用 `confirmed_site_ids`/`confirmed_count` 指定已确认席位）与 `waitlist`；也可给 `pilot` + `sites` 由精排链路自动生成席位与候补。
- `GET /api/dispatch/orders`（支持 `?request_id=`/`?order_id=`）、`GET /api/dispatch/orders/{order_id}`（兼容单数 `/api/dispatch/order/{id}`、`/api/dispatch/orders/by-request/{request_id}`）：查询当前单、`original_seats` 原单不可变快照、`withdrawn_seats` 撤场记录与 `events` 事件链。
- `POST /api/dispatch/warnings`（别名 `/api/dispatch/warning`、`/api/dispatch/alerts`、`/api/dispatch/withdraw`、`/api/dispatch/ingest-warning`）：摄入单条或 `{"warnings": [...]}` 批量晚到阵风预警。每条通报含 `warning_id`、单调 `revision`（亦可 `version`/`seq`）、`site_id` 与半开区间 `[start_utc, end_utc)`；窗口覆盖排单起飞时刻时，该场地立即从当前单撤下并追加 `SITE_WITHDRAWN` 事件，原单保留可查。同一 `warning_id` 的旧修订/重复通报在 `BEGIN IMMEDIATE` 事务内按修订号游标抑制（`STALE_WARNING_REVISION`/`DUPLICATE_WARNING_REVISION`），任何旧通报（含清空/解除形态）都不能恢复已撤场地；撤场对该单单向生效。
- `POST /api/dispatch/orders/{order_id}/replenish`（别名 `POST /api/dispatch/replenish`、`/backfill`、`/fill`）：调度趁热气流窗口补足席位。已确认席位（`confirmed`）的场地、槽位与顺序严格锁定；系统以热衰减综合分排序候补，在槽位网格上做带风向打散约束的最优指派，仅重排 `pending`/`promoted` 席位并返回 `reranked_seats`（含 `from_slot`→`to_slot`）、`promoted`（含与已确认席位的撞风向处置：`PROMOTED_WITH_COLLISION_SEPARATED` / `PROMOTED_COLLISION_ADJACENT_UNAVOIDABLE`）、`locked_confirmed_ids` 与 `skipped_waitlist`。当高分区候补与锁定确认席位 unavoidable 撞风向且存在无碰撞候补时，系统自动换入无碰撞候补并在 `deferred_waitlist` 注明 `ASPECT_COLLISION_WITH_CONFIRMED_SEAT`。被撤场地永不重新补位，预警覆盖/热窗口过期/超伞翼包线的候补被跳过。
- `POST /api/dispatch/orders/{order_id}/confirm`（别名 `POST /api/dispatch/confirm`）：将指定待确认/补位席位确认为锁定安全席位（`seat_ids` 或 `confirm_all_pending`）。
- `GET /api/dispatch/orders/{order_id}/events`：读取单排单事件流。

### 调度生命周期示例

```bash
# 1) 发出排单（2 个已确认 + 1 个待确认；3 个候补）
curl -s -X POST localhost:8000/api/dispatch/orders -H 'Content-Type: application/json' -d @order.json
# 2) 晚到阵风预警覆盖 06:30 起飞时刻 -> SITE-PEND-S 立即撤下，原单仍在 original_seats/events
curl -s -X POST localhost:8000/api/dispatch/warnings -H 'Content-Type: application/json' -d @gust.json
# 3) 同一预警的旧更正乱序到达 -> 被修订号抑制，已撤场地不恢复
curl -s -X POST localhost:8000/api/dispatch/warnings -H 'Content-Type: application/json' -d @gust_old.json
# 4) 热气流窗口补位：锁定已确认席位，重排待确认席位并从候补补位
curl -s -X POST localhost:8000/api/dispatch/orders/DO-XXXX/replenish -H 'Content-Type: application/json' -d '{}'
# 5) 同一排单请求重试 -> 返回同一 order_id 与最新状态，orders 表不新增记录
curl -s -X POST localhost:8000/api/dispatch/orders -H 'Content-Type: application/json' -d @order.json
```

排单、事件与预警修订游标写入既有 SQLite WAL 库的 `dispatch_orders` / `dispatch_events` / `dispatch_warning_cursors` 表；库路径不可写时沿用 `RidgeWalStore` 的 `:memory:` 降级。

## 容器构建与启动

```bash
docker compose up --build
```
