# 技术规格与数据契约 (`SPEC`)

## 1. 模块依赖拓扑（严格有向无环图）

- `pilot_ctx_prep`：无上游子包依赖（叶子模块）。
- `thermal_welford_norm`：无上游子包依赖（叶子模块）。
- `launch_safety_ranker`：仅依赖 `pilot_ctx_prep.contracts`、`thermal_welford_norm.contracts`。
- `aspect_div_mixer`：仅依赖 `launch_safety_ranker.contracts`。
- `shear_win_rerank`：仅依赖 `aspect_div_mixer.contracts`。
- `glider_rank_journal`：仅依赖 `shear_win_rerank.contracts`。
- `ridge_policy_vault`：依赖 `ridge_wal_db` 及 `launch_safety_ranker.service`、`shear_win_rerank.service`、`glider_rank_journal.service` 的公开缓存失效接口。
- `dispatch_orders`：依赖 `ridge_wal_db`、`shear_win_rerank.service`（UTC 半开区间解析/合并与热衰减）、`pilot_ctx_prep.service`（方位角桶规整，叶子模块）；不反向依赖 `pipeline`。顶层 `dispatch.py` 为其门面再导出。
- `thermal_rank_eval`：无上游子包依赖（叶子模块）。
- 顶层 `pipeline.py` / `cli.py` / `server.py` 串联各模块公开门面。

## 2. 数据结构与单位约定

| 字段 | 类型 | 单位 / 约束 | 异常与退化处理 |
|---|---|---|---|
| `wing_rating` | `str` | `EN-A` / `EN-B` / `EN-C` / `EN-D` | 支持大小写、全角及空格归一；非法等级报 `INVALID_WING_RATING` |
| `target_azimuth_deg` | `float` | `[0.0, 360.0)` 度 | 支持罗盘方位名（`N`..`NNW`）转换与模 360 归一 |
| `wind_speed_ms` | `float` | `>= 0.0` m/s | 自动将 `km/h`（`/3.6`）与 `kt`（`*0.514444`）换算为 `m/s` |
| `launch_slot_utc` | `str` | ISO-8601 UTC / 带偏移字符串 | 统一换算为 UTC Unix 秒；缺失或无法解析标记 `INVALID_TIMESTAMP` |
| `shear_intervals` | `list[tuple]` | 半开区间 `[start_utc, end_utc)` | 若 `start >= end` 判定为退化空区间并告警；重叠区间先合并后判定 |
| `valid_mask` | `list[int]` | `0` 或 `1` | `0` 表示补齐占位候选，严禁参与统计归约、LogSumExp 与自由能计算 |

## 3. 核心数学公式与数值容限

1. **单趟 Welford 方差与标准化**：
   $$\delta_n = x_n - \mu_{n-1}, \quad \mu_n = \mu_{n-1} + \frac{\delta_n}{n}, \quad M_{2,n} = M_{2,n-1} + \delta_n (x_n - \mu_n)$$
   $$\sigma^2 = \frac{M_{2,n}}{n} \text{ (ddof=0)}, \quad z = \begin{cases} 0.0, & \sigma^2 \le \varepsilon_{\text{floor}} \\ \frac{x - \mu}{\sqrt{\sigma^2 + \varepsilon}}, & \text{otherwise} \end{cases}$$
   在 `1e5` 量级大常数偏移加 `1e-3` 微扰输入下，输出无 `NaN/Inf` 且常量向量返回精确 `0.0`。

2. **平移 LogSumExp 与温度校准 Softmax**：
   $$\text{LSE}(z, T) = m + \ln \sum_{i \in \text{valid}} \exp\left(\frac{z_i}{T} - m\right), \quad m = \max_{i \in \text{valid}} \frac{z_i}{T}$$
   在 `logits = ±500` 极端输入下，与 50 位 `Decimal` 参考基线的最大绝对误差 `< 1e-6`。

3. **Helmholtz 自由能 OOD 判定**：
   $$E(x) = -T \cdot \text{LSE}(z(x), T)$$
   当 $E(x) > \tau_{\text{ood}}$ 或特征绝对 Z 分数越界时，触发 `OOD_ENERGY_REJECTED` 拒识标记。

4. **Hamilton 最大余额法配额守恒**：
   对目标槽位数 $K$ 与类别权重 $w_c$，先计算精确配额 $q_c = K \cdot \frac{w_c}{\sum w}$，下界截断得基础配额 $b_c = \lfloor q_c \rfloor$（受最小/最大配额与可用数约束），按余数 $r_c = q_c - b_c$ 降序（同余数按类别字典序稳定决胜）补齐剩余槽位，保证 $\sum_c a_c = K$。

5. **批不变性容限**：
   同一飞手与候选起飞场集合在 `batch=1` 与混合有效长度 `batch=8`（带 `valid_mask` 填充）下，所有有效候选的打分、自由能与校准概率差值绝对值 `< 1e-9`。

6. **离线评测空集状态码**：
   - `OK`：正常计算 `NDCG@k`、`MRR`、`ILD` 及最大同向连屏长度 `max_aspect_run`。
   - `EMPTY_PREDICTIONS`：候选预测为空列表。
   - `EMPTY_RELEVANT_SET`：当前查询无任何相关合格起飞场。
   - `ZERO_HIT_BUCKET`：预测非空且存在相关场，但命中数为 0。

## 4. 退化原因码表

- `OK`：正常通过。
- `WING_RATING_EXCEEDED`：风速或风向偏差超出当前伞翼等级安全上界。
- `CONSTANT_FEATURE_GUARD`：特征向量零方差保护触发。
- `OOD_ENERGY_REJECTED`：Helmholtz 自由能高于分布外拒识阈值。
- `SHEAR_WINDOW_EXCLUDED`：起飞时刻落入 `[start, end)` 风切变/阵风预警半开区间。
- `THERMAL_EXPIRED`：热气流有效窗口已过或衰减系数低于最小保留阈值。
- `STALE_POLICY_VERSION`：乐观锁版本号过期冲突。
- `DB_DEGRADED_MEMORY`：持久化数据库路径不可写，降级为内存模式。
- `DISPATCH_INVALID_REQUEST`：排单请求缺少起飞时刻/席位或载荷类型错误（HTTP 400）。
- `DISPATCH_ORDER_NOT_FOUND`：按 `order_id`/`request_id` 查无排单（HTTP 404）。
- `GUST_WARNING_COVERS_LAUNCH`：晚到阵风预警半开区间 `[start, end)` 覆盖排单起飞时刻，场地被立即撤下。
- `STALE_WARNING_REVISION` / `DUPLICATE_WARNING_REVISION`：同一 `warning_id` 的通报修订号不大于已应用游标，旧/重复通报被抑制，不得恢复已撤场地。
- `WARNING_NOT_COVERING_LAUNCH`：最新更正的预警窗口不覆盖起飞时刻；既有撤场保持单向生效。
- `ASPECT_COLLISION_WITH_CONFIRMED_SEAT`：候补与已确认席位风向/方位撞桶或夹角 ≤ `dispatch_collision_angle_deg`（默认 22.5°）。
- `PROMOTED_WITH_COLLISION_SEPARATED`：撞风向候补经待确认席位重排后在终排中与锁定确认席位不相邻。
- `PROMOTED_COLLISION_ADJACENT_UNAVOIDABLE`：槽位约束下撞风向候补无法与确认席位隔开（系统已尝试换入无碰撞候补）。
- `WAITLIST_WARNING_COVERS_LAUNCH` / `WAITLIST_THERMAL_WINDOW_EXPIRED` / `WAITLIST_OUTSIDE_PILOT_ENVELOPE`：候补补位前的预警/热窗/伞翼包线拦截。
- `WITHDRAWN_SITE_LOCKED`：已被预警撤下的场地禁止以候补身份重新进入当前单。

### 2.1 起飞调度排单契约（`dispatch_orders`）

| 实体 | 关键字段 | 不变式 |
|---|---|---|
| `DispatchOrder` | `order_id`、`request_id`（唯一幂等键）、`launch_time_utc`、`target_seats`、`seats`（当前槽位网格）、`original_seats`（发出快照，不可变）、`withdrawn_seats`、`waitlist`、`events` | 同一 `request_id` 重试只返回原单及最新状态，`dispatch_orders` 不新增行；撤场只从 `seats` 移入 `withdrawn_seats`，`original_seats` 永不修改 |
| `DispatchSeat` | `seat_uid`、`slot`（1..N 网格槽）、`site_id`、`aspect_bucket`、`wind_dir_deg`、`status` | 状态机 `pending`/`promoted` → `confirmed`（锁定）；任意状态可被预警置 `withdrawn`（单向）；`confirmed` 席位的 `slot`/`site_id` 在补位重排中不变 |
| `WaitlistEntry` | `waitlist_id`、`site_id`、`replenish_score`、`thermal_decay_factor`、`collision_with_confirmed`、`status` | 补位评分 `0.65*score + 0.35*thermal_lift*decay`（权重可配）；选中后转 `promoted` 并生成 `origin=waitlist` 的席位 |
| `GustWarning` | `warning_id`、`revision`（单调整数）、`site_ids`、区间列表 | 每 `(order_id, warning_id)` 维护 `max_revision` 游标；`revision <= max` 的通报在事务内直接抑制；所有写操作位于 `BEGIN IMMEDIATE` + 进程内 RLock 串行区 |
| `DispatchEvent` | `seq_id`、`event_type`、`payload`、`created_utc` | 类型含 `ORDER_ISSUED`、`SITE_WITHDRAWN`、`WARNING_RECEIVED`、`WARNING_STALE_SUPPRESSED`、`WARNING_DUPLICATE_SUPPRESSED`、`SEAT_CONFIRMED`、`SEATS_RERANKED`、`REPLENISHED` |
