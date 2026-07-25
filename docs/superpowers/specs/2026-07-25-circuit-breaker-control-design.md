# 熔断全局控制与按渠清除 — 设计规格

> 日期: 2026-07-25  
> 状态: 已批准  
> 范围: Admin 可运行时开关调度熔断；按渠道（含 Key）清除熔断状态

## 1. 背景与问题

现有渠道级（`HealthService`）与 Key 级（`ChannelKeyService`）熔断双计独立：连续失败达阈值（或 401/403 立即）将 `status` 置为 `-1`（OPEN），半开扫描置 `2`（HALF_OPEN）。调度仅选 `status ∈ {1, 2}`。

痛点：

1. **单渠 + 偶发失败**（多为上游/自建 per-IP 限速 429）：易把唯一渠道或 Key 打进 OPEN，其它 IP/用户也无法调度到该渠。
2. **恢复路径不全**：Admin 仅能 `markEnabled` 把 Key 的 `0↔1`，无法把渠道/Key 的 `-1/2` 一键恢复；渠道仍 OPEN 时，启用 Key 仍不可用。

多渠场景下熔断仍有价值，故需要**可关的全局闸** + **可手动清状态**，而不是删掉熔断实现。

## 2. 目标

| ID | 目标 |
|----|------|
| G1 | 全局开关控制熔断逻辑开闭，运行时生效，无需重启 |
| G2 | 关闭时为**双关**：不因失败写入 OPEN；选路不因 `-1/2` 排除候选 |
| G3 | 关闭时**不自动清库**；UI 提示可一键全清 |
| G4 | 按渠道清除：该渠道 + 其下全部 Key 的熔断态恢复为启用 |
| G5 | 管理员禁用（`status=0`）始终生效，且不被 reset 覆盖 |
| G6 | 入口：系统设置页 + 渠道页顶栏，**同一配置项** |

## 3. 非目标

- 按渠道独立的熔断开关（本迭代不做）
- 修改失败阈值、冷却公式、429 是否计入失败
- 按客户端 IP 维度的熔断
- 改动评分/负载均衡算法本身（仅放宽健康过滤）

## 4. 已确认决策

| 项 | 选择 |
|----|------|
| 关闭语义 | 双关（不写 OPEN + 选路不排除 `-1/2`） |
| 按渠清除范围 | 渠道 + 该渠全部 Key |
| UI 位置 | 设置页 + 渠道顶栏（同一 setting） |
| 关闭时库状态 | 不自动清；提示可全清 |
| 实现路径 | SettingService 开关 + 读写双点拦截 |

## 5. 架构

### 5.1 配置

- Key: `circuit_breaker_enabled`
- 存储: `system_setting`（Flyway `INSERT IGNORE` 默认 `true`）
- 读写: 现有 `SettingService.getBool` / `set`（内存 `ConcurrentHashMap`，set 后即时可见）
- 默认: `true`（与现网行为一致）

### 5.2 运行时拦截点

```
请求失败
  → ChatService 调 HealthService.recordFailure / ChannelKeyService.recordFailure
      → [开关 OFF] 立即 return（不计 fail、不 OPEN）
      → [开关 ON]  现有逻辑

选渠
  → ChannelService.listCandidates / selectByChannel
      → [开关 OFF] 允许 status ∈ {1, 2, -1}，仍排除 0 与生图渠
      → [开关 ON]  允许 status ∈ {1, 2}

选 Key
  → ChannelKeyService.listEnabled
      → [开关 OFF] 允许 status ∈ {1, 2, -1}，仍排除 0
      → [开关 ON]  允许 status ∈ {1, 2}

半开扫描 halfOpenSweep（渠/Key）
  → [开关 OFF] 跳过（推荐，避免无意义 HALF_OPEN 抖动）
  → [开关 ON]  现有逻辑
```

`recordSuccess` 在开关 OFF 时仍可执行（将已 OPEN 恢复为 CLOSED），无害且有利于手动探测后的状态收敛。

### 5.3 依赖关系

- `HealthService`、`ChannelKeyService`、`ChannelService` 注入或使用 `SettingService`
- Admin：`AdminService` / Controller 增加 reset API；Thymeleaf 渠道页与设置页绑定同一 key
- **不**改 ingress 协议层与 Codec

## 6. 数据与 API 契约

### 6.1 Setting

| Key | 值 | 默认 |
|-----|-----|------|
| `circuit_breaker_enabled` | `"true"` / `"false"` | `"true"` |

经现有 `GET/PUT /api/settings` 读写（与 debug、限流等设置同模式）。

### 6.2 新增 Admin API

| 方法 | 路径 | 行为 |
|------|------|------|
| POST | `/api/channels/{id}/circuit/reset` | 清除该渠道及全部下属 Key 的熔断态 |
| POST | `/api/circuit/reset-all` | 全库渠道与 Key 的熔断态清除 |

鉴权与现有 Admin API 一致。

### 6.3 Reset 写库语义

仅处理 `status IN (-1, 2)`：

**Channel**

- `status = 1`
- `fail_count = 0`
- `open_count = 0`
- `last_check_time = null`

**ChannelKey**

- `status = 1`
- `fail_count = 0`
- `open_count = 0`
- `last_check_time = null`
- `cooldown_until = null`
- `cooldown_duration_ms = null`
- `last_failure_at = null`（若列存在）

硬约束：

- **绝不**将 `status=0`（管理员禁用）改为 1
- 按渠 reset 后 `ChannelKeyService.invalidateCache(channelId)`
- 全清：按涉及 channelId 失效缓存，或等价全量失效策略

### 6.4 开关与库状态的时间线

1. 渠道已 OPEN，请求失败  
2. 关闭全局熔断 → 调度可再次选中该渠（不改库）  
3. 再次打开全局熔断（未清库）→ 该渠因仍为 `-1` 再次不可选  
4. 执行 reset（或全清）→ 持久恢复为 1  

## 7. UI

### 7.1 系统设置页

- 开关：`熔断机制` ↔ `circuit_breaker_enabled`
- 说明文案要点：
  - 关闭 = 不再因失败熔断，且调度忽略已有熔断状态
  - 管理员禁用的渠道/Key 仍不可用
  - 关闭不会自动清除库内熔断记录；重新开启后旧 OPEN 立即生效
  - 需要持久恢复时使用「清除熔断」

### 7.2 渠道管理页

**顶栏**

- 同一开关（读写 `circuit_breaker_enabled`）
- 「一键清除全部熔断」→ 确认框 → `POST /api/circuit/reset-all`
- 关闭开关时短提示：可配合全清以免再开后立刻不可用

**行内**

- 「清除熔断」：当该渠 `status∈{-1,2}` 或任一下属 Key `status∈{-1,2}` 时可用
- 调用 `POST /api/channels/{id}/circuit/reset`
- 成功后刷新列表 / toast

**Key 池弹窗（可选增强，本迭代建议做）**

- 展示 Key 熔断态已有；渠道级清除已覆盖 Key，可不单独做「清单 Key」按钮（YAGNI）。若实现成本低可加，非必须。

## 8. 日志与可观测

- 开关 OFF 时 `recordFailure`：`debug` 级说明跳过（避免刷屏）
- reset / reset-all：`info`，含 channelId（若有）、更新行数
- 设置变更：沿用 `SettingService` 现有 `setting updated` 日志

## 9. 测试计划

### 9.1 单测

1. `circuit_breaker_enabled=false` 时 `HealthService.recordFailure` 不修改 status/fail_count  
2. 同上，`ChannelKeyService.recordFailure`  
3. 开关 false 时 `listCandidates` 可包含 status=-1；status=0 仍排除  
4. 开关 false 时 `listEnabled` 可包含 status=-1；status=0 仍排除  
5. 开关 true 时行为与现有断言一致  
6. `reset(channelId)`：-1/2→1 且计数清零；status=0 的 Key 不变  
7. `reset-all` 范围正确  
8. halfOpenSweep 在开关 false 时不改写行（若实现为跳过）

### 9.2 手工验收

1. 单渠连续 5 次可计失败 → OPEN → 关全局 → 请求可通  
2. 再开全局且未清库 → 再次不可选  
3. 行内清除 → 可通  
4. Key 手动禁用(0) + reset → 仍为 0  
5. 设置页与渠道顶栏开关状态一致  

## 10. 风险与缓解

| 风险 | 缓解 |
|------|------|
| 关熔断后真实上游故障持续打满 | UI 警告；运维规范：短时排查用，非常态 |
| 多实例 Setting 内存缓存不一致 | 与现有 Setting 同模型；单实例/改后同机生效可接受；若多实例需后续加周期 reload |
| 关时不写 fail 导致指标偏乐观 | 渠道 metrics 的 recordFailure 是否仍记分：建议**仍记**（评分用），仅熔断状态机 no-op；实现时与 ChatService 调用点区分 |
| 再开后旧 OPEN 突然生效 | 文档 + 关开关旁提示全清 |

**实现注记（metrics）**：`ChannelMetricsService.recordFailure` 与熔断 `HealthService.recordFailure` 分离；全局关只跳过后者（及 Key 熔断），不跳过评分用 metrics（除非产品明确要求一起关——本规格选择**只关熔断状态机**）。

## 11. 实现落点（文件级，供计划用）

- Flyway: 新 migration 插入 `circuit_breaker_enabled=true`
- `HealthService` / `ChannelKeyService`：开关检查 + `reset`/`resetAll` 方法
- `ChannelService`：选路 status 条件
- `AdminService` + Admin REST/UI Controller
- `settings.html`、`channels.html`
- 单测：`HealthServiceTest`、`ChannelKeyServiceTest`、`ChannelService` 相关、Admin 测

## 12. 验收标准（完成定义）

- [ ] 运行时可开关，默认开
- [ ] 关 = 双关；`status=0` 仍不可选
- [ ] 关不自动清库；全清与按渠清可用且不碰禁用
- [ ] 设置页与渠道顶栏同一配置
- [ ] 单测覆盖 §9.1 核心项；关键路径手工 §9.2 通过
