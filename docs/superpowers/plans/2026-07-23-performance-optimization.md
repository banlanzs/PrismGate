# PrismGate 性能优化 Implementation Plan

> **For agentic workers:** 可按任务 checkbox 顺序执行。本会话采用 **Inline Execution**。

**Goal:** 消除管理端全量拉表与默认过重日志带来的 CPU/内存/切页卡顿，并做小范围热路径提速，不改协议语义。

**Architecture:** 统计走 SQL 聚合；热路径减少重复分配与 DB 次数；管理端轮询降频；默认配置偏生产安全。改动保持 WebFlux + MyBatis-Plus 既有分层。

**Tech Stack:** Java 21, Spring Boot 3.3 WebFlux, MyBatis-Plus, Flyway, Caffeine, Thymeleaf

---

## 范围（本轮做 / 不做）

**做（P0–P1，可验证、低风险）：**

1. SQL 化日志摘要与费用/聚合（杜绝 `selectList` 全量进堆）
2. `created_at` 索引
3. 默认关掉 MyBatis stdout、业务 debug、`gateway.log.debug-enabled`
4. 本地 Thymeleaf cache 开启（与 Docker 一致）
5. 日志/Dashboard 轮询 3s → 10s，文档化 pause
6. `ChatService.withIncludeUsage` 复用注入的 `ObjectMapper`
7. Hikari 默认 5 → 10（本地 yml；仍可控）
8. KeyPortal 用 SQL 聚合，不再拉全量明细
9. ConcurrencyGuard 限制 IP map 规模（简单上限淘汰）

**不做（本轮）：** SPA/PJAX、usage_log 批量写合并、渠道列表短缓存、连接池大改、压测重跑、改 IR 协议。

---

## 文件映射

| 文件 | 职责 |
|------|------|
| `db/migration/V16__usage_log_created_at_index.sql` | `usage_log(created_at)` 索引 |
| `infra/mapper/UsageLogMapper.java` | 摘要/费用/按 range 聚合 SQL |
| `admin/service/AdminService.java` | `listLogsAdvanced` / totalCost* / aggregate* 改 SQL |
| `admin/service/KeyPortalService.java` | 门户状态 SQL 聚合 |
| `core/service/ChatService.java` | 去掉临时 ObjectMapper |
| `gateway/resilience/ConcurrencyGuard.java` | IP map 上限 |
| `application.yml` | 日志/Thymeleaf/Hikari/debug 默认 |
| `templates/admin/logs.html` | 轮询 10s |
| `templates/admin/dashboard.html` | live 轮询 10s |
| 对应单测 | 行为不变、mock 新 mapper 方法 |

---

### Task 1: Flyway 索引 V16

**Files:**
- Create: `src/main/resources/db/migration/V16__usage_log_created_at_index.sql`

- [x] 添加：

```sql
-- 日志列表/时间 range 过滤加速（ORDER BY created_at DESC）
CREATE INDEX idx_usage_log_created_at ON usage_log (created_at);
```

---

### Task 2: UsageLogMapper SQL 聚合

**Files:**
- Modify: `src/main/java/com/banlan/prismgate/infra/mapper/UsageLogMapper.java`

新增方法（动态 `<script>` WHERE，参数：since, status, channelId, isStreaming, model, logSource, userId）：

1. `summarizeFiltered(...)` → Map 或专用 DTO：`totalCost, successCount, failedCount, avgLatencyMs, totalCount`（totalCount 可选；count 仍可用 selectCount）
2. `sumCostSince(@Param("since") LocalDateTime since)` → BigDecimal
3. `sumCostByUser()` → `List<Map>` 或 `user_id + sum_cost`
4. `aggregateByModelSince(since)` / `aggregateByChannelSince(since)` / `aggregateByDaySince` / `Hour` / `QuarterHour`（带 since）
5. `summarizeForUser(@Param("userId") Long, @Param("since") LocalDateTime)` + `summarizeForUserSinceMinute(...)` 供 KeyPortal

实现要点：与 `AdminService.applyLogFilters` 条件一致；`model` 用 `LIKE CONCAT('%', #{model}, '%')`；null 条件跳过。

---

### Task 3: AdminService 改用 SQL

**Files:**
- Modify: `src/main/java/com/banlan/prismgate/admin/service/AdminService.java`
- Test: 扩展 `AdminServiceTest` 或新增 `AdminServiceLogsStatsTest`

- [x] `listLogsAdvanced`：删除 `statsRows = selectList(statsW)`；改为 `usageLogMapper.summarizeFiltered(...)` + 分页 `selectList` + count
- [x] `totalCost` / `totalCostByUser` / `aggregate(...)` / day/hour/qhour range 版改 mapper SQL；保留 `cachedStats` 15s
- [x] `backfillMissingCosts` **本轮不改**（低频启动路径；可另开任务）

---

### Task 4: KeyPortalService SQL 化

**Files:**
- Modify: `KeyPortalService.java`
- Modify: `KeyPortalServiceTest.java` — mock 新方法而非 `selectList` 两次

---

### Task 5: 默认配置与热路径小修

**Files:**
- `application.yml`：thymeleaf.cache true；mybatis log NoLoggingImpl；level info；gateway.log.debug-enabled false；hikari maximum-pool-size 10
- `ChatService.withIncludeUsage`：用实例 `objectMapper`
- `ConcurrencyGuard`：map size > 10_000 时 clear（粗暴但安全；refresh 仍 clear）

---

### Task 6: 前端轮询

**Files:**
- `logs.html`：`setInterval(..., 10000)`；文案「每 10 秒」
- `dashboard.html`：`setInterval(loadLiveStream, 10000)`

- [x] 轮询改为 10 秒（模板测试无 3 秒硬编码）

---

### Task 7: 验证

```bash
# 使用 JDK 21
mvn -q test -Dtest=AdminServiceTest,KeyPortalServiceTest,AdminLogsTokenStatsTest,ChatServiceStreamTest,AdminPortalTemplateTest
```

期望：相关用例 PASS。

---

## 成功标准

1. 打开日志页时 DB **不再**因摘要拉取 range 内全部行
2. 默认本地启动无 MyBatis SQL 刷屏、无 debug 级业务噪声
3. 切管理页模板有缓存；轮询负载约降为原来 1/3
4. 既有 API JSON 字段名不变（`totalCost` 等）

## 回滚

- 删 V16（或 Flyway repair）；还原 AdminService/Mapper/yml/模板单 commit 即可
