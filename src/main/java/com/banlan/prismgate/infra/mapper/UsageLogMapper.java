package com.banlan.prismgate.infra.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.banlan.prismgate.admin.dto.UsageAggregate;
import com.banlan.prismgate.admin.dto.UsageLogSummary;
import com.banlan.prismgate.admin.dto.UserCostAggregate;
import com.banlan.prismgate.infra.entity.UsageLog;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

public interface UsageLogMapper extends BaseMapper<UsageLog> {

    /**
     * 批量多条 INSERT（单语句多值），对标 ccLoad BatchAddLogs。
     * 只用于 plain 日志（无 debug 数据）；含 debug 的逐条 insert 走 BaseMapper.insert 单独事务。
     */
    @Insert("<script>" +
            "INSERT INTO usage_log (user_id, channel_id, status_code, ingress_protocol, egress_protocol, " +
            "gateway_model, upstream_model, prompt_tokens, completion_tokens, total_tokens, cache_read_tokens, cache_write_tokens, cost, cost_multiplier, " +
            "latency_ms, first_byte_ms, is_streaming, status, message, api_key_hash, log_source, " +
            "user_agent, client_ip, created_at) VALUES " +
            "<foreach collection='list' item='e' separator=','>" +
            "(#{e.userId}, #{e.channelId}, #{e.statusCode}, #{e.ingressProtocol}, #{e.egressProtocol}, " +
            "#{e.gatewayModel}, #{e.upstreamModel}, #{e.promptTokens}, #{e.completionTokens}, #{e.totalTokens}, #{e.cacheReadTokens}, #{e.cacheWriteTokens}, " +
            "#{e.cost}, #{e.costMultiplier}, #{e.latencyMs}, #{e.firstByteMs}, #{e.isStreaming}, " +
            "#{e.status}, #{e.message}, #{e.apiKeyHash}, #{e.logSource}, " +
            "#{e.userAgent}, #{e.clientIp}, #{e.createdAt})" +
            "</foreach>" +
            "</script>")
    int insertBatch(@Param("list") List<UsageLog> logs);

    /** 按日期聚合每日请求量 + token (最近 14 天). */
    @Select("SELECT DATE(created_at) AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS totalPromptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "COALESCE(AVG(latency_ms), 0) AS avgLatencyMs " +
            "FROM usage_log " +
            "WHERE created_at >= DATE_SUB(NOW(), INTERVAL 14 DAY) " +
            "GROUP BY DATE(created_at) ORDER BY groupKey ASC")
    List<UsageAggregate> aggregateByDay();

    /** 按小时聚合请求量 + token (最近 48 小时). 用于单日内图表可视化. */
    @Select("SELECT DATE_FORMAT(created_at, '%Y-%m-%d %H:00') AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS totalPromptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "COALESCE(AVG(latency_ms), 0) AS avgLatencyMs " +
            "FROM usage_log " +
            "WHERE created_at >= DATE_SUB(NOW(), INTERVAL 48 HOUR) " +
            "GROUP BY DATE_FORMAT(created_at, '%Y-%m-%d %H:00') ORDER BY groupKey ASC")
    List<UsageAggregate> aggregateByHour();

    /** 按 15 分钟聚合请求量 + token (最近 12 小时). 用于 dashboard 实时粒度. */
    @Select("SELECT CONCAT(DATE_FORMAT(created_at, '%Y-%m-%d %H:'), " +
            "LPAD(FLOOR(MINUTE(created_at) / 15) * 15, 2, '0')) AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS totalPromptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "COALESCE(AVG(latency_ms), 0) AS avgLatencyMs " +
            "FROM usage_log " +
            "WHERE created_at >= DATE_SUB(NOW(), INTERVAL 12 HOUR) " +
            "GROUP BY CONCAT(DATE_FORMAT(created_at, '%Y-%m-%d %H:'), " +
            "LPAD(FLOOR(MINUTE(created_at) / 15) * 15, 2, '0')) ORDER BY groupKey ASC")
    List<UsageAggregate> aggregateByQuarterHour();

    /** 按 gateway_model 聚合. */
    @Select("SELECT gateway_model AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS totalPromptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(AVG(latency_ms), 0) AS avgLatencyMs, " +
            "CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) / COUNT(*), 4) END AS successRate " +
            "FROM usage_log GROUP BY gateway_model ORDER BY requestCount DESC")
    List<UsageAggregate> aggregateByModel();

    /** 按 channel_id 聚合. */
    @Select("SELECT CAST(channel_id AS CHAR) AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS totalPromptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(AVG(latency_ms), 0) AS avgLatencyMs, " +
            "CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE ROUND(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) / COUNT(*), 4) END AS successRate " +
            "FROM usage_log GROUP BY channel_id ORDER BY requestCount DESC")
    List<UsageAggregate> aggregateByChannel();

    /**
     * 日志页摘要：成本/成功/失败/均延迟（与分页列表同过滤条件）.
     * 不返回行数据，避免全量装堆。
     */
    @Select("<script>" +
            "SELECT COALESCE(SUM(cost), 0) AS totalCost, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "SUM(CASE WHEN status = 0 THEN 1 ELSE 0 END) AS failedCount, " +
            "AVG(latency_ms) AS avgLatencyMs, " +
            "COUNT(*) AS requestCount " +
            "FROM usage_log " +
            "<where>" +
            "<if test='since != null'> AND created_at &gt;= #{since}</if>" +
            "<if test='status != null'> AND status = #{status}</if>" +
            "<if test='channelId != null'> AND channel_id = #{channelId}</if>" +
            "<if test='isStreaming != null'> AND is_streaming = #{isStreaming}</if>" +
            "<if test='model != null and model != \"\"'> AND gateway_model LIKE CONCAT('%', #{model}, '%')</if>" +
            "<if test='logSource != null and logSource != \"\"'> AND log_source = #{logSource}</if>" +
            "<if test='userId != null'> AND user_id = #{userId}</if>" +
            "</where>" +
            "</script>")
    UsageLogSummary summarizeFiltered(@Param("since") LocalDateTime since,
                                      @Param("status") Integer status,
                                      @Param("channelId") Long channelId,
                                      @Param("isStreaming") Integer isStreaming,
                                      @Param("model") String model,
                                      @Param("logSource") String logSource,
                                      @Param("userId") Long userId);

    /** 时间范围内已定价费用合计；since 为 null 时统计全部. */
    @Select("<script>" +
            "SELECT COALESCE(SUM(cost), 0) FROM usage_log " +
            "<where><if test='since != null'>created_at &gt;= #{since}</if></where>" +
            "</script>")
    BigDecimal sumCostSince(@Param("since") LocalDateTime since);

    /** 按用户汇总已定价费用. */
    @Select("SELECT user_id AS userId, COALESCE(SUM(cost), 0) AS totalCost " +
            "FROM usage_log WHERE cost IS NOT NULL AND user_id IS NOT NULL " +
            "GROUP BY user_id")
    List<UserCostAggregate> sumCostByUser();

    @Select("<script>" +
            "SELECT COALESCE(gateway_model, '未知') AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS totalPromptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(AVG(latency_ms), 0) AS avgLatencyMs " +
            "FROM usage_log " +
            "<where><if test='since != null'>created_at &gt;= #{since}</if></where> " +
            "GROUP BY gateway_model ORDER BY requestCount DESC" +
            "</script>")
    List<UsageAggregate> aggregateByModelSince(@Param("since") LocalDateTime since);

    @Select("<script>" +
            "SELECT CAST(channel_id AS CHAR) AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS totalPromptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(AVG(latency_ms), 0) AS avgLatencyMs " +
            "FROM usage_log " +
            "<where><if test='since != null'>created_at &gt;= #{since}</if></where> " +
            "GROUP BY channel_id ORDER BY requestCount DESC" +
            "</script>")
    List<UsageAggregate> aggregateByChannelSince(@Param("since") LocalDateTime since);

    /**
     * 按日聚合（UTC 存储 +8 小时用 DATE_ADD，避免依赖 mysql 时区表）.
     */
    @Select("<script>" +
            "SELECT DATE(DATE_ADD(created_at, INTERVAL 8 HOUR)) AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "0 AS totalPromptTokens, 0 AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "0 AS avgLatencyMs " +
            "FROM usage_log " +
            "<where><if test='since != null'>created_at &gt;= #{since}</if></where> " +
            "GROUP BY DATE(DATE_ADD(created_at, INTERVAL 8 HOUR)) ORDER BY groupKey ASC" +
            "</script>")
    List<UsageAggregate> aggregateByDaySince(@Param("since") LocalDateTime since);

    @Select("<script>" +
            "SELECT DATE_FORMAT(DATE_ADD(created_at, INTERVAL 8 HOUR), '%Y-%m-%d %H:00') AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "0 AS totalPromptTokens, 0 AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "0 AS avgLatencyMs " +
            "FROM usage_log " +
            "<where><if test='since != null'>created_at &gt;= #{since}</if></where> " +
            "GROUP BY DATE_FORMAT(DATE_ADD(created_at, INTERVAL 8 HOUR), '%Y-%m-%d %H:00') ORDER BY groupKey ASC" +
            "</script>")
    List<UsageAggregate> aggregateByHourSince(@Param("since") LocalDateTime since);

    @Select("<script>" +
            "SELECT CONCAT(DATE_FORMAT(DATE_ADD(created_at, INTERVAL 8 HOUR), '%Y-%m-%d %H:'), " +
            "LPAD(FLOOR(MINUTE(DATE_ADD(created_at, INTERVAL 8 HOUR)) / 15) * 15, 2, '0')) AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "0 AS totalPromptTokens, 0 AS totalCompletionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "0 AS avgLatencyMs " +
            "FROM usage_log " +
            "<where><if test='since != null'>created_at &gt;= #{since}</if></where> " +
            "GROUP BY CONCAT(DATE_FORMAT(DATE_ADD(created_at, INTERVAL 8 HOUR), '%Y-%m-%d %H:'), " +
            "LPAD(FLOOR(MINUTE(DATE_ADD(created_at, INTERVAL 8 HOUR)) / 15) * 15, 2, '0')) ORDER BY groupKey ASC" +
            "</script>")
    List<UsageAggregate> aggregateByQuarterHourSince(@Param("since") LocalDateTime since);

    /** Key 门户：用户在区间内的 token/成功汇总. */
    @Select("<script>" +
            "SELECT COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount, " +
            "COALESCE(SUM(prompt_tokens), 0) AS promptTokens, " +
            "COALESCE(SUM(completion_tokens), 0) AS completionTokens, " +
            "COALESCE(SUM(total_tokens), 0) AS totalTokens, " +
            "MIN(created_at) AS earliestAt " +
            "FROM usage_log WHERE user_id = #{userId} " +
            "<if test='since != null'> AND created_at &gt;= #{since}</if>" +
            "</script>")
    UsageLogSummary summarizeForUser(@Param("userId") Long userId, @Param("since") LocalDateTime since);

    /**
     * 僵尸日志（网关重启时残留的 status=2）一次性标记为失败。
     * 原先是 select 全部再逐条 updateById，崩溃后残留多时会退化成 N+1。
     */
    @Update("UPDATE usage_log SET status = 0, status_code = 503, message = #{message} "
            + "WHERE status = 2 AND created_at < #{cutoff}")
    int markZombiesFailed(@Param("cutoff") LocalDateTime cutoff, @Param("message") String message);
}
