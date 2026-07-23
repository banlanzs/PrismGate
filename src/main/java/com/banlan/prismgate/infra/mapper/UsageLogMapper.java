package com.banlan.prismgate.infra.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.banlan.prismgate.admin.dto.UsageAggregate;
import com.banlan.prismgate.infra.entity.UsageLog;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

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
}
