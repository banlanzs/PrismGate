package com.banlan.llmgateway.infra.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.banlan.llmgateway.admin.dto.UsageAggregate;
import com.banlan.llmgateway.infra.entity.UsageLog;
import org.apache.ibatis.annotations.Select;

import java.util.List;

public interface UsageLogMapper extends BaseMapper<UsageLog> {

    /** 按日期聚合每日请求量 (最近 14 天). */
    @Select("SELECT DATE(created_at) AS groupKey, " +
            "COUNT(*) AS requestCount, " +
            "SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) AS successCount " +
            "FROM usage_log " +
            "WHERE created_at >= DATE_SUB(NOW(), INTERVAL 14 DAY) " +
            "GROUP BY DATE(created_at) ORDER BY groupKey ASC")
    List<UsageAggregate> aggregateByDay();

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
