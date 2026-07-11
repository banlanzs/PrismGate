package com.banlan.llmgateway.infra.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.banlan.llmgateway.infra.entity.DebugLog;

/**
 * debug_log 的 mapper：单条写入 + 按 usage_log_id 查询。
 * 记录量小、写入频率低，跟随 usage_log 批量事务提交即可。
 */
public interface DebugLogMapper extends BaseMapper<DebugLog> {
}
