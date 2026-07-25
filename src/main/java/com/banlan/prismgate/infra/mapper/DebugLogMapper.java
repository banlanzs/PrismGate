package com.banlan.prismgate.infra.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.banlan.prismgate.infra.entity.DebugLog;
import org.apache.ibatis.annotations.Insert;

/**
 * debug_log 的 mapper：批量会话内幂等写入 + 按 usage_log_id 查询。
 * 记录量小但单条较大，跟随 usage_log 批量事务提交，避免重复完成事件触发唯一键异常。
 */
public interface DebugLogMapper extends BaseMapper<DebugLog> {

    /**
     * usage_log_id 是唯一键；重复完成事件更新原调试快照，避免整批写入因唯一键冲突回滚。
     */
    @Insert("INSERT INTO debug_log (usage_log_id, created_at, req_method, req_url, req_headers, req_body, " +
            "resp_status, resp_headers, resp_body) VALUES (#{usageLogId}, #{createdAt}, #{reqMethod}, " +
            "#{reqUrl}, #{reqHeaders}, #{reqBody}, #{respStatus}, #{respHeaders}, #{respBody}) " +
            "ON DUPLICATE KEY UPDATE created_at = VALUES(created_at), req_method = VALUES(req_method), " +
            "req_url = VALUES(req_url), req_headers = VALUES(req_headers), req_body = VALUES(req_body), " +
            "resp_status = VALUES(resp_status), resp_headers = VALUES(resp_headers), resp_body = VALUES(resp_body)")
    int upsert(DebugLog log);
}
