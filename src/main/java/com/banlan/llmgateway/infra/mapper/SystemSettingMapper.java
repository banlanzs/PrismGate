package com.banlan.llmgateway.infra.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.banlan.llmgateway.infra.entity.SystemSetting;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;

/**
 * 系统设置 mapper. upsert 用 MySQL ON DUPLICATE KEY UPDATE（setting_key 是主键）.
 */
public interface SystemSettingMapper extends BaseMapper<SystemSetting> {

    @Insert("INSERT INTO system_setting (setting_key, setting_value) VALUES (#{key}, #{value}) " +
            "ON DUPLICATE KEY UPDATE setting_value = VALUES(setting_value)")
    void upsert(@Param("key") String key, @Param("value") String value);
}
