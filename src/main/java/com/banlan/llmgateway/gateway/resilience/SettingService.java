package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.entity.SystemSetting;
import com.banlan.llmgateway.infra.mapper.SystemSettingMapper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 系统设置服务 — 对标 ccLoad 的 configService.
 *
 * 设计:
 *   - 启动时加载全部设置到内存 ConcurrentHashMap, 每次读是 HashMap get (无 DB).
 *   - set() 做 upsert 后 reload 缓存, 保证 ChatService/调度器读到的都是最新值.
 *   - application.yml 的 gateway.log.* 只作首次启动兜底默认值（表为空时）.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SettingService {

    private final SystemSettingMapper mapper;
    private final Map<String, String> cache = new ConcurrentHashMap<>();

    @PostConstruct
    void load() {
        reload();
    }

    /** 全量重载缓存. set() 后调用; 启动时调用. */
    public synchronized void reload() {
        List<SystemSetting> all = mapper.selectList(null);
        Map<String, String> snapshot = new HashMap<>();
        for (SystemSetting s : all) {
            if (s.getSettingKey() != null) {
                snapshot.put(s.getSettingKey(), s.getSettingValue());
            }
        }
        cache.clear();
        cache.putAll(snapshot);
        log.info("SettingService loaded {} settings: {}", cache.size(), cache.keySet());
    }

    public boolean getBool(String key, boolean def) {
        String v = cache.get(key);
        if (v == null || v.isBlank()) return def;
        return "true".equalsIgnoreCase(v.trim()) || "1".equals(v.trim());
    }

    public int getInt(String key, int def) {
        String v = cache.get(key);
        if (v == null || v.isBlank()) return def;
        try {
            return Integer.parseInt(v.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    /** 全部设置快照 (前端设置页展示用). */
    public Map<String, String> getAll() {
        return new HashMap<>(cache);
    }

    /** 读取字符串设置, 缺省返回 def. */
    public String get(String key, String def) {
        String v = cache.get(key);
        return (v == null || v.isBlank()) ? def : v;
    }

    /** 写入一条设置 (upsert + 自动 reload 缓存). */
    public synchronized void set(String key, String value) {
        mapper.upsert(key, value);
        cache.put(key, value);
        log.info("setting updated: {} = {}", key, value);
    }
}
