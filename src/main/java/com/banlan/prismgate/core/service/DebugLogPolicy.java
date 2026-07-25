package com.banlan.prismgate.core.service;

import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.function.Supplier;

/**
 * 调试日志的全局开关策略。
 *
 * <p>所有请求来源都通过这里读取同一个设置，并在写入 usage_log 前统一决定是否挂载 debug_log。</p>
 */
public final class DebugLogPolicy {

    public static final String ENABLED_KEY = "debug_log_enabled";
    public static final String RETENTION_MINUTES_KEY = "debug_log_retention_minutes";
    public static final String FAILURE_SAMPLE_PERCENT_KEY = "debug_failure_sample_percent";
    public static final String DEBUG_BODY_LIMIT_KB_KEY = "debug_log_body_limit_kb";
    public static final String FAILURE_BODY_LIMIT_KB_KEY = "debug_failure_body_limit_kb";
    public static final int DEFAULT_DEBUG_BODY_LIMIT_BYTES = 512 * 1024;
    public static final int DEFAULT_FAILURE_BODY_LIMIT_BYTES = 64 * 1024;

    /** 一次请求的 Debug 采集模式；失败采样不会把成功请求写入 debug_log。 */
    public enum CaptureMode {
        NONE,
        FULL,
        FAILURE_SAMPLE;

        public boolean capturesBodies() {
            return this != NONE;
        }

        public boolean capturesSuccess() {
            return this == FULL;
        }
    }

    private DebugLogPolicy() {
    }

    public static boolean enabled(SettingService settingService) {
        return settingService != null && settingService.getBool(ENABLED_KEY, false);
    }

    /**
     * 根据全局开关和失败采样率选择一次请求的采集模式。
     * 采样以 usage_log 自增 ID 为输入，避免同一请求在多实例间得到不同结果。
     */
    public static CaptureMode mode(SettingService settingService, long logId) {
        if (enabled(settingService)) return CaptureMode.FULL;
        int percent = settingService == null
                ? 0 : clampPercent(settingService.getInt(FAILURE_SAMPLE_PERCENT_KEY, 0));
        if (percent <= 0 || logId <= 0) return CaptureMode.NONE;
        if (percent >= 100 || sampleBucket(logId) < percent) {
            return CaptureMode.FAILURE_SAMPLE;
        }
        return CaptureMode.NONE;
    }

    /** 返回当前模式使用的持久化 body 上限（字节）。 */
    public static int bodyLimitBytes(SettingService settingService, CaptureMode mode) {
        boolean failure = mode == CaptureMode.FAILURE_SAMPLE;
        int defaultBytes = failure ? DEFAULT_FAILURE_BODY_LIMIT_BYTES : DEFAULT_DEBUG_BODY_LIMIT_BYTES;
        if (mode == CaptureMode.NONE) return 0;
        int defaultKb = defaultBytes / 1024;
        int configured = settingService == null
                ? defaultKb
                : settingService.getInt(failure ? FAILURE_BODY_LIMIT_KB_KEY : DEBUG_BODY_LIMIT_KB_KEY,
                defaultKb);
        // Mockito/旧数据库可能返回 0；无效值回退默认值，避免意外截断成空 body。
        int kb = configured <= 0 ? defaultKb : Math.min(512, Math.max(1, configured));
        return kb * 1024;
    }

    public static void attach(UsageLog usageLog, boolean enabled, Supplier<DebugLog> supplier) {
        attach(usageLog, enabled ? CaptureMode.FULL : CaptureMode.NONE, true, supplier);
    }

    /** 仅在当前模式允许的结果类型下创建 DebugLog，避免无谓 body/对象分配。 */
    public static void attach(UsageLog usageLog, CaptureMode mode, boolean failure,
                              Supplier<DebugLog> supplier) {
        if (mode == null || usageLog == null || supplier == null
                || mode == CaptureMode.NONE
                || (!failure && !mode.capturesSuccess())) return;
        DebugLog debugLog = supplier.get();
        if (debugLog != null) {
            usageLog.setDebugLog(debugLog);
        }
    }

    /** 按 UTF-8 字节上限截断，不先为完整超大 body 分配 byte[]。 */
    public static byte[] truncateBody(String body, int maxBytes) {
        if (body == null) return null;
        if (maxBytes <= 0) return new byte[0];
        int initialCapacity = Math.min(maxBytes, Math.max(32, body.length()));
        ByteBuffer output = ByteBuffer.allocate(initialCapacity);
        try {
            var encoder = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPLACE)
                    .onUnmappableCharacter(CodingErrorAction.REPLACE);
            CharBuffer input = CharBuffer.wrap(body);
            while (true) {
                var result = encoder.encode(input, output, true);
                if (!result.isOverflow() || output.capacity() >= maxBytes) break;
                int nextCapacity = Math.min(maxBytes, Math.max(output.capacity() + 1,
                        output.capacity() * 2));
                ByteBuffer expanded = ByteBuffer.allocate(nextCapacity);
                output.flip();
                expanded.put(output);
                output = expanded;
            }
        } catch (RuntimeException ignored) {
            // 极端编码输入回退到必定不超过上限的字符前缀，不能让日志采集影响请求。
            int safeChars = Math.min(body.length(), maxBytes / 4);
            return body.substring(0, safeChars).getBytes(StandardCharsets.UTF_8);
        }
        return Arrays.copyOf(output.array(), output.position());
    }

    private static int clampPercent(int value) {
        return Math.min(100, Math.max(0, value));
    }

    private static int sampleBucket(long value) {
        long z = value + 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        z ^= z >>> 31;
        return (int) Math.floorMod(z, 100);
    }
}
