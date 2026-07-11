package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.admin.service.AdminService;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

/**
 * 用量查询: 高级过滤 (V6 升级). 支持时间范围 / status / channel / is_streaming / model / 分页.
 */
@Tag(name = "Admin - Usage", description = "用量查询 (高级过滤 + 分页)")
@RestController
@RequestMapping("/admin/usage")
@RequiredArgsConstructor
public class UsageController {

    private final AdminService adminService;

    @GetMapping
    public Mono<Map<String, Object>> list(@RequestParam(defaultValue = "100") int limit,
                                          @RequestParam(defaultValue = "0") int offset,
                                          @RequestParam(defaultValue = "today") String range,
                                          @RequestParam(required = false) Integer status,
                                          @RequestParam(required = false) Long channelId,
                                          @RequestParam(required = false) Integer isStreaming,
                                          @RequestParam(required = false) String model,
                                          @RequestParam(required = false) String logSource) {
        return adminService.listLogsAdvanced(limit, offset, range, status, channelId, isStreaming, model, logSource);
    }
}
