package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.admin.service.AdminService;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 用量查询: 按 userId/gatewayModel 过滤. 默认最近 100 条.
 */
@Tag(name = "Admin - Usage", description = "用量查询 (按 userId/gatewayModel 过滤)")
@RestController
@RequestMapping("/admin/usage")
@RequiredArgsConstructor
public class UsageController {

    private final AdminService adminService;

    @GetMapping
    public Mono<List<UsageLog>> list(@RequestParam(required = false) Long userId,
                                     @RequestParam(required = false) String gatewayModel,
                                     @RequestParam(defaultValue = "100") int limit) {
        return adminService.listUsage(userId, gatewayModel, limit);
    }
}
