package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.admin.service.AdminService;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 渠道管理 (CRUD). /admin/** 走 AuthFilter Bearer 鉴权 (root 用户).
 */
@Tag(name = "Admin - Channel", description = "渠道管理 CRUD")
@RestController
@RequestMapping("/admin/channels")
@RequiredArgsConstructor
public class ChannelController {

    private final AdminService adminService;

    @GetMapping
    public Mono<List<Channel>> list() {
        return adminService.listChannels();
    }

    @PostMapping
    public Mono<Channel> create(@RequestBody Channel channel) {
        return adminService.createChannel(channel);
    }

    @PutMapping("/{id}")
    public Mono<Channel> update(@PathVariable Long id, @RequestBody Channel channel) {
        return adminService.updateChannel(id, channel);
    }

    @DeleteMapping("/{id}")
    public Mono<Void> delete(@PathVariable Long id) {
        return adminService.deleteChannel(id);
    }
}
