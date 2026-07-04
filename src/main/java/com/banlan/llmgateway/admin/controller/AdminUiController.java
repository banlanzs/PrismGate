package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.admin.dto.UsageAggregate;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.admin.service.AdminService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 管理后台看板 (Thymeleaf 服务端渲染). /admin/ui 不鉴权 (内网用, 简历项目).
 * 页面: channels / users / usage.
 * 表单提交: /admin/ui/channels (POST 新增) 等, 复用看板路径 (已在 AuthFilter 白名单).
 */
@Controller
@RequestMapping("/admin/ui")
@RequiredArgsConstructor
public class AdminUiController {

    private final AdminService adminService;

    @GetMapping("/landing")
    public String landing() {
        return "admin/landing";
    }

    @GetMapping
    public Mono<String> index(Model model) {
        return Mono.zip(
                adminService.listChannels(),
                adminService.listUsers()
        ).doOnNext(tuple -> {
            model.addAttribute("channels", tuple.getT1());
            model.addAttribute("users", tuple.getT2());
            model.addAttribute("active", "index");
        }).thenReturn("admin/index");
    }

    @GetMapping("/channels")
    public Mono<String> channels(Model model) {
        return adminService.listChannels().doOnNext(channels -> {
            model.addAttribute("channels", channels);
            model.addAttribute("active", "channels");
        }).thenReturn("admin/channels");
    }

    @GetMapping("/users")
    public Mono<String> users(Model model) {
        return adminService.listUsers().doOnNext(users -> {
            model.addAttribute("users", users);
            model.addAttribute("active", "users");
        }).thenReturn("admin/users");
    }

    @GetMapping("/usage")
    public Mono<String> usage(Model model) {
        return Mono.zip(
                adminService.aggregateByModel(),
                adminService.aggregateByChannel(),
                adminService.listUsage(null, null, 50)
        ).doOnNext(tuple -> {
            List<UsageAggregate> byModel = tuple.getT1();
            List<UsageAggregate> byChannel = tuple.getT2();
            List<UsageLog> recent = tuple.getT3();

            long totalRequests = byModel.stream().mapToLong(UsageAggregate::getRequestCount).sum();
            long totalTokens = byModel.stream().mapToLong(a -> a.getTotalTokens() == null ? 0 : a.getTotalTokens()).sum();
            long totalSuccess = byModel.stream().mapToLong(a -> a.getSuccessCount() == null ? 0 : a.getSuccessCount()).sum();
            double overallRate = totalRequests == 0 ? 0.0 : (double) totalSuccess / totalRequests;

            model.addAttribute("byModel", byModel);
            model.addAttribute("byChannel", byChannel);
            model.addAttribute("recent", recent);
            model.addAttribute("totalRequests", totalRequests);
            model.addAttribute("totalTokens", totalTokens);
            model.addAttribute("successRate", String.format("%.1f%%", overallRate * 100));
            model.addAttribute("active", "usage");
        }).thenReturn("admin/usage");
    }

    // ===== 表单提交 (不鉴权, /admin/ui 在白名单) =====

    @PostMapping("/channels")
    public Mono<String> saveChannel(@ModelAttribute Channel channel) {
        return adminService.createChannel(channel).thenReturn("redirect:/admin/ui/channels");
    }

    @PostMapping("/channels/{id}")
    public Mono<String> updateChannel(@PathVariable Long id, @ModelAttribute Channel channel) {
        return adminService.updateChannel(id, channel).thenReturn("redirect:/admin/ui/channels");
    }

    @GetMapping("/channels/{id}/delete")
    public Mono<String> deleteChannel(@PathVariable Long id) {
        return adminService.deleteChannel(id).thenReturn("redirect:/admin/ui/channels");
    }

    @PostMapping("/users")
    public Mono<String> saveUser(@ModelAttribute com.banlan.llmgateway.infra.entity.AppUser user) {
        return adminService.createUser(user).thenReturn("redirect:/admin/ui/users");
    }

    @GetMapping("/users/{id}/delete")
    public Mono<String> deleteUser(@PathVariable Long id) {
        return adminService.deleteUser(id).thenReturn("redirect:/admin/ui/users");
    }
}
