package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.infra.entity.AppUser;
import com.banlan.llmgateway.admin.service.AdminService;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 用户管理 (CRUD). 新增用户自动生成 api_key (sk-<UUID>).
 * REST 接口对外脱敏 apiKey (仅 create 时返回一次明文).
 */
@Tag(name = "Admin - User", description = "用户管理 CRUD (新增自动生成 sk-<UUID> api_key)")
@RestController
@RequestMapping("/admin/users")
@RequiredArgsConstructor
public class UserController {

    private final AdminService adminService;

    @GetMapping
    public Mono<List<AppUser>> list() {
        return adminService.listUsers().map(users -> {
            users.forEach(u -> u.setApiKey(maskApiKey(u.getApiKey())));
            return users;
        });
    }

    @PostMapping
    public Mono<AppUser> create(@RequestBody AppUser user) {
        return adminService.createUser(user);
    }

    @PutMapping("/{id}")
    public Mono<AppUser> update(@PathVariable Long id, @RequestBody AppUser user) {
        return adminService.updateUser(id, user);
    }

    @DeleteMapping("/{id}")
    public Mono<Void> delete(@PathVariable Long id) {
        return adminService.deleteUser(id);
    }

    private static String maskApiKey(String key) {
        if (key == null || key.length() <= 8) return "sk-******";
        return key.substring(0, 5) + "******" + key.substring(key.length() - 4);
    }
}
