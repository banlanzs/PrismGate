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
 */
@Tag(name = "Admin - User", description = "用户管理 CRUD (新增自动生成 sk-<UUID> api_key)")
@RestController
@RequestMapping("/admin/users")
@RequiredArgsConstructor
public class UserController {

    private final AdminService adminService;

    @GetMapping
    public Mono<List<AppUser>> list() {
        return adminService.listUsers();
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
}
