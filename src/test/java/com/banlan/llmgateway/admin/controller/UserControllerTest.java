package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.admin.service.AdminService;
import com.banlan.llmgateway.infra.entity.AppUser;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class UserControllerTest {

    @Test
    void list_masksApiKey() {
        AdminService service = mock(AdminService.class);
        AppUser u = new AppUser();
        u.setId(1L);
        u.setApiKey("sk-abcdef1234567890abcdef");
        when(service.listUsers()).thenReturn(Mono.just(List.of(u)));

        UserController controller = new UserController(service);
        List<AppUser> result = controller.list().block();

        assertThat(result).hasSize(1);
        String masked = result.get(0).getApiKey();
        // 前5字符 + ****** + 后4字符
        assertThat(masked).startsWith("sk-ab");
        assertThat(masked).endsWith("cdef");
        assertThat(masked).contains("******");
        // 确保不含完整明文
        assertThat(masked).isNotEqualTo("sk-abcdef1234567890abcdef");
    }

    @Test
    void create_returnsPlaintextKey() {
        AdminService service = mock(AdminService.class);
        AppUser u = new AppUser();
        u.setId(2L);
        u.setApiKey("sk-newkey1234567890");
        when(service.createUser(u)).thenReturn(Mono.just(u));

        UserController controller = new UserController(service);
        AppUser result = controller.create(u).block();

        // create 应保留明文（一次性展示）
        assertThat(result.getApiKey()).isEqualTo("sk-newkey1234567890");
    }
}
