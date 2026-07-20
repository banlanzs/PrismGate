package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.admin.service.AdminService;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.ModelMapping;
import org.junit.jupiter.api.Test;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AdminUiChannelSaveTest {

    @Test
    void createChannel_savesSubmittedModelsAndTheirMappings() {
        RecordingAdminService service = new RecordingAdminService();
        AdminUiController controller = new AdminUiController(service, null);
        Channel channel = new Channel();
        channel.setModels("[\"LongCat-2.0\"]");

        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add("modelMappingsJson",
                "[{\"gatewayModel\":\"LongCat-2.0\",\"upstreamModel\":\"LongCat-2.0\",\"enabled\":1}]");
        ServerWebExchange exchange = mock(ServerWebExchange.class);
        when(exchange.getFormData()).thenReturn(Mono.just(formData));

        String view = controller.saveChannel(channel, exchange).block();

        assertThat(view).isEqualTo("redirect:/channels");
        assertThat(service.createdChannel.getModels()).isEqualTo("[\"LongCat-2.0\"]");
        assertThat(service.createdMappingsChannelId).isEqualTo(99L);
        assertThat(service.createdMappings).singleElement().satisfies(mapping -> {
            assertThat(mapping.getGatewayModel()).isEqualTo("LongCat-2.0");
            assertThat(mapping.getUpstreamModel()).isEqualTo("LongCat-2.0");
        });
    }

    @Test
    void createChannel_withSourceIdCreatesCopy() {
        RecordingAdminService service = new RecordingAdminService();
        AdminUiController controller = new AdminUiController(service, null);
        Channel channel = new Channel();
        channel.setName("副本");

        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add("sourceChannelId", "12");
        ServerWebExchange exchange = mock(ServerWebExchange.class);
        when(exchange.getFormData()).thenReturn(Mono.just(formData));

        String view = controller.saveChannel(channel, exchange).block();

        assertThat(view).isEqualTo("redirect:/channels");
        assertThat(service.copiedSourceId).isEqualTo(12L);
        assertThat(service.copiedChannel).isSameAs(channel);
    }

    @Test
    void updateChannel_savesFetchedModelsAndTheirMappings() {
        RecordingAdminService service = new RecordingAdminService();
        AdminUiController controller = new AdminUiController(service, null);
        Channel channel = new Channel();
        // models 由 @ModelAttribute 直接绑定（前端 name="models"）
        channel.setModels("[\"LongCat-2.0\"]");

        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add("modelMappingsJson",
                "[{\"gatewayModel\":\"LongCat-2.0\",\"upstreamModel\":\"LongCat-2.0\",\"enabled\":1}]");
        ServerWebExchange exchange = mock(ServerWebExchange.class);
        when(exchange.getFormData()).thenReturn(Mono.just(formData));

        String view = controller.updateChannel(12L, channel, exchange).block();

        assertThat(view).isEqualTo("redirect:/channels");
        assertThat(service.updatedChannel.getModels()).isEqualTo("[\"LongCat-2.0\"]");
        assertThat(service.replacedMappings).singleElement().satisfies(mapping -> {
            assertThat(mapping.getGatewayModel()).isEqualTo("LongCat-2.0");
            assertThat(mapping.getUpstreamModel()).isEqualTo("LongCat-2.0");
        });
    }

    @Test
    void updateChannel_clearsMappingsWhenSubmittedArraysAreEmpty() {
        RecordingAdminService service = new RecordingAdminService();
        AdminUiController controller = new AdminUiController(service, null);
        Channel channel = new Channel();
        channel.setModels("[]");

        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add("modelMappingsJson", "[]");
        ServerWebExchange exchange = mock(ServerWebExchange.class);
        when(exchange.getFormData()).thenReturn(Mono.just(formData));

        controller.updateChannel(12L, channel, exchange).block();

        assertThat(service.updatedChannel.getModels()).isEqualTo("[]");
        assertThat(service.replacedMappings).isEmpty();
    }

    @Test
    void updateChannelStatus_readsStatusFromFormBody() {
        RecordingAdminService service = new RecordingAdminService();
        AdminUiController controller = new AdminUiController(service, null);
        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add("status", "0");
        ServerWebExchange exchange = mock(ServerWebExchange.class);
        when(exchange.getFormData()).thenReturn(Mono.just(formData));

        String view = controller.updateChannelStatus(12L, exchange).block();

        assertThat(view).isEqualTo("redirect:/channels");
        assertThat(service.updatedStatusId).isEqualTo(12L);
        assertThat(service.updatedStatus).isZero();
    }

    private static class RecordingAdminService extends AdminService {
        private Channel createdChannel;
        private Long createdMappingsChannelId;
        private List<ModelMapping> createdMappings;
        private Channel updatedChannel;
        private List<ModelMapping> replacedMappings;
        private Long updatedStatusId;
        private Integer updatedStatus;
        private Long copiedSourceId;
        private Channel copiedChannel;

        private RecordingAdminService() {
            super(null, null, null, null, null, null, null, null, null, null);
        }

        @Override
        public Mono<Channel> createChannel(Channel channel) {
            createdChannel = channel;
            channel.setId(99L);
            return Mono.just(channel);
        }

        @Override
        public Mono<Channel> copyChannel(Long sourceChannelId, Channel channel) {
            copiedSourceId = sourceChannelId;
            copiedChannel = channel;
            channel.setId(100L);
            return Mono.just(channel);
        }

        @Override
        public Mono<Void> batchCreateModelMappings(Long channelId, List<ModelMapping> mappings) {
            createdMappingsChannelId = channelId;
            createdMappings = mappings;
            return Mono.empty();
        }

        @Override
        public Mono<Channel> updateChannel(Long id, Channel channel) {
            updatedChannel = channel;
            return Mono.just(channel);
        }

        @Override
        public Mono<Void> replaceModelMappings(Long channelId, List<ModelMapping> mappings) {
            replacedMappings = mappings;
            return Mono.empty();
        }

        @Override
        public Mono<Channel> updateChannelStatus(Long id, Integer status) {
            updatedStatusId = id;
            updatedStatus = status;
            return Mono.just(new Channel());
        }
    }
}
