package com.banlan.prismgate.core.service;

import com.banlan.prismgate.core.router.LoadBalanceStrategy;
import com.banlan.prismgate.core.router.ScoringEngine;
import com.banlan.prismgate.gateway.exception.GatewayException;
import com.banlan.prismgate.gateway.filter.AuthFilter;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.banlan.prismgate.infra.mapper.ModelMappingMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ChannelServiceTest {

    @Test
    void listCandidatesUsesAuthenticatedUserFromContextWithoutSecondDatabaseLookup() {
        ModelMappingMapper mappingMapper = mock(ModelMappingMapper.class);
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AppUserMapper userMapper = mock(AppUserMapper.class);
        ChannelService service = new ChannelService(mappingMapper, channelMapper, userMapper,
                mock(LoadBalanceStrategy.class), mock(ScoringEngine.class),
                mock(com.banlan.prismgate.gateway.resilience.SettingService.class));
        when(mappingMapper.selectList(any())).thenReturn(List.of());

        AppUser user = new AppUser();
        user.setId(7L);
        user.setAllowedModels("[]");
        user.setAllowedChannelIds("[]");

        assertThatThrownBy(() -> service.listCandidates("model", 7L, false)
                .contextWrite(context -> context.put(AuthFilter.USER_CONTEXT_KEY, user))
                .block())
                .isInstanceOf(GatewayException.class);
        verifyNoInteractions(userMapper);
    }
}
