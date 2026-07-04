package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.admin.dto.UsageAggregate;
import com.banlan.llmgateway.infra.entity.AppUser;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.UUID;

/**
 * 管理后台服务: channel/user/usage CRUD.
 * 阻塞 DB 调用用 boundedElastic 包装 (与 AuthFilter/ChannelService 一致).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AdminService {

    private final ChannelMapper channelMapper;
    private final AppUserMapper appUserMapper;
    private final UsageLogMapper usageLogMapper;

    // ===== Channel =====

    public Mono<List<Channel>> listChannels() {
        return Mono.fromCallable(() -> channelMapper.selectList(null))
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Channel> createChannel(Channel channel) {
        return Mono.fromCallable(() -> {
            channelMapper.insert(channel);
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Channel> updateChannel(Long id, Channel channel) {
        return Mono.fromCallable(() -> {
            channel.setId(id);
            channelMapper.updateById(channel);
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Void> deleteChannel(Long id) {
        return Mono.fromRunnable(() -> channelMapper.deleteById(id))
                .subscribeOn(Schedulers.boundedElastic()).then();
    }

    // ===== User =====

    public Mono<List<AppUser>> listUsers() {
        return Mono.fromCallable(() -> appUserMapper.selectList(null))
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<AppUser> createUser(AppUser user) {
        return Mono.fromCallable(() -> {
            if (user.getApiKey() == null || user.getApiKey().isBlank()) {
                user.setApiKey("sk-" + UUID.randomUUID().toString().replace("-", ""));
            }
            if (user.getQuotaToken() == null) {
                user.setQuotaToken(1_000_000L);
            }
            if (user.getStatus() == null) {
                user.setStatus(1);
            }
            appUserMapper.insert(user);
            return user;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<AppUser> updateUser(Long id, AppUser user) {
        return Mono.fromCallable(() -> {
            user.setId(id);
            appUserMapper.updateById(user);
            return user;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Void> deleteUser(Long id) {
        return Mono.fromRunnable(() -> appUserMapper.deleteById(id))
                .subscribeOn(Schedulers.boundedElastic()).then();
    }

    // ===== Usage =====

    /**
     * 用量查询: 按 userId/gatewayModel 过滤, 按 created_at 倒序, limit.
     * 参数为 null 时不过滤.
     */
    public Mono<List<UsageLog>> listUsage(Long userId, String gatewayModel, int limit) {
        return Mono.fromCallable(() -> {
            LambdaQueryWrapper<UsageLog> wrapper = new LambdaQueryWrapper<UsageLog>()
                    .orderByDesc(UsageLog::getCreatedAt);
            if (userId != null) {
                wrapper.eq(UsageLog::getUserId, userId);
            }
            if (gatewayModel != null && !gatewayModel.isBlank()) {
                wrapper.eq(UsageLog::getGatewayModel, gatewayModel);
            }
            wrapper.last("LIMIT " + Math.min(Math.max(limit, 1), 500));
            return usageLogMapper.selectList(wrapper);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<List<UsageAggregate>> aggregateByModel() {
        return Mono.fromCallable(usageLogMapper::aggregateByModel)
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<List<UsageAggregate>> aggregateByChannel() {
        return Mono.fromCallable(usageLogMapper::aggregateByChannel)
                .subscribeOn(Schedulers.boundedElastic());
    }
}
