package com.banlan.prismgate.infra.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.banlan.prismgate.infra.entity.AppUser;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

public interface AppUserMapper extends BaseMapper<AppUser> {

    /** 原子累加已用 token，避免并发读改写丢失。 */
    @Update("UPDATE app_user SET used_token = used_token + #{tokens} WHERE id = #{userId}")
    int addUsedToken(@Param("userId") Long userId, @Param("tokens") long tokens);

    /** 原子累加请求计数（每次 +1）。 */
    @Update("UPDATE app_user SET used_requests = used_requests + 1 WHERE id = #{userId}")
    int addUsedRequest(@Param("userId") Long userId);
}
