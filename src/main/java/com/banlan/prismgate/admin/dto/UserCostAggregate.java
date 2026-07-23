package com.banlan.prismgate.admin.dto;

import lombok.Data;

import java.math.BigDecimal;

/** 按用户汇总已定价费用. */
@Data
public class UserCostAggregate {
    private Long userId;
    private BigDecimal totalCost;
}
