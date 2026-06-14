package com.bux.ivp.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;

/**
 * Business limit thresholds for Investment Plan operations.
 * All values are configurable per environment via {@code ivp.limits.*} in application.yml.
 */
@ConfigurationProperties(prefix = "ivp.limits")
public record IvpLimitsProperties(
        int maxActivePlansPerUser,
        int maxInvestmentsPerPlan,
        BigDecimal maxTotalInvestmentAmount
) {
    public IvpLimitsProperties {
        if (maxActivePlansPerUser <= 0) throw new IllegalArgumentException("maxActivePlansPerUser must be > 0");
        if (maxInvestmentsPerPlan <= 0) throw new IllegalArgumentException("maxInvestmentsPerPlan must be > 0");
        if (maxTotalInvestmentAmount == null || maxTotalInvestmentAmount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("maxTotalInvestmentAmount must be > 0");
        }
    }
}
