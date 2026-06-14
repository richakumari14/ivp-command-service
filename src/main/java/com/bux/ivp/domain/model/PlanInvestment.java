package com.bux.ivp.domain.model;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;

/**
 * A single instrument-amount pair belonging to a {@link Plan}.
 * Part of the Plan aggregate — never manipulated independently.
 */
@Entity
@Table(name = "plan_investments")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PlanInvestment {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "plan_id", nullable = false)
    private Plan plan;

    /** Instrument identifier (e.g. ticker symbol). */
    @Column(name = "instrument", nullable = false, updatable = false)
    private String instrument;

    /** Amount in EUR (all amounts are in the account's base currency). */
    @Column(name = "amount", nullable = false, updatable = false, precision = 19, scale = 4)
    private BigDecimal amount;
}
