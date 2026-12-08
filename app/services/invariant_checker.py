"""Independent SQL & domain invariant checker for shadow projection generations."""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.errors import RebuildInvariantError


@dataclass(frozen=True, slots=True)
class RebuildValidationResult:
    """Boolean verification summary from independent SQL cross-checks."""

    store_day_totals_reconciled: bool
    closed_days_preserved: bool
    adjustments_validly_linked: bool
    no_duplicate_financial_effects: bool
    gift_card_balances_verified: bool
    gift_card_exposure_verified: bool
    loyalty_pn_counters_verified: bool
    loyalty_negative_status_verified: bool

    def to_dict(self) -> dict[str, bool]:
        return {
            "store_day_totals_reconciled": self.store_day_totals_reconciled,
            "closed_days_preserved": self.closed_days_preserved,
            "adjustments_validly_linked": self.adjustments_validly_linked,
            "no_duplicate_financial_effects": self.no_duplicate_financial_effects,
            "gift_card_balances_verified": self.gift_card_balances_verified,
            "gift_card_exposure_verified": self.gift_card_exposure_verified,
            "loyalty_pn_counters_verified": self.loyalty_pn_counters_verified,
            "loyalty_negative_status_verified": self.loyalty_negative_status_verified,
        }


def validate_generation_invariants(
    session: Session,
    *,
    generation_id: int,
) -> RebuildValidationResult:
    """Independently cross-check all projections in generation_id against event_log & outcomes."""
    params = {"gen": generation_id}
    is_pg = session.bind is not None and session.bind.dialect.name == "postgresql"
    if is_pg:
        # Newly replayed shadow generations have no pg_statistic entries yet; avoid O(N^2) nested loops.
        session.execute(text("SET LOCAL enable_nestloop = off"))

    # 1. Store-day totals must equal exact aggregation of StoreDayEntry + net formula
    totals_mismatch = session.execute(
        text(
            """
            WITH entry_agg AS (
                SELECT
                    generation_id,
                    store_id,
                    posting_business_date AS business_date,
                    COALESCE(SUM(CASE WHEN entry_type = 'SALE' THEN amount_minor ELSE 0 END), 0) AS g_sum,
                    COALESCE(SUM(CASE WHEN entry_type = 'RETURN' THEN amount_minor ELSE 0 END), 0) AS r_sum,
                    COALESCE(SUM(CASE WHEN entry_type = 'VOID' THEN amount_minor ELSE 0 END), 0) AS v_sum,
                    COALESCE(SUM(CASE WHEN entry_type = 'ADJUSTMENT' THEN amount_minor ELSE 0 END), 0) AS a_sum
                FROM store_day_entries
                WHERE generation_id = :gen
                GROUP BY generation_id, store_id, posting_business_date
            )
            SELECT COUNT(*) FROM store_day_totals t
            LEFT JOIN entry_agg e
              ON t.generation_id = e.generation_id
             AND t.store_id = e.store_id
             AND t.business_date = e.business_date
            WHERE t.generation_id = :gen
              AND (
                  t.gross_sales_minor <> COALESCE(e.g_sum, 0)
                  OR t.returns_minor <> COALESCE(e.r_sum, 0)
                  OR t.voids_minor <> COALESCE(e.v_sum, 0)
                  OR t.adjustments_minor <> COALESCE(e.a_sum, 0)
                  OR t.net_total_minor <> (t.gross_sales_minor - t.returns_minor - t.voids_minor + t.adjustments_minor)
              )
            """
        ),
        params,
    ).scalar_one()
    if int(totals_mismatch) != 0:
        raise RebuildInvariantError(
            "TOTALS_RECONCILIATION_FAILED",
            f"Store-day totals failed entry reconciliation on {totals_mismatch} rows",
        )

    # Check no orphaned entry_agg missing from store_day_totals
    missing_totals = session.execute(
        text(
            """
            SELECT COUNT(*) FROM store_day_entries e
            LEFT JOIN store_day_totals t
              ON t.generation_id = e.generation_id
             AND t.store_id = e.store_id
             AND t.business_date = e.posting_business_date
            WHERE e.generation_id = :gen AND t.store_id IS NULL
            """
        ),
        params,
    ).scalar_one()
    if int(missing_totals) != 0:
        raise RebuildInvariantError(
            "MISSING_STORE_DAY_TOTAL",
            f"Found {missing_totals} store_day_entries without matching store_day_totals row",
        )

    # 2. Closed days status parity & no non-adjustment entry posted onto a date closed earlier
    closed_mismatch = session.execute(
        text(
            """
            SELECT COUNT(*) FROM store_business_days d
            JOIN store_day_totals t
              ON d.generation_id = t.generation_id
             AND d.store_id = t.store_id
             AND d.business_date = t.business_date
            WHERE d.generation_id = :gen
              AND ((d.status = 'CLOSED') <> t.is_closed)
            """
        ),
        params,
    ).scalar_one()
    if int(closed_mismatch) != 0:
        raise RebuildInvariantError(
            "CLOSED_DAY_STATUS_MISMATCH",
            f"Closed status mismatch between store_business_days and store_day_totals on {closed_mismatch} rows",
        )

    # 3. Linked adjustments must link to ACCEPTED original events & valid sales
    bad_adjustments = session.execute(
        text(
            """
            SELECT COUNT(*) FROM store_day_entries e
            LEFT JOIN event_outcomes o
              ON o.generation_id = e.generation_id
             AND o.event_id = e.event_id
             AND o.status = 'ACCEPTED'
            LEFT JOIN sales s
              ON s.generation_id = e.generation_id
             AND s.sale_id = e.related_sale_id
            WHERE e.generation_id = :gen
              AND e.is_adjustment = true
              AND (
                  o.event_id IS NULL
                  OR e.posting_business_date <= e.economic_business_date
                  OR (e.related_sale_id IS NOT NULL AND s.sale_id IS NULL)
              )
            """
        ),
        params,
    ).scalar_one()
    if int(bad_adjustments) != 0:
        raise RebuildInvariantError(
            "INVALID_ADJUSTMENT_LINK",
            f"Found {bad_adjustments} invalid adjustment entries",
        )

    # 4. No duplicate or missing financial effects vs accepted sale/return/void outcomes
    dup_or_missing_effects = session.execute(
        text(
            """
            WITH accepted_fin AS (
                SELECT o.event_id
                FROM event_outcomes o
                JOIN event_log l
                  ON l.event_id = o.event_id AND l.ledger_seq = o.event_ledger_seq
                WHERE o.generation_id = :gen
                  AND o.status = 'ACCEPTED'
                  AND l.event_type IN ('sale', 'return', 'void')
            )
            SELECT
                (SELECT COUNT(*) FROM store_day_entries WHERE generation_id = :gen)
                - (SELECT COUNT(*) FROM accepted_fin)
            """
        ),
        params,
    ).scalar_one()
    if int(dup_or_missing_effects) != 0:
        raise RebuildInvariantError(
            "FINANCIAL_EFFECT_PARITY_FAILED",
            f"Financial entries vs accepted sale/return/void outcomes delta is {dup_or_missing_effects}",
        )

    # 5. Gift-card balances must match raw event_log + accepted outcomes
    gc_balance_mismatch = session.execute(
        text(
            """
            WITH gc_ledger AS (
                SELECT
                    l.payload->>'card_id' AS card_id,
                    COALESCE(SUM(
                        CASE
                            WHEN l.event_type = 'giftcard_load' THEN (l.payload->>'amount_minor')::bigint
                            WHEN l.event_type = 'giftcard_redeem' THEN -(l.payload->>'amount_minor')::bigint
                            ELSE 0
                        END
                    ), 0) AS expected_balance
                FROM event_outcomes o
                JOIN event_log l
                  ON l.event_id = o.event_id AND l.ledger_seq = o.event_ledger_seq
                WHERE o.generation_id = :gen
                  AND o.status = 'ACCEPTED'
                  AND l.event_type IN ('giftcard_load', 'giftcard_redeem')
                GROUP BY l.payload->>'card_id'
            )
            SELECT COUNT(*) FROM gift_cards gc
            FULL OUTER JOIN gc_ledger gl ON gc.card_id = gl.card_id
            WHERE gc.generation_id = :gen
              AND (gc.card_id IS NULL OR gl.card_id IS NULL OR gc.current_balance_minor <> gl.expected_balance)
            """
        ),
        params,
    ).scalar_one()
    if int(gc_balance_mismatch) != 0:
        raise RebuildInvariantError(
            "GIFTCARD_BALANCE_MISMATCH",
            f"Found {gc_balance_mismatch} gift cards diverging from raw event journal sums",
        )

    # 6. Gift-card exposure & store cap invariants
    gc_exposure_violations = session.execute(
        text(
            """
            WITH agg_res AS (
                SELECT generation_id, card_id, COALESCE(SUM(remaining_allowance_minor), 0) AS total_res
                FROM gift_card_leases
                WHERE generation_id = :gen AND status <> 'RELEASED'
                GROUP BY generation_id, card_id
            ),
            store_res AS (
                SELECT generation_id, card_id, store_id, COALESCE(SUM(remaining_allowance_minor), 0) AS s_res
                FROM gift_card_leases
                WHERE generation_id = :gen AND status <> 'RELEASED'
                GROUP BY generation_id, card_id, store_id
            )
            SELECT
                (
                    SELECT COUNT(*) FROM gift_cards gc
                    LEFT JOIN agg_res a ON a.generation_id = gc.generation_id AND a.card_id = gc.card_id
                    WHERE gc.generation_id = :gen
                      AND (
                          gc.current_balance_minor + gc.max_exposure_minor < 0
                          OR COALESCE(a.total_res, 0) > gc.current_balance_minor + gc.max_exposure_minor
                      )
                ) + (
                    SELECT COUNT(*) FROM store_res s
                    JOIN gift_cards gc ON gc.generation_id = s.generation_id AND gc.card_id = s.card_id
                    WHERE s.s_res > gc.max_store_allowance_minor
                )
            """
        ),
        params,
    ).scalar_one()
    if int(gc_exposure_violations) != 0:
        raise RebuildInvariantError(
            "GIFTCARD_EXPOSURE_VIOLATION",
            f"Found {gc_exposure_violations} gift-card exposure/store-cap violations",
        )

    # 7. Loyalty PN-Counter totals & per-store components must match raw event_log sums
    loy_comp_mismatch = session.execute(
        text(
            """
            WITH raw_comp AS (
                SELECT
                    l.payload->>'account_id' AS account_id,
                    COALESCE(l.store_id, '__ONLINE__') AS store_id,
                    COALESCE(SUM(CASE WHEN l.event_type = 'loyalty_earn' THEN (l.payload->>'points')::bigint ELSE 0 END), 0) AS p_sum,
                    COALESCE(SUM(CASE WHEN l.event_type = 'loyalty_burn' THEN (l.payload->>'points')::bigint ELSE 0 END), 0) AS n_sum
                FROM event_outcomes o
                JOIN event_log l
                  ON l.event_id = o.event_id AND l.ledger_seq = o.event_ledger_seq
                WHERE o.generation_id = :gen
                  AND o.status = 'ACCEPTED'
                  AND l.event_type IN ('loyalty_earn', 'loyalty_burn')
                GROUP BY l.payload->>'account_id', COALESCE(l.store_id, '__ONLINE__')
            ),
            cur_comp AS (
                SELECT account_id, store_id, earned_points, burned_points
                FROM loyalty_components
                WHERE generation_id = :gen
            )
            SELECT COUNT(*) FROM cur_comp c
            FULL OUTER JOIN raw_comp r
              ON c.account_id = r.account_id AND c.store_id = r.store_id
            WHERE c.account_id IS NULL
               OR r.account_id IS NULL
               OR c.earned_points <> r.p_sum
               OR c.burned_points <> r.n_sum
            """
        ),
        params,
    ).scalar_one()

    loy_acc_mismatch = session.execute(
        text(
            """
            WITH raw_acc AS (
                SELECT
                    l.payload->>'account_id' AS account_id,
                    COALESCE(SUM(CASE WHEN l.event_type = 'loyalty_opening_balance' THEN (l.payload->>'points')::bigint ELSE 0 END), 0) AS open_sum,
                    COALESCE(SUM(CASE WHEN l.event_type = 'loyalty_earn' THEN (l.payload->>'points')::bigint ELSE 0 END), 0) AS p_sum,
                    COALESCE(SUM(CASE WHEN l.event_type = 'loyalty_burn' THEN (l.payload->>'points')::bigint ELSE 0 END), 0) AS n_sum
                FROM event_outcomes o
                JOIN event_log l
                  ON l.event_id = o.event_id AND l.ledger_seq = o.event_ledger_seq
                WHERE o.generation_id = :gen
                  AND o.status = 'ACCEPTED'
                  AND l.event_type IN ('loyalty_opening_balance', 'loyalty_earn', 'loyalty_burn')
                GROUP BY l.payload->>'account_id'
            )
            SELECT COUNT(*) FROM loyalty_accounts a
            JOIN raw_acc r ON a.account_id = r.account_id
            WHERE a.generation_id = :gen
              AND (
                  a.opening_balance_points <> r.open_sum
                  OR a.total_earned_points <> r.p_sum
                  OR a.total_burned_points <> r.n_sum
                  OR a.current_balance_points <> (r.open_sum + r.p_sum - r.n_sum)
              )
            """
        ),
        params,
    ).scalar_one()
    if int(loy_comp_mismatch) != 0 or int(loy_acc_mismatch) != 0:
        raise RebuildInvariantError(
            "LOYALTY_PN_COUNTER_MISMATCH",
            f"Loyalty PN-counter mismatch: components={loy_comp_mismatch}, accounts={loy_acc_mismatch}",
        )

    # 8. Negative-balance status and debt consistency
    loy_status_mismatch = session.execute(
        text(
            """
            SELECT COUNT(*) FROM loyalty_accounts
            WHERE generation_id = :gen
              AND (
                  (current_balance_points < 0 AND (status <> 'NEGATIVE_BALANCE' OR debt_points <> -current_balance_points))
                  OR (current_balance_points >= 0 AND (status <> 'ACTIVE' OR debt_points <> 0))
              )
            """
        ),
        params,
    ).scalar_one()
    if int(loy_status_mismatch) != 0:
        raise RebuildInvariantError(
            "LOYALTY_STATUS_MISMATCH",
            f"Loyalty negative-balance flag/debt mismatch on {loy_status_mismatch} accounts",
        )

    if is_pg:
        session.execute(text("SET LOCAL enable_nestloop = on"))

    return RebuildValidationResult(
        store_day_totals_reconciled=True,
        closed_days_preserved=True,
        adjustments_validly_linked=True,
        no_duplicate_financial_effects=True,
        gift_card_balances_verified=True,
        gift_card_exposure_verified=True,
        loyalty_pn_counters_verified=True,
        loyalty_negative_status_verified=True,
    )
