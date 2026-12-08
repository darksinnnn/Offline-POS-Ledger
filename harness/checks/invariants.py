"""Independent database/oracle verification checks (no app.projections calls)."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from harness.oracle.ledger_oracle import IndependentLedgerOracle


@dataclass(frozen=True, slots=True)
class OracleVerificationResult:
    generation_id: int
    store_day_rows_compared: int
    store_day_mismatches: int
    oracle_sha256: str
    actual_sha256: str
    sha256_match: bool
    closed_day_violations: int
    giftcard_rows_compared: int
    giftcard_mismatches: int
    giftcard_exposure_violations: int
    loyalty_accounts_compared: int
    loyalty_mismatches: int
    duplicate_effect_violations: int

    @property
    def all_passed(self) -> bool:
        return (
            self.store_day_mismatches == 0
            and self.sha256_match
            and self.closed_day_violations == 0
            and self.giftcard_mismatches == 0
            and self.giftcard_exposure_violations == 0
            and self.loyalty_mismatches == 0
            and self.duplicate_effect_violations == 0
        )


def _compute_sql_totals_sha256(session: Session, generation_id: int) -> tuple[str, list[dict]]:
    rows = session.execute(
        text(
            """
            SELECT
                store_id,
                business_date,
                gross_sales_minor,
                returns_minor,
                voids_minor,
                adjustments_minor,
                net_total_minor,
                is_closed
            FROM store_day_totals
            WHERE generation_id = :g
            ORDER BY store_id COLLATE "C" ASC, business_date ASC
            """
        ),
        {"g": generation_id},
    ).mappings().all()
    if not rows:
        return hashlib.sha256(b"").hexdigest(), []

    lines: list[str] = []
    out_rows: list[dict] = []
    for r in rows:
        doc = {
            "adjustments_minor": int(r["adjustments_minor"]),
            "business_date": r["business_date"].isoformat(),
            "gross_sales_minor": int(r["gross_sales_minor"]),
            "is_closed": bool(r["is_closed"]),
            "net_total_minor": int(r["net_total_minor"]),
            "returns_minor": int(r["returns_minor"]),
            "store_id": str(r["store_id"]),
            "voids_minor": int(r["voids_minor"]),
        }
        out_rows.append(doc)
        lines.append(json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False))
    digest = hashlib.sha256(("\n".join(lines) + "\n").encode("utf-8")).hexdigest()
    return digest, out_rows


def verify_actual_against_oracle(
    *,
    admin_db_url: str,
    oracle: IndependentLedgerOracle,
    generation_id: int | None = None,
) -> OracleVerificationResult:
    """Compare live or rebuilt PostgreSQL state against the IndependentLedgerOracle."""
    eng = create_engine(admin_db_url, pool_pre_ping=True, future=True)
    try:
        with Session(eng) as s:
            gen = (
                generation_id
                if generation_id is not None
                else int(
                    s.execute(
                        text("SELECT active_generation_id FROM projection_control WHERE id = 1")
                    ).scalar_one()
                )
            )

            # 1. Store-day totals & SHA-256 comparison
            actual_sha256, actual_rows = _compute_sql_totals_sha256(s, gen)
            oracle_sha256 = oracle.compute_totals_sha256()

            oracle_map = {
                (r.store_id, r.business_date.isoformat()): (
                    r.gross_sales_minor,
                    r.returns_minor,
                    r.voids_minor,
                    r.adjustments_minor,
                    r.net_total_minor,
                    r.is_closed,
                )
                for r in oracle.totals.values()
            }
            actual_map = {
                (r["store_id"], r["business_date"]): (
                    r["gross_sales_minor"],
                    r["returns_minor"],
                    r["voids_minor"],
                    r["adjustments_minor"],
                    r["net_total_minor"],
                    r["is_closed"],
                )
                for r in actual_rows
            }
            all_keys = set(oracle_map) | set(actual_map)
            store_day_mismatches = sum(
                1 for k in all_keys if oracle_map.get(k) != actual_map.get(k)
            )

            # Closed day immutability check: zero normal entries on closed economic days after close
            closed_violations = int(
                s.execute(
                    text(
                        """
                        SELECT COUNT(*) FROM store_day_totals t
                        JOIN store_business_days d
                          ON d.generation_id = t.generation_id
                         AND d.store_id = t.store_id
                         AND d.business_date = t.business_date
                        WHERE t.generation_id = :g
                          AND ((d.status = 'CLOSED') <> t.is_closed)
                        """
                    ),
                    {"g": gen},
                ).scalar_one()
            )

            # Duplicate effect parity: count distinct accepted sale/return/void event_ids vs store_day_entries
            dup_effect_delta = int(
                s.execute(
                    text(
                        """
                        SELECT
                            (SELECT COUNT(*) FROM store_day_entries WHERE generation_id = :g)
                            - (
                                SELECT COUNT(*) FROM event_outcomes o
                                JOIN event_log l ON l.event_id = o.event_id AND l.ledger_seq = o.event_ledger_seq
                                WHERE o.generation_id = :g AND o.status = 'ACCEPTED'
                                  AND l.event_type IN ('sale', 'return', 'void')
                            )
                        """
                    ),
                    {"g": gen},
                ).scalar_one()
            )

            # 2. Gift-card comparison & exposure limits
            gc_rows = s.execute(
                text(
                    "SELECT card_id, current_balance_minor, max_exposure_minor, max_store_allowance_minor, status, overspend_minor "
                    "FROM gift_cards WHERE generation_id = :g"
                ),
                {"g": gen},
            ).mappings().all()
            gc_mismatches = 0
            actual_gc_map = {r["card_id"]: r for r in gc_rows}
            for cid, exp_gc in oracle.giftcards.items():
                act_gc = actual_gc_map.get(cid)
                if act_gc is None or (
                    int(act_gc["current_balance_minor"]) != exp_gc.current_balance_minor
                    or act_gc["status"] != exp_gc.status
                    or int(act_gc["overspend_minor"]) != exp_gc.overspend_minor
                ):
                    gc_mismatches += 1

            gc_exp_violations = int(
                s.execute(
                    text(
                        """
                        WITH rc AS (
                            SELECT card_id, COALESCE(SUM(remaining_allowance_minor), 0) AS tr
                            FROM gift_card_leases
                            WHERE generation_id = :g AND status <> 'RELEASED'
                            GROUP BY card_id
                        )
                        SELECT COUNT(*) FROM gift_cards gc
                        LEFT JOIN rc ON rc.card_id = gc.card_id
                        WHERE gc.generation_id = :g
                          AND (
                              gc.current_balance_minor + gc.max_exposure_minor < 0
                              OR COALESCE(rc.tr, 0) > gc.current_balance_minor + gc.max_exposure_minor
                          )
                        """
                    ),
                    {"g": gen},
                ).scalar_one()
            )

            # 3. Loyalty PN-Counter comparison against oracle
            loy_acc_rows = s.execute(
                text(
                    "SELECT account_id, opening_balance_points, total_earned_points, total_burned_points, "
                    "current_balance_points, status, debt_points FROM loyalty_accounts WHERE generation_id = :g"
                ),
                {"g": gen},
            ).mappings().all()
            loy_comp_rows = s.execute(
                text(
                    "SELECT account_id, store_id, earned_points, burned_points "
                    "FROM loyalty_components WHERE generation_id = :g"
                ),
                {"g": gen},
            ).mappings().all()
            act_loy_map = {r["account_id"]: r for r in loy_acc_rows}
            act_comp_by_acc: dict[str, dict[str, tuple[int, int]]] = {}
            for c in loy_comp_rows:
                act_comp_by_acc.setdefault(c["account_id"], {})[c["store_id"]] = (
                    int(c["earned_points"]),
                    int(c["burned_points"]),
                )

            loy_mismatches = 0
            for aid, exp_acc in oracle.loyalty.items():
                act_acc = act_loy_map.get(aid)
                if act_acc is None or (
                    int(act_acc["opening_balance_points"]) != exp_acc.opening_balance_points
                    or int(act_acc["total_earned_points"]) != exp_acc.total_earned_points
                    or int(act_acc["total_burned_points"]) != exp_acc.total_burned_points
                    or int(act_acc["current_balance_points"]) != exp_acc.current_balance_points
                    or act_acc["status"] != exp_acc.status
                    or int(act_acc["debt_points"]) != exp_acc.debt_points
                ):
                    loy_mismatches += 1
                    continue
                exp_comp_map = {
                    sid: (exp_acc.earned_by_store.get(sid, 0), exp_acc.burned_by_store.get(sid, 0))
                    for sid in (set(exp_acc.earned_by_store) | set(exp_acc.burned_by_store))
                }
                if act_comp_by_acc.get(aid, {}) != exp_comp_map:
                    loy_mismatches += 1

            return OracleVerificationResult(
                generation_id=gen,
                store_day_rows_compared=len(all_keys),
                store_day_mismatches=store_day_mismatches,
                oracle_sha256=oracle_sha256,
                actual_sha256=actual_sha256,
                sha256_match=(oracle_sha256 == actual_sha256),
                closed_day_violations=closed_violations,
                giftcard_rows_compared=len(oracle.giftcards),
                giftcard_mismatches=gc_mismatches,
                giftcard_exposure_violations=gc_exp_violations,
                loyalty_accounts_compared=len(oracle.loyalty),
                loyalty_mismatches=loy_mismatches,
                duplicate_effect_violations=abs(dup_effect_delta),
            )
    finally:
        eng.dispose()
