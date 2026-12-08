"""40-card 5-store concurrent Gift-Card stress scenario through live Nginx/API stack."""

from __future__ import annotations

import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import create_engine, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from harness.oracle.ledger_oracle import IndependentLedgerOracle


@dataclass(frozen=True, slots=True)
class GiftCardStressResult:
    cards_tested: int
    initial_balance_minor: int
    max_exposure_minor: int
    per_store_cap_minor: int
    leases_granted_total: int
    aggregate_reserve_violations: int
    store_cap_violations: int
    overspend_violations: int
    unflagged_overspent_cards: int
    overspent_cards_count: int
    non_overspent_cards_count: int
    duplicate_replays_verified: int
    premature_lease_releases: int


def run_40_card_giftcard_stress(
    *,
    base_url: str,
    admin_db_url: str,
    seed: int,
) -> GiftCardStressResult:
    """Execute the 40-card, 3000/2000/2500, 5-store concurrent stress scenario through Nginx."""
    num_cards = 40
    initial_balance = 3000
    max_exposure = 2000
    per_store_cap = 2500
    tag = f"H40-{seed}-{uuid.uuid4().hex[:5]}"
    stores = [f"{tag}-S{i}" for i in range(5)]

    eng = create_engine(admin_db_url, pool_pre_ping=True, future=True)
    try:
        with Session(eng) as s:
            for sid in stores:
                s.execute(
                    text(
                        "INSERT INTO stores (store_id, timezone, cutoff_minute, enabled) "
                        "VALUES (:sid, 'UTC', 120, true) ON CONFLICT (store_id) DO NOTHING"
                    ),
                    {"sid": sid},
                )
            s.commit()

        cards = [f"{tag}-GC-{i:02d}" for i in range(num_cards)]
        exp = datetime.now(timezone.utc) + timedelta(hours=6)

        with httpx.Client(base_url=base_url, timeout=20.0) as client:
            # 1. Load 40 cards in parallel
            def load_card(idx: int) -> None:
                r = client.post(
                    f"/api/v1/giftcards/{cards[idx]}/load",
                    headers={"Idempotency-Key": f"load-{cards[idx]}"},
                    json={
                        "amount_minor": initial_balance,
                        "max_exposure_minor": max_exposure,
                        "max_store_allowance_minor": per_store_cap,
                    },
                )
                if r.status_code != 201:
                    raise RuntimeError(f"40-card load failed: {r.status_code} {r.text}")

            with ThreadPoolExecutor(max_workers=8) as pool:
                for fut in [pool.submit(load_card, i) for i in range(num_cards)]:
                    fut.result(timeout=20)

            # 2. Five stores concurrently attempt 2500 allowance issuance per card
            granted_by_card: dict[str, list[dict]] = {cid: [] for cid in cards}
            lock = threading.Lock()

            def race_leases(c_idx: int) -> None:
                cid = cards[c_idx]
                bar = threading.Barrier(5, timeout=10)

                def req_lease(s_idx: int) -> None:
                    bar.wait()
                    r = client.post(
                        f"/api/v1/giftcards/{cid}/leases",
                        headers={"Idempotency-Key": f"l40-{cid}-S{s_idx}"},
                        json={
                            "lease_id": f"L40-{cid}-S{s_idx}",
                            "store_id": stores[s_idx],
                            "terminal_id": "T1",
                            "allowance_minor": per_store_cap,
                            "expires_at": exp.isoformat(),
                        },
                    )
                    if r.status_code == 201:
                        with lock:
                            granted_by_card[cid].append(r.json())
                    elif r.status_code != 409:
                        raise RuntimeError(f"Unexpected lease status {r.status_code}: {r.text}")

                with ThreadPoolExecutor(max_workers=5) as inner:
                    for f in [inner.submit(req_lease, s) for s in range(5)]:
                        f.result(timeout=20)

            with ThreadPoolExecutor(max_workers=4) as outer:
                for f in [outer.submit(race_leases, i) for i in range(num_cards)]:
                    f.result(timeout=40)

            total_granted = sum(len(v) for v in granted_by_card.values())

            # 3. Run concurrent offline redemptions + duplicate replays on all 40 cards
            #    Cards 0..29 overspend to -2000 (5000 total); Cards 30..39 spend 3000 leaving 2000 reserved.
            dup_events: list[dict] = []

            def redeem_card(c_idx: int) -> None:
                cid = cards[c_idx]
                leases = granted_by_card[cid]
                if len(leases) != 2 or sum(l["original_allowance_minor"] for l in leases) != 5000:
                    raise RuntimeError(f"Unexpected grants for {cid}: {leases}")
                amts = (1500, 1000) if c_idx < 30 else (1000, 500)
                l_a, l_b = leases[0], leases[1]
                bar = threading.Barrier(2, timeout=10)

                def push_pair(lease_info: dict, add_dup_from: dict | None = None) -> None:
                    evs = [
                        {
                            "event_id": str(uuid.uuid4()),
                            "event_type": "giftcard_redeem",
                            "store_id": lease_info["store_id"],
                            "terminal_id": "T1",
                            "occurred_at": lease_info["issued_at"],
                            "payload": {
                                "card_id": cid,
                                "amount_minor": amts[0],
                                "mode": "offline",
                                "lease_id": lease_info["lease_id"],
                                "lease_seq": 1,
                            },
                        },
                        {
                            "event_id": str(uuid.uuid4()),
                            "event_type": "giftcard_redeem",
                            "store_id": lease_info["store_id"],
                            "terminal_id": "T1",
                            "occurred_at": lease_info["issued_at"],
                            "payload": {
                                "card_id": cid,
                                "amount_minor": amts[1],
                                "mode": "offline",
                                "lease_id": lease_info["lease_id"],
                                "lease_seq": 2,
                            },
                        },
                    ]
                    if lease_info is l_a:
                        with lock:
                            dup_events.append(evs[0])
                    if add_dup_from is not None:
                        evs.append(add_dup_from)
                    bar.wait()
                    resp = client.post("/api/v1/events/batch", json={"events": evs})
                    if resp.status_code != 200:
                        raise RuntimeError(f"Offline redeem batch failed: {resp.status_code} {resp.text}")

                with ThreadPoolExecutor(max_workers=2) as pair:
                    f1 = pair.submit(push_pair, l_a)
                    f2 = pair.submit(push_pair, l_b)
                    f1.result(timeout=20)
                    f2.result(timeout=20)

            with ThreadPoolExecutor(max_workers=8) as pool:
                for f in [pool.submit(redeem_card, i) for i in range(num_cards)]:
                    f.result(timeout=40)

            # Submit duplicate batch explicitly -> all must be counted as duplicates, 0 accepted
            dup_resp = client.post("/api/v1/events/batch", json={"events": dup_events})
            if dup_resp.status_code != 200 or dup_resp.json()["accepted"] != 0 or dup_resp.json()["duplicates"] != len(dup_events):
                raise RuntimeError(f"Duplicate replay check failed: {dup_resp.text}")

            # 4. Verify invariants directly via PostgreSQL against the 40 cards & their leases
            with Session(eng) as s:
                row = s.execute(
                    text(
                        """
                        WITH active_gen AS (SELECT active_generation_id AS g FROM projection_control WHERE id = 1),
                        res_card AS (
                            SELECT card_id, COALESCE(SUM(remaining_allowance_minor), 0) AS total_res
                            FROM gift_card_leases, active_gen
                            WHERE generation_id = active_gen.g AND card_id = ANY(:cards) AND status <> 'RELEASED'
                            GROUP BY card_id
                        ),
                        res_store AS (
                            SELECT card_id, store_id, COALESCE(SUM(remaining_allowance_minor), 0) AS s_res
                            FROM gift_card_leases, active_gen
                            WHERE generation_id = active_gen.g AND card_id = ANY(:cards) AND status <> 'RELEASED'
                            GROUP BY card_id, store_id
                        )
                        SELECT
                            (SELECT COUNT(*) FROM gift_cards gc
                             CROSS JOIN active_gen
                             LEFT JOIN res_card rc ON rc.card_id = gc.card_id
                             WHERE gc.generation_id = active_gen.g AND gc.card_id = ANY(:cards)
                               AND COALESCE(rc.total_res, 0) > gc.current_balance_minor + gc.max_exposure_minor) AS agg_violations,
                            (SELECT COUNT(*) FROM res_store rs
                             JOIN gift_cards gc ON gc.card_id = rs.card_id
                             CROSS JOIN active_gen
                             WHERE gc.generation_id = active_gen.g AND rs.s_res > gc.max_store_allowance_minor) AS store_violations,
                            (SELECT COUNT(*) FROM gift_cards gc, active_gen
                             WHERE gc.generation_id = active_gen.g AND gc.card_id = ANY(:cards)
                               AND gc.current_balance_minor + gc.max_exposure_minor < 0) AS overspend_violations,
                            (SELECT COUNT(*) FROM gift_cards gc, active_gen
                             WHERE gc.generation_id = active_gen.g AND gc.card_id = ANY(:cards)
                               AND gc.current_balance_minor < 0
                               AND (gc.status <> 'OVERSPENT' OR gc.overspend_minor <> -gc.current_balance_minor)) AS unflagged_overspent,
                            (SELECT COUNT(*) FROM gift_cards gc, active_gen
                             WHERE gc.generation_id = active_gen.g AND gc.card_id = ANY(:cards)
                               AND gc.status = 'OVERSPENT') AS overspent_count,
                            (SELECT COUNT(*) FROM gift_cards gc, active_gen
                             WHERE gc.generation_id = active_gen.g AND gc.card_id = ANY(:cards)
                               AND gc.status = 'ACTIVE') AS active_count,
                            (SELECT COUNT(*) FROM gift_card_leases l, active_gen
                             WHERE l.generation_id = active_gen.g AND l.card_id = ANY(:cards)
                               AND l.status = 'RELEASED') AS premature_releases
                        """
                    ),
                    {"cards": cards},
                ).mappings().one()

        return GiftCardStressResult(
            cards_tested=num_cards,
            initial_balance_minor=initial_balance,
            max_exposure_minor=max_exposure,
            per_store_cap_minor=per_store_cap,
            leases_granted_total=total_granted,
            aggregate_reserve_violations=int(row["agg_violations"]),
            store_cap_violations=int(row["store_violations"]),
            overspend_violations=int(row["overspend_violations"]),
            unflagged_overspent_cards=int(row["unflagged_overspent"]),
            overspent_cards_count=int(row["overspent_count"]),
            non_overspent_cards_count=int(row["active_count"]),
            duplicate_replays_verified=len(dup_events),
            premature_lease_releases=int(row["premature_releases"]),
        )
    finally:
        eng.dispose()
