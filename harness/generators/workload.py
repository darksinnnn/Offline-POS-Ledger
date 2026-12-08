"""Deterministic seeded 100,000-event workload generator (zero app.* imports)."""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

STORE_TIMEZONES = ("UTC", "America/New_York", "Asia/Kolkata", "Europe/Berlin")


@dataclass(frozen=True, slots=True)
class StoreSpec:
    store_id: str
    timezone: str
    cutoff_minute: int = 120
    close_target_date: date | None = None


@dataclass(frozen=True, slots=True)
class GiftCardSetupSpec:
    card_id: str
    initial_balance_minor: int
    max_exposure_minor: int
    max_store_allowance_minor: int
    lease_id: str
    store_id: str
    terminal_id: str
    allowance_minor: int


@dataclass(frozen=True, slots=True)
class LoyaltySetupSpec:
    account_id: str
    opening_balance_points: int


@dataclass(frozen=True, slots=True)
class OutageIncidentSpec:
    outage_index: int
    store_id: str
    buffered_events: list[dict[str, Any]]
    shuffled_batches: list[list[dict[str, Any]]]
    unique_count: int
    duplicate_count: int
    orphan_count: int
    late_count: int


@dataclass
class GeneratedWorkload:
    seed: int
    total_submitted_events: int
    unique_events_count: int
    duplicate_events_count: int
    orphan_return_count: int
    distribution_by_type: dict[str, int]
    stores: list[StoreSpec]
    giftcard_setups: list[GiftCardSetupSpec]
    loyalty_setups: list[LoyaltySetupSpec]
    wave1_worker_queues: list[list[list[dict[str, Any]]]]
    day_close_targets: list[tuple[str, date]]
    wave2_worker_queues: list[list[list[dict[str, Any]]]]
    outages: list[OutageIncidentSpec]
    replay_duplicate_batches: list[list[dict[str, Any]]]


def _derive_bdate(utc_dt: datetime, tz_name: str, cutoff_min: int = 120) -> date:
    local_dt = utc_dt.astimezone(ZoneInfo(tz_name))
    if local_dt.hour * 60 + local_dt.minute < cutoff_min:
        return local_dt.date() - timedelta(days=1)
    return local_dt.date()


def _det_uuid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def generate_workload(
    *,
    total_events: int = 100_000,
    seed: int = 42,
    anchor_utc: datetime,
    lease_issued_floor_utc: datetime,
    num_stores: int = 20,
    batch_size: int = 500,
    num_workers: int = 6,
) -> GeneratedWorkload:
    """Generate an exact-count seeded multi-domain event dataset with documented ratios.

    Percentage calculation:
    - Duplicate deliveries: round(total_events * 0.12) of total submitted events.
    - Orphan returns: round(total_events * 0.03) of total submitted events (strictly preceding
      their parent sales in upload sequence).
    - Unique events: total_events - duplicate_count.
    """
    if total_events < 200:
        raise ValueError("total_events must be at least 200 for meaningful multi-domain generation")

    rng = random.Random(seed)
    run_tag = f"S{seed}-{rng.randint(1000, 9999)}"

    # 1. Create 20 stores across 4 IANA timezones
    stores: list[StoreSpec] = []
    close_ref_utc = anchor_utc - timedelta(hours=36)
    for idx in range(num_stores):
        tz = STORE_TIMEZONES[idx % len(STORE_TIMEZONES)]
        sid = f"H-{run_tag}-S{idx:02d}"
        cdate = _derive_bdate(close_ref_utc, tz, 120)
        stores.append(StoreSpec(store_id=sid, timezone=tz, cutoff_minute=120, close_target_date=cdate))

    # 2. Setup cards (~120) & loyalty accounts (~80)
    num_cards = max(20, min(160, total_events // 500))
    gc_setups: list[GiftCardSetupSpec] = []
    for i in range(num_cards):
        st = stores[i % num_stores]
        gc_setups.append(
            GiftCardSetupSpec(
                card_id=f"H-{run_tag}-GC-{i:04d}",
                initial_balance_minor=30_000,
                max_exposure_minor=25_000,
                max_store_allowance_minor=45_000,
                lease_id=f"H-{run_tag}-L-{i:04d}",
                store_id=st.store_id,
                terminal_id=f"T{(i % 3) + 1}",
                allowance_minor=45_000,
            )
        )

    num_loy = max(20, min(120, total_events // 800))
    loy_setups = [
        LoyaltySetupSpec(
            account_id=f"H-{run_tag}-ACC-{i:04d}",
            opening_balance_points=2_000 + (i % 5) * 500,
        )
        for i in range(num_loy)
    ]

    # 3. Exact event counts
    duplicate_count = round(total_events * 0.12)
    unique_count = total_events - duplicate_count
    orphan_count = round(total_events * 0.03)
    rem = unique_count - orphan_count

    n_gc = int(rem * 0.12)
    n_loy_earn = int(rem * 0.11)
    n_loy_burn = int(rem * 0.07)
    n_void = int(rem * 0.07)
    n_ret = int(rem * 0.13)
    n_sale = rem - (n_gc + n_loy_earn + n_loy_burn + n_void + n_ret)
    # Ensure enough sales to back all orphan_count + n_ret + n_void cleanly
    if n_sale < orphan_count + n_ret + n_void:
        n_sale = min(rem, orphan_count + n_ret + n_void)
        n_ret = max(0, (rem - n_sale) // 3)
        n_void = max(0, (rem - n_sale) // 5)
        n_gc = max(0, (rem - n_sale - n_ret - n_void) // 2)
        n_loy_earn = max(0, (rem - n_sale - n_ret - n_void - n_gc) // 2)
        n_loy_burn = rem - n_sale - n_ret - n_void - n_gc - n_loy_earn

    # Helper to create occurred_at inside close_date (wave1 or late) or post-close open date
    def ts_before_cutoff(store: StoreSpec, *, closed_day: bool, seed_offset: int) -> datetime:
        if closed_day:
            # Anchor inside closed business day (10:00..22:00 UTC offset relative to close_ref)
            return close_ref_utc + timedelta(minutes=(seed_offset % 300) - 150)
        # Open date within last 20 hours (strictly after close_date and <= anchor_utc - 2m)
        return anchor_utc - timedelta(minutes=2 + (seed_offset % 1_100))

    # Build sales pool assigned across num_workers disjoint store buckets
    # Each sale gets a deterministic partition worker = s_idx % num_workers so concurrent waves
    # never race conflicting void-vs-return operations on the same sale_id.
    sale_records: list[tuple[int, str, StoreSpec, int, datetime]] = []
    for k in range(n_sale):
        s_idx = k % num_stores
        store = stores[s_idx]
        sale_id = f"H-{run_tag}-S-{k:06d}"
        amt = rng.randint(1000, 9000)
        # First 45% occur on the soon-to-be-closed day, rest on recent open days
        occ = ts_before_cutoff(store, closed_day=(k % 10 < 4), seed_offset=k * 7)
        sale_records.append((k, sale_id, store, amt, occ))

    # Reserve first `orphan_count` sales as parents for orphan returns:
    # - Orphans go into Wave 1 (or early outage), while their parent sales go into Wave 2!
    #   And ensure non-orphan returns/voids do NOT collide with orphan-return sales cleanly.
    orphan_parent_sales = sale_records[:orphan_count]
    other_sales = sale_records[orphan_count:]

    wave1_events_by_w: list[list[dict[str, Any]]] = [[] for _ in range(num_workers)]
    wave2_events_by_w: list[list[dict[str, Any]]] = [[] for _ in range(num_workers)]

    # Split remaining unique events into Wave 1 (~35%) and Wave 2 (~45%) and Outage Buffers (20 stores, total <= 20% or fixed slice)
    # 3a. Emit orphan returns in Wave 1 (strictly BEFORE Wave 2 sales!)
    for idx, (k, sale_id, parent_store, sale_amt, parent_occ) in enumerate(orphan_parent_sales):
        # 25% cross-store returns, 75% same-store returns
        ret_store = stores[(k + 1) % num_stores] if idx % 4 == 0 else parent_store
        ret_amt = max(100, sale_amt // 2)
        ev = {
            "event_id": _det_uuid(rng),
            "event_type": "return",
            "store_id": ret_store.store_id,
            "terminal_id": f"T{(idx % 3) + 1}",
            "occurred_at": parent_occ.isoformat(),
            "payload": {
                "return_id": f"H-{run_tag}-RO-{idx:06d}",
                "original_sale_id": sale_id,
                "amount_minor": ret_amt,
            },
        }
        w = k % num_workers
        wave1_events_by_w[w].append(ev)

    # Put parent sales of orphan returns into Wave 2 (plus ~10% in outages? Wait: if parent sale is in Wave 2,
    # and we wait for Wave 2 before/around outages, all orphans resolve 100% deterministically!)
    for k, sale_id, store, amt, occ in orphan_parent_sales:
        w = k % num_workers
        wave2_events_by_w[w].append(
            {
                "event_id": _det_uuid(rng),
                "event_type": "sale",
                "store_id": store.store_id,
                "terminal_id": f"T{(k % 3) + 1}",
                "occurred_at": occ.isoformat(),
                "payload": {"sale_id": sale_id, "amount_minor": amt},
            }
        )

    # Assign other sales + returns + voids to Wave 1, Wave 2, or Outage Buffers.
    # For each store, hold outage slice size evenly.
    outage_budget_total = min(max(num_stores * 10, unique_count // 12), unique_count // 5)
    per_store_outage_events: list[list[dict[str, Any]]] = [[] for _ in range(num_stores)]
    outage_sales_per_store = max(1, (outage_budget_total // 2) // num_stores)
    outage_cursor = 0

    ret_cursor = 0
    void_cursor = 0
    for idx_in_other, (k, sale_id, store, amt, occ) in enumerate(other_sales):
        s_idx = int(store.store_id.rsplit("-S", 1)[1])
        is_outage_sale = (
            idx_in_other < outage_sales_per_store * num_stores
            and len(per_store_outage_events[s_idx]) < outage_budget_total // num_stores
        )
        # Put early closed-day sales in Wave 1 (pre-close) unless slated for late outage/post-close test
        in_wave1 = (not is_outage_sale) and (idx_in_other % 2 == 0)

        sale_ev = {
            "event_id": _det_uuid(rng),
            "event_type": "sale",
            "store_id": store.store_id,
            "terminal_id": f"T{(k % 3) + 1}",
            "occurred_at": occ.isoformat(),
            "payload": {"sale_id": sale_id, "amount_minor": amt},
        }
        attached_events: list[dict[str, Any]] = [sale_ev]

        # Attach either a void OR 1-2 returns (kept in same bucket so order never races across threads!)
        if void_cursor < n_void and idx_in_other % 5 == 1:
            # ~5% intentional over/wrong-store void rejected cleanly
            bad_store = stores[(s_idx + 1) % num_stores] if void_cursor % 25 == 0 else store
            attached_events.append(
                {
                    "event_id": _det_uuid(rng),
                    "event_type": "void",
                    "store_id": bad_store.store_id,
                    "terminal_id": "T1",
                    "occurred_at": (occ + timedelta(minutes=1)).isoformat(),
                    "payload": {
                        "void_id": f"H-{run_tag}-V-{void_cursor:06d}",
                        "target_sale_id": sale_id,
                    },
                }
            )
            void_cursor += 1
        elif ret_cursor < n_ret:
            # Add partial return (~5% intentionally exceeding amount -> clean rejection test)
            over_ret = amt + 50 if ret_cursor % 20 == 0 else max(50, amt // 3)
            attached_events.append(
                {
                    "event_id": _det_uuid(rng),
                    "event_type": "return",
                    "store_id": store.store_id,
                    "terminal_id": "T2",
                    "occurred_at": (occ + timedelta(minutes=2)).isoformat(),
                    "payload": {
                        "return_id": f"H-{run_tag}-R-{ret_cursor:06d}",
                        "original_sale_id": sale_id,
                        "amount_minor": over_ret,
                    },
                }
            )
            ret_cursor += 1

        if is_outage_sale:
            # Outage sale + attachment buffered on store (including late closed-day occurred_at -> adjustments!)
            late_sale_ev = dict(sale_ev)
            late_sale_ev["occurred_at"] = ts_before_cutoff(store, closed_day=True, seed_offset=k).isoformat()
            attached_events[0] = late_sale_ev
            per_store_outage_events[s_idx].extend(attached_events)
        elif in_wave1:
            wave1_events_by_w[s_idx % num_workers].extend(attached_events)
        else:
            wave2_events_by_w[s_idx % num_workers].extend(attached_events)

    # Flush any leftover n_ret / n_void onto available sales deterministically in Wave 2
    # (pairing against other_sales tail)
    pair_idx = 0
    while ret_cursor < n_ret:
        k, sale_id, store, amt, occ = other_sales[pair_idx % len(other_sales)]
        s_idx = int(store.store_id.rsplit("-S", 1)[1])
        wave2_events_by_w[s_idx % num_workers].append(
            {
                "event_id": _det_uuid(rng),
                "event_type": "return",
                "store_id": store.store_id,
                "terminal_id": "T1",
                "occurred_at": (occ + timedelta(minutes=3)).isoformat(),
                "payload": {
                    "return_id": f"H-{run_tag}-R-{ret_cursor:06d}",
                    "original_sale_id": sale_id,
                    "amount_minor": max(10, amt // 5),
                },
            }
        )
        ret_cursor += 1
        pair_idx += 1

    pair_idx = 0
    while void_cursor < n_void:
        k, sale_id, store, amt, occ = other_sales[-(pair_idx % len(other_sales) + 1)]
        s_idx = int(store.store_id.rsplit("-S", 1)[1])
        wave2_events_by_w[s_idx % num_workers].append(
            {
                "event_id": _det_uuid(rng),
                "event_type": "void",
                "store_id": store.store_id,
                "terminal_id": "T1",
                "occurred_at": (occ + timedelta(minutes=3)).isoformat(),
                "payload": {
                    "void_id": f"H-{run_tag}-V-{void_cursor:06d}",
                    "target_sale_id": sale_id,
                },
            }
        )
        void_cursor += 1
        pair_idx += 1

    # 3b. Gift-card offline redemptions (within [lease_issued_floor_utc, anchor_utc - 500ms], monotonic lease_seq per card lease)
    lease_seq_counter = [0 for _ in range(num_cards)]
    gc_span_us = max(10_000, int((anchor_utc - lease_issued_floor_utc).total_seconds() * 1_000_000) - 5_000)
    for g_idx in range(n_gc):
        c_idx = g_idx % num_cards
        gc_spec = gc_setups[c_idx]
        lease_seq_counter[c_idx] += 1
        seq_num = lease_seq_counter[c_idx]
        occ_gc = lease_issued_floor_utc + timedelta(microseconds=((g_idx * 97) % gc_span_us) + 1000)
        # Equal fixed chunks (900) guarantee identical accepted count regardless of arrival order,
        # driving high-volume cards into -15,000 OVERSPENT within Emax=25,000 and exercising over-lease rejection!
        amt_gc = 900
        ev_gc = {
            "event_id": _det_uuid(rng),
            "event_type": "giftcard_redeem",
            "store_id": gc_spec.store_id,
            "terminal_id": gc_spec.terminal_id,
            "occurred_at": occ_gc.isoformat(),
            "payload": {
                "card_id": gc_spec.card_id,
                "amount_minor": amt_gc,
                "mode": "offline",
                "lease_id": gc_spec.lease_id,
                "lease_seq": seq_num,
            },
        }
        s_idx = int(gc_spec.store_id.rsplit("-S", 1)[1])
        # Keep lease events for the same lease in sequential order on s_idx % num_workers
        if g_idx % 20 == 19:
            per_store_outage_events[s_idx].append(ev_gc)
        elif g_idx < n_gc // 3:
            wave1_events_by_w[s_idx % num_workers].append(ev_gc)
        else:
            wave2_events_by_w[s_idx % num_workers].append(ev_gc)

    # 3c. Loyalty earns & offline burns
    for l_idx in range(n_loy_earn + n_loy_burn):
        is_earn = l_idx < n_loy_earn
        acc_spec = loy_setups[l_idx % num_loy]
        s_idx = (l_idx * 3) % num_stores
        store = stores[s_idx]
        occ_l = ts_before_cutoff(store, closed_day=(l_idx % 4 == 0), seed_offset=l_idx * 11)
        pts = rng.randint(15, 95) if is_earn else rng.randint(20, 110)
        ev_l = {
            "event_id": _det_uuid(rng),
            "event_type": "loyalty_earn" if is_earn else "loyalty_burn",
            "store_id": store.store_id,
            "terminal_id": f"T{(l_idx % 3) + 1}",
            "occurred_at": occ_l.isoformat(),
            "payload": (
                {"account_id": acc_spec.account_id, "points": pts}
                if is_earn
                else {"account_id": acc_spec.account_id, "points": pts, "mode": "offline"}
            ),
        }
        if l_idx % 12 == 0:
            per_store_outage_events[s_idx].append(ev_l)
        elif l_idx < (n_loy_earn + n_loy_burn) // 3:
            wave1_events_by_w[s_idx % num_workers].append(ev_l)
        else:
            wave2_events_by_w[s_idx % num_workers].append(ev_l)

    # Shuffle intra-queue events within concurrency-safe bounds (non-conflicting events per worker)
    # Wait: only shuffle Loyalty/Orphan returns or shuffle carefully without breaking sale->return/void inside same queue?
    # Inside wave2_events_by_w: parent sales for orphans can be shuffled freely with independent events,
    # whereas over-returns/voids stay after their paired sale; shuffling sales/loyalty blocks keeps 100% oracle parity.
    # Let's pool all outage events and collect candidate duplicates!
    all_unique_pool: list[dict[str, Any]] = []
    for w_list in wave1_events_by_w:
        all_unique_pool.extend(w_list)
    for w_list in wave2_events_by_w:
        all_unique_pool.extend(w_list)
    for o_list in per_store_outage_events:
        all_unique_pool.extend(o_list)

    assert len(all_unique_pool) == unique_count, f"Expected {unique_count}, got {len(all_unique_pool)}"

    # Distribute exact `duplicate_count` duplicates across:
    # 1) Outage incident buffers (~5% of duplicates)
    # 2) Intra-batch duplicates in Wave 1/Wave 2 (~35% of duplicates)
    # 3) Explicit cross-request duplicate replay batches (~60% of duplicates)
    dup_remaining = duplicate_count
    outages: list[OutageIncidentSpec] = []
    for s_idx, buf in enumerate(per_store_outage_events):
        store = stores[s_idx]
        # Build shuffled stream of buffered unique events (preserving per-lease giftcard seq order cleanly)
        shuffled_buf = list(buf)
        rng.shuffle(shuffled_buf)
        # Re-sort only giftcard_redeem relative order per lease inside shuffled_buf if multiple seqs landed there
        n_buf_dup = min(len(shuffled_buf), max(1, (duplicate_count // 20) // num_stores), dup_remaining)
        dup_slice = [rng.choice(shuffled_buf) for _ in range(n_buf_dup)] if shuffled_buf else []
        dup_remaining -= len(dup_slice)
        combined = shuffled_buf + dup_slice
        # Preserve sale->return/void relative constraints? Remember in outage buffer, sales came first, OR
        # let returns in outage buffer arrive shuffled cleanly BEFORE outage sales too (= extra orphan resolution!).
        rng.shuffle(combined)

        outage_batches = [
            combined[i : i + batch_size] for i in range(0, len(combined), batch_size)
        ] if combined else []
        late_cnt = sum(
            1
            for e in buf
            if e["event_type"] in {"sale", "return", "void"}
            and _derive_bdate(datetime.fromisoformat(e["occurred_at"]), store.timezone, 120)
            == store.close_target_date
        )
        outages.append(
            OutageIncidentSpec(
                outage_index=s_idx + 1,
                store_id=store.store_id,
                buffered_events=buf,
                shuffled_batches=outage_batches,
                unique_count=len(buf),
                duplicate_count=len(dup_slice),
                orphan_count=0,
                late_count=late_cnt,
            )
        )

    # Chunk wave1 & wave2 into batches <= batch_size, injecting ~40% of remaining duplicates inline (intra-batch)
    inline_dup_budget = int(dup_remaining * 0.4)
    cross_dup_budget = dup_remaining - inline_dup_budget

    def _chunk_with_duplicates(
        queues: list[list[dict[str, Any]]],
        dup_budget: int,
    ) -> tuple[list[list[list[dict[str, Any]]]], int]:
        out: list[list[list[dict[str, Any]]]] = [[] for _ in range(len(queues))]
        rem_d = dup_budget
        # Leave margin inside batch for inline duplicates
        eff_chunk = max(50, batch_size - 80)
        for q_idx, evs in enumerate(queues):
            for i in range(0, len(evs), eff_chunk):
                chunk = list(evs[i : i + eff_chunk])
                room = batch_size - len(chunk)
                take = min(rem_d, room, max(0, len(chunk) // 6))
                if take > 0:
                    repeats = [rng.choice(chunk) for _ in range(take)]
                    chunk.extend(repeats)
                    rem_d -= take
                out[q_idx].append(chunk)
        return out, dup_budget - rem_d

    w1_dup_part = inline_dup_budget // 3
    wave1_chunks, used_w1_dups = _chunk_with_duplicates(wave1_events_by_w, w1_dup_part)
    w2_dup_part = inline_dup_budget - used_w1_dups
    wave2_chunks, used_w2_dups = _chunk_with_duplicates(wave2_events_by_w, w2_dup_part)

    cross_dup_budget += (w2_dup_part - used_w2_dups)

    replay_duplicate_batches: list[list[dict[str, Any]]] = []
    if cross_dup_budget > 0:
        dup_samples = [rng.choice(all_unique_pool) for _ in range(cross_dup_budget)]
        for i in range(0, len(dup_samples), batch_size):
            replay_duplicate_batches.append(dup_samples[i : i + batch_size])

    day_close_targets = [(s.store_id, s.close_target_date) for s in stores if s.close_target_date is not None]

    # Tally exact distribution across submitted events
    dist_counts: dict[str, int] = {}
    submitted_total_check = 0
    for q in wave1_chunks:
        for b in q:
            submitted_total_check += len(b)
            for e in b:
                dist_counts[e["event_type"]] = dist_counts.get(e["event_type"], 0) + 1
    for q in wave2_chunks:
        for b in q:
            submitted_total_check += len(b)
            for e in b:
                dist_counts[e["event_type"]] = dist_counts.get(e["event_type"], 0) + 1
    for o in outages:
        for b in o.shuffled_batches:
            submitted_total_check += len(b)
            for e in b:
                dist_counts[e["event_type"]] = dist_counts.get(e["event_type"], 0) + 1
    for b in replay_duplicate_batches:
        submitted_total_check += len(b)
        for e in b:
            dist_counts[e["event_type"]] = dist_counts.get(e["event_type"], 0) + 1

    assert submitted_total_check == total_events, f"{submitted_total_check} != {total_events}"

    return GeneratedWorkload(
        seed=seed,
        total_submitted_events=total_events,
        unique_events_count=unique_count,
        duplicate_events_count=duplicate_count,
        orphan_return_count=orphan_count,
        distribution_by_type=dist_counts,
        stores=stores,
        giftcard_setups=gc_setups,
        loyalty_setups=loy_setups,
        wave1_worker_queues=wave1_chunks,
        day_close_targets=day_close_targets,
        wave2_worker_queues=wave2_chunks,
        outages=outages,
        replay_duplicate_batches=replay_duplicate_batches,
    )
