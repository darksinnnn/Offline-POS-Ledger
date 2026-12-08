"""Independent in-memory reference ledger oracle (STRICTLY zero imports from app.*).

Implements documented PRD rules independently from application domain, service,
and SQL projection code so bugs in app.* cannot mask themselves in the oracle.
"""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo


def _parse_utc_dt(value: str | datetime) -> datetime:
    if isinstance(value, str):
        dt = datetime.fromisoformat(value)
    else:
        dt = value
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_utc(dt: datetime) -> str:
    return _parse_utc_dt(dt).isoformat().replace("+00:00", "Z")


def derive_business_date_independent(
    occurred_at: str | datetime,
    tz_name: str,
    cutoff_minute: int = 120,
) -> date:
    """Derive local economic business date from UTC occurred_at, IANA timezone, and 02:00 cutoff."""
    utc_dt = _parse_utc_dt(occurred_at)
    local_dt = utc_dt.astimezone(ZoneInfo(tz_name))
    local_minutes = local_dt.hour * 60 + local_dt.minute
    if local_minutes < cutoff_minute:
        return local_dt.date() - timedelta(days=1)
    return local_dt.date()


def canonical_event_hash_independent(ev: dict[str, Any]) -> str:
    """Deterministic SHA-256 canonical digest of an event envelope + payload."""
    canonical = {
        "event_id": str(ev["event_id"]).lower(),
        "event_type": ev["event_type"],
        "store_id": ev.get("store_id"),
        "terminal_id": ev.get("terminal_id"),
        "occurred_at": _format_utc(ev["occurred_at"]),
        "payload": ev["payload"],
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(raw).hexdigest()


@dataclass
class OracleStoreDayTotal:
    store_id: str
    business_date: date
    gross_sales_minor: int = 0
    returns_minor: int = 0
    voids_minor: int = 0
    adjustments_minor: int = 0
    net_total_minor: int = 0
    is_closed: bool = False


@dataclass
class OracleSale:
    sale_id: str
    store_id: str
    original_amount_minor: int
    accepted_returns_minor: int = 0
    is_voided: bool = False


@dataclass
class OracleGiftCard:
    card_id: str
    current_balance_minor: int
    max_exposure_minor: int
    max_store_allowance_minor: int
    overspent_ever: bool = False

    @property
    def status(self) -> str:
        return "OVERSPENT" if self.current_balance_minor < 0 else "ACTIVE"

    @property
    def overspend_minor(self) -> int:
        return -self.current_balance_minor if self.current_balance_minor < 0 else 0


@dataclass
class OracleGiftCardLease:
    lease_id: str
    card_id: str
    store_id: str
    terminal_id: str
    original_allowance_minor: int
    remaining_allowance_minor: int
    issued_at: datetime
    expires_at: datetime
    reconciliation_deadline: datetime
    status: str = "ACTIVE"
    seen_seqs: set[int] = field(default_factory=set)


@dataclass
class OracleLoyaltyAccount:
    account_id: str
    opening_balance_points: int = 0
    has_opening_balance: bool = False
    earned_by_store: dict[str, int] = field(default_factory=dict)
    burned_by_store: dict[str, int] = field(default_factory=dict)

    @property
    def total_earned_points(self) -> int:
        return sum(self.earned_by_store.values())

    @property
    def total_burned_points(self) -> int:
        return sum(self.burned_by_store.values())

    @property
    def current_balance_points(self) -> int:
        return self.opening_balance_points + self.total_earned_points - self.total_burned_points

    @property
    def status(self) -> str:
        return "NEGATIVE_BALANCE" if self.current_balance_points < 0 else "ACTIVE"

    @property
    def debt_points(self) -> int:
        return -self.current_balance_points if self.current_balance_points < 0 else 0


class IndependentLedgerOracle:
    """Reference state machine computing expected outcomes, balances, totals, and SHA-256."""

    def __init__(self, stores_meta: dict[str, tuple[str, int]]) -> None:
        # store_id -> (timezone, cutoff_minute)
        self.stores_meta = dict(stores_meta)
        self.seen_events: dict[str, tuple[str, str]] = {}  # event_id -> (hash, status)

        self.totals: dict[tuple[str, date], OracleStoreDayTotal] = {}
        self.closed_days: set[tuple[str, date]] = set()
        self.sales: dict[str, OracleSale] = {}
        self.seen_return_ids: set[str] = set()
        self.seen_void_ids: set[str] = set()
        self.pending_by_sale: dict[str, list[dict[str, Any]]] = defaultdict(list)

        self.giftcards: dict[str, OracleGiftCard] = {}
        self.leases: dict[str, OracleGiftCardLease] = {}
        self.loyalty: dict[str, OracleLoyaltyAccount] = {}

        # Counters matching submitted attempt tallies
        self.submitted_attempts: int = 0
        self.accepted_count: int = 0
        self.duplicate_count: int = 0
        self.rejected_count: int = 0
        self.pending_count: int = 0
        self.flagged_count: int = 0

    def _ensure_total(self, store_id: str, bdate: date) -> OracleStoreDayTotal:
        key = (store_id, bdate)
        row = self.totals.get(key)
        if row is None:
            row = OracleStoreDayTotal(
                store_id=store_id,
                business_date=bdate,
                is_closed=(key in self.closed_days),
            )
            self.totals[key] = row
        return row

    def _post_effect(
        self,
        store_id: str,
        econ_date: date,
        category: str,
        magnitude_minor: int,
    ) -> None:
        if (store_id, econ_date) not in self.closed_days:
            row = self._ensure_total(store_id, econ_date)
            if category == "SALE":
                row.gross_sales_minor += magnitude_minor
                row.net_total_minor += magnitude_minor
            elif category == "RETURN":
                row.returns_minor += magnitude_minor
                row.net_total_minor -= magnitude_minor
            elif category == "VOID":
                row.voids_minor += magnitude_minor
                row.net_total_minor -= magnitude_minor
        else:
            cand = econ_date + timedelta(days=1)
            while (store_id, cand) in self.closed_days:
                cand += timedelta(days=1)
            row = self._ensure_total(store_id, cand)
            signed = magnitude_minor if category == "SALE" else -magnitude_minor
            row.adjustments_minor += signed
            row.net_total_minor += signed

    def apply_day_close(self, store_id: str, bdate: date) -> None:
        self.closed_days.add((store_id, bdate))
        row = self._ensure_total(store_id, bdate)
        row.is_closed = True

    def apply_giftcard_load(
        self,
        *,
        card_id: str,
        amount_minor: int,
        max_exposure_minor: int | None = None,
        max_store_allowance_minor: int | None = None,
    ) -> None:
        gc = self.giftcards.get(card_id)
        if gc is None:
            assert max_exposure_minor is not None and max_store_allowance_minor is not None
            self.giftcards[card_id] = OracleGiftCard(
                card_id=card_id,
                current_balance_minor=amount_minor,
                max_exposure_minor=max_exposure_minor,
                max_store_allowance_minor=max_store_allowance_minor,
            )
        else:
            gc.current_balance_minor += amount_minor

    def apply_giftcard_lease(
        self,
        *,
        lease_id: str,
        card_id: str,
        store_id: str,
        terminal_id: str,
        allowance_minor: int,
        issued_at: datetime,
        expires_at: datetime,
    ) -> None:
        dl = _parse_utc_dt(expires_at) + timedelta(hours=48)
        self.leases[lease_id] = OracleGiftCardLease(
            lease_id=lease_id,
            card_id=card_id,
            store_id=store_id,
            terminal_id=terminal_id,
            original_allowance_minor=allowance_minor,
            remaining_allowance_minor=allowance_minor,
            issued_at=_parse_utc_dt(issued_at),
            expires_at=_parse_utc_dt(expires_at),
            reconciliation_deadline=dl,
        )

    def apply_loyalty_opening_balance(self, *, account_id: str, points: int) -> None:
        acc = self.loyalty.get(account_id)
        if acc is None:
            acc = OracleLoyaltyAccount(account_id=account_id)
            self.loyalty[account_id] = acc
        if not acc.has_opening_balance:
            acc.opening_balance_points = points
            acc.has_opening_balance = True

    def apply_loyalty_online_burn(self, *, account_id: str, points: int, store_id: str | None) -> bool:
        acc = self.loyalty.get(account_id)
        if acc is None or acc.current_balance_points < 0 or points > acc.current_balance_points:
            return False
        sk = store_id or "__ONLINE__"
        acc.burned_by_store[sk] = acc.burned_by_store.get(sk, 0) + points
        return True

    def _apply_return_against_sale(self, sale: OracleSale, ev: dict[str, Any]) -> str:
        pl = ev["payload"]
        ret_id = pl["return_id"]
        amt = int(pl["amount_minor"])
        if ret_id in self.seen_return_ids:
            return "REJECTED"
        if sale.is_voided or (sale.accepted_returns_minor + amt > sale.original_amount_minor):
            return "REJECTED"
        self.seen_return_ids.add(ret_id)
        sale.accepted_returns_minor += amt
        tz_name, cutoff = self.stores_meta[ev["store_id"]]
        econ = derive_business_date_independent(ev["occurred_at"], tz_name, cutoff)
        self._post_effect(ev["store_id"], econ, "RETURN", amt)
        return "ACCEPTED"

    def _apply_void_against_sale(self, sale: OracleSale, ev: dict[str, Any]) -> str:
        pl = ev["payload"]
        void_id = pl["void_id"]
        if void_id in self.seen_void_ids:
            return "REJECTED"
        if ev["store_id"] != sale.store_id or sale.is_voided or sale.accepted_returns_minor > 0:
            return "REJECTED"
        self.seen_void_ids.add(void_id)
        sale.is_voided = True
        tz_name, cutoff = self.stores_meta[ev["store_id"]]
        econ = derive_business_date_independent(ev["occurred_at"], tz_name, cutoff)
        self._post_effect(ev["store_id"], econ, "VOID", sale.original_amount_minor)
        return "ACCEPTED"

    def apply_batch_event(
        self,
        ev: dict[str, Any],
        *,
        decision_at: datetime | None = None,
    ) -> str:
        """Process one submitted batch event attempt; return status string."""
        self.submitted_attempts += 1
        eid = str(ev["event_id"]).lower()
        ev_hash = canonical_event_hash_independent(ev)

        prev = self.seen_events.get(eid)
        if prev is not None:
            prev_hash, prev_status = prev
            if prev_hash != ev_hash:
                raise ValueError(f"Conflicting payload hash for event_id {eid}")
            self.duplicate_count += 1
            return "DUPLICATE"

        etype = ev["event_type"]
        sid = ev["store_id"]
        tz_name, cutoff = self.stores_meta[sid]
        occ = _parse_utc_dt(ev["occurred_at"])
        eff_dec = _parse_utc_dt(decision_at) if decision_at is not None else occ

        # Intake 48h window guard
        if (occ - eff_dec > timedelta(seconds=60)) or (
            etype != "giftcard_redeem" and eff_dec - occ > timedelta(hours=48)
        ):
            self.seen_events[eid] = (ev_hash, "REJECTED")
            self.rejected_count += 1
            return "REJECTED"

        # Match app.services.event_ingestion due 02:00 auto-closes for non-rejected new items
        if decision_at is not None:
            econ_ev = derive_business_date_independent(occ, tz_name, cutoff)
            latest_due = derive_business_date_independent(eff_dec, tz_name, cutoff) - timedelta(days=1)
            cursor = econ_ev
            while cursor <= latest_due:
                self.apply_day_close(sid, cursor)
                cursor += timedelta(days=1)

        pl = ev["payload"]
        if etype == "sale":
            sale_id = pl["sale_id"]
            if sale_id in self.sales:
                self.seen_events[eid] = (ev_hash, "REJECTED")
                self.rejected_count += 1
                return "REJECTED"
            sale = OracleSale(
                sale_id=sale_id,
                store_id=sid,
                original_amount_minor=int(pl["amount_minor"]),
            )
            self.sales[sale_id] = sale
            econ = derive_business_date_independent(occ, tz_name, cutoff)
            self._post_effect(sid, econ, "SALE", sale.original_amount_minor)
            self.seen_events[eid] = (ev_hash, "ACCEPTED")
            self.accepted_count += 1

            # Resolve parked orphans: pending voids take precedence over pending returns
            parked = self.pending_by_sale.pop(sale_id, [])
            p_voids = [p for p in parked if p["event_type"] == "void"]
            p_rets = [p for p in parked if p["event_type"] == "return"]
            for pv in p_voids:
                res = self._apply_void_against_sale(sale, pv)
                self.seen_events[str(pv["event_id"]).lower()] = (
                    canonical_event_hash_independent(pv),
                    res,
                )
                self.pending_count -= 1
                if res == "ACCEPTED":
                    self.accepted_count += 1
                else:
                    self.rejected_count += 1
            for pr in p_rets:
                res = self._apply_return_against_sale(sale, pr)
                self.seen_events[str(pr["event_id"]).lower()] = (
                    canonical_event_hash_independent(pr),
                    res,
                )
                self.pending_count -= 1
                if res == "ACCEPTED":
                    self.accepted_count += 1
                else:
                    self.rejected_count += 1
            return "ACCEPTED"

        if etype == "return":
            ret_id = pl["return_id"]
            if ret_id in self.seen_return_ids:
                self.seen_events[eid] = (ev_hash, "REJECTED")
                self.rejected_count += 1
                return "REJECTED"
            sale = self.sales.get(pl["original_sale_id"])
            if sale is None:
                self.pending_by_sale[pl["original_sale_id"]].append(ev)
                self.seen_events[eid] = (ev_hash, "PENDING_REFERENCE")
                self.pending_count += 1
                return "PENDING_REFERENCE"
            res = self._apply_return_against_sale(sale, ev)
            self.seen_events[eid] = (ev_hash, res)
            if res == "ACCEPTED":
                self.accepted_count += 1
            else:
                self.rejected_count += 1
            return res

        if etype == "void":
            void_id = pl["void_id"]
            if void_id in self.seen_void_ids:
                self.seen_events[eid] = (ev_hash, "REJECTED")
                self.rejected_count += 1
                return "REJECTED"
            sale = self.sales.get(pl["target_sale_id"])
            if sale is None:
                self.pending_by_sale[pl["target_sale_id"]].append(ev)
                self.seen_events[eid] = (ev_hash, "PENDING_REFERENCE")
                self.pending_count += 1
                return "PENDING_REFERENCE"
            res = self._apply_void_against_sale(sale, ev)
            self.seen_events[eid] = (ev_hash, res)
            if res == "ACCEPTED":
                self.accepted_count += 1
            else:
                self.rejected_count += 1
            return res

        if etype == "giftcard_redeem":
            cid = pl["card_id"]
            lid = pl["lease_id"]
            lseq = int(pl["lease_seq"])
            amt = int(pl["amount_minor"])
            gc = self.giftcards.get(cid)
            lease = self.leases.get(lid)
            if (
                gc is None
                or lease is None
                or lease.card_id != cid
                or lease.store_id != sid
                or lease.terminal_id != ev["terminal_id"]
                or lease.status == "RELEASED"
                or lseq in lease.seen_seqs
            ):
                self.seen_events[eid] = (ev_hash, "REJECTED")
                self.rejected_count += 1
                return "REJECTED"
            lease.seen_seqs.add(lseq)
            if (
                occ < lease.issued_at
                or occ >= lease.expires_at
                or eff_dec > lease.reconciliation_deadline
                or amt <= 0
                or amt > lease.remaining_allowance_minor
            ):
                self.seen_events[eid] = (ev_hash, "REJECTED")
                self.rejected_count += 1
                return "REJECTED"
            lease.remaining_allowance_minor -= amt
            gc.current_balance_minor -= amt
            if gc.current_balance_minor < 0:
                gc.overspent_ever = True
                self.flagged_count += 1
            self.seen_events[eid] = (ev_hash, "ACCEPTED")
            self.accepted_count += 1
            return "ACCEPTED"

        if etype in ("loyalty_earn", "loyalty_burn"):
            aid = pl["account_id"]
            pts = int(pl["points"])
            acc = self.loyalty.get(aid)
            if acc is None:
                acc = OracleLoyaltyAccount(account_id=aid)
                self.loyalty[aid] = acc
            if etype == "loyalty_earn":
                acc.earned_by_store[sid] = acc.earned_by_store.get(sid, 0) + pts
            else:
                acc.burned_by_store[sid] = acc.burned_by_store.get(sid, 0) + pts
                if acc.current_balance_points < 0:
                    self.flagged_count += 1
            self.seen_events[eid] = (ev_hash, "ACCEPTED")
            self.accepted_count += 1
            return "ACCEPTED"

        raise ValueError(f"Unsupported batch event type: {etype}")

    def compute_totals_sha256(self) -> str:
        """Compute canonical store_day_totals SHA-256 independently per PRD §3.9."""
        rows = sorted(
            self.totals.values(),
            key=lambda r: (r.store_id.encode("utf-8"), r.business_date),
        )
        if not rows:
            return hashlib.sha256(b"").hexdigest()
        lines = []
        for r in rows:
            doc = {
                "adjustments_minor": int(r.adjustments_minor),
                "business_date": r.business_date.isoformat(),
                "gross_sales_minor": int(r.gross_sales_minor),
                "is_closed": bool(r.is_closed),
                "net_total_minor": int(r.net_total_minor),
                "returns_minor": int(r.returns_minor),
                "store_id": str(r.store_id),
                "voids_minor": int(r.voids_minor),
            }
            lines.append(
                json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
            )
        return hashlib.sha256(("\n".join(lines) + "\n").encode("utf-8")).hexdigest()
