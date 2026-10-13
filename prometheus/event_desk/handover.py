"""One-time, broker-confirmed retirement of the previous paper mandate.

The manifest is explicitly armed from broker truth. Never sweep arbitrary future
holdings, infer a cancellation, retry an ambiguous submission, or touch options.
The caller holds the event desk's PostgreSQL lock and IBKR exclusivity token.
"""

from __future__ import annotations

import math
from dataclasses import replace
from datetime import datetime, timezone

from psycopg2.extras import Json

from .model import Policy, stable_id


def load(store, key):
    rows = store.query("SELECT payload FROM event_desk_account WHERE key=%s", (key,))
    return rows[0]["payload"] if rows else None


def save(store, key, payload, now):
    store.query(
        """INSERT INTO event_desk_account VALUES(%s,%s,%s)
        ON CONFLICT(key) DO UPDATE SET updated_at=EXCLUDED.updated_at,payload=EXCLUDED.payload""",
        (key, now, Json(payload)),
        True,
    )


def account_policy(transition, nlv):
    base = Policy()
    if not transition or not transition.get("activation_nlv"):
        return base
    if not math.isfinite(nlv) or nlv <= 0:
        raise ValueError("A positive broker NLV is required for account sizing")
    # Preserve the experiment's risk proportions, without resetting its drawdown history.
    return replace(
        base,
        book_usd=nlv,
        max_gross=nlv * 0.5,
        max_position=nlv * 0.1,
        max_event=nlv * 0.2,
        risk_per_trade=nlv * 0.002,
        drawdown_limit=min(nlv, transition["activation_nlv"]) * 0.05,
    )


def event_quantities(store):
    rows = store.query("""SELECT o.instrument_id,
        sum(CASE WHEN o.side='BUY' THEN f.quantity ELSE -f.quantity END) AS quantity
        FROM fills f JOIN orders o USING(order_id)
        WHERE o.portfolio_id='EVENT_PAPER' AND o.mode='PAPER' AND f.mode='PAPER'
        GROUP BY o.instrument_id""")
    return {r["instrument_id"]: float(r["quantity"]) for r in rows if abs(float(r["quantity"])) > 1e-6}


def manifest(snapshot, owned, now):
    if snapshot["open_orders"]:
        raise ValueError("Resolve open broker orders before arming handover")
    targets = []
    for p in snapshot["positions"]:
        if p["instrument_id"] in owned:
            if abs(p["quantity"] - owned[p["instrument_id"]]) > 1e-6:
                raise ValueError("Mixed event and legacy ownership requires review")
            continue
        if p["asset_class"] not in ("STK", "OPT") or p["quantity"] <= 0 and p["asset_class"] == "STK":
            raise ValueError("Unsupported legacy holding; explicit review required")
        if p["asset_class"] == "OPT" and (p["right"] != "P" or p["quantity"] >= 0):
            raise ValueError("Only short puts can be held through this handover")
        target = {**p, "initial_quantity": p["quantity"], "orders": [], "status": "WAITING"}
        if p["asset_class"] == "OPT":
            if p["underlying_id"] in owned:
                raise ValueError("Assignment underlying overlaps event ownership")
            target["assignment_limit"] = abs(p["quantity"]) * p["multiplier"]
        targets.append(target)
    return {
        "state": "TRANSITION",
        "armed_at": now.isoformat(),
        "account": snapshot["account"],
        "targets": targets,
        "reason": "Retiring legacy holdings; waiting for option settlement",
    }


def advance(store, session, transition, snapshot, owned, now, *, execute=True):
    if snapshot["account"] != transition["account"]:
        raise ValueError("Handover account does not match connected paper account")
    positions = {p["con_id"]: p for p in snapshot["positions"]}
    known = {t["con_id"] for t in transition["targets"]}
    underliers = {t["underlying_id"] for t in transition["targets"] if t["asset_class"] == "OPT"}
    issues = []
    observed = {p["instrument_id"]: p["quantity"] for p in snapshot["positions"]}
    for instrument, quantity in owned.items():
        if abs(observed.get(instrument, 0) - quantity) > 1e-6:
            issues.append(f"Event ledger disagrees with broker: {instrument}")
    # Assignment shares are an explicitly bounded part of the original manifest.
    for p in snapshot["positions"]:
        if p["con_id"] in known:
            continue
        if p["instrument_id"] in owned and abs(p["quantity"] - owned[p["instrument_id"]]) < 1e-6:
            continue
        if not transition.get("activated_at") and p["asset_class"] == "STK" and p["instrument_id"] in underliers:
            limit = sum(
                t.get("assignment_limit", 0)
                for t in transition["targets"]
                if t.get("underlying_id") == p["instrument_id"]
            )
            # Existing assignment targets consume that allowance, including shares already sold.
            used = sum(
                t["initial_quantity"]
                for t in transition["targets"]
                if t.get("assignment") and t["instrument_id"] == p["instrument_id"]
            )
            if 0 < p["quantity"] <= limit - used:
                transition["targets"].append(
                    {**p, "initial_quantity": limit - used, "assignment": True, "orders": [], "status": "WAITING"}
                )
                known.add(p["con_id"])
                save(store, "handover", transition, now)
                continue
        issues.append(f"Unowned broker holding: {p['symbol']}")
    states = session.order_states()
    known_refs = {o["ref"] for t in transition["targets"] for o in t["orders"]}
    for order in snapshot["open_orders"]:
        if order["ref"] not in known_refs and not order["ref"].startswith("EV_"):
            issues.append("Unowned open broker order")
    waiting = False
    for t in transition["targets"]:
        p = positions.get(t["con_id"])
        qty = p["quantity"] if p else 0
        t["remaining_quantity"] = qty
        if t["asset_class"] == "OPT":
            # Wait until a subsequent regular session: expiry disappearance alone is
            # not evidence that the resulting assignment stock has settled.
            settled = now.date() > datetime.strptime(t["expiry"][:8], "%Y%m%d").date()
            t["status"] = "RESOLVED" if qty == 0 and settled else "WAITING_FOR_EXPIRY"
            waiting |= t["status"] != "RESOLVED"
            if qty and (qty < t["initial_quantity"] or qty > 0):
                issues.append(f"Option quantity changed unexpectedly: {t['symbol']}")
            continue
        orders = t["orders"]
        for order in orders:
            status = states.get(order["ref"])
            # Reconciliation can recover executions after a process/gateway restart,
            # when the completed order no longer appears in today's broker query.
            recorded = store.query(
                "SELECT status FROM orders WHERE order_id=%s AND portfolio_id='HANDOVER_PAPER' AND mode='PAPER'",
                (order["ref"],),
            )
            if not status and recorded and recorded[0].get("status") == "FILLED":
                status = "FILLED"
            if status:
                order["status"] = status
        pending = [o for o in orders if o["status"] not in ("FILLED", "CANCELLED", "REJECTED")]
        if pending:
            t["status"] = "ORDER_PENDING"
            waiting = True
            # Persisted-before-submit intent with no broker trace must never be retried.
            if any(o["status"] == "INTENT" for o in pending):
                issues.append(f"Unconfirmed close intent: {t['symbol']}")
            continue
        if qty == 0:
            t["status"] = "CLOSED"
            continue
        waiting = True
        sold_rows = store.query(
            """SELECT coalesce(sum(quantity),0) AS quantity FROM fills
            WHERE mode='PAPER' AND order_id=ANY(%s)""",
            ([o["ref"] for o in orders],),
        )
        sold = float(sold_rows[0]["quantity"]) if sold_rows else 0
        if qty < 0 or qty + sold > t["initial_quantity"] + 1e-6 or t["instrument_id"] in owned:
            issues.append(f"Legacy quantity/ownership changed: {t['symbol']}")
            t["status"] = "REVIEW"
            continue
        if orders and orders[-1]["status"] == "FILLED" and not t.get("assignment"):
            issues.append(f"Filled close disagrees with holdings: {t['symbol']}")
            continue
        if sold + 1e-6 < sum(o["quantity"] for o in orders if o["status"] == "FILLED"):
            issues.append(f"Close executions missing from ledger: {t['symbol']}")
            continue
        if any(o["status"] == "REJECTED" for o in orders) or len(orders) >= 5:
            issues.append(f"Close needs review: {t['symbol']}")
            continue
        if any(o["con_id"] == t["con_id"] for o in snapshot["open_orders"]):
            issues.append(f"Another open order exists for {t['symbol']}")
            continue
        if issues or not execute:
            t["status"] = "WAITING"
            continue
        if not session.regular_session(t["con_id"], now):
            t["status"] = "WAITING_FOR_MARKET"
            continue
        ref = "HT_" + stable_id(transition["armed_at"], t["con_id"], len(orders))
        order = {"ref": ref, "quantity": qty, "status": "INTENT", "at": now.isoformat()}
        orders.append(order)
        # Write-ahead intent: any exception after this point leaves an explicit
        # unresolved order and prevents a duplicate submission on restart.
        save(store, "handover", transition, now)
        order["status"] = session.close_legacy(store.db, t, qty, ref)
        t["status"] = "ORDER_PENDING"
        save(store, "handover", transition, now)
    if issues:
        transition.update(state="REVIEW", reason="; ".join(issues))
    elif waiting:
        transition.update(
            state="TRANSITION", reason="Closing legacy holdings and waiting for put expiry / assignment settlement"
        )
    else:
        transition.setdefault("activation_nlv", snapshot["net_liquidation_value"])
        transition.setdefault("activated_at", now.isoformat())
        transition.update(
            state="ACTIVE", reason="Event strategy controls the paper account; legacy holdings are cleared"
        )
    transition["checked_at"] = now.isoformat()
    save(store, "handover", transition, now)
    return transition


def capture(store, session, now):
    snapshot = session.account_snapshot()
    owned = event_quantities(store)
    transition = load(store, "handover")
    legacy_ids = {t["con_id"] for t in transition["targets"]} if transition else set()
    for p in snapshot["positions"]:
        p["owner"] = (
            "Legacy handover"
            if p["con_id"] in legacy_ids
            else ("Event strategy" if p["instrument_id"] in owned else "Unowned / review")
        )
    save(store, "snapshot", snapshot, now)
    return snapshot, owned, transition


def arm(db, session, now=None):
    """Explicit operational action; no orders placed. Idempotent, fenced with ticks."""
    from .storage import Store

    now = now or datetime.now(timezone.utc)
    store = Store(db)
    with db.get_runtime_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_xact_lock(710109)")
            if not cur.fetchone()[0]:
                raise RuntimeError("Event tick is active; retry arming later")
            if load(store, "handover"):
                raise RuntimeError("Handover already armed")
            session.reconcile(db)
            snapshot = session.account_snapshot()
            result = manifest(snapshot, event_quantities(store), now)
            save(store, "handover", result, now)
        conn.commit()
    return result
