from copy import deepcopy
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from prometheus.event_desk import handover as h

NOW = datetime(2026, 10, 13, 15, tzinfo=timezone.utc)
MONDAY = datetime(2026, 10, 19, 15, tzinfo=timezone.utc)


def stock(con=1, symbol="DTLA.US", qty=10):
    return dict(
        con_id=con,
        symbol=symbol,
        instrument_id=symbol,
        asset_class="STK",
        quantity=qty,
        right="",
        expiry="",
        multiplier=1,
        underlying_id=None,
    )


def put():
    return dict(
        con_id=3,
        symbol="SPY put",
        instrument_id="SPY_261016_738P.US",
        asset_class="OPT",
        quantity=-5,
        right="P",
        expiry="20261016",
        multiplier=100,
        underlying_id="SPY.US",
    )


def snapshot(*positions):
    return dict(account="DU_TEST", positions=list(positions), open_orders=[], net_liquidation_value=500000)


@pytest.fixture
def io(monkeypatch):
    saved = []
    monkeypatch.setattr(h, "save", lambda store, key, payload, now: saved.append(deepcopy(payload)))
    store = Mock()
    store.query.return_value = []
    session = Mock()
    session.order_states.return_value = {}
    session.regular_session.return_value = True
    session.close_legacy.return_value = "SUBMITTED"
    return store, session, saved


def test_manifest_excludes_event_fills_and_checks_mixed_ownership():
    s = snapshot(stock(), put(), stock(4, "ON.US", 6))
    m = h.manifest(s, {"ON.US": 6}, NOW)
    assert len(m["targets"]) == 2
    with pytest.raises(ValueError, match="Mixed"):
        h.manifest(s, {"ON.US": 5}, NOW)


def test_write_ahead_intent_and_restart_do_not_duplicate(io):
    store, session, saved = io
    s = snapshot(stock(), put())
    m = h.manifest(s, {}, NOW)
    h.advance(store, session, m, s, {}, NOW)
    assert any(x["targets"][0]["orders"][0]["status"] == "INTENT" for x in saved if x["targets"][0]["orders"])
    session.close_legacy.assert_called_once()
    h.advance(store, session, m, s, {}, NOW)
    session.close_legacy.assert_called_once()
    assert m["state"] == "TRANSITION"


def test_submission_exception_remains_fenced(io):
    store, session, saved = io
    s = snapshot(stock())
    m = h.manifest(s, {}, NOW)
    session.close_legacy.side_effect = TimeoutError()
    with pytest.raises(TimeoutError):
        h.advance(store, session, m, s, {}, NOW)
    h.advance(store, session, saved[-1], s, {}, NOW)
    session.close_legacy.assert_called_once()
    assert saved[-1]["state"] == "REVIEW"


def test_option_not_sold_or_declared_resolved_on_expiry_day(io):
    store, session, _ = io
    m = h.manifest(snapshot(put()), {}, NOW)
    h.advance(store, session, m, snapshot(put()), {}, NOW)
    session.close_legacy.assert_not_called()
    h.advance(store, session, m, snapshot(), {}, NOW.replace(day=16))
    assert m["state"] == "TRANSITION"
    h.advance(store, session, m, snapshot(), {}, MONDAY)
    assert m["state"] == "ACTIVE"
    assert h.account_policy(m, 500000).max_gross == 250000


def test_assignment_shares_closed_before_activation(io):
    store, session, _ = io
    m = h.manifest(snapshot(put()), {}, NOW)
    h.advance(store, session, m, snapshot(stock(5, "SPY.US", 500)), {}, MONDAY)
    session.close_legacy.assert_called_once()
    target = m["targets"][1]
    assert target["assignment"] and target["orders"][0]["quantity"] == 500
    assert m["state"] == "TRANSITION"
    session.order_states.return_value = {target["orders"][0]["ref"]: "FILLED"}
    h.advance(store, session, m, snapshot(), {}, MONDAY)
    assert m["state"] == "ACTIVE"


def test_partial_assignment_then_later_assignment_is_bounded(io):
    store, session, _ = io
    m = h.manifest(snapshot(put()), {}, NOW)
    h.advance(store, session, m, snapshot(put(), stock(5, "SPY.US", 200)), {}, NOW)
    t = m["targets"][1]
    session.order_states.return_value = {t["orders"][0]["ref"]: "FILLED"}
    store.query.return_value = [{"quantity": 200}]
    h.advance(store, session, m, snapshot(stock(5, "SPY.US", 300)), {}, MONDAY)
    assert session.close_legacy.call_count == 2
    assert t["orders"][-1]["quantity"] == 300


def test_unowned_or_changed_account_blocks_entries_and_sells(io):
    store, session, _ = io
    m = h.manifest(snapshot(stock()), {}, NOW)
    h.advance(store, session, m, snapshot(stock(), stock(9, "UNKNOWN.US")), {}, NOW)
    assert m["state"] == "REVIEW"
    session.close_legacy.assert_not_called()
    with pytest.raises(ValueError, match="account"):
        h.advance(store, session, m, {**snapshot(), "account": "DU_OTHER"}, {}, NOW)


def test_market_closed_waits(io):
    store, session, _ = io
    session.regular_session.return_value = False
    s = snapshot(stock())
    m = h.manifest(s, {}, NOW)
    h.advance(store, session, m, s, {}, NOW)
    session.close_legacy.assert_not_called()
    assert m["targets"][0]["status"] == "WAITING_FOR_MARKET"


def test_missing_event_holdings_block_handover(io):
    store, session, _ = io
    m = h.manifest(snapshot(put()), {}, NOW)
    h.advance(store, session, m, snapshot(), {"ON.US": 6}, MONDAY)
    assert m["state"] == "REVIEW"


def test_cancelled_partial_close_only_sells_remainder(io):
    store, session, _ = io
    m = h.manifest(snapshot(stock()), {}, NOW)
    h.advance(store, session, m, snapshot(stock()), {}, NOW)
    t = m["targets"][0]
    session.order_states.return_value = {t["orders"][0]["ref"]: "CANCELLED"}
    store.query.return_value = [{"quantity": 4}]
    h.advance(store, session, m, snapshot(stock(qty=6)), {}, NOW)
    assert t["orders"][-1]["quantity"] == 6


def test_activation_preserves_risk_proportions_and_drawdown_anchor():
    p = h.account_policy({"state": "ACTIVE", "activation_nlv": 500000}, 600000)
    assert p.risk_per_trade == 1200
    assert p.drawdown_limit == 25000
    with pytest.raises(ValueError):
        h.account_policy({"state": "ACTIVE", "activation_nlv": 500000}, float("nan"))


@pytest.mark.parametrize(
    "state,allowed,equity", [("TRANSITION", False, 50000), ("ACTIVE", True, 500000), ("REVIEW", False, 500000)]
)
def test_runner_handover_gates_entries_but_retains_exit_processing(monkeypatch, state, allowed, equity):
    from unittest.mock import MagicMock

    from apatheon.core import market_state

    from prometheus.event_desk import runner

    db = MagicMock()
    db.get_runtime_connection.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value.fetchone.return_value = (
        True,
    )
    transition = {"state": state, "reason": "test"}
    if state != "TRANSITION":
        transition["activation_nlv"] = 500000
    store = Mock()
    store.ingest.return_value = {}
    monkeypatch.setattr(runner, "Store", lambda db: store)
    monkeypatch.setattr(runner, "current_graph", lambda: None)
    monkeypatch.setattr(
        h, "load", lambda _, key: transition if key == "handover" else {"net_liquidation_value": 500000}
    )
    monkeypatch.setattr(h, "capture", lambda *args: ({"net_liquidation_value": 500000}, {}, transition))
    monkeypatch.setattr(h, "advance", lambda *args: transition)
    monkeypatch.setattr(market_state, "get_market_state", lambda *args: market_state.MarketState.SESSION)
    process = Mock(return_value={})
    monkeypatch.setattr(runner, "process", process)
    monkeypatch.setenv("PROMETHEUS_EVENT_PAPER_ENABLED", "1")
    result = runner.run_tick(db, now=NOW, session_factory=MagicMock())
    assert process.call_count == 1
    assert process.call_args.kwargs["allow_entries"] is allowed
    assert result["policy"]["book_usd"] == equity
    # Closed markets must retain the account sizing equity on the overview.
    monkeypatch.setattr(market_state, "get_market_state", lambda *args: market_state.MarketState.HOLIDAY)
    result = runner.run_tick(db, now=NOW, session_factory=MagicMock())
    assert result["policy"]["book_usd"] == equity
