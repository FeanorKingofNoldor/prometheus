from __future__ import annotations

import math
from types import SimpleNamespace

from .model import Quote


class PaperSession:
    def __init__(self):
        from prometheus.execution.ibkr_client_impl import IbkrClientImpl
        from prometheus.execution.ibkr_config import IbkrMode, create_connection_config

        config = create_connection_config(IbkrMode.PAPER, client_id=18)
        if config.port != 4002 or not str(config.account_id).startswith("DU"):
            raise RuntimeError("Event desk requires an IBKR paper account on port 4002")
        self.client = IbkrClientImpl(config)
        self.client._max_reconnect_attempts = 0

    def __enter__(self):
        try:
            self.client.connect()
            accounts = self.client.ib.managedAccounts()
            if self.client._config.account_id not in accounts or any(not a.startswith("DU") for a in accounts):
                raise RuntimeError("Connected account is not the configured paper account")
            self.client.ib.RequestTimeout = 20
            return self
        except Exception:
            self.client.disconnect()
            raise

    def __exit__(self, *args):
        self.client.disconnect()

    def quotes(self, instruments):
        ib = self.client.ib
        ib.reqMarketDataType(3)
        subscriptions = {}
        try:
            for instrument in instruments:
                try:
                    contract = self.client._create_contract(instrument)
                    qualified = ib.qualifyContracts(contract)
                    if not qualified:
                        continue
                    subscriptions[instrument] = (qualified[0], ib.reqMktData(qualified[0], "236", False, False))
                except Exception:
                    continue
            ib.sleep(3)
            result = {}
            for instrument, (contract, t) in subscriptions.items():
                if t.time is None:
                    continue
                shortable = float(t.shortableShares or 0)
                if not math.isfinite(shortable):
                    shortable = 0
                result[instrument] = Quote(float(t.bid), float(t.ask), t.time, int(t.marketDataType), shortable)
            return result
        finally:
            for contract, t in subscriptions.values():
                ib.cancelMktData(contract)

    def reconcile(self, db):
        from prometheus.execution.fill_reconciliation import reconcile_fills

        proxy = SimpleNamespace(ib=self.client.ib, disconnect=lambda: None)
        result = reconcile_fills(db, mode="paper", expire_stale=False, client_factory=lambda mode: proxy)
        if result["errors"]:
            raise RuntimeError("Paper fill reconciliation failed: " + str(result["errors"]))
        self.client.ib.sleep(0.5)
        with db.get_runtime_connection() as conn:
            with conn.cursor() as cur:
                for fill in self.client.ib.fills():
                    report = fill.commissionReport
                    commission = float(report.commission) if report else float("nan")
                    if math.isfinite(commission) and 0 <= commission <= 100:
                        cur.execute(
                            """UPDATE fills f SET commission=%s FROM orders o
                            WHERE f.order_id=o.order_id AND f.fill_id=%s
                              AND o.portfolio_id='EVENT_PAPER' AND o.mode='PAPER' AND f.mode='PAPER'""",
                            (commission, fill.execution.execId),
                        )
            conn.commit()

    def order_states(self):
        ib = self.client.ib
        trades = list(ib.reqAllOpenOrders()) + list(ib.reqCompletedOrders(apiOnly=False)) + list(ib.trades())
        result = {}
        for t in trades:
            if t.order.orderRef:
                raw = t.orderStatus.status
                # A cancelled partial fill is terminal, even with remaining > 0.
                result[t.order.orderRef] = (
                    "CANCELLED"
                    if raw in ("Cancelled", "ApiCancelled")
                    else "REJECTED"
                    if raw == "Inactive"
                    else self.client._map_order_status(t).value
                )
        return result

    def submit(self, order):
        self.client.submit_order(order)
        self.client.ib.sleep(3)
        return self.client.get_order_status(order.order_id)

    def positions(self):
        positions = self.client.ib.reqPositions()
        return {
            self.client._contract_to_instrument_id(p.contract): SimpleNamespace(quantity=float(p.position))
            for p in positions
            if p.account == self.client._config.account_id
        }

    def account_snapshot(self):
        from datetime import datetime, timezone

        ib = self.client.ib
        account = self.client._config.account_id
        raw = [p for p in ib.reqPositions() if p.account == account and abs(p.position) > 1e-6]
        ib.sleep(0.2)
        values = {
            v.tag: float(v.value)
            for v in ib.accountSummary(account)
            if v.tag in ("NetLiquidation", "TotalCashValue") and v.currency == "USD"
        }
        nlv = values.get("NetLiquidation", float("nan"))
        if not math.isfinite(nlv) or nlv <= 0:
            raise RuntimeError("Broker account valuation unavailable")
        marks = {p.contract.conId: p for p in ib.portfolio(account)}
        positions = []
        for p in raw:
            c = p.contract
            mark = marks.get(c.conId)
            positions.append(
                {
                    "con_id": c.conId,
                    "symbol": c.localSymbol or c.symbol,
                    "instrument_id": self.client._contract_to_instrument_id(c),
                    "asset_class": c.secType,
                    "exchange": c.exchange,
                    "currency": c.currency,
                    "quantity": float(p.position),
                    "avg_cost": float(p.avgCost),
                    "market_value": float(mark.marketValue) if mark else None,
                    "unrealized_pnl": float(mark.unrealizedPNL) if mark else None,
                    "expiry": c.lastTradeDateOrContractMonth,
                    "right": c.right,
                    "strike": c.strike,
                    "multiplier": float(c.multiplier or 1),
                    "underlying_id": c.symbol + ".US" if c.secType == "OPT" else None,
                }
            )
        orders = [
            {
                "con_id": t.contract.conId,
                "ref": t.order.orderRef,
                "status": t.orderStatus.status,
                "quantity": t.order.totalQuantity,
            }
            for t in ib.reqAllOpenOrders()
            if t.order.account == account and not t.isDone()
        ]
        return {
            "account": account,
            "mode": "PAPER",
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "net_liquidation_value": nlv,
            "total_cash": values.get("TotalCashValue"),
            "positions": positions,
            "open_orders": orders,
        }

    def regular_session(self, con_id, now):
        from prometheus.execution.ib_compat import Contract

        details = self.client.ib.reqContractDetails(Contract(conId=con_id))
        return bool(details and any(s.start <= now < s.end for s in details[0].liquidSessions()))

    def close_legacy(self, db, target, quantity, ref):
        from prometheus.execution.broker_interface import Order, OrderSide, OrderType
        from prometheus.execution.ib_compat import Contract, MarketOrder
        from prometheus.execution.storage import record_orders, update_order_statuses

        ib = self.client.ib
        # Use the exact broker contract, never a guessed ticker/exchange mapping.
        matches = [
            p
            for p in ib.reqPositions()
            if p.account == self.client._config.account_id and p.contract.conId == target["con_id"]
        ]
        if len(matches) != 1 or matches[0].position != quantity or quantity <= 0:
            raise RuntimeError("Broker quantity changed before legacy close")
        if any(t.contract.conId == target["con_id"] and not t.isDone() for t in ib.reqAllOpenOrders()):
            raise RuntimeError("An open broker order already touches this legacy holding")
        details = ib.reqContractDetails(Contract(conId=target["con_id"]))
        if not details or details[0].contract.secType != "STK":
            raise RuntimeError("Handover can only sell verified stock/ETF contracts")
        contract = details[0].contract
        order = Order(
            ref,
            target["instrument_id"],
            OrderSide.SELL,
            OrderType.MARKET,
            quantity,
            metadata={"handover": True, "con_id": target["con_id"]},
        )
        record_orders(db, portfolio_id="HANDOVER_PAPER", orders=[order], mode="PAPER")
        trade = ib.placeOrder(
            contract,
            MarketOrder(
                "SELL", quantity, account=self.client._config.account_id, orderRef=ref, tif="DAY", outsideRth=False
            ),
        )
        ib.sleep(2)
        status = self.client._map_order_status(trade)
        update_order_statuses(db, statuses={ref: status})
        self.reconcile(db)
        return status.value
