import { useQuery } from "@tanstack/react-query";
import { api } from "../api/client";
import { Badge, Empty, Heading, Metric, money, num, Panel, QueryState, date, age } from "./ui";
export type Handover = {
  state: string; reason: string; checked_at?: string; activated_at?: string;
  targets: { con_id: number; symbol: string; status: string; expiry: string; remaining_quantity?: number }[];
};
type AccountData = {
  handover: Handover | null;
  snapshot: {
    mode: string; observed_at: string; net_liquidation_value: number; total_cash: number;
    positions: { con_id: number; symbol: string; owner: string; quantity: number;
      avg_cost: number; market_value: number | null; unrealized_pnl: number | null }[];
  } | null;
};
export default function Account() {
  const q = useQuery({ queryKey: ["workspace", "account"],
    queryFn: () => api.get<AccountData>("/event-desk/account"), refetchInterval: 30000 });
  const a = q.data?.snapshot;
  const h = q.data?.handover;
  const stale = a && Date.now() - new Date(a.observed_at).getTime() > 5 * 60000;
  return <>
    <Heading title="Broker account" kicker="Prometheus / Account"
      subtitle="The paper account controlled by Prometheus, refreshed by the trading loop during US market hours."
      refresh={() => void q.refetch()} busy={q.isFetching} />
    <QueryState query={q} />
    {h && <Panel title="Strategy handover" action={<Badge tone={h.state === "ACTIVE" ? "good" : h.state === "REVIEW" ? "bad" : "warn"}>{h.state}</Badge>}>
      <div className="panel-body"><p>{h.reason}</p>
        <p className="small muted">New entries pause until legacy holdings and assignment shares are cleared. Existing event trades retain their exits. Once active, sizing follows account equity; unused capital stays in cash.</p>
        <div className="table-wrap"><table><thead><tr><th>Legacy holding</th><th>Remaining</th><th>Status</th></tr></thead>
          <tbody>{h.targets.map(t => <tr key={t.con_id}><td>{t.symbol}</td><td>{num(t.remaining_quantity)}</td><td>{t.status.replace(/_/g, " ")}</td></tr>)}</tbody></table></div>
      </div>
    </Panel>}
    {a ? <>
      <div className="notice"><p>Broker observed: <strong>{date(a.observed_at)}</strong> ({Math.round(age(a.observed_at))} min ago).
        {stale ? " Snapshot is older than five minutes; prices and holdings may have changed. Updates resume with the trading loop." : " Updated automatically by the trading loop."}
        {" "}Refresh reloads the latest observation. Event-trade results are tracked separately from total account returns.</p></div>
      <div className="metrics">
        <Metric label="Account equity / NLV" value={money(a.net_liquidation_value)} note="Whole paper account" />
        <Metric label="Cash" value={money(a.total_cash)} note="Cash may also secure the legacy put" />
        <Metric label="Holdings" value={num(a.positions.length)} note="Broker-confirmed positions" />
        <Metric label="Account control" value={h?.state === "ACTIVE" ? "Event strategy" : "Transition"} note="IBKR paper" />
      </div>
      <Panel title="Broker holdings" action={<Badge tone={stale ? "warn" : "good"}>{stale ? "Older snapshot" : "Recent snapshot"}</Badge>}>
        {a.positions.length ? <div className="table-wrap"><table><thead><tr><th>Instrument</th><th>Managed by</th><th>Quantity</th><th>Market value</th><th>Unrealized P&L</th></tr></thead><tbody>
          {a.positions.map(p => <tr key={p.con_id}><td className="cell-title">{p.symbol}</td><td>{p.owner}</td><td className="mono">{num(p.quantity)}</td><td className="mono">{money(p.market_value)}</td><td className={`mono ${(p.unrealized_pnl ?? 0) < 0 ? "negative" : "positive"}`}>{money(p.unrealized_pnl)}</td></tr>)}
        </tbody></table></div> : <Empty title="Account is in cash">No open broker holdings.</Empty>}
      </Panel>
    </> : !q.isLoading && <Empty title="Waiting for a broker observation">The trading loop records account equity and holdings during market hours.</Empty>}
  </>;
}
