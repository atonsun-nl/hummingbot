"""
Lead-lag GATE on the close-limit posting.

Dataset mexc_long: m_ = MEXC (maker, LAGGER), t_ = Binance (taker, LEADER).
A delta-neutral hedge profits from BASIS change, not absolute price. The maker
profit-limit (on MEXC) is adversely selected: it fills when MEXC co-moves with
Binance, so the Binance hedge gives back the gain (clean-close mean is NEGATIVE
in baseline).

Non-adverse fill = MEXC moves to the limit WITHOUT Binance moving, i.e. the
lead-lag CATCH-UP: Binance already moved over the last L seconds, MEXC lags, and
now MEXC drifts to Binance's new level while Binance sits still -> hedge doesn't
move -> non-adverse fill.

Gate signal at time j (lookback L seconds):
  t_lead = (t_mid[j] - t_mid[j-L]) / t_mid[j-L]      # leader move already done
  m_lag  = (m_mid[j] - m_mid[j-L]) / m_mid[j-L]      # lagger move so far
  gap    = t_lead - m_lag                            # how much MEXC still owes
  buy  close (MEXC SELL-limit, wants MEXC UP)   : require gap >= +eps
  sell close (MEXC BUY-limit,  wants MEXC DOWN) : require gap <= -eps

Only when the gate passes (AND held>=min_hold AND exec_net>=min_profit) do we post
the maker limit. Everything else is the baseline close (taker market on maker fill,
forced double-market at max_hold).

--gate {leadlag, anti, none}:  anti = opposite sign (falsification), none = baseline.
Reports CLEAN-close mean (did the limit stop firing adversely?) and full blend.
"""
import argparse
import glob
import os

import numpy as np
import pandas as pd

MAKER_FEE = 0.0002
TAKER_FEE = 0.0005
SLIP = 0.0005
CLOSE_COST = MAKER_FEE + TAKER_FEE + SLIP
FRESH_MAX_STALE = 3.0
MKT_COST = TAKER_FEE + SLIP
PASV_COST = MAKER_FEE


def load(d):
    files = sorted(glob.glob(os.path.join(d, "*.parquet")))
    if not files:
        raise SystemExit(f"no parquet in {d}")
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    return df.sort_values(["pair", "ts"]).reset_index(drop=True)


def leadlag_gap(ts, m_mid, t_mid, L):
    """gap[j] = t_lead - m_lag over a trailing window of L seconds."""
    n = len(ts)
    back = np.searchsorted(ts, ts - L, side="left")          # index L sec before j
    back = np.clip(back, 0, n - 1)
    valid = (ts - ts[back]) >= (L * 0.5)                      # need a real lookback
    t_lead = np.where(valid, (t_mid - t_mid[back]) / t_mid[back], 0.0)
    m_lag = np.where(valid, (m_mid - m_mid[back]) / m_mid[back], 0.0)
    gap = t_lead - m_lag
    gap[~valid] = np.nan                                      # can't gate yet
    return gap


def analyze_pair(g, gate, L, eps, thresh, max_hold, target, min_profit, min_hold):
    g = g.reset_index(drop=True)
    ts = g.ts.values
    m_bid = g.m_bid.values; m_ask = g.m_ask.values
    t_bid = g.t_bid.values; t_ask = g.t_ask.values
    m_mid = g.m_mid.values; t_mid = g.t_mid.values
    buy_sp = g.buy_spread.values; sell_sp = g.sell_spread.values
    best = g.best_spread.values
    m_st = g.m_stale_s.values; t_st = g.t_stale_s.values
    n = len(g)
    gap = leadlag_gap(ts, m_mid, t_mid, L) if gate != "none" else np.zeros(n)
    target_net = target + CLOSE_COST
    pair = g.pair.iloc[0]
    rows = []

    def gate_ok(side, j):
        if gate == "none":
            return True
        x = gap[j]
        if np.isnan(x):
            return False
        if gate == "leadlag":
            return (x >= eps) if side == "buy" else (x <= -eps)
        else:  # anti (falsification)
            return (x <= -eps) if side == "buy" else (x >= eps)

    for i in range(n):
        if best[i] < thresh:
            continue
        side = "buy" if buy_sp[i] >= sell_sp[i] else "sell"
        frozen = (m_st[i] >= FRESH_MAX_STALE or t_st[i] >= FRESH_MAX_STALE)
        m_entry = m_bid[i] if side == "buy" else m_ask[i]
        t_entry = t_bid[i] if side == "buy" else t_ask[i]

        triggered = False; post_m = None; passive = True
        close_k = None; maker_close_px = None; last_j = i; j = i
        while j < n and ts[j] - ts[i] <= max_hold:
            last_j = j
            held = ts[j] - ts[i]
            if side == "buy":
                pnl_taker = (t_entry - t_ask[j]) / t_entry
                pnl_maker_mkt = (m_bid[j] - m_entry) / m_entry
            else:
                pnl_taker = (t_bid[j] - t_entry) / t_entry
                pnl_maker_mkt = (m_entry - m_ask[j]) / m_entry
            exec_net = pnl_maker_mkt + pnl_taker

            if not triggered:
                if held >= min_hold and exec_net >= min_profit and gate_ok(side, j):
                    triggered = True
                    req = target_net - pnl_taker
                    if side == "buy":
                        post_m = m_entry * (1 + req)
                        passive = post_m > m_bid[j]
                        if not passive:
                            maker_close_px = m_bid[j]; close_k = j
                    else:
                        post_m = m_entry * (1 - req)
                        passive = post_m < m_ask[j]
                        if not passive:
                            maker_close_px = m_ask[j]; close_k = j
            if triggered and close_k is None:
                if side == "buy" and m_bid[j] >= post_m:
                    maker_close_px = post_m; close_k = j
                elif side == "sell" and m_ask[j] <= post_m:
                    maker_close_px = post_m; close_k = j
            if close_k is not None:
                break
            j += 1

        if close_k is not None:
            k = close_k
            if side == "buy":
                long_ret = (maker_close_px - m_entry) / m_entry
                short_ret = (t_entry - t_ask[k]) / t_entry
            else:
                short_ret = (m_entry - maker_close_px) / m_entry
                long_ret = (t_bid[k] - t_entry) / t_entry
            gross = long_ret + short_ret
            maker_close_cost = PASV_COST if passive else MKT_COST
            fees = (PASV_COST + MKT_COST) + (maker_close_cost + MKT_COST)
            rows.append({"pair": pair, "ts": float(ts[i]), "side": side, "frozen": frozen,
                         "clean": True, "forced": False,
                         "realized": gross - fees, "ttc": ts[k] - ts[i]})
        else:
            k = last_j
            if side == "buy":
                long_ret = (m_bid[k] - m_entry) / m_entry
                short_ret = (t_entry - t_ask[k]) / t_entry
            else:
                short_ret = (m_entry - m_ask[k]) / m_entry
                long_ret = (t_bid[k] - t_entry) / t_entry
            gross = long_ret + short_ret
            fees = (PASV_COST + MKT_COST) + (MKT_COST + MKT_COST)
            rows.append({"pair": pair, "ts": float(ts[i]), "side": side, "frozen": frozen,
                         "clean": False, "forced": True,
                         "realized": gross - fees, "ttc": ts[k] - ts[i]})
    return rows


def run(df, gate, L, eps, thresh, max_hold, target, min_profit, min_hold, fresh=False):
    rows = []
    for _, g in df.groupby("pair"):
        rows += analyze_pair(g, gate, L, eps, thresh, max_hold, target, min_profit, min_hold)
    r = pd.DataFrame(rows)
    if fresh:
        r = r[~r.frozen]
    if r.empty:
        return None
    clean = r[r.clean]
    return dict(
        n=len(r), blend=r.realized.mean() * 100,
        clean_pct=100 * r.clean.mean(),
        clean_mean=(clean.realized.mean() * 100) if len(clean) else float("nan"),
        forced_pct=100 * r.forced.mean(),
        forced_mean=(r.loc[r.forced, "realized"].mean() * 100) if r.forced.any() else float("nan"),
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--thresh", type=float, default=0.0022)
    ap.add_argument("--target", type=float, default=0.001)
    ap.add_argument("--min-profit", type=float, default=0.0, dest="min_profit")
    ap.add_argument("--min-hold", type=float, default=0.0, dest="min_hold")
    ap.add_argument("--max-hold", type=float, default=60.0, dest="max_hold")
    ap.add_argument("--fresh-only", action="store_true", dest="fresh_only")
    args = ap.parse_args()
    df = load(args.dir)
    span = (df.ts.max() - df.ts.min()) / 60
    print(f"data: {len(df)} rows, {df.pair.nunique()} pairs, {span:.1f} min | "
          f"thresh={args.thresh*100:.3f}% target={args.target*100:.3f}% "
          f"max_hold={args.max_hold:.0f}s fresh={args.fresh_only}")

    base = run(df, "none", 0, 0, args.thresh, args.max_hold, args.target,
               args.min_profit, args.min_hold, args.fresh_only)
    print(f"\n  KEY METRIC = clean_mean (did the limit stop firing ADVERSELY?)\n")
    hdr = f"  {'config':30s} {'N':>5} {'blend%':>8} {'clean%':>7} {'clean_mean':>11} {'forced%':>7} {'forced_mean':>11}"
    print(hdr)
    print(f"  {'BASELINE (no gate)':30s} {base['n']:5d} {base['blend']:+8.4f} "
          f"{base['clean_pct']:6.1f}% {base['clean_mean']:+10.4f}% {base['forced_pct']:6.1f}% {base['forced_mean']:+10.4f}%")
    print()
    for L in (2, 3, 5, 10):
        for eps in (0.0, 0.0005, 0.0010):
            for gate in ("leadlag", "anti"):
                res = run(df, gate, L, eps, args.thresh, args.max_hold, args.target,
                          args.min_profit, args.min_hold, args.fresh_only)
                if res is None:
                    print(f"  {gate+f' L={L} eps={eps*100:.2f}%':30s}  (no triggers)")
                    continue
                tag = f"{gate} L={L} eps={eps*100:.2f}%"
                print(f"  {tag:30s} {res['n']:5d} {res['blend']:+8.4f} "
                      f"{res['clean_pct']:6.1f}% {res['clean_mean']:+10.4f}% "
                      f"{res['forced_pct']:6.1f}% {res['forced_mean']:+10.4f}%")
        print()


if __name__ == "__main__":
    main()
