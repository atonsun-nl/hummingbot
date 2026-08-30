"""
Analyze basis_recorder parquet -> answer the HFT exit question.

For every recorded sample where best_spread >= THRESH (a "synthetic entry"),
reconstruct the forward TAKER-unwind executable PnL over the next HORIZON
seconds, and measure:
  - time_to_profit : seconds until exec_net first >= MIN_PROFIT (else never)
  - converged      : did it reach MIN_PROFIT within HORIZON?
  - exec_net0      : executable net the instant we enter (usually negative)
  - max_exec_net   : best exit available within HORIZON
  - frozen entry   : was either feed stale at entry (no convergence possible)?

We separate FRESH entries (both feeds moving) from FROZEN ones, because a
frozen feed produces a phantom spread that can never converge.

Usage:
  python analyze_basis.py --dir <parquet_dir> [--horizon 60] [--thresh 0.0022]
"""
import argparse
import glob
import os

import numpy as np
import pandas as pd

MAKER_FEE = 0.0002
TAKER_FEE = 0.0005
SLIPPAGE = 0.0005
TAKER_CLOSE_FEE = 2 * TAKER_FEE + SLIPPAGE   # taker close, both legs (cross spread)
MAKER_CLOSE_FEE = 2 * MAKER_FEE              # maker close, both legs (exit at mid)
FRESH_MAX_STALE = 3.0                        # both feeds updated within 3s = "fresh"

# Consistent ENTRY model for BOTH close modes (maker leg passive, taker hedge crosses):
#   buy : long bitget @ m_bid0 (maker passive), short binance @ t_bid0 (taker cross)
#   sell: short bitget @ m_ask0 (maker passive), long  binance @ t_ask0 (taker cross)
# Only the CLOSE differs:
#   taker close -> cross spread (sell@bid / buy@ask) + taker fee
#   maker close -> exit at mid (passive, adverse-selection-fair) + maker fee


def load(d):
    files = sorted(glob.glob(os.path.join(d, "*.parquet")))
    if not files:
        raise SystemExit(f"no parquet in {d}")
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    return df.sort_values(["pair", "ts"]).reset_index(drop=True)


def exec_net_forward(side, close, e, n):
    """Executable unwind net at a later time. e/n = entry/now price dicts.

    close: 'taker' (cross spread) or 'maker' (exit at mid).
    Entry model: maker leg passive, taker hedge crosses (see header).
    """
    if side == "buy":   # long bitget @ m_bid0, short binance @ t_bid0
        long_entry, short_entry = e["m_bid"], e["t_bid"]
        if close == "taker":
            long_exit, short_exit = n["m_bid"], n["t_ask"]   # sell@bid, buy@ask
            fee = TAKER_CLOSE_FEE
        else:
            long_exit, short_exit = n["m_mid"], n["t_mid"]   # passive @ mid
            fee = MAKER_CLOSE_FEE
        long_ret = (long_exit - long_entry) / long_entry
        short_ret = (short_entry - short_exit) / short_entry
    else:               # short bitget @ m_ask0, long binance @ t_ask0
        short_entry, long_entry = e["m_ask"], e["t_ask"]
        if close == "taker":
            short_exit, long_exit = n["m_ask"], n["t_bid"]   # buy@ask, sell@bid
            fee = TAKER_CLOSE_FEE
        else:
            short_exit, long_exit = n["m_mid"], n["t_mid"]   # passive @ mid
            fee = MAKER_CLOSE_FEE
        short_ret = (short_entry - short_exit) / short_entry
        long_ret = (long_exit - long_entry) / long_entry
    return long_ret + short_ret - fee


def analyze_pair(g, thresh, horizon, min_profit, close):
    g = g.reset_index(drop=True)
    ts = g.ts.values
    m_bid = g.m_bid.values; m_ask = g.m_ask.values; m_mid = g.m_mid.values
    t_bid = g.t_bid.values; t_ask = g.t_ask.values; t_mid = g.t_mid.values
    buy_sp = g.buy_spread.values; sell_sp = g.sell_spread.values
    best = g.best_spread.values
    m_st = g.m_stale_s.values; t_st = g.t_stale_s.values
    n = len(g)
    rows = []
    for i in range(n):
        if best[i] < thresh:
            continue
        side = "buy" if buy_sp[i] >= sell_sp[i] else "sell"
        e = {"m_bid": m_bid[i], "m_ask": m_ask[i], "m_mid": m_mid[i],
             "t_bid": t_bid[i], "t_ask": t_ask[i], "t_mid": t_mid[i]}
        ttp = None
        max_net = -1e9
        net0 = None
        j = i
        while j < n and ts[j] - ts[i] <= horizon:
            nw = {"m_bid": m_bid[j], "m_ask": m_ask[j], "m_mid": m_mid[j],
                  "t_bid": t_bid[j], "t_ask": t_ask[j], "t_mid": t_mid[j]}
            net = exec_net_forward(side, close, e, nw)
            if j == i:
                net0 = net
            if net > max_net:
                max_net = net
            if ttp is None and net >= min_profit:
                ttp = ts[j] - ts[i]
            j += 1
        rows.append({
            "pair": g.pair.iloc[0], "side": side,
            "entry_spread": best[i], "exec_net0": net0,
            "time_to_profit": ttp, "converged": ttp is not None,
            "max_exec_net": max_net,
            "frozen": (m_st[i] >= FRESH_MAX_STALE or t_st[i] >= FRESH_MAX_STALE),
        })
    return rows


def report(label, df, thresh, horizon, min_profit, close):
    all_rows = []
    for _, g in df.groupby("pair"):
        all_rows += analyze_pair(g, thresh, horizon, min_profit, close)
    r = pd.DataFrame(all_rows)
    cfee = TAKER_CLOSE_FEE if close == "taker" else MAKER_CLOSE_FEE
    print(f"\n{'='*78}\n  {label}  CLOSE={close.upper()}  thresh={thresh*100:.3f}%  "
          f"horizon={horizon:.0f}s  min_profit={min_profit*100:.3f}%  "
          f"close_fee={cfee*100:.3f}%\n{'='*78}")
    span_min = (df.ts.max() - df.ts.min()) / 60
    print(f"  data: {len(df)} rows, {df.pair.nunique()} pairs, {span_min:.1f} min")
    if r.empty:
        print("  NO eligible synthetic entries (no sample reached the threshold).")
        return
    for sub_label, sub in [("ALL entries", r),
                           ("FRESH (both feeds live)", r[~r.frozen]),
                           ("FROZEN (stale feed)", r[r.frozen])]:
        if sub.empty:
            print(f"\n  -- {sub_label}: none")
            continue
        conv = sub.converged.mean()
        ttp = sub.loc[sub.converged, "time_to_profit"]
        print(f"\n  -- {sub_label}: {len(sub)} entries")
        print(f"     converged within {horizon:.0f}s : {conv*100:5.1f}%")
        if len(ttp):
            print(f"     time_to_profit (s)      : "
                  f"med={ttp.median():.0f}  p25={ttp.quantile(.25):.0f}  p75={ttp.quantile(.75):.0f}")
        print(f"     exec_net0 (enter now)   : mean={sub.exec_net0.mean()*100:+.3f}%  "
              f"max_within_H mean={sub.max_exec_net.mean()*100:+.3f}%")
    print("\n  per-pair (ALL entries):")
    pp = r.groupby("pair").agg(
        entries=("converged", "size"),
        conv_pct=("converged", "mean"),
        med_ttp=("time_to_profit", lambda s: s.dropna().median()),
        net0=("exec_net0", "mean"),
        maxnet=("max_exec_net", "mean"),
        frozen_pct=("frozen", "mean"),
    )
    pp["conv_pct"] = (pp["conv_pct"] * 100).round(1)
    pp["frozen_pct"] = (pp["frozen_pct"] * 100).round(1)
    pp["net0"] = (pp["net0"] * 100).round(3)
    pp["maxnet"] = (pp["maxnet"] * 100).round(3)
    print(pp.sort_values("entries", ascending=False).to_string())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--horizon", type=float, default=60.0)
    ap.add_argument("--thresh", type=float, default=0.0022)
    ap.add_argument("--min-profit", type=float, default=0.0, dest="min_profit")
    ap.add_argument("--close", choices=["taker", "maker"], default="taker")
    args = ap.parse_args()
    df = load(args.dir)
    report(os.path.basename(args.dir.rstrip("/\\")), df,
           args.thresh, args.horizon, args.min_profit, args.close)


if __name__ == "__main__":
    main()
