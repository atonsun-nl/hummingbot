"""
Honest TOUCH-fill maker-close model on recorded basis data.

The mid-fill maker-close model assumed exit-at-mid with guaranteed fill.
This removes that illusion: we post BOTH reduce-only close legs ONCE at entry,
at fixed prices set to realize a target net, and each leg fills ONLY when the
book actually trades through its post price:
  - close-SELL bitget (long exit) fills at first t' where m_bid(t') >= post
  - close-BUY  binance (short exit) fills at first t' where t_ask(t') <= post
(and mirrored for sell-side entries).

Entry model (consistent with analyze_basis): maker leg passive, taker hedge crosses.
Post prices: improve each leg by tau = (target + 2*maker_fee)/2 vs its entry, so a
full fill of both legs realizes exactly `target` net.

Metrics per synthetic entry (eligible spread): did BOTH legs fill within horizon
(position cleanly closed at target), time-to-close (the LATER fill), and the
ONE-LEGGED rate (only one filled = stuck directional = the hanging-hedge / requeue
death-spiral risk). Split FRESH vs FROZEN feeds.

Usage:
  python touch_fill.py --dir <parquet_dir> [--horizon 60] [--thresh 0.0022] [--target 0.0]
"""
import argparse
import glob
import os

import numpy as np
import pandas as pd

MAKER_FEE = 0.0002
FRESH_MAX_STALE = 3.0


def load(d):
    files = sorted(glob.glob(os.path.join(d, "*.parquet")))
    if not files:
        raise SystemExit(f"no parquet in {d}")
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    return df.sort_values(["pair", "ts"]).reset_index(drop=True)


def analyze_pair(g, thresh, horizon, target):
    g = g.reset_index(drop=True)
    ts = g.ts.values
    m_bid = g.m_bid.values; m_ask = g.m_ask.values
    t_bid = g.t_bid.values; t_ask = g.t_ask.values
    buy_sp = g.buy_spread.values; sell_sp = g.sell_spread.values
    best = g.best_spread.values
    m_st = g.m_stale_s.values; t_st = g.t_stale_s.values
    n = len(g)
    tau = (target + 2 * MAKER_FEE) / 2.0
    rows = []
    for i in range(n):
        if best[i] < thresh:
            continue
        side = "buy" if buy_sp[i] >= sell_sp[i] else "sell"
        if side == "buy":
            # long bitget @ m_bid0 -> close SELL bitget @ m_bid0*(1+tau); fills when m_bid >= post
            # short binance @ t_bid0 -> close BUY binance @ t_bid0*(1-tau); fills when t_ask <= post
            post_sell = m_bid[i] * (1 + tau)
            post_buy = t_bid[i] * (1 - tau)
        else:
            # short bitget @ m_ask0 -> close BUY bitget @ m_ask0*(1-tau); fills when m_ask <= post
            # long binance @ t_ask0 -> close SELL binance @ t_ask0*(1+tau); fills when t_bid >= post
            post_buy = m_ask[i] * (1 - tau)
            post_sell = t_ask[i] * (1 + tau)

        fill_a = None  # bitget leg
        fill_b = None  # binance leg
        j = i
        while j < n and ts[j] - ts[i] <= horizon:
            dt = ts[j] - ts[i]
            if side == "buy":
                if fill_a is None and m_bid[j] >= post_sell:
                    fill_a = dt
                if fill_b is None and t_ask[j] <= post_buy:
                    fill_b = dt
            else:
                if fill_a is None and m_ask[j] <= post_buy:
                    fill_a = dt
                if fill_b is None and t_bid[j] >= post_sell:
                    fill_b = dt
            if fill_a is not None and fill_b is not None:
                break
            j += 1

        both = fill_a is not None and fill_b is not None
        one = (fill_a is not None) ^ (fill_b is not None)
        rows.append({
            "pair": g.pair.iloc[0], "side": side,
            "both_filled": both,
            "time_to_close": max(fill_a, fill_b) if both else None,
            "one_legged": one,
            "frozen": (m_st[i] >= FRESH_MAX_STALE or t_st[i] >= FRESH_MAX_STALE),
        })
    return rows


def report(label, df, thresh, horizon, target):
    all_rows = []
    for _, g in df.groupby("pair"):
        all_rows += analyze_pair(g, thresh, horizon, target)
    r = pd.DataFrame(all_rows)
    print(f"\n{'='*80}\n  {label}  TOUCH-FILL maker close  target={target*100:.3f}%  "
          f"thresh={thresh*100:.3f}%  horizon={horizon:.0f}s\n{'='*80}")
    span_min = (df.ts.max() - df.ts.min()) / 60
    print(f"  data: {len(df)} rows, {df.pair.nunique()} pairs, {span_min:.1f} min")
    if r.empty:
        print("  NO eligible synthetic entries.")
        return
    for sub_label, sub in [("ALL entries", r),
                           ("FRESH (both feeds live)", r[~r.frozen]),
                           ("FROZEN (stale feed)", r[r.frozen])]:
        if sub.empty:
            print(f"\n  -- {sub_label}: none")
            continue
        both = sub.both_filled.mean()
        one = sub.one_legged.mean()
        ttc = sub.loc[sub.both_filled, "time_to_close"]
        print(f"\n  -- {sub_label}: {len(sub)} entries")
        print(f"     BOTH legs filled <= {horizon:.0f}s (clean close) : {both*100:5.1f}%")
        print(f"     ONE-legged (stuck directional / hanging)  : {one*100:5.1f}%")
        if len(ttc):
            print(f"     time-to-close (s)        : "
                  f"med={ttc.median():.0f}  p25={ttc.quantile(.25):.0f}  p75={ttc.quantile(.75):.0f}")
    print("\n  per-pair (ALL entries):")
    pp = r.groupby("pair").agg(
        entries=("both_filled", "size"),
        both_pct=("both_filled", "mean"),
        one_legged_pct=("one_legged", "mean"),
        med_ttc=("time_to_close", lambda s: s.dropna().median()),
        frozen_pct=("frozen", "mean"),
    )
    pp["both_pct"] = (pp["both_pct"] * 100).round(1)
    pp["one_legged_pct"] = (pp["one_legged_pct"] * 100).round(1)
    pp["frozen_pct"] = (pp["frozen_pct"] * 100).round(1)
    print(pp.sort_values("entries", ascending=False).to_string())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--horizon", type=float, default=60.0)
    ap.add_argument("--thresh", type=float, default=0.0022)
    ap.add_argument("--target", type=float, default=0.0, help="net profit target the post realizes")
    args = ap.parse_args()
    df = load(args.dir)
    report(os.path.basename(args.dir.rstrip("/\\")), df, args.thresh, args.horizon, args.target)


if __name__ == "__main__":
    main()
