"""
Sequential-close simulator -- the EXACT mechanism of the new hedge_manager.

Earlier models were two extremes:
  - analyze_basis --close maker : both legs exit at MID, guaranteed fill (too rosy)
  - touch_fill                  : both legs posted PASSIVE reduce-only (too harsh,
                                  and not what the strategy does)

The real strategy (hedge_manager.close_hedges_by_executable_pnl) is ASYMMETRIC and
SEQUENTIAL, so we model it literally and price the one-legged "chase" from the book
instead of assuming -0.20%:

  1. On an eligible entry, post the MAKER leg as a passive LIMIT close at
     post = entry*(1 +/- tau), tau = target + close_cost  (taker leg stays open).
  2. Walk forward 1s/step up to max_hold:
       - if the maker book trades THROUGH post -> maker passive fill at t_m, then
         IMMEDIATELY market-close the taker leg at the taker book (cross + taker fee).
         => CLEAN close. Realized = actual maker-fill + actual taker-market unwind.
       - else keep waiting.
  3. If the maker never fills by max_hold -> FORCED close: market-close BOTH legs
     at the current book (taker fee + crossing on both). This is the bounded,
     expensive tail that replaces the indefinite one-legged hang.

Realized PnL is computed from the ACTUAL fill/market prices at each event, net of
entry + close fees (passive vs market priced per leg). No assumed chase cost.

Entry model (consistent with analyze_basis / touch_fill):
  buy : long maker @ m_bid0 (passive),  short taker @ t_bid0 (taker cross)
  sell: short maker @ m_ask0 (passive), long  taker @ t_ask0 (taker cross)

Usage:
  python sequential_close_sim.py --dir <parquet_dir> [--target 0.001] [--max-hold 60]
                                 [--thresh 0.0022]
"""
import argparse
import glob
import os

import numpy as np
import pandas as pd

MAKER_FEE = 0.0002              # passive leg fee
TAKER_FEE = 0.0005             # aggressive leg fee
SLIP = 0.0005                  # market-cross slippage buffer
CLOSE_COST = MAKER_FEE + TAKER_FEE + SLIP   # strategy's close_cost (sets tau)
FRESH_MAX_STALE = 3.0

MKT_COST = TAKER_FEE + SLIP    # cost of a market (aggressive) leg
PASV_COST = MAKER_FEE          # cost of a passive leg


def load(d):
    files = sorted(glob.glob(os.path.join(d, "*.parquet")))
    if not files:
        raise SystemExit(f"no parquet in {d}")
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    return df.sort_values(["pair", "ts"]).reset_index(drop=True)


def analyze_pair(g, thresh, max_hold, target, min_profit, min_hold):
    """Faithful to hedge_manager: trigger when executable_net (both market) >= min_profit,
    then post the MAKER leg at required_maker_pnl = (target+close_cost) - pnl_taker. If that
    post is already marketable -> immediate market fill (taker fee); else rest (maker fee)
    until the maker book reaches it. Taker leg always market-closes when the maker fills.
    Never fills by max_hold -> forced double-market close."""
    g = g.reset_index(drop=True)
    ts = g.ts.values
    m_bid = g.m_bid.values; m_ask = g.m_ask.values
    t_bid = g.t_bid.values; t_ask = g.t_ask.values
    buy_sp = g.buy_spread.values; sell_sp = g.sell_spread.values
    best = g.best_spread.values
    m_st = g.m_stale_s.values; t_st = g.t_stale_s.values
    n = len(g)
    target_net = target + CLOSE_COST
    rows = []
    for i in range(n):
        if best[i] < thresh:
            continue
        side = "buy" if buy_sp[i] >= sell_sp[i] else "sell"
        frozen = (m_st[i] >= FRESH_MAX_STALE or t_st[i] >= FRESH_MAX_STALE)
        m_entry = m_bid[i] if side == "buy" else m_ask[i]
        t_entry = t_bid[i] if side == "buy" else t_ask[i]

        triggered = False
        post_m = None
        passive = True              # maker fill earns maker fee (rested) vs taker (marketable)
        close_k = None
        maker_close_px = None
        last_j = i
        j = i
        while j < n and ts[j] - ts[i] <= max_hold:
            last_j = j
            held = ts[j] - ts[i]
            # executable_net if we MARKET-closed both legs right now (strategy's trigger)
            if side == "buy":
                pnl_taker = (t_entry - t_ask[j]) / t_entry
                pnl_maker_mkt = (m_bid[j] - m_entry) / m_entry
            else:
                pnl_taker = (t_bid[j] - t_entry) / t_entry
                pnl_maker_mkt = (m_entry - m_ask[j]) / m_entry
            exec_net = pnl_maker_mkt + pnl_taker

            if not triggered:
                if held >= min_hold and exec_net >= min_profit:
                    triggered = True
                    req = target_net - pnl_taker          # required maker pnl for the post
                    if side == "buy":
                        post_m = m_entry * (1 + req)
                        passive = post_m > m_bid[j]        # rests above bid -> passive
                        if not passive:                    # marketable -> fill now at bid
                            maker_close_px = m_bid[j]; close_k = j
                    else:
                        post_m = m_entry * (1 - req)
                        passive = post_m < m_ask[j]
                        if not passive:
                            maker_close_px = m_ask[j]; close_k = j
            if triggered and close_k is None:
                # waiting for the rested maker limit to be reached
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
            rows.append({"pair": g.pair.iloc[0], "ts": float(ts[i]), "side": side, "frozen": frozen,
                         "clean": True, "forced": False, "passive": passive,
                         "realized": gross - fees, "ttc": ts[k] - ts[i]})
        else:
            # FORCED: market-close BOTH at last available book
            k = last_j
            if side == "buy":
                long_ret = (m_bid[k] - m_entry) / m_entry
                short_ret = (t_entry - t_ask[k]) / t_entry
            else:
                short_ret = (m_entry - m_ask[k]) / m_entry
                long_ret = (t_bid[k] - t_entry) / t_entry
            gross = long_ret + short_ret
            fees = (PASV_COST + MKT_COST) + (MKT_COST + MKT_COST)
            rows.append({"pair": g.pair.iloc[0], "ts": float(ts[i]), "side": side, "frozen": frozen,
                         "clean": False, "forced": True, "passive": False,
                         "realized": gross - fees, "ttc": ts[k] - ts[i]})
    return rows


def report(label, df, thresh, max_hold, target, min_profit, min_hold,
           fresh_only=False, min_clean=0.0, split_frac=0.5, min_train=10):
    all_rows = []
    for _, g in df.groupby("pair"):
        all_rows += analyze_pair(g, thresh, max_hold, target, min_profit, min_hold)
    r = pd.DataFrame(all_rows)
    filt = []
    if fresh_only:
        filt.append("FRESH-only (live staleness gate, causal)")
    if min_clean > 0:
        filt.append(f"min-clean>={min_clean*100:.0f}% selected OOS on first {split_frac*100:.0f}%")
    print(f"\n{'='*82}\n  {label}  SEQUENTIAL CLOSE (maker-LIMIT -> taker-MARKET, forced both-MKT)"
          f"\n  target={target*100:.3f}%  tau={ (target+CLOSE_COST)*100:.3f}%  "
          f"thresh={thresh*100:.3f}%  max_hold={max_hold:.0f}s"
          f"{('  FILTER: ' + ' + '.join(filt)) if filt else ''}\n{'='*82}")
    span = (df.ts.max() - df.ts.min()) / 60
    print(f"  data: {len(df)} rows, {df.pair.nunique()} pairs, {span:.1f} min")
    if r.empty:
        print("  NO eligible entries.")
        return

    # --- causal FRESH gate: skip entries whose feed is stale right now ----------
    if fresh_only:
        before = len(r)
        r = r[~r.frozen].reset_index(drop=True)
        print(f"  FRESH gate: kept {len(r)}/{before} entries "
              f"({100*len(r)/max(before,1):.0f}%)")
        if r.empty:
            print("  nothing left after FRESH gate.")
            return

    # --- out-of-sample per-pair clean-rate selection ---------------------------
    if min_clean > 0:
        t0, t1 = r.ts.min(), r.ts.max()
        split_t = t0 + split_frac * (t1 - t0)
        train = r[r.ts < split_t]
        test = r[r.ts >= split_t]
        sel = []
        for pair, gtr in train.groupby("pair"):
            if len(gtr) >= min_train and gtr.clean.mean() >= min_clean:
                sel.append(pair)
        kept = test[test.pair.isin(sel)].reset_index(drop=True)
        print(f"  OOS split @ {split_frac*100:.0f}%: train={len(train)} test={len(test)} | "
              f"pairs passing clean>={min_clean*100:.0f}% (>= {min_train} train): "
              f"{len(sel)}/{train.pair.nunique()}  {sorted(sel)}")
        print(f"  evaluating TEST half on selected pairs: {len(kept)} entries")
        r = kept
        if r.empty:
            print("  nothing left after OOS selection.")
            return
    for sub_label, sub in [("ALL entries", r),
                           ("FRESH (both feeds live)", r[~r.frozen]),
                           ("FROZEN (stale feed)", r[r.frozen])]:
        if sub.empty:
            print(f"\n  -- {sub_label}: none")
            continue
        clean = sub.clean.mean()
        forced = sub.forced.mean()
        passive = (sub.clean & sub.passive).mean()
        marketable = (sub.clean & ~sub.passive).mean()
        mean_real = sub.realized.mean()
        clean_real = sub.loc[sub.clean, "realized"]
        forced_real = sub.loc[sub.forced, "realized"]
        print(f"\n  -- {sub_label}: {len(sub)} entries")
        c_txt = f"  mean realized {clean_real.mean()*100:+.3f}%" if len(clean_real) else ""
        f_txt = f"  mean realized {forced_real.mean()*100:+.3f}%" if len(forced_real) else ""
        print(f"     CLEAN close                  : {clean*100:5.1f}%{c_txt}")
        print(f"        of which maker-passive    : {passive*100:5.1f}%   maker-marketable: {marketable*100:5.1f}%")
        print(f"     FORCED (double market close) : {forced*100:5.1f}%{f_txt}")
        print(f"     >>> BLENDED mean realized    : {mean_real*100:+.3f}%  per round-trip "
              f"(median {sub.realized.median()*100:+.3f}%)")
        if len(clean_real):
            print(f"         clean time-to-close med  : {sub.loc[sub.clean,'ttc'].median():.0f}s")
    print("\n  per-pair (ALL entries):")
    pp = r.groupby("pair").agg(
        entries=("realized", "size"),
        clean_pct=("clean", "mean"),
        mean_real=("realized", "mean"),
        med_real=("realized", "median"),
        frozen_pct=("frozen", "mean"),
    )
    pp["clean_pct"] = (pp["clean_pct"] * 100).round(1)
    pp["mean_real"] = (pp["mean_real"] * 100).round(3)
    pp["med_real"] = (pp["med_real"] * 100).round(3)
    pp["frozen_pct"] = (pp["frozen_pct"] * 100).round(1)
    print(pp.sort_values("entries", ascending=False).to_string())
    # portfolio-level expectation
    print(f"\n  PORTFOLIO: {len(r)} round-trips, total realized "
          f"{r.realized.sum()*100:+.3f}% of notional, mean {r.realized.mean()*100:+.4f}%/trip")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--max-hold", type=float, default=60.0, dest="max_hold")
    ap.add_argument("--thresh", type=float, default=0.0022)
    ap.add_argument("--target", type=float, default=0.001,
                    help="net profit target the maker post aims for")
    ap.add_argument("--min-profit", type=float, default=0.0, dest="min_profit",
                    help="executable_net gross threshold that triggers the close cycle")
    ap.add_argument("--min-hold", type=float, default=0.0, dest="min_hold")
    ap.add_argument("--fresh-only", action="store_true", dest="fresh_only",
                    help="causal staleness gate: skip entries whose feed is stale at entry")
    ap.add_argument("--min-clean", type=float, default=0.0, dest="min_clean",
                    help="select pairs with clean-rate >= this on the train half, eval on test half")
    ap.add_argument("--split-frac", type=float, default=0.5, dest="split_frac")
    ap.add_argument("--min-train", type=int, default=10, dest="min_train")
    args = ap.parse_args()
    df = load(args.dir)
    report(os.path.basename(args.dir.rstrip("/\\")), df, args.thresh, args.max_hold,
           args.target, args.min_profit, args.min_hold,
           fresh_only=args.fresh_only, min_clean=args.min_clean,
           split_frac=args.split_frac, min_train=args.min_train)


if __name__ == "__main__":
    main()
