"""
Close-variant simulator -- compares THREE exit mechanisms on the same recorded
basis dataset, holding the ENTRY model fixed (maker passive open + taker market
hedge), so only the CLOSE differs.

Entry (identical across models, faithful to the live strategy):
  buy : long maker @ m_bid0 (passive),  short taker @ t_bid0 (taker cross)
  sell: short maker @ m_ask0 (passive), long  taker @ t_ask0 (taker cross)

Models:
  baseline  -- current hedge_manager: post maker LIMIT at target; on maker fill
               MARKET-close the taker; if maker never fills by max_hold, forced
               double-market close (the expensive tail).
  passive   -- (Variant A) "passive-passive + market stop": same maker-passive
               step, but on maker fill the taker is also posted PASSIVE (saves
               taker fee+slip). If the taker doesn't fill within --stop-window s,
               it is MARKET-closed (the stop). One-legged drift during the window
               is priced from the book. Forced double-market if maker never fills.
  converge  -- (Variant B) "convergence-trigger, no hard timeout": maker posted
               passive; HOLD with NO short timeout. Exit only when (a) maker
               passive fills -> clean (taker market), or (b) both-market exec_net
               <= -(--stop-loss) -> cut (market both). A generous --max-hold acts
               only as a safety cap; entries that reach data-end unresolved are
               flagged 'censored' and reported separately.

All P&L from actual fill/market prices, net of entry+close fees (passive=maker
fee, market=taker fee+slip). Compare BLENDED mean realized %/round-trip.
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


def _entries(g, thresh):
    """Yield (i, side, m_entry, t_entry, frozen) for each eligible entry index."""
    ts = g.ts.values
    m_bid = g.m_bid.values; m_ask = g.m_ask.values
    t_bid = g.t_bid.values; t_ask = g.t_ask.values
    buy_sp = g.buy_spread.values; sell_sp = g.sell_spread.values
    best = g.best_spread.values
    m_st = g.m_stale_s.values; t_st = g.t_stale_s.values
    n = len(g)
    out = []
    for i in range(n):
        if best[i] < thresh:
            continue
        side = "buy" if buy_sp[i] >= sell_sp[i] else "sell"
        frozen = (m_st[i] >= FRESH_MAX_STALE or t_st[i] >= FRESH_MAX_STALE)
        m_entry = m_bid[i] if side == "buy" else m_ask[i]
        t_entry = t_bid[i] if side == "buy" else t_ask[i]
        out.append((i, side, m_entry, t_entry, frozen))
    return out


def analyze_pair(g, model, thresh, max_hold, target, min_profit, min_hold,
                 stop_window, stop_loss):
    g = g.reset_index(drop=True)
    ts = g.ts.values
    m_bid = g.m_bid.values; m_ask = g.m_ask.values
    t_bid = g.t_bid.values; t_ask = g.t_ask.values
    n = len(g)
    target_net = target + CLOSE_COST
    pair = g.pair.iloc[0]
    rows = []

    for (i, side, m_entry, t_entry, frozen) in _entries(g, thresh):
        triggered = False
        post_m = None
        passive = True
        close_k = None
        maker_close_px = None
        stop_k = None
        last_j = i
        j = i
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

            # Variant B: max-adverse-excursion stop replaces the time stop
            if model == "converge" and held >= min_hold and exec_net <= -stop_loss:
                stop_k = j
                break

            if not triggered:
                if held >= min_hold and exec_net >= min_profit:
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

        # ---- resolve the close --------------------------------------------------
        if close_k is not None:
            k = close_k
            maker_close_cost = PASV_COST if passive else MKT_COST
            if model == "passive":
                # post taker PASSIVE at the touch; market it if not filled in window
                if side == "buy":
                    post_t = t_bid[k]
                else:
                    post_t = t_ask[k]
                taker_px = None; taker_passive = False; tlast = k; jj = k + 1
                while jj < n and ts[jj] - ts[k] <= stop_window:
                    tlast = jj
                    if side == "buy" and t_ask[jj] <= post_t:
                        taker_px = post_t; taker_passive = True; break
                    if side == "sell" and t_bid[jj] >= post_t:
                        taker_px = post_t; taker_passive = True; break
                    jj += 1
                if taker_px is None:
                    taker_px = t_ask[tlast] if side == "buy" else t_bid[tlast]
                    taker_passive = False
                    tk = tlast
                else:
                    tk = jj
                if side == "buy":
                    long_ret = (maker_close_px - m_entry) / m_entry
                    short_ret = (t_entry - taker_px) / t_entry
                else:
                    short_ret = (m_entry - maker_close_px) / m_entry
                    long_ret = (taker_px - t_entry) / t_entry
                gross = long_ret + short_ret
                taker_close_cost = PASV_COST if taker_passive else MKT_COST
                fees = (PASV_COST + MKT_COST) + (maker_close_cost + taker_close_cost)
                rows.append({"pair": pair, "ts": float(ts[i]), "side": side, "frozen": frozen,
                             "outcome": "pp_clean" if taker_passive else "pp_stopped",
                             "clean": True, "forced": False, "passive2": taker_passive,
                             "realized": gross - fees, "ttc": ts[tk] - ts[i]})
            else:
                # baseline / converge clean: taker MARKET at maker-fill index
                if side == "buy":
                    long_ret = (maker_close_px - m_entry) / m_entry
                    short_ret = (t_entry - t_ask[k]) / t_entry
                else:
                    short_ret = (m_entry - maker_close_px) / m_entry
                    long_ret = (t_bid[k] - t_entry) / t_entry
                gross = long_ret + short_ret
                fees = (PASV_COST + MKT_COST) + (maker_close_cost + MKT_COST)
                rows.append({"pair": pair, "ts": float(ts[i]), "side": side, "frozen": frozen,
                             "outcome": "clean", "clean": True, "forced": False,
                             "passive2": passive,
                             "realized": gross - fees, "ttc": ts[k] - ts[i]})
        elif stop_k is not None:
            k = stop_k
            if side == "buy":
                long_ret = (m_bid[k] - m_entry) / m_entry
                short_ret = (t_entry - t_ask[k]) / t_entry
            else:
                short_ret = (m_entry - m_ask[k]) / m_entry
                long_ret = (t_bid[k] - t_entry) / t_entry
            gross = long_ret + short_ret
            fees = (PASV_COST + MKT_COST) + (MKT_COST + MKT_COST)
            rows.append({"pair": pair, "ts": float(ts[i]), "side": side, "frozen": frozen,
                         "outcome": "stopped", "clean": False, "forced": True, "passive2": False,
                         "realized": gross - fees, "ttc": ts[k] - ts[i]})
        else:
            # never resolved within window: baseline/passive -> FORCED double-market;
            # converge -> CENSORED (ran into the data-end / safety cap)
            k = last_j
            if side == "buy":
                long_ret = (m_bid[k] - m_entry) / m_entry
                short_ret = (t_entry - t_ask[k]) / t_entry
            else:
                short_ret = (m_entry - m_ask[k]) / m_entry
                long_ret = (t_bid[k] - t_entry) / t_entry
            gross = long_ret + short_ret
            fees = (PASV_COST + MKT_COST) + (MKT_COST + MKT_COST)
            oc = "censored" if model == "converge" else "forced"
            rows.append({"pair": pair, "ts": float(ts[i]), "side": side, "frozen": frozen,
                         "outcome": oc, "clean": False, "forced": oc == "forced",
                         "passive2": False, "realized": gross - fees, "ttc": ts[k] - ts[i]})
    return rows


def report(label, df, model, thresh, max_hold, target, min_profit, min_hold,
           stop_window, stop_loss, fresh_only=False):
    all_rows = []
    for _, g in df.groupby("pair"):
        all_rows += analyze_pair(g, model, thresh, max_hold, target, min_profit,
                                 min_hold, stop_window, stop_loss)
    r = pd.DataFrame(all_rows)
    extra = ""
    if model == "passive":
        extra = f"  stop_window={stop_window:.0f}s"
    elif model == "converge":
        extra = f"  stop_loss={stop_loss*100:.2f}%  cap={max_hold:.0f}s"
    print(f"\n{'='*84}\n  [{model.upper()}] {label}"
          f"\n  target={target*100:.3f}%  thresh={thresh*100:.3f}%  "
          f"min_profit={min_profit*100:.3f}%  max_hold={max_hold:.0f}s{extra}"
          f"{'  | FRESH-only' if fresh_only else ''}\n{'='*84}")
    if r.empty:
        print("  NO eligible entries.")
        return
    if fresh_only:
        before = len(r)
        r = r[~r.frozen].reset_index(drop=True)
        print(f"  FRESH gate: kept {len(r)}/{before} ({100*len(r)/max(before,1):.0f}%)")
    span = (df.ts.max() - df.ts.min()) / 60
    print(f"  data: {len(df)} rows, {df.pair.nunique()} pairs, {span:.1f} min  | "
          f"{len(r)} round-trips")

    oc = r.outcome.value_counts()
    print("  outcomes: " + "  ".join(f"{k}={v} ({100*v/len(r):.0f}%, "
          f"{r.loc[r.outcome==k,'realized'].mean()*100:+.3f}%)" for k, v in oc.items()))

    mean_real = r.realized.mean()
    med_real = r.realized.median()
    print(f"  >>> BLENDED mean realized {mean_real*100:+.4f}%/trip  "
          f"(median {med_real*100:+.4f}%, total {r.realized.sum()*100:+.2f}%)")
    # excluding censored (converge only) for a non-truncated view
    if (r.outcome == "censored").any():
        rc = r[r.outcome != "censored"]
        print(f"      excl. censored ({(r.outcome=='censored').mean()*100:.0f}%): "
              f"{rc.realized.mean()*100:+.4f}%/trip on {len(rc)} resolved")
    print(f"      clean ttc median {r.loc[r.clean,'ttc'].median():.0f}s" if r.clean.any() else "")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--thresh", type=float, default=0.0022)
    ap.add_argument("--target", type=float, default=0.001)
    ap.add_argument("--min-profit", type=float, default=0.0, dest="min_profit")
    ap.add_argument("--min-hold", type=float, default=0.0, dest="min_hold")
    ap.add_argument("--fresh-only", action="store_true", dest="fresh_only")
    # baseline / passive timeout
    ap.add_argument("--max-hold", type=float, default=60.0, dest="max_hold")
    # passive stop window
    ap.add_argument("--stop-window", type=float, default=10.0, dest="stop_window")
    # converge params
    ap.add_argument("--stop-loss", type=float, default=0.003, dest="stop_loss")
    ap.add_argument("--converge-cap", type=float, default=600.0, dest="converge_cap")
    args = ap.parse_args()
    df = load(args.dir)
    label = os.path.basename(args.dir.rstrip("/\\"))

    common = dict(thresh=args.thresh, target=args.target, min_profit=args.min_profit,
                  min_hold=args.min_hold, stop_window=args.stop_window,
                  stop_loss=args.stop_loss, fresh_only=args.fresh_only)

    # baseline at the -0.090% config (max_hold=60) and the live config (300)
    report(label, df, "baseline", max_hold=args.max_hold, **common)
    report(label, df, "baseline", max_hold=300.0, **common)
    # Variant A: passive-passive + stop (same 60s maker timeout)
    report(label, df, "passive", max_hold=args.max_hold, **common)
    # Variant B: convergence trigger, no hard timeout (generous cap), stop-loss cut
    report(label, df, "converge", max_hold=args.converge_cap, **common)


if __name__ == "__main__":
    main()
