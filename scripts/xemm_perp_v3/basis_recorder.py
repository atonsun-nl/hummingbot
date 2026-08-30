"""
Basis Recorder (read-only, NO trading, NO API keys, NO funding).

Goal: measure how the bitget(maker) vs binance(taker) inter-venue basis
behaves on the HFT timescale, so we can answer ONE question:

  After a spread becomes "eligible" (an entry would lock it), how fast does
  the *executable* unwind PnL go positive -- and how often does it never
  (the ASR-style frozen / structural-offset trap)?

Pipeline (mirrors the live bot):
  1. REST-sort the universe (public bookTicker/tickers, no keys).
  2. Take the top-N pairs by spread (optionally above a liquidity floor).
  3. Subscribe live WS order books on BOTH venues, read-only.
  4. Sample once per second; write raw prices + spreads + feed-staleness to
     parquet parts. Offline analysis reconstructs the forward executable_net
     path from any sample.

Run with the quants-lab env python, e.g.:
  python basis_recorder.py --mode liquid  --min-vol 20e6 --minutes 45 --out .../liquid
  python basis_recorder.py --mode exotic  --minutes 45 --out .../exotic

Stop early with Ctrl+C (buffer is flushed on exit). --minutes auto-stops cleanly.
"""
import argparse
import asyncio
import os
import signal
import time

import aiohttp
import pandas as pd

BINANCE_BOOKTICKER = "https://fapi.binance.com/fapi/v1/ticker/bookTicker"
BITGET_TICKERS = "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES"

MAKER = "bitget_perpetual"
TAKER = "binance_perpetual"

# HFT cost line (NO funding): maker+taker+slippage + min target spread floor.
COST_PCT = 0.0002 + 0.0005 + 0.0005          # 0.12%
SPREAD_FLOOR = 0.001                          # min level target (0.1%)
ELIGIBLE_THRESHOLD = COST_PCT + SPREAD_FLOOR  # 0.22% -- same idea as the bot

_stop = False


def _request_stop(*_):
    global _stop
    _stop = True


async def rest_rank(top_n, min_vol, vol_top, vol_bottom, use_golden):
    """Robust REST sort against CURRENT exchange APIs (maker=bitget, taker=binance).

    binance bookTicker + bitget v2 tickers, matched by BASE-USDT.
    - min_vol > 0: keep only pairs with bitget quoteVolume >= min_vol ("liquid").
    - use_golden: drop top vol_top% and bottom vol_bottom% by volume (bot's filter).
    Ranked by best spread. Returns list of (pair, best_spread, vol).
    """
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as s:
        async with s.get(BINANCE_BOOKTICKER) as r:
            bdata = await r.json(content_type=None)
        async with s.get(BITGET_TICKERS) as r:
            gdata = await r.json(content_type=None)

    taker = {}  # binance
    for it in (bdata or []):
        sym = it.get("symbol", "")
        if not sym.endswith("USDT"):
            continue
        try:
            bid = float(it["bidPrice"]); ask = float(it["askPrice"])
        except Exception:
            continue
        if bid > 0 and ask > 0:
            taker[sym[:-4] + "-USDT"] = (bid, ask)

    maker = {}  # bitget
    vol = {}
    for it in (gdata.get("data", []) if isinstance(gdata, dict) else []):
        sym = it.get("symbol", "")
        if not sym.endswith("USDT"):
            continue
        try:
            bid = float(it["bidPr"]); ask = float(it["askPr"])
            v = float(it.get("quoteVolume", 0) or 0)
        except Exception:
            continue
        if bid > 0 and ask > 0:
            p = sym[:-4] + "-USDT"
            maker[p] = (bid, ask)
            vol[p] = v

    common = set(maker) & set(taker)
    if min_vol > 0:
        common = {p for p in common if vol.get(p, 0.0) >= min_vol}
    elif use_golden:
        sv = sorted([p for p in common if p in vol], key=lambda x: vol[x], reverse=True)
        if sv:
            n = len(sv)
            common = set(sv[int(n * vol_top): int(n * (1 - vol_bottom))])

    ranked = []
    for p in common:
        mb, ma = maker[p]
        tb, ta = taker[p]
        buy = (tb - ma) / ma
        sell = (mb - ta) / ta
        ranked.append((p, max(buy, sell), vol.get(p, 0.0)))
    ranked.sort(key=lambda x: x[1], reverse=True)
    return ranked[:top_n]


def _best_bid_ask(conn, pair):
    ob = conn.get_order_book(pair)
    bid = ob.get_price(False)  # best bid
    ask = ob.get_price(True)   # best ask
    return float(bid), float(ask)


async def main(args):
    out_dir = args.out
    os.makedirs(out_dir, exist_ok=True)

    # ---- Phase 1: REST sort (public, no keys) ------------------------------
    print(f"[REST] mode={args.mode} min_vol=${args.min_vol/1e6:.0f}M  "
          f"ranking {MAKER}(maker) x {TAKER}(taker) ...", flush=True)
    ranked = await rest_rank(
        args.top, args.min_vol, args.vol_top, args.vol_bottom,
        use_golden=(args.mode == "exotic"),
    )
    pairs = [p for p, _, _ in ranked]
    print(f"[REST] top-{args.top} by spread:", flush=True)
    for p, s, v in ranked:
        print(f"        {p:<16} spread={s * 100:6.3f}%  vol24h=${v/1e6:8.2f}M", flush=True)
    if not pairs:
        print("[REST] no pairs -- aborting.", flush=True)
        return

    # ---- Phase 2: read-only WS connectors ----------------------------------
    from hummingbot.connector.derivative.binance_perpetual.binance_perpetual_derivative import (
        BinancePerpetualDerivative,
    )
    from hummingbot.connector.derivative.bitget_perpetual.bitget_perpetual_derivative import (
        BitgetPerpetualDerivative,
    )

    maker = BitgetPerpetualDerivative(
        bitget_perpetual_api_key="", bitget_perpetual_secret_key="",
        bitget_perpetual_passphrase="", trading_pairs=pairs, trading_required=False,
    )
    taker = BinancePerpetualDerivative(
        binance_perpetual_api_key="", binance_perpetual_api_secret="",
        trading_pairs=pairs, trading_required=False,
    )
    print("[WS] starting networks (read-only)...", flush=True)
    await maker.start_network()
    await taker.start_network()

    for _ in range(30):
        await asyncio.sleep(1)
        ready = sum(
            1 for p in pairs
            if p in getattr(maker, "order_books", {}) and p in getattr(taker, "order_books", {})
        )
        print(f"[WS] books ready: {ready}/{len(pairs)}", flush=True)
        if ready >= len(pairs):
            break

    # ---- Phase 3: record loop ----------------------------------------------
    last_seen = {}
    buf = []
    rows_total = 0
    elig_total = 0
    last_flush = time.time()
    last_summary = time.time()
    start = time.time()
    deadline = start + args.minutes * 60 if args.minutes > 0 else None
    print(f"[REC] sampling every {args.sample}s -> {out_dir}  "
          f"({'auto-stop %dmin' % args.minutes if deadline else 'Ctrl+C to stop'})", flush=True)

    def staleness(venue, pair, bid, ask, now):
        key = (venue, pair)
        prev = last_seen.get(key)
        if prev is None or prev[0] != bid or prev[1] != ask:
            last_seen[key] = (bid, ask, now)
            return 0.0
        return now - prev[2]

    while not _stop and (deadline is None or time.time() < deadline):
        now = time.time()
        elig_now = 0
        for pair in pairs:
            try:
                m_bid, m_ask = _best_bid_ask(maker, pair)
                t_bid, t_ask = _best_bid_ask(taker, pair)
            except Exception:
                continue
            if m_bid <= 0 or m_ask <= 0 or t_bid <= 0 or t_ask <= 0:
                continue
            m_mid = (m_bid + m_ask) / 2
            t_mid = (t_bid + t_ask) / 2
            basis = (t_mid - m_mid) / m_mid
            buy_spread = (t_bid - m_ask) / m_ask
            sell_spread = (m_bid - t_ask) / t_ask
            best = max(buy_spread, sell_spread)
            if best >= ELIGIBLE_THRESHOLD:
                elig_now += 1
            buf.append({
                "ts": now, "pair": pair,
                "m_bid": m_bid, "m_ask": m_ask, "m_mid": m_mid,
                "t_bid": t_bid, "t_ask": t_ask, "t_mid": t_mid,
                "basis": basis,
                "buy_spread": buy_spread, "sell_spread": sell_spread, "best_spread": best,
                "m_stale_s": staleness("M", pair, m_bid, m_ask, now),
                "t_stale_s": staleness("T", pair, t_bid, t_ask, now),
            })
        elig_total += elig_now

        if now - last_summary >= 30:
            last_summary = now
            mins = (now - start) / 60
            print(f"[REC] +{mins:4.1f}min rows={rows_total + len(buf)} "
                  f"eligible_samples={elig_total} (now {elig_now}/{len(pairs)})", flush=True)

        if now - last_flush >= args.flush and buf:
            df = pd.DataFrame(buf)
            part = os.path.join(out_dir, f"part_{int(now)}.parquet")
            df.to_parquet(part, index=False)
            rows_total += len(buf)
            buf = []
            last_flush = now
            print(f"[REC] flushed {part} (total rows={rows_total})", flush=True)

        await asyncio.sleep(args.sample)

    # ---- flush remainder + shutdown ----------------------------------------
    if buf:
        df = pd.DataFrame(buf)
        part = os.path.join(out_dir, f"part_{int(time.time())}.parquet")
        df.to_parquet(part, index=False)
        rows_total += len(buf)
        print(f"[REC] final flush {part}", flush=True)
    print(f"[REC] stopping. total rows={rows_total}, eligible_samples={elig_total}", flush=True)
    try:
        await maker.stop_network()
        await taker.stop_network()
    except Exception:
        pass
    await asyncio.sleep(0.5)
    print("[REC] done.", flush=True)


def _parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["exotic", "liquid"], default="exotic")
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--min-vol", type=float, default=0.0, dest="min_vol",
                    help="min bitget 24h quoteVolume in USDT (liquid mode)")
    ap.add_argument("--vol-top", type=float, default=0.15, dest="vol_top")
    ap.add_argument("--vol-bottom", type=float, default=0.20, dest="vol_bottom")
    ap.add_argument("--minutes", type=float, default=0.0, help="0 = run until Ctrl+C")
    ap.add_argument("--sample", type=float, default=1.0)
    ap.add_argument("--flush", type=float, default=30.0)
    ap.add_argument("--out", default=r"D:\Hummingbot\hummingbot\data\basis_rec")
    return ap.parse_args()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)
    asyncio.run(main(_parse_args()))
