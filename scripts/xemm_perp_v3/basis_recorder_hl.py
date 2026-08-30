"""
Basis Recorder for Binance x Hyperliquid (read-only, NO keys, NO funding).

Same idea/schema as basis_recorder.py but maker=Hyperliquid, taker=Binance.
HL is a DEX: no bulk bookTicker, so REST ranking uses the HL `info`
metaAndAssetCtxs endpoint (universe + midPx + impactPxs[bid,ask] + dayNtlVlm).
Pair mapping: HL "BASE-USD" <-> Binance "BASE-USDT" (USD~USDT for basis).

Output schema is identical (m_=maker=HL, t_=taker=Binance), so analyze_basis.py
and touch_fill.py work on it unchanged.

Run with quants-lab env python:
  python basis_recorder_hl.py --mode liquid --min-vol 10e6 --minutes 40 --out .../hl
"""
import argparse
import asyncio
import os
import signal
import time

import aiohttp
import pandas as pd

BINANCE_BOOKTICKER = "https://fapi.binance.com/fapi/v1/ticker/bookTicker"
HL_INFO = "https://api.hyperliquid.xyz/info"

COST_PCT = 0.0002 + 0.0005 + 0.0005
SPREAD_FLOOR = 0.001
ELIGIBLE_THRESHOLD = COST_PCT + SPREAD_FLOOR

_stop = False


def _request_stop(*_):
    global _stop
    _stop = True


async def rest_rank(top_n, min_vol, vol_top, vol_bottom, use_golden):
    """Rank Binance(taker) x Hyperliquid(maker) by best spread. Returns (base, spread, vol)."""
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as s:
        async with s.get(BINANCE_BOOKTICKER) as r:
            bdata = await r.json(content_type=None)
        async with s.post(HL_INFO, json={"type": "metaAndAssetCtxs"}) as r:
            hldata = await r.json()

    taker = {}  # binance, keyed by base coin
    for it in (bdata or []):
        sym = it.get("symbol", "")
        if not sym.endswith("USDT"):
            continue
        try:
            bid = float(it["bidPrice"]); ask = float(it["askPrice"])
        except Exception:
            continue
        if bid > 0 and ask > 0:
            taker[sym[:-4]] = (bid, ask)

    maker = {}  # hyperliquid, keyed by base coin
    vol = {}
    meta, ctxs = hldata[0], hldata[1]
    for u, c in zip(meta["universe"], ctxs):
        base = u.get("name", "")
        imp = c.get("impactPxs") or None
        if not base or not imp:
            continue
        try:
            bid = float(imp[0]); ask = float(imp[1]); v = float(c.get("dayNtlVlm") or 0)
        except Exception:
            continue
        if bid > 0 and ask > 0:
            maker[base] = (bid, ask)
            vol[base] = v

    common = set(maker) & set(taker)
    if min_vol > 0:
        common = {p for p in common if vol.get(p, 0.0) >= min_vol}
    elif use_golden:
        sv = sorted([p for p in common if p in vol], key=lambda x: vol[x], reverse=True)
        if sv:
            n = len(sv)
            common = set(sv[int(n * vol_top): int(n * (1 - vol_bottom))])

    ranked = []
    for base in common:
        mb, ma = maker[base]
        tb, ta = taker[base]
        buy = (tb - ma) / ma
        sell = (mb - ta) / ta
        ranked.append((base, max(buy, sell), vol.get(base, 0.0)))
    ranked.sort(key=lambda x: x[1], reverse=True)
    return ranked[:top_n]


def _best_bid_ask(conn, pair):
    ob = conn.get_order_book(pair)
    return float(ob.get_price(False)), float(ob.get_price(True))


async def main(args):
    out_dir = args.out
    os.makedirs(out_dir, exist_ok=True)

    print(f"[REST] mode={args.mode} min_vol=${args.min_vol/1e6:.0f}M  "
          f"ranking hyperliquid(maker) x binance(taker) ...", flush=True)
    ranked = await rest_rank(args.top, args.min_vol, args.vol_top, args.vol_bottom,
                             use_golden=(args.mode == "exotic"))
    bases = [b for b, _, _ in ranked]
    print(f"[REST] top-{args.top} by spread:", flush=True)
    for b, s, v in ranked:
        print(f"        {b:<12} spread={s*100:6.3f}%  vol24h=${v/1e6:8.2f}M", flush=True)
    if not bases:
        print("[REST] no pairs -- aborting.", flush=True)
        return

    hl_pairs = [f"{b}-USD" for b in bases]
    bn_pairs = [f"{b}-USDT" for b in bases]

    from hummingbot.connector.derivative.binance_perpetual.binance_perpetual_derivative import (
        BinancePerpetualDerivative,
    )
    from hummingbot.connector.derivative.hyperliquid_perpetual.hyperliquid_perpetual_derivative import (
        HyperliquidPerpetualDerivative,
    )

    maker = HyperliquidPerpetualDerivative(
        hyperliquid_perpetual_secret_key="", hyperliquid_perpetual_address="",
        trading_pairs=hl_pairs, trading_required=False,
    )
    taker = BinancePerpetualDerivative(
        binance_perpetual_api_key="", binance_perpetual_api_secret="",
        trading_pairs=bn_pairs, trading_required=False,
    )
    print("[WS] starting networks (read-only)...", flush=True)
    await maker.start_network()
    await taker.start_network()

    for _ in range(40):
        await asyncio.sleep(1)
        ready = sum(
            1 for b in bases
            if f"{b}-USD" in getattr(maker, "order_books", {})
            and f"{b}-USDT" in getattr(taker, "order_books", {})
        )
        print(f"[WS] books ready: {ready}/{len(bases)}", flush=True)
        if ready >= len(bases):
            break

    last_seen = {}
    buf = []
    rows_total = 0
    elig_total = 0
    last_flush = time.time()
    last_summary = time.time()
    start = time.time()
    deadline = start + args.minutes * 60 if args.minutes > 0 else None
    print(f"[REC] sampling every {args.sample}s -> {out_dir}  "
          f"({'auto-stop %dmin' % args.minutes if deadline else 'Ctrl+C'})", flush=True)

    def staleness(venue, base, bid, ask, now):
        key = (venue, base)
        prev = last_seen.get(key)
        if prev is None or prev[0] != bid or prev[1] != ask:
            last_seen[key] = (bid, ask, now)
            return 0.0
        return now - prev[2]

    while not _stop and (deadline is None or time.time() < deadline):
        now = time.time()
        elig_now = 0
        for base in bases:
            try:
                m_bid, m_ask = _best_bid_ask(maker, f"{base}-USD")
                t_bid, t_ask = _best_bid_ask(taker, f"{base}-USDT")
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
                "ts": now, "pair": base,
                "m_bid": m_bid, "m_ask": m_ask, "m_mid": m_mid,
                "t_bid": t_bid, "t_ask": t_ask, "t_mid": t_mid,
                "basis": basis,
                "buy_spread": buy_spread, "sell_spread": sell_spread, "best_spread": best,
                "m_stale_s": staleness("M", base, m_bid, m_ask, now),
                "t_stale_s": staleness("T", base, t_bid, t_ask, now),
            })
        elig_total += elig_now

        if now - last_summary >= 30:
            last_summary = now
            mins = (now - start) / 60
            print(f"[REC] +{mins:4.1f}min rows={rows_total + len(buf)} "
                  f"eligible_samples={elig_total} (now {elig_now}/{len(bases)})", flush=True)

        if now - last_flush >= args.flush and buf:
            df = pd.DataFrame(buf)
            part = os.path.join(out_dir, f"part_{int(now)}.parquet")
            df.to_parquet(part, index=False)
            rows_total += len(buf)
            buf = []
            last_flush = now
            print(f"[REC] flushed {part} (total rows={rows_total})", flush=True)

        await asyncio.sleep(args.sample)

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
    ap.add_argument("--mode", choices=["exotic", "liquid"], default="liquid")
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--min-vol", type=float, default=10e6, dest="min_vol")
    ap.add_argument("--vol-top", type=float, default=0.15, dest="vol_top")
    ap.add_argument("--vol-bottom", type=float, default=0.20, dest="vol_bottom")
    ap.add_argument("--minutes", type=float, default=0.0)
    ap.add_argument("--sample", type=float, default=1.0)
    ap.add_argument("--flush", type=float, default=30.0)
    ap.add_argument("--out", default=r"D:\Hummingbot\hummingbot\data\basis_rec\hl")
    return ap.parse_args()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)
    asyncio.run(main(_parse_args()))
