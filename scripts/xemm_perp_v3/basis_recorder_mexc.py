"""
Basis Recorder for MEXC x Binance (read-only, NO keys, NO funding).

Same idea/schema as basis_recorder.py but maker=MEXC futures, taker=Binance.
hummingbot pip has NO mexc_perpetual connector (spot only), so there is no WS
order book for the MEXC leg. Instead we poll BOTH venues via their public BULK
ticker endpoints once per second (identical 1s cadence on both legs, no keys):
  - MEXC futures : https://contract.mexc.com/api/v1/contract/ticker  (bid1/ask1/amount24)
  - Binance perp : https://fapi.binance.com/fapi/v1/ticker/bookTicker (bidPrice/askPrice)
Pair mapping: MEXC "BASE_USDT" <-> Binance "BASEUSDT".

Output schema is identical (m_=maker=MEXC, t_=taker=Binance), so analyze_basis.py
and touch_fill.py work on it unchanged.

Run with quants-lab env python:
  python basis_recorder_mexc.py --mode liquid --min-vol 10e6 --minutes 40 --out .../mexc
"""
import argparse
import asyncio
import os
import signal
import time

import aiohttp
import pandas as pd

BINANCE_BOOKTICKER = "https://fapi.binance.com/fapi/v1/ticker/bookTicker"
MEXC_TICKER = "https://contract.mexc.com/api/v1/contract/ticker"

# Same HFT cost line as the other probes (comparability): maker+taker+slip + floor.
COST_PCT = 0.0002 + 0.0005 + 0.0005
SPREAD_FLOOR = 0.001
ELIGIBLE_THRESHOLD = COST_PCT + SPREAD_FLOOR   # 0.22%

_stop = False


def _request_stop(*_):
    global _stop
    _stop = True


async def _fetch_books(session):
    """One bulk GET per venue. Returns (maker, taker, vol) keyed by base coin.

    maker = MEXC futures {base: (bid, ask)}, taker = Binance {base: (bid, ask)},
    vol = MEXC 24h USDT turnover {base: amount24}.
    """
    async with session.get(BINANCE_BOOKTICKER) as r:
        bdata = await r.json(content_type=None)
    async with session.get(MEXC_TICKER) as r:
        mdata = await r.json(content_type=None)

    taker = {}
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

    maker = {}
    vol = {}
    for it in (mdata.get("data", []) if isinstance(mdata, dict) else []):
        sym = it.get("symbol", "")
        if not sym.endswith("_USDT"):
            continue
        try:
            bid = float(it["bid1"]); ask = float(it["ask1"])
            v = float(it.get("amount24", 0) or 0)
        except Exception:
            continue
        if bid > 0 and ask > 0:
            base = sym[:-5]  # strip "_USDT"
            maker[base] = (bid, ask)
            vol[base] = v
    return maker, taker, vol


async def rest_rank(session, top_n, min_vol, vol_top, vol_bottom, use_golden):
    """Rank MEXC(maker) x Binance(taker) by best spread. Returns (base, spread, vol)."""
    maker, taker, vol = await _fetch_books(session)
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


async def main(args):
    out_dir = args.out
    os.makedirs(out_dir, exist_ok=True)

    session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
    print(f"[REST] mode={args.mode} min_vol=${args.min_vol/1e6:.0f}M  "
          f"ranking mexc(maker) x binance(taker) ...", flush=True)
    ranked = await rest_rank(session, args.top, args.min_vol, args.vol_top,
                             args.vol_bottom, use_golden=(args.mode == "exotic"))
    bases = [b for b, _, _ in ranked]
    print(f"[REST] top-{args.top} by spread:", flush=True)
    for b, s, v in ranked:
        print(f"        {b:<12} spread={s*100:6.3f}%  vol24h=${v/1e6:8.2f}M", flush=True)
    if not bases:
        print("[REST] no pairs -- aborting.", flush=True)
        await session.close()
        return

    last_seen = {}
    buf = []
    rows_total = 0
    elig_total = 0
    last_flush = time.time()
    last_summary = time.time()
    start = time.time()
    deadline = start + args.minutes * 60 if args.minutes > 0 else None
    print(f"[REC] dual-REST sampling every {args.sample}s -> {out_dir}  "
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
        try:
            maker, taker, _ = await _fetch_books(session)
        except Exception as e:
            print(f"[REC] fetch error: {e}", flush=True)
            await asyncio.sleep(args.sample)
            continue
        elig_now = 0
        for base in bases:
            mt = maker.get(base); tt = taker.get(base)
            if not mt or not tt:
                continue
            m_bid, m_ask = mt
            t_bid, t_ask = tt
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
    await session.close()
    await asyncio.sleep(0.3)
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
    ap.add_argument("--out", default=r"D:\Hummingbot\hummingbot\data\basis_rec\mexc")
    return ap.parse_args()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _request_stop)
    signal.signal(signal.SIGTERM, _request_stop)
    asyncio.run(main(_parse_args()))
