# Bitfinex spot connector

REST v2 and WebSocket v2 adapter for Hummingbot 2.17.0 and a regular Bitfinex API account.
The connector ID is `bitfinex`; credentials are `bitfinex_api_key` and `bitfinex_secret_key`.
Use Hummingbot's `connect bitfinex` to store them in its encrypted keystore.
The connector does not require FIX, FXCH, ABOS or the official SDK at runtime.

## Implemented behavior

- Spot `EXCHANGE LIMIT`, post-only `LIMIT_MAKER` (4096), and `EXCHANGE MARKET`.
- Actual exchange-wallet balances and available balances. Other wallets are excluded; unknown available balance
  is treated as zero and requested through the WS `calc` input.
- P0/F0/100 order books and public trades, grouped in at most 12 pairs per WebSocket connection.
  Both sequence continuity and top-25-per-side CRC32 are checked before publishing a checkpoint.
- Checkpoints use a single ordered Hummingbot queue. REST snapshots are not mixed into the live WS stream.
  The adapter publishes verified full checkpoints; it does not provide raw R0/L3 data.
- Numeric client order IDs within Bitfinex's int45 range, normal symbol mapping including UST -> USDT,
  official exchange-spot symbol filtering, eight-decimal amounts and prices limited to five significant digits
  and eight decimal places.
- REST and private WS authentication share a monotonic nonce and serialization lock.
- Actual execution fees come from `tu` / REST trades, with stable venue trade IDs and preserved rebate signs.
  `te` is not booked provisionally. Default fee estimates are zero according to the published schedule on 2026-10-24.
- Acknowledgements that are malformed or lost are treated as ambiguous submissions. The CID remains tracked,
  new submissions pause, and the adapter reconciles active orders/history without blindly resending.
- Disconnects do not mark orders cancelled. Tracking is retained until actual status and executions are reconciled.
  A terminal status cannot discard executions whose REST trade records are not yet visible.
- HTTP wire timeout is 15 seconds. Cancel timeouts do not count as missing orders. Public/private stream timeout
  is 45 seconds; reconnect backoff is 5 seconds. Maintenance, sequence gaps and bad CRC disable readiness.

## Boundaries

Only spot is supported. Pair-set changes require restarting the connector; dynamic subscriptions are intentionally
unsupported. There is no margin, derivatives, FIX, wallet transfer, deposit or withdrawal implementation.
The API key should be dedicated to this bot because nonce state is not shared with other programs.

An unresolved CID that is absent from both active orders and the queried history remains blocked for operator
reconciliation; the connector does not assume that silence means rejection. CID history lookup is limited to
2500 rows starting shortly before creation. Existing known-ID orders are queried directly through ID filters.

Private endpoints and actual order placement have not been exercised against an authenticated live account.
Public market-data testing and offline tests are not a certification of production trading readiness.

## Checks in Ubuntu / WSL

In a normally installed/built Hummingbot environment:

```bash
python -m pytest test/hummingbot/connector/exchange/bitfinex/test_bitfinex_connector.py -q
```

The Ubuntu development checks use native extensions built directly from this checkout.
The PyPI package `hummingbot==20260922` contains a `dev-2.18.0` VERSION and is not used as a binary fallback.
Test plugins reside separately in the existing `../.tmp/bitfinex-runtime-linux` location;
the existing quants-lab environment is unchanged. The helper requires locally built extensions.

```bash
/home/aton/miniconda3/envs/quants-lab/bin/python \
  test/hummingbot/connector/exchange/bitfinex/run_checks.py

# Public data only; includes a deliberately corrupted CRC and reconnection/recovery check.
/home/aton/miniconda3/envs/quants-lab/bin/python \
  test/hummingbot/connector/exchange/bitfinex/run_checks.py --public-smoke
```

The historical 18-file official connector was blob-hash-verified and archived before replacement:
`../.tmp/bitfinex-legacy-before-python-20261024.zip`.
The original sibling `../hummingbot` project was not modified.

## References

- [Official Python SDK, inspected revision](https://github.com/bitfinexcom/bitfinex-api-py/tree/122f6833828fd5665de32c14733d4ef852810aeb)
- [RobDev420 / BAXTER implementation reviewed as an architectural reference](https://github.com/BAXTER-IT/hummingbot/tree/4d615026f6ce35c89c1520144fa804637cde83e4/hummingbot/connector/exchange/bitfinex)
- [WebSocket checksum](https://docs.bitfinex.com/docs/ws-websocket-checksum)
- [WebSocket flags, sequence and maintenance](https://docs.bitfinex.com/docs/ws-general)
- [Spot order submission](https://docs.bitfinex.com/reference/rest-auth-submit-order)
- [Wallets](https://docs.bitfinex.com/reference/rest-auth-wallets)
- [Published fees](https://www.bitfinex.com/fees/)
