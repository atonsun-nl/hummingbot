"""
Сбор снимков стакана + трейдов внутри Hummingbot (V2, wide-format, ML-ready).

Один скрипт собирает данные сразу по нескольким парам и нескольким биржам
(например Binance + Hyperliquid) одновременно — данные берутся из live-стаканов
коннекторов (websocket), поэтому REST rate-limit не расходуется.

Структура данных полностью совпадает с
quants-lab/scripts/download_orderbook_trades/download_orderbook.py:

Каждая строка = один момент времени:
  timestamp, last_update_id, trading_pair,
  bid_price_0..N, bid_amount_0..N, ask_price_0..N, ask_amount_0..N,
  spread, mid_price, bid_ask_imbalance,
  trades_buy_volume, trades_sell_volume, trades_buy_count, trades_sell_count,
  trades_vwap_buy, trades_vwap_sell, trades_total_volume, trades_imbalance

Сохранение (отдельно по каждой бирже и паре):
  <save_dir>/orderbooks/<exchange>/<SYMBOL>/ob_<SYMBOL>_<YYYYMMDD_HHMMSS>_<depth>lvl.parquet

Данные сбрасываются на диск частями каждые flush_interval секунд:
  * single_file=false (по умолчанию) — новый файл на каждый сброс.
    Удобно отправлять каждую часть на другой сервер.
  * single_file=true — один итоговый файл:
      parquet → part-файлы во временной папке, склейка в один файл при остановке;
      csv     → дозапись в один файл.

Запуск (V2-скрипт с конфигом):
  CLI:      start --v2 conf_download_ob.yml
  headless: python bin/hummingbot_quickstart.py -p <пароль> --v2 conf_download_ob.yml --headless

Конфиг лежит в conf/scripts/<имя>.yml. Пример полей — см. класс
DownloadTradesAndOrderBookSnapshotsConfig ниже. Для Hyperliquid quote = USD
(пары вида BTC-USD), для Binance — USDT (BTC-USDT).

ВАЖНО: для формата parquet нужен пакет pyarrow в окружении Hummingbot.

ВАЖНО ПРО ШАГ СЕТКИ: снимок делается по тику часов Hummingbot, поэтому
interval_seconds не может быть меньше tick_size в conf_client.yml. Для шага
0.1 с (формат восстановленных из архива данных Bybit) нужно И
`interval_seconds: 0.1` здесь, И `tick_size: 0.1` в conf_client.yml — это
минимум, который допускает Hummingbot.

СООТВЕТСТВИЕ ФОРМАТУ АРХИВНЫХ ДАННЫХ (quants-lab/scripts/download_orderbook_trades/
download_bybit_l2_archive.py): 214 колонок в том же порядке и с теми же типами.
Отличия, которые остаются принципиально:
  * timestamp — локальные часы сборщика, а не биржевое время события. Сдвиг
    измерим по данным (на реальной записи вышло ~+0.36 с) — см. backfill_binance_trades.py;
  * на Binance коннектор подписан на стрим aggTrade, поэтому trades_*_count
    считает агрегированные события (примерно в 5 раз меньше сырых сделок).
    В архивных данных Bybit счётчик сырой — по одной на выбитую мейкер-заявку.
"""

import os
from datetime import datetime, timezone
from functools import partial
from itertools import islice
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd
from pydantic import Field

try:
    import pyarrow  # noqa: F401  — нужен только для проверки доступности
    _PYARROW_AVAILABLE = True
except ImportError:
    _PYARROW_AVAILABLE = False

from hummingbot import data_path
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import MarketDict
from hummingbot.core.data_type.order_book import OrderBook
from hummingbot.core.event.event_forwarder import SourceInfoEventForwarder
from hummingbot.core.event.events import OrderBookEvent, OrderBookTradeEvent
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase


class DownloadTradesAndOrderBookSnapshotsConfig(StrategyV2ConfigBase):
    script_file_name: str = os.path.basename(__file__)
    controllers_config: List[str] = []

    # Биржа -> список пар. Hyperliquid котируется в USD, Binance — в USDT.
    markets: Dict[str, List[str]] = Field(default={
        "binance_perpetual": ["NEAR-USDT", "WLD-USDT", "AVAX-USDT"],
        "hyperliquid_perpetual": ["NEAR-USD", "WLD-USD", "AVAX-USD"],
    })

    depth: int = 20                  # уровней стакана на каждую сторону
    interval_seconds: float = 1.0    # интервал между снимками
    flush_interval: int = 300        # период сброса части на диск, сек
    output_format: str = "parquet"   # parquet | csv
    single_file: bool = False        # True — один файл; False — части
    save_dir: str = ""               # пусто -> data_path() Hummingbot
    heartbeat_interval: int = 600    # период heartbeat-лога, сек; 0 — выкл.

    def update_markets(self, markets: MarketDict) -> MarketDict:
        for exchange, pairs in self.markets.items():
            markets[exchange] = markets.get(exchange, set()) | set(pairs)
        return markets


class DownloadTradesAndOrderBookSnapshots(StrategyV2Base):
    def __init__(self, connectors: Dict[str, ConnectorBase],
                 config: DownloadTradesAndOrderBookSnapshotsConfig):
        super().__init__(connectors, config)
        self.config = config

        if config.output_format not in ("parquet", "csv"):
            raise ValueError("output_format должен быть parquet или csv")
        if config.output_format == "parquet" and not _PYARROW_AVAILABLE:
            raise ImportError(
                "output_format=parquet требует пакет pyarrow, но он не установлен в окружении. "
                "Установите его (`pip install pyarrow` / `conda install pyarrow`) либо переключите "
                "output_format на csv."
            )

        self.depth = config.depth
        self.interval_seconds = config.interval_seconds
        self.flush_interval = config.flush_interval
        self.output_format = config.output_format
        self.single_file = config.single_file
        self.heartbeat_interval = config.heartbeat_interval
        self.save_dir = config.save_dir or data_path()

        self.session_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

        # Единицы сбора: (биржа, пара)
        self.collection_keys: List[Tuple[str, str]] = [
            (ex, tp) for ex, pairs in config.markets.items() for tp in sorted(set(pairs))
        ]

        # Подписка на трейды: свой форвардер на каждый (биржа, пара). Ключ зашит
        # в замыкание, поэтому маршрутизация не зависит от id() объекта OrderBook.
        self._trade_forwarders: Dict[Tuple[str, str], SourceInfoEventForwarder] = {
            key: SourceInfoEventForwarder(partial(self._process_public_trade, key))
            for key in self.collection_keys
        }
        # Объект OrderBook, на который подписан каждый ключ прямо сейчас. Держим
        # сильную ссылку и сверяем по идентичности: при обрыве связи коннектор
        # вызывает start_network() -> order_book_tracker.start() -> _init_order_books(),
        # а тот СОЗДАЁТ НОВЫЕ объекты OrderBook. Слушатель остаётся на прежнем
        # (мёртвом) объекте и трейды молча пропадают навсегда, тогда как снимки
        # стакана продолжают писаться — get_order_book() отдаёт уже новый объект.
        self._subscribed_books: Dict[Tuple[str, str], OrderBook] = {}
        self._subscribed_once: Set[Tuple[str, str]] = set()
        self._resubscribes: Dict[Tuple[str, str], int] = {k: 0 for k in self.collection_keys}

        # Состояние буферов по каждому ключу (биржа, пара)
        self.ob_buffer: Dict[Tuple[str, str], List[Dict]] = {k: [] for k in self.collection_keys}
        self.batch_start_dt: Dict[Tuple[str, str], Optional[datetime]] = {k: None for k in self.collection_keys}
        self.pending_trades: Dict[Tuple[str, str], List[Dict]] = {k: [] for k in self.collection_keys}
        self.part_index: Dict[Tuple[str, str], int] = {k: 0 for k in self.collection_keys}
        self.rows_collected: Dict[Tuple[str, str], int] = {k: 0 for k in self.collection_keys}
        self.trades_seen: Dict[Tuple[str, str], int] = {k: 0 for k in self.collection_keys}
        self.trades_at_last_heartbeat: Dict[Tuple[str, str], int] = {k: 0 for k in self.collection_keys}
        # Для сторожа замершей книги: id последнего применённого апдейта.
        self.last_uid: Dict[Tuple[str, str], int] = {k: 0 for k in self.collection_keys}
        self.uid_at_last_heartbeat: Dict[Tuple[str, str], int] = {k: -1 for k in self.collection_keys}
        self.last_mid: Dict[Tuple[str, str], Optional[float]] = {k: None for k in self.collection_keys}

        # Каталоги/файлы вывода по каждому ключу
        self.target_dirs: Dict[Tuple[str, str], Path] = {}
        self.parts_dirs: Dict[Tuple[str, str], Path] = {}
        self.final_files: Dict[Tuple[str, str], Path] = {}
        for ex, tp in self.collection_keys:
            symbol = tp.replace("-", "")
            target = Path(self.save_dir) / "orderbooks" / ex / symbol
            target.mkdir(parents=True, exist_ok=True)
            self.target_dirs[(ex, tp)] = target
            self.parts_dirs[(ex, tp)] = target / f"_parts_{self.session_ts}"
            self.final_files[(ex, tp)] = target / f"ob_{symbol}_{self.session_ts}_{self.depth}lvl.{self.output_format}"

        self.next_snapshot_ts: float = 0.0
        self.last_flush_ts: float = 0.0
        self.last_heartbeat_ts: float = 0.0
        self.start_ts: float = 0.0

        mode = (f"один файл (дозапись каждые {self.flush_interval}s)" if self.single_file
                else f"части (новый файл каждые {self.flush_interval}s)")
        self.logger().info(
            f"[OB Collector] depth={self.depth} interval={self.interval_seconds}s "
            f"fmt={self.output_format} | {mode}"
        )
        for ex, pairs in config.markets.items():
            self.logger().info(f"[OB Collector]   {ex}: {sorted(set(pairs))}")

    def tick(self, timestamp: float):
        # Коллектор публичных данных: НЕ ждём торговую готовность коннектора
        # (account_balance / user_stream / trading_rule нужны только для торговли
        # и требуют валидных API-ключей + фондированного аккаунта). Иначе, напр.,
        # okx_perpetual навсегда висит в "not ready" и сбор не стартует.
        # Достаточно инициализированных стаканов (публичный фид).
        if not self.ready_to_trade:
            self.ready_to_trade = all(
                getattr(c, "order_book_tracker", None) is not None and c.order_book_tracker.ready
                for c in self.connectors.values()
            )
            if not self.ready_to_trade:
                for c in self.connectors.values():
                    obt = getattr(c, "order_book_tracker", None)
                    if obt is None or not obt.ready:
                        self.logger().warning(f"{c.name}: order book not ready. Please wait...")
                return
        self.on_tick()

    def on_tick(self):
        self._sync_trade_subscriptions()

        now = self.current_timestamp
        if self.last_flush_ts == 0.0:
            self.last_flush_ts = now
            self.last_heartbeat_ts = now
            self.start_ts = now

        # Снимок не чаще, чем раз в interval_seconds
        if now >= self.next_snapshot_ts:
            for key in self.collection_keys:
                self._collect_snapshot(key, now)
            self.next_snapshot_ts = now + self.interval_seconds

        # Периодический сброс частей на диск
        if now - self.last_flush_ts >= self.flush_interval:
            for key in self.collection_keys:
                self._flush_batch(key)
            self.last_flush_ts = now

        # Heartbeat-лог: видно, что скрипт жив и обе биржи отдают данные
        if self.heartbeat_interval > 0 and now - self.last_heartbeat_ts >= self.heartbeat_interval:
            self._log_heartbeat(now)
            self.last_heartbeat_ts = now

    async def on_stop(self):
        # Финальный сброс остатка + склейка частей (single_file+parquet)
        for key in self.collection_keys:
            self._flush_batch(key)
        if self.single_file and self.output_format == "parquet":
            for key in self.collection_keys:
                self._merge_parts(key)
        await super().on_stop()

    # ------------------------------------------------------------------
    # Heartbeat
    # ------------------------------------------------------------------
    def _log_heartbeat(self, now: float):
        """Раз в heartbeat_interval: по каждому ключу — строки, буфер, трейды, mid."""
        uptime_min = (now - self.start_ts) / 60.0
        self.logger().info(f"[OB Collector] heartbeat | uptime={uptime_min:.1f} мин")
        for key in self.collection_keys:
            exchange, trading_pair = key
            mid = self.last_mid[key]
            mid_s = f"{mid:.6g}" if mid is not None else "n/a"
            new_trades = self.trades_seen[key] - self.trades_at_last_heartbeat[key]
            self.trades_at_last_heartbeat[key] = self.trades_seen[key]
            self.logger().info(
                f"[OB Collector]   {exchange} {trading_pair}: строк={self.rows_collected[key]} "
                f"буфер={len(self.ob_buffer[key])} трейдов={self.trades_seen[key]} "
                f"(+{new_trades} за интервал) mid={mid_s}"
            )
            # Молчащий трейдфлоу — главный симптом порванной подписки: стакан
            # при этом пишется как ни в чём не бывало. Делаем отказ заметным.
            if new_trades == 0 and self.rows_collected[key] > 0:
                self.logger().warning(
                    f"[OB Collector]   {exchange} {trading_pair}: за интервал НИ ОДНОЙ сделки — "
                    f"проверить WS-подписку коннектора (трейдфлоу пишется пустым)"
                )
            # Замершая книга страшнее пустых сделок: строки пишутся, выглядят
            # правдоподобно, а на деле повторяют один снимок. Так уже случилось
            # на bybit, где подписка принималась с "success": true и молчала, и
            # книгу двигали только часовые REST-снимки. Ошибок при этом нет
            # нигде, поэтому единственный способ заметить — следить самим.
            frozen = self.last_uid[key] == self.uid_at_last_heartbeat[key]
            self.uid_at_last_heartbeat[key] = self.last_uid[key]
            if frozen and self.rows_collected[key] > 0:
                self.logger().warning(
                    f"[OB Collector]   {exchange} {trading_pair}: КНИГА НЕ МЕНЯЛАСЬ за интервал "
                    f"(last_update_id={self.last_uid[key]}) — websocket молчит, пишется мусор"
                )

    # ------------------------------------------------------------------
    # Сбор данных
    # ------------------------------------------------------------------
    def _collect_snapshot(self, key: Tuple[str, str], ts: float):
        exchange, trading_pair = key
        # Берём тот же объект, на который подписаны: во время переподключения
        # книги может не быть, и get_order_book() бросил бы исключение, оборвав
        # тик целиком — вместе со снимками по остальным парам.
        order_book = self._subscribed_books.get(key)
        if order_book is None:
            return
        # order_book.snapshot материализует ВСЮ книгу (сотни уровней) в два
        # DataFrame на каждый снимок, а нужны только верхние depth. На шаге 0.1 с
        # и нескольких парах это десятки построений DataFrame в секунду впустую,
        # поэтому берём сразу первые depth записей из упорядоченных итераторов:
        # bid_entries идёт по убыванию цены, ask_entries — по возрастанию.
        bids = [(r.price, r.amount) for r in islice(order_book.bid_entries(), self.depth)]
        asks = [(r.price, r.amount) for r in islice(order_book.ask_entries(), self.depth)]

        trade_agg = self._aggregate_trades(self.pending_trades[key])
        self.pending_trades[key] = []

        # snapshot_uid обновляется только часовым REST-снимком и для
        # последовательности бесполезен; last_diff_uid меняется на каждом
        # применённом апдейте — это и есть аналог `u` из архива биржи.
        uid = order_book.last_diff_uid or order_book.snapshot_uid
        self.last_uid[key] = uid

        row = self._build_wide_row(
            ts=ts,
            last_update_id=uid,
            trading_pair=trading_pair,
            bids=bids,
            asks=asks,
            trade_agg=trade_agg,
        )
        if self.batch_start_dt[key] is None:
            self.batch_start_dt[key] = datetime.now(timezone.utc)
        self.ob_buffer[key].append(row)
        self.rows_collected[key] += 1
        self.last_mid[key] = row.get("mid_price")

    def _build_wide_row(self, ts, last_update_id, trading_pair, bids, asks, trade_agg) -> Dict:
        row: Dict = {
            "timestamp": ts,
            "last_update_id": last_update_id,
            "trading_pair": trading_pair,
        }

        bid_vol_total = 0.0
        for i in range(self.depth):
            if i < len(bids):
                row[f"bid_price_{i}"] = bids[i][0]
                row[f"bid_amount_{i}"] = bids[i][1]
                bid_vol_total += bids[i][1]
            else:
                row[f"bid_price_{i}"] = None
                row[f"bid_amount_{i}"] = None

        ask_vol_total = 0.0
        for i in range(self.depth):
            if i < len(asks):
                row[f"ask_price_{i}"] = asks[i][0]
                row[f"ask_amount_{i}"] = asks[i][1]
                ask_vol_total += asks[i][1]
            else:
                row[f"ask_price_{i}"] = None
                row[f"ask_amount_{i}"] = None

        best_bid = bids[0][0] if bids else None
        best_ask = asks[0][0] if asks else None
        row["spread"] = round(best_ask - best_bid, 8) if best_bid and best_ask else None
        row["mid_price"] = round((best_bid + best_ask) / 2, 8) if best_bid and best_ask else None

        ob_total = bid_vol_total + ask_vol_total
        row["bid_ask_imbalance"] = (
            round((bid_vol_total - ask_vol_total) / ob_total, 6) if ob_total > 0 else 0.0
        )

        row.update(trade_agg)
        return row

    @staticmethod
    def _aggregate_trades(trades: List[Dict]) -> Dict:
        buy_vol = sell_vol = 0.0
        buy_pv = sell_pv = 0.0   # price × volume для VWAP
        buy_n = sell_n = 0

        for t in trades:
            price = float(t["price"])
            qty = float(t["qty"])
            if t["side"] == "buy":  # taker buy
                buy_vol += qty
                buy_pv += price * qty
                buy_n += 1
            else:                   # taker sell
                sell_vol += qty
                sell_pv += price * qty
                sell_n += 1

        total_vol = buy_vol + sell_vol
        return {
            "trades_buy_volume": round(buy_vol, 8),
            "trades_sell_volume": round(sell_vol, 8),
            "trades_buy_count": buy_n,
            "trades_sell_count": sell_n,
            "trades_vwap_buy": round(buy_pv / buy_vol, 8) if buy_vol > 0 else None,
            "trades_vwap_sell": round(sell_pv / sell_vol, 8) if sell_vol > 0 else None,
            "trades_total_volume": round(total_vol, 8),
            "trades_imbalance": round((buy_vol - sell_vol) / total_vol, 6) if total_vol > 0 else 0.0,
        }

    # ------------------------------------------------------------------
    # Запись на диск
    # ------------------------------------------------------------------
    def _flush_batch(self, key: Tuple[str, str]):
        rows = self.ob_buffer[key]
        if not rows:
            return
        exchange, trading_pair = key
        df = pd.DataFrame(rows)
        symbol = trading_pair.replace("-", "")

        try:
            if self.single_file:
                final = self.final_files[key]
                if self.output_format == "csv":
                    write_header = not final.exists()
                    df.to_csv(final, mode="a", index=False, header=write_header)
                    self.logger().info(f"[OB Collector] {exchange} {trading_pair}: дозаписано {len(df)} строк → {final.name}")
                else:
                    parts = self.parts_dirs[key]
                    parts.mkdir(parents=True, exist_ok=True)
                    part_file = parts / f"part_{self.part_index[key]:05d}.parquet"
                    df.to_parquet(part_file, engine="pyarrow", compression="snappy")
                    self.part_index[key] += 1
                    self.logger().info(f"[OB Collector] {exchange} {trading_pair}: part {self.part_index[key]} "
                                       f"({len(df)} строк) → {part_file.name}")
            else:
                ts_str = (self.batch_start_dt[key] or datetime.now(timezone.utc)).strftime("%Y%m%d_%H%M%S")
                ext = self.output_format
                filename = self.target_dirs[key] / f"ob_{symbol}_{ts_str}_{self.depth}lvl.{ext}"
                if ext == "csv":
                    df.to_csv(filename, index=False)
                else:
                    df.to_parquet(filename, engine="pyarrow", compression="snappy")
                self.logger().info(f"[OB Collector] {exchange} {trading_pair}: сброшено {len(df)} строк → {filename.name}")
        except Exception as e:
            # Сбой записи одного файла не должен ронять весь тик/остановку:
            # буфер сохраняется, чтобы попытаться записать его на следующем flush.
            self.logger().error(
                f"[OB Collector] {exchange} {trading_pair}: ошибка записи {len(rows)} строк в "
                f"{self.output_format} (буфер сохранён): {e}"
            )
            return

        self.ob_buffer[key] = []
        self.batch_start_dt[key] = None

    def _merge_parts(self, key: Tuple[str, str]):
        exchange, trading_pair = key
        parts = self.parts_dirs[key]
        if not parts.exists():
            return
        part_files = sorted(parts.glob("part_*.parquet"))
        if not part_files:
            return
        final = self.final_files[key]
        try:
            merged = pd.concat([pd.read_parquet(p) for p in part_files], ignore_index=True)
            merged.to_parquet(final, engine="pyarrow", compression="snappy")
        except Exception as e:
            self.logger().error(
                f"[OB Collector] {exchange} {trading_pair}: ошибка склейки {len(part_files)} part-файлов "
                f"в {final.name} (part-файлы сохранены): {e}"
            )
            return
        for p in part_files:
            p.unlink()
        try:
            parts.rmdir()
        except OSError:
            pass
        self.logger().info(f"[OB Collector] {exchange} {trading_pair}: склеено {len(merged)} строк → {final.name}")

    # ------------------------------------------------------------------
    # События трейдов
    # ------------------------------------------------------------------
    def _process_public_trade(self, key: Tuple[str, str], event_tag: int,
                              order_book, event: OrderBookTradeEvent):
        # key приходит из замыкания форвардера этой пары — маршрутизация не
        # зависит от того, какой объект OrderBook сейчас живой.
        self.pending_trades[key].append({
            "price": event.price,
            "qty": event.amount,
            "side": event.type.name.lower(),  # buy = taker buy, sell = taker sell
        })
        self.trades_seen[key] += 1

    def _detach(self, key: Tuple[str, str]) -> Optional[OrderBook]:
        """Снять слушателя с книги, на которую ключ подписан сейчас (если есть)."""
        previous = self._subscribed_books.pop(key, None)
        if previous is not None:
            try:
                previous.remove_listener(OrderBookEvent.TradeEvent, self._trade_forwarders[key])
            except Exception:
                pass  # прежний объект уже нежизнеспособен — переподписке не мешает
        return previous

    def _sync_trade_subscriptions(self):
        """Держать подписку на TradeEvent живой, в том числе после реконнекта.

        Одноразовой подписки недостаточно: при обрыве связи коннектор вызывает
        start_network(), тот перезапускает order_book_tracker, а он пересоздаёт
        объекты OrderBook. Слушатели на прежних объектах остаются висеть, и
        трейды пропадают навсегда — причём незаметно, потому что снимки стакана
        продолжают писаться. Поэтому состав книг сверяется на каждом тике по
        идентичности объекта, и подписка при подмене восстанавливается.
        """
        for key in self.collection_keys:
            exchange, trading_pair = key
            connector = self.connectors.get(exchange)
            tracker = getattr(connector, "order_book_tracker", None) if connector is not None else None
            # Пока трекер переинициализируется, в connector.order_books ещё лежат
            # ПРЕЖНИЕ объекты: они уже не получают апдейтов, и снимать с них
            # снимки — значит писать замороженные строки, неотличимые от живых.
            ready = tracker is not None and tracker.ready
            order_book = connector.order_books.get(trading_pair) if ready else None

            if order_book is None:
                # Книга ещё поднимается (старт) или снесена переподключением.
                if self._detach(key) is not None:
                    self.logger().warning(
                        f"[OB Collector] {exchange} {trading_pair}: стакан недоступен "
                        f"(перезапуск order_book_tracker) — сбор приостановлен до восстановления"
                    )
                continue

            previous = self._subscribed_books.get(key)
            if previous is order_book:
                continue

            self._detach(key)
            order_book.add_listener(OrderBookEvent.TradeEvent, self._trade_forwarders[key])
            self._subscribed_books[key] = order_book

            if key in self._subscribed_once:
                self._resubscribes[key] += 1
                self.logger().warning(
                    f"[OB Collector] {exchange} {trading_pair}: OrderBook пересоздан — "
                    f"подписка на трейды восстановлена (переподписка #{self._resubscribes[key]})"
                )
            else:
                self._subscribed_once.add(key)
                self.logger().info(
                    f"[OB Collector] {exchange} {trading_pair}: подписка на трейды установлена"
                )
