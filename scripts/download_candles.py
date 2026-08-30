"""
Скачивание исторических свечей внутри Hummingbot (V2-скрипт с конфигом).

Умеет:
  - несколько бирж и несколько торговых пар на биржу одновременно;
  - несколько интервалов на одну и ту же пару одновременно
    (напр. 1m, 5m, 1h для одной пары качаются параллельно);
  - защиту от rate-limit / банов:
      * данные качаются напрямую через REST (candle.get_historical_candles),
        БЕЗ поднятия live-websocket подписок — это единственное, что нужно
        для разовой закачки истории, и снимает лишнюю нагрузку на WS-лимиты
        подключений биржи;
      * у каждого коннектора (биржи) свой asyncio.Semaphore, ограничивающий,
        сколько пар/интервалов этой биржи качаются параллельно
        (max_concurrent_per_exchange);
      * старт задач разнесён по времени (stagger_start_seconds + джиттер),
        чтобы не открывать пачку запросов к бирже одновременно;
      * между задачами одной биржи выдерживается доп. пауза
        (inter_job_delay_seconds);
      * при ошибке (в т.ч. HTTP 429/бан по времени) — повторные попытки
        с экспоненциальной задержкой (max_retries_per_job,
        retry_backoff_seconds, retry_backoff_multiplier);
      * штатный AsyncThrottler коннектора (официальные rate limits биржи)
        продолжает работать как и раньше — это лишь дополнительный уровень
        защиты поверх него.

Формат сохранения (по умолчанию Parquet) совместим с
quants-lab/scripts/download_candles/download_candles.py:
  <save_dir>/<connector>_<TRADING-PAIR>_<interval>.parquet
  DataFrame с DatetimeIndex (из timestamp, секунды) + колонки OHLCV.
  Пример: quants-lab/app/data/cache/candles/binance_perpetual_NEAR-USDT_1m.parquet
При повторном запуске новые данные докачиваются и объединяются с уже
сохранёнными на диске (без дублей, по индексу).

Запуск (V2-скрипт с конфигом):
  CLI:      start --script download_candles.py --conf conf_download_candles.yml
  headless: python bin/hummingbot_quickstart.py -p <пароль> \
                --script download_candles.py --conf conf_download_candles.yml --headless

Конфиг лежит в conf/scripts/conf_download_candles.yml. Поля — см. класс
DownloadCandlesConfig ниже.
"""

import asyncio
import os
import random
import time
from pathlib import Path
from typing import Dict, List, Tuple

import pandas as pd
from pydantic import Field

try:
    import pyarrow  # noqa: F401  — нужен только для проверки доступности
    _PYARROW_AVAILABLE = True
except ImportError:
    _PYARROW_AVAILABLE = False

from hummingbot import data_path
from hummingbot.client.hummingbot_application import HummingbotApplication
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import MarketDict
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.data_feed.candles_feed.candles_factory import CandlesFactory, UnsupportedConnectorException
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig, HistoricalCandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase

JobKey = Tuple[str, str, str]  # (connector, trading_pair, interval)


class DownloadCandlesConfig(StrategyV2ConfigBase):
    script_file_name: str = os.path.basename(__file__)
    controllers_config: List[str] = []

    # Биржа -> список торговых пар. Каждая пара качается для всех интервалов ниже.
    markets: Dict[str, List[str]] = Field(default={
        "binance_perpetual": ["BTC-USDT", "ETH-USDT"],
        "kucoin_perpetual": ["NEAR-USDT"],
    })
    # Интервалы, которые качаются для каждой пары каждой биржи (параллельно).
    intervals: List[str] = Field(default=["1m", "5m", "1h"])
    days_to_download: int = 30

    output_format: str = "parquet"   # parquet | csv | both
    save_dir: str = ""               # пусто -> data_path()/candles

    # --- защита от rate-limit / банов ---
    max_concurrent_per_exchange: int = 2       # сколько задач одной биржи качаются одновременно
    stagger_start_seconds: float = 2.0         # шаг задержки между стартом задач
    stagger_jitter_seconds: float = 1.0        # случайный джиттер поверх шага
    inter_job_delay_seconds: float = 1.0       # пауза после завершения задачи
    max_retries_per_job: int = 5               # попыток на одну (биржа, пара, интервал)
    retry_backoff_seconds: float = 10.0        # начальная задержка перед повтором
    retry_backoff_multiplier: float = 2.0      # рост задержки с каждой попыткой
    retry_backoff_max_seconds: float = 180.0   # потолок задержки между попытками
    job_timeout_seconds: int = 3600            # таймаут на одну попытку загрузки

    def update_markets(self, markets: MarketDict) -> MarketDict:
        # Реальные данные качаются через CandlesFactory независимо от торговых
        # коннекторов, но фреймворку Hummingbot нужен хотя бы один рабочий
        # рынок, чтобы запустить скрипт — используем paper trade "заглушку".
        markets["kucoin_paper_trade"] = markets.get("kucoin_paper_trade", set()) | {"BTC-USDT"}
        return markets


class DownloadCandles(StrategyV2Base):
    """
    См. подробное описание в докстринге модуля.
    """

    def __init__(self, connectors: Dict[str, ConnectorBase], config: DownloadCandlesConfig):
        super().__init__(connectors, config)
        self.config = config

        if config.output_format not in ("parquet", "csv", "both"):
            raise ValueError("output_format должен быть parquet, csv или both")
        if config.output_format in ("parquet", "both") and not _PYARROW_AVAILABLE:
            raise ImportError(
                "output_format=parquet требует пакет pyarrow, но он не установлен в окружении. "
                "Установите его (`pip install pyarrow`) либо переключите output_format на csv."
            )

        self.save_dir = Path(config.save_dir) if config.save_dir else Path(data_path()) / "candles"
        self.save_dir.mkdir(parents=True, exist_ok=True)

        self.jobs: List[JobKey] = [
            (connector, trading_pair, interval)
            for connector, trading_pairs in config.markets.items()
            for trading_pair in trading_pairs
            for interval in config.intervals
        ]
        self._semaphores: Dict[str, asyncio.Semaphore] = {
            connector: asyncio.Semaphore(max(1, config.max_concurrent_per_exchange))
            for connector in config.markets
        }
        self.job_status: Dict[JobKey, str] = {job: "pending" for job in self.jobs}
        self._download_started = False
        self._download_finished = False

        self.logger().info(f"[DownloadCandles] {len(self.jobs)} задач(и) на скачивание, "
                           f"сохранение в: {self.save_dir} ({config.output_format})")

    def on_tick(self):
        if not self._download_started:
            self._download_started = True
            safe_ensure_future(self._run_all_jobs())

    async def _run_all_jobs(self):
        tasks = [
            asyncio.create_task(self._run_job(job, delay=i * self.config.stagger_start_seconds
                                              + random.uniform(0, self.config.stagger_jitter_seconds)))
            for i, job in enumerate(self.jobs)
        ]
        if tasks:
            await asyncio.gather(*tasks)

        self._download_finished = True
        ok = sum(1 for status in self.job_status.values() if status == "ok")
        failed = sum(1 for status in self.job_status.values() if status == "error")
        self.logger().info(f"[DownloadCandles] Готово: {ok} успешно, {failed} с ошибкой, "
                           f"всего {len(self.jobs)}")
        HummingbotApplication.main_application().stop()

    async def _run_job(self, job: JobKey, delay: float):
        await asyncio.sleep(delay)
        connector_name, trading_pair, interval = job
        semaphore = self._semaphores[connector_name]
        async with semaphore:
            try:
                await self._download_one(connector_name, trading_pair, interval)
                self.job_status[job] = "ok"
            except Exception as exc:
                self.logger().error(f"[DownloadCandles] {connector_name} {trading_pair} {interval}: "
                                    f"не удалось скачать после {self.config.max_retries_per_job} "
                                    f"попыток ({exc})")
                self.job_status[job] = "error"
            await asyncio.sleep(self.config.inter_job_delay_seconds)

    async def _download_one(self, connector_name: str, trading_pair: str, interval: str):
        try:
            candle = CandlesFactory.get_candle(CandlesConfig(
                connector=connector_name, trading_pair=trading_pair, interval=interval))
        except UnsupportedConnectorException as exc:
            self.logger().error(f"[DownloadCandles] {connector_name}: {exc}")
            return

        end_time = int(time.time())
        start_time = end_time - self.config.days_to_download * 24 * 60 * 60
        historical_config = HistoricalCandlesConfig(
            connector_name=connector_name, trading_pair=trading_pair, interval=interval,
            start_time=start_time, end_time=end_time,
        )

        backoff = self.config.retry_backoff_seconds
        last_exc = None
        for attempt in range(1, self.config.max_retries_per_job + 1):
            try:
                df = await asyncio.wait_for(candle.get_historical_candles(historical_config),
                                            timeout=self.config.job_timeout_seconds)
                self._save_df(connector_name, trading_pair, interval, df)
                return
            except Exception as exc:
                last_exc = exc
                if attempt >= self.config.max_retries_per_job:
                    break
                self.logger().warning(f"[DownloadCandles] {connector_name} {trading_pair} {interval}: "
                                      f"попытка {attempt}/{self.config.max_retries_per_job} "
                                      f"неудачна ({exc}), повтор через {backoff:.0f}с")
                await asyncio.sleep(backoff)
                backoff = min(backoff * self.config.retry_backoff_multiplier,
                             self.config.retry_backoff_max_seconds)
        raise last_exc

    def _save_df(self, connector_name: str, trading_pair: str, interval: str, df: pd.DataFrame):
        if df is None or df.empty:
            self.logger().warning(f"[DownloadCandles] {connector_name} {trading_pair} {interval}: "
                                  f"биржа не вернула данных")
            return

        df = df.copy()
        df.index = pd.to_datetime(df["timestamp"], unit="s")
        df.sort_index(inplace=True)
        df = df[~df.index.duplicated(keep="last")]

        formats = ["parquet", "csv"] if self.config.output_format == "both" else [self.config.output_format]
        for fmt in formats:
            path = self.save_dir / f"{connector_name}_{trading_pair}_{interval}.{fmt}"
            combined = df
            if path.exists():
                try:
                    existing = pd.read_parquet(path) if fmt == "parquet" else pd.read_csv(path, index_col=0, parse_dates=True)
                    combined = pd.concat([existing, df])
                    combined = combined[~combined.index.duplicated(keep="last")].sort_index()
                except Exception as exc:
                    self.logger().warning(f"[DownloadCandles] не удалось объединить с {path.name}, "
                                          f"перезаписываю ({exc})")

            if fmt == "parquet":
                combined.to_parquet(path, engine="pyarrow", compression="snappy", index=True)
            else:
                combined.to_csv(path, index=True)
            self.logger().info(f"[DownloadCandles] {connector_name} {trading_pair} {interval}: "
                               f"сохранено {len(combined)} строк -> {path.name}")

    def format_status(self) -> str:
        lines = [f"Задач всего: {len(self.jobs)}  |  Сохранение в: {self.save_dir}"]
        if self._download_finished:
            lines.append("Статус: завершено")
        elif self._download_started:
            lines.append("Статус: идёт скачивание...")
        else:
            lines.append("Статус: ожидание готовности...")
        lines.append("")
        for (connector_name, trading_pair, interval), status in self.job_status.items():
            lines.append(f"  {connector_name:20} {trading_pair:14} {interval:5} -> {status}")
        return "\n".join(lines)
