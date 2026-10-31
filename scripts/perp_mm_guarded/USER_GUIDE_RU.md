# Perp MM Guarded: инструкция пользователя

Поставляемый профиль: **binance_perpetual / BTC-USDT**, ONEWAY, плечо 1,
SAME_MARKET, shadow_mode=true. Это однобиржевой PMM без HIGH_GRID.
Bitfinex-коннектор сейчас не входит в поставку.

## Запускается стратегия, контроллер загружается автоматически

В Hummingbot CLI:

~~~text
start --v2 conf_perp_mm_guarded.yml
~~~

Цепочка загрузки:

~~~text
conf/scripts/conf_perp_mm_guarded.yml
  script_file_name: perp_mm_guarded_v2.py
    -> scripts/perp_mm_guarded_v2.py
    -> scripts/perp_mm_guarded/main.py (AncientFinchV2Config, AncientFinchV2)
  controllers_config: [pmm_mister_guarded.yml]
    -> conf/controllers/pmm_mister_guarded.yml
       controller_type: generic
       controller_name: pmm_mister_guarded
    -> controllers/generic/pmm_mister_guarded.py
       PMMisterGuardedConfig -> PMMisterGuarded
    -> PositionExecutor -> buy/sell супервизора -> NetPositionGuard -> биржа
~~~

В script_file_name указывается корневой файл scripts/perp_mm_guarded_v2.py
без префикса scripts/. Файл пакета perp_mm_guarded/main.py — реализация,
а не путь для штатного CLI-загрузчика. TradingCore не изменялся.

## Карта файлов, классов и модулей

Пути относительно корня репозитория: D:/hummingbot/hummingbot локально,
в штатном контейнере — /home/hummingbot.

| Класс / функция | Файл | Python-модуль |
|---|---|---|
| AncientFinchV2, AncientFinchV2Config — экспорт загрузчику | scripts/perp_mm_guarded_v2.py | scripts.perp_mm_guarded_v2 |
| PMMisterGuarded, PMMisterGuardedConfig; алиасы PMMisterSigned / PMMisterSignedConfig | controllers/generic/pmm_mister_guarded.py | controllers.generic.pmm_mister_guarded |
| PMMister, PMMisterConfig — базовый контроллер | controllers/generic/pmm_mister.py | controllers.generic.pmm_mister |
| AncientFinchV2Config, AncientFinchV2 | scripts/perp_mm_guarded/main.py | scripts.perp_mm_guarded.main |
| MarketRegime, ExecutionState, GridDirection, RiskPolicyId, MediumPositionPolicy, MarketType, BasisMode, InventoryMode, FeeAssumptionMode, ReservationMode, PositionModeName, AncientFinchCoreConfig | scripts/perp_mm_guarded/config.py | scripts.perp_mm_guarded.config |
| Повторный экспорт контроллера | scripts/perp_mm_guarded/pmm_controller.py | scripts.perp_mm_guarded.pmm_controller |
| InventoryError, InventorySide, InventoryStatus, InventoryLot, ReductionResult, InventoryGuard | scripts/perp_mm_guarded/inventory_guard.py | scripts.perp_mm_guarded.inventory_guard |
| LedgerError, LedgerSide, OpenLot, LedgerSnapshot, StrategyLedger | scripts/perp_mm_guarded/strategy_ledger.py | scripts.perp_mm_guarded.strategy_ledger |
| GuardError, OrderSide, OrderIntent, ReservationState, GuardContext, OrderReservation, GuardDecision, NetPositionGuard | scripts/perp_mm_guarded/net_position_guard.py | scripts.perp_mm_guarded.net_position_guard |
| MarkoutError, FillSide, PendingMarkout, MarkoutMultipliers, MidPriceObservation, MarkoutTracker | scripts/perp_mm_guarded/markout_tracker.py | scripts.perp_mm_guarded.markout_tracker |
| TransitionContext, StateDecision, AncientFinchStateMachine | scripts/perp_mm_guarded/state_machine.py | scripts.perp_mm_guarded.state_machine |
| RegimeNotReady, RegimeDataError, RegimeMetrics, RegimeDecision, RegimeState, RegimeEngine | scripts/perp_mm_guarded/regime_engine.py | scripts.perp_mm_guarded.regime_engine |
| TrendNotReady, TrendDataError, TrendDirection, TrendMetrics, TrendEngine | scripts/perp_mm_guarded/trend_engine.py | scripts.perp_mm_guarded.trend_engine |
| BollingerNotReady, BollingerDataError, BollingerMetrics | scripts/perp_mm_guarded/bollinger.py | scripts.perp_mm_guarded.bollinger |
| DataGuardState, DataHealthInput, DataGuardDecision, DataQualityGuard | scripts/perp_mm_guarded/data_guard.py | scripts.perp_mm_guarded.data_guard |
| AccountRiskSnapshot, RiskDecision, RiskManager | scripts/perp_mm_guarded/risk_manager.py | scripts.perp_mm_guarded.risk_manager |
| StateStoreError, RecoveryMode, RecoveryResult, AtomicStateStore | scripts/perp_mm_guarded/state_store.py | scripts.perp_mm_guarded.state_store |
| CapacityError, CapacityBounds, CapacitySnapshot | scripts/perp_mm_guarded/capacity_policy.py | scripts.perp_mm_guarded.capacity_policy |
| GridGeometryError, GridGeometry | scripts/perp_mm_guarded/grid_geometry.py | scripts.perp_mm_guarded.grid_geometry |
| GridRiskError, CandidateLevel, PositionLot, GridRiskResult | scripts/perp_mm_guarded/grid_risk.py | scripts.perp_mm_guarded.grid_risk |

pmm_controller.py — повторный экспорт контроллера, отдельного запуска нет.
__init__.py экспортирует расчётный пакет. backtest_ancient_finch.py —
вспомогательный бэктест, он не участвует в запуске и не доказывает live-доходность.

GridLevelSpec отсутствует в текущем ядре. Прежний код ожидал незавершённую
интеграцию точных price/amount_base/take_profit уровней с GridExecutor.
Штатный GridLevel хранит amount_quote и состояние ордеров; подмена неверна.
PMM-супервизор от этой интеграции освобождён, enable_high_grid=true отклоняется.
Расчётные grid_geometry.py и grid_risk.py сохранены для совместимости пакета.

| Конфиги и данные | Путь |
|---|---|
| Рабочий YAML стратегии | conf/scripts/conf_perp_mm_guarded.yml |
| Рабочий YAML контроллера | conf/controllers/pmm_mister_guarded.yml |
| Копия профиля стратегии | scripts/perp_mm_guarded/conf/conf_perp_mm_guarded.yml |
| Копия профиля контроллера | scripts/perp_mm_guarded/conf/pmm_mister_guarded.yml |
| Финансовое состояние | data/perp_mm_guarded_state.json |
| Тесты | test/scripts/perp_mm_guarded/test_perp_mm_guarded.py |

Редактируются рабочие YAML в conf/scripts/ и conf/controllers/. При изменении
поставляемого шаблона синхронизируются обе копии; это проверяет тест.
Серверные пользовательские YAML не следует перезаписывать шаблоном без сверки.

## Параметры и ограничения

- execution_connector / connector_name: binance_perpetual; execution_trading_pair /
  candles_trading_pair / trading_pair: BTC-USDT. Параметры контроллера супервизор
  обновляет одной валидированной заменой модели.
- SAME_MARKET требует совпадения connector и pair свечей и исполнения.
  Межбиржевые режимы basis пока явно отклоняются, а не получают фиктивный ноль.
- Примеры комиссий: вход 0.0002, выход 0.0005. Это настраиваемые предположения,
  а не тариф вашего аккаунта. Выход оценён консервативно с учётом taker.
  Проверьте ставки перед live. Фактические комиссии и funding учитываются отдельно.
- Обычный защищённый PMM-выход учитывает конкретный FIFO-объём, комиссии,
  funding и min_exit_edge. Итоговые цена и объём проверяются после округления.
  Аварийное закрытие при HALT может фиксировать убыток; прибыль не гарантируется.
- Shadow читает данные, но не отправляет buy/sell/cancel и не меняет плечо/режим.
- Отменяемая заявка занимает capacity до подтверждения. После fill новые
  размещения ждут сверки ledger с позицией коннектора.
- Комиссия в неизвестном токене не заменяется нулём: она сохраняется до
  конвертации. В status видно pending_fee_conversions; финансовые решения удерживаются.
- BINANCE_MARGIN_BALANCE использует реальные margin balance, maintenance/margin
  ratio и liquidation price. Данные получает существующий polling коннектора
  каждые 5 секунд; отсутствие или устаревание данных блокирует торговлю.
- Нужен выделенный рынок/аккаунт без параллельной ручной торговли этим инструментом.
  Неизвестные ордера и расхождения позиции блокируют новые заявки.
- Смена спреда, весов или shadow_mode не обнуляет ledger, HWM, дневной убыток и HALT.
  Аналитика при необходимости прогревается заново. Капитал меняется через
  manual_capital_reset() после предусмотренных проверок.
- Чужой рынок, повреждение state или неоднозначный резерв после сбоя блокируют
  запуск с сохранением файла. Не удаляйте state для обхода HALT.
  Старый schema-v3 читается только при доказуемой совместимости идентичности.

## Коротко: что копировать на сервер и как запустить

Используйте существующую установку той же версии Hummingbot; версия базы —
hummingbot/VERSION. Произвольный latest не считается проверенной средой.

1. Скопируйте с сохранением путей:
   - scripts/perp_mm_guarded/ с Python-файлами, без __pycache__;
   - scripts/perp_mm_guarded_v2.py;
   - controllers/generic/pmm_mister_guarded.py и совместимый
     controllers/generic/pmm_mister.py;
   - YAML в conf/scripts/conf_perp_mm_guarded.yml и
     conf/controllers/pmm_mister_guarded.yml.
2. Обязательно перенесите изменения ядра:
   - hummingbot/connector/derivative/binance_perpetual/binance_perpetual_derivative.py
     — BinancePerpetualDerivative, account risk telemetry;
   - hummingbot/strategy_v2/executors/executor_base.py
     — ExecutorBase, OrderSubmissionPending, ожидание durable-резерва.
3. Сохраните серверные ключи, пользовательские конфиги, data/ и logs/.
   Не перезаписывайте серверный state локальным. Проверьте комиссии и лимиты.
   Оставьте shadow_mode: true.

**Docker Compose:** scripts, controllers, conf разместите в существующих volumes.
Для ядра нужен собственный образ: в существующем docker-compose.yml используйте
build: {context: ., dockerfile: Dockerfile} вместо
image: hummingbot/hummingbot:latest. Затем:

~~~bash
docker compose build hummingbot
docker compose up -d hummingbot
docker attach hummingbot
~~~

**Исходники:** обновите файлы существующего собранного checkout, активируйте
его штатное Python-окружение и из корня запустите:

~~~bash
./start
~~~

Далее внутри Hummingbot CLI:

~~~text
connect binance_perpetual
start --v2 conf_perp_mm_guarded.yml
status
~~~

Проверьте рынок, shadow_mode, сверку позиции, свежесть account telemetry и
отсутствие новых биржевых заявок. Для live сначала выполните stop, затем
установите shadow_mode: false в рабочем YAML и повторите start.
Сохранённый HALT автоматически не снимается. Stop отменяет управляемые заявки
и сохраняет остаток позиции; это не команда немедленного выхода в кэш.

Позднее Bitfinex потребует установленного совместимого bitfinex_perpetual,
согласованных пар, свечей, телеметрии и комиссий. Замена имени в YAML сама
по себе не создаёт коннектор и реализацию межбиржевого basis.

## Проверка

~~~bash
python -m pytest -q test/scripts/perp_mm_guarded/test_perp_mm_guarded.py
~~~

На Windows добавьте -o timeout_method=thread. Тест штатного загрузчика требует
собранных Cython-модулей; без них он явно пропускается. Изолированные unit-тесты
шлюза не заменяют compiled-проверку и серверный shadow-прогон.
