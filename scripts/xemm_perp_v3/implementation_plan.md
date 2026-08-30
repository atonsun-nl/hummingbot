# План исправления ошибок XEMM Perp Tiered Scanner v3.7

## Краткое описание проблемы

Анализ лога `logs_conf_v2_xemm_perp_tiered_scanner_3_7.log` выявил **5 ключевых проблем**, требующих исправления в скрипте и его модулях.

---

## Проблема 1: Односторонне закрытый хедж — бесконечный цикл close-cancel-requeue

### Описание
Для **LAB-USDT** (строки 252–341 лога): одна сторона хеджа (SHORT на bitget) закрылась раньше, а вторая (LONG на binance) осталась. `hedge_manager` продолжает пытаться закрыть ОБОИ стороны, отправляя `SELL CLOSE` на binance, который через 15с отменяется и снова ставится — бесконечный цикл:
```
[CLOSE-HFT-PRE] LAB-USDT LONG@binance amt=25.0000 SHORT@bitget amt=0.0000
[CLOSE-HFT-SENT] SELL CLOSE LAB-USDT on binance -> oid=...
[CLOSE-HFT-SKIP] SHORT side of LAB-USDT on bitget already closed
... (15 секунд)
[CLOSE-CANCEL] Cancelled stale LIMIT close ... on binance LAB-USDT (age=15s)
[CLOSE-REQUEUE] BejGLXpi requeued for re-evaluation
```
Цикл повторялся **4 раза** (строки 259→341), пока SELL CLOSE наконец не исполнился.

**Корневая причина**: `close_hedges_by_executable_pnl()` использует `amount` из оригинального открытия, а не реальный размер оставшейся позиции. Также `pending_close_eids` не обновляется корректно при частичном закрытии одной стороны — `requeue` сбрасывает `pending_close_eids`, но не учитывает, что одна сторона уже DONE.

### Файл: [hedge_manager.py](file:///d:/Hummingbot/hummingbot/scripts/xemm_perp_v3/hedge_manager.py)

### Что исправить
1. **Строки 218–244**: При отправке close-ордеров использовать `Decimal(str(long_sz))` / `Decimal(str(short_sz))` (актуальный размер позиции) вместо `amount` (оригинальный размер). Это предотвратит отправку ордера на 25.26 когда позиция = 25.00.
2. **Строки 256–262**: Если одна сторона уже закрыта (`long_oid` есть, `short_oid` нет), `pending_close_eids` добавляется, но при `monitor_and_cancel_stale_close_orders` requeue происходит и снова попадает в цикл. Нужно: если только одна сторона нуждается в закрытии и это LIMIT ордер — пометить eid как «частично закрытый», и при следующем requeue отправлять только одну сторону.
3. Добавить **максимальное число попыток requeue** (например 10), после которого перейти к MARKET close или пометить как done и залогировать предупреждение.

---

## Проблема 2: TRADOOR-USDT — аналогичный бесконечный цикл, но хуже

### Описание
Для **TRADOOR-USDT** (строки 375–968 лога) та же проблема, но ещё масштабнее:
- Открытие: 19:38:29
- Начало close-цикла: 19:38:39 (через 10 сек!)  
- Цикл продолжался до 19:42:07 (218 секунд) — **14+ итераций** close → cancel → requeue
- NetPnL постоянно отрицательный (-0.1% до -0.4%), но система всё равно пытается закрыть через LIMIT ордера
- Только ручное закрытие пользователем на bitget (строка 968) прервало цикл

**Дополнительная проблема**: система пытается закрывать хедж с NetPnL=-0.424% при cost=0.241% — т.е. закрытие будет убыточным. Нужен переход на MARKET после N неудачных попыток.

### Файл: [hedge_manager.py](file:///d:/Hummingbot/hummingbot/scripts/xemm_perp_v3/hedge_manager.py)

### Что исправить
1. **Строка 160**: `force_close = holding_sec >= max_hold` — нужно добавить вторую проверку: `requeue_count >= max_requeue_attempts` (новый параметр, рекомендуемое значение = 5–8 попыток).
2. Добавить **счётчик requeue** в `completed_hedges[eid]` — инкрементировать при каждом `[CLOSE-REQUEUE]`.
3. При достижении лимита requeue — перейти на `OrderType.MARKET` вместо `OrderType.LIMIT`.
4. **Строки 195–207**: Цена LIMIT close рассчитывается с `half_target`, что при отрицательном PnL даёт цену далеко от рынка. Нужно: если PnL отрицательный, использовать best bid/ask напрямую (или с минимальным отступом в 1 tick), а не формулу через target.

---

## Проблема 3: Ошибка "Not enough margin" — бесконечный retry для RAVE-USDT

### Описание
Строки 859–982 лога: скрипт пытается открыть позицию по RAVE-USDT, но Bitget отказывает в установке leverage из-за активных позиций. После этого `validate_sufficient_balance` возвращает insufficient balance, executor останавливается, но **каждый тик** создаётся новый executor action для RAVE-USDT:
```
[LAZY SETUP] ... Error setting leverage 5 for RAVE-USDT: cannot change leverage because active positions exist
Not enough margin to open PerpXEMM (bitget_perpetual RAVE-USDT / binance_perpetual RAVE-USDT)
```
Это повторяется **25+ раз** за 30 секунд!

### Файлы:
- [main.py](file:///d:/Hummingbot/hummingbot/scripts/xemm_perp_v3/main.py) (строки 406–410, 431–510)
- [risk_manager.py](file:///d:/Hummingbot/hummingbot/scripts/xemm_perp_v3/risk_manager.py) (строки 242–271)

### Что исправить
1. **risk_manager.py, строка 270**: `setup_pairs.add(trading_pair)` добавляется ВСЕГДА, даже при ошибке. Нужно добавлять только при `success=True`. При `success=False` пара НЕ должна попадать в `setup_pairs`, и `lazy_setup_pair` должен вернуть `False`.
2. **main.py, строки 406–410**: При `lazy_setup_pair` возвращающем `False` пара не добавляется в `_active_pairs`, но `determine_executor_actions` на следующем тике снова предлагает эту пару через `get_top_pairs` → `to_add`. Нужно: при неудачной настройке добавить пару во временный blacklist (`_failed_setup_pairs` с timeout 5 мин), чтобы не спамить каждый тик.
3. **main.py, строка 407**: Добавить проверку — если пара уже в `_failed_setup_pairs`, пропустить без повторной попытки setup.

---

## Проблема 4: Ложная информация об открытых ордерах

### Описание
Пользователь сообщает, что реальные ордера были только по **LAB-USDT** и **TRADOOR-USDT**, но лог показывает попытки открытия для BSB-USDT, IDOL-USDT и других пар (строки 112–124 — setup/leverage), а в Scan-сообщениях появляется **TRADOOR-USDT дважды** (строка 694):
```
Top: TRADOOR-USDT=0.568%, TRADOOR-USDT=0.350%, PIEVERSE-USDT=0.285%
```

**Корневая причина**: TRADOOR-USDT попадает и в WS-tier и REST-tier одновременно (после promote пара добавляется в `ws_universe`, но остаётся в `rest_universe`). `scan_and_rank_pairs` обрабатывает обе вселенные отдельно, добавляя одну и ту же пару дважды.

### Файл: [spread_engine.py](file:///d:/Hummingbot/hummingbot/scripts/xemm_perp_v3/spread_engine.py) (строки 217–265)

### Что исправить
1. **Строки 231–237**: Добавить фильтр `if pair not in self.ws_universe:` перед обработкой REST-пар, чтобы уже промоутированные пары не дублировались.
2. Или альтернативно: при promote (строки 311–314) удалять пару из `rest_universe`.
3. **spread_engine.py, строка 313**: После `self.ws_universe.append(pair)` добавить:
   ```python
   if pair in self.rest_universe:
       self.rest_universe.remove(pair)
   ```

---

## Проблема 5: ORDER-AUDIT stacktrace спам

### Описание
Каждый CLOSE ордер сопровождается полным stacktrace (6 фреймов) в логе, что засоряет лог и затрудняет чтение. Это происходит из-за monkey-patch в `position_auditor.py` (строки 95–133).

### Файл: [position_auditor.py](file:///d:/Hummingbot/hummingbot/scripts/xemm_perp_v3/position_auditor.py) (строки 103–127)

### Что исправить
1. Изменить уровень логирования с `self.logger.warning` на `self.logger.debug` для stacktrace (строки 108–111, 121–124).
2. Или убрать `traceback.format_stack()` и оставить только однострочное сообщение о CLOSE ордере.

---

## Последовательный план действий

### Шаг 1: hedge_manager.py — Исправить размер close-ордера
- Использовать актуальный размер позиции (`long_sz` / `short_sz`) вместо `amount` при отправке close-ордеров
- Строки 219 и 233: `amount` → `Decimal(str(long_sz))` / `Decimal(str(short_sz))`

### Шаг 2: hedge_manager.py — Добавить счётчик requeue и escalation в MARKET
- Добавить поле `requeue_count` в `completed_hedges[eid]`
- При каждом requeue инкрементировать счётчик
- При достижении порога (config: `max_close_requeue_attempts`, default=5) — перейти на `OrderType.MARKET`
- Добавить параметр в config.py

### Шаг 3: hedge_manager.py — Улучшить LIMIT цену при отрицательном PnL
- Если `executable_net < 0` при LIMIT close — использовать `long_bid` / `short_ask` с отступом в 1 tick, а не формулу с `half_target` от entry price

### Шаг 4: risk_manager.py — Не добавлять пару в setup_pairs при ошибке
- Строка 270: `setup_pairs.add(trading_pair)` только при `success=True`

### Шаг 5: main.py — Добавить temporary blacklist для пар с failed setup
- Новый dict `_failed_setup_pairs: Dict[str, float]` (pair → timestamp)
- При неудачном `lazy_setup_pair` — добавить пару в blacklist на 5 мин
- В `determine_executor_actions` → `to_add` цикле — пропускать пары из blacklist
- Очищать истёкшие записи в blacklist

### Шаг 6: spread_engine.py — Убрать дублирование пар в ranking
- При promote: удалять пару из `rest_universe`
- Или в `scan_and_rank_pairs`: исключить WS-пары из REST-сканирования

### Шаг 7: position_auditor.py — Понизить уровень stacktrace
- `self.logger.warning` → `self.logger.debug` для ORDER-AUDIT stacktrace

### Шаг 8: config.py — Добавить новый параметр
- `max_close_requeue_attempts: int = 5` — максимум попыток LIMIT close до перехода на MARKET

### Шаг 9: Тестирование
- Проверить сборку и запуск скрипта
- Проверить корректность поведения при односторонне закрытом хедже
- Проверить отсутствие спама "Not enough margin"
- Проверить отсутствие дублей в ranking

---

## Open Questions

> [!IMPORTANT]
> 1. Какое максимальное число попыток LIMIT close до перехода на MARKET предпочтительно? По умолчанию предлагаю 5 (= 75 секунд при timeout=15s).
> 2. Сколько минут держать пару в blacklist после неудачного setup? Предлагаю 5 мин.
> 3. Нужно ли полностью убрать stacktrace из ORDER-AUDIT или оставить на уровне DEBUG?
