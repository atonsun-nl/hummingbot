# Ревью интеграции Lighter Perpetual в XEMM v4


<a id="r3-11-closed"></a>
## Независимая приёмка и закрытие R3-11

28.12.2026 · независимый ревьюер (`Independent R3-11 Reviewer`, read-only аудит и прогон в отдельных временных SQLite-базах). Проверен рабочий патч R3-11 поверх неизменённого коммита `7a6f01b803025a4b7955b39c673a56c45849a81f` (`Fix XEMM position restore accounting`). Сторонние правки (`scripts/ancient_finch_v2/strategy_ledger.py`, `test/hummingbot/scripts/test_xemm_perp_v4_close_lifecycle.py`, неотслеживаемые файлы Lighter latency) не затрагивались.

**Решение — R3-11 · P2 · CLOSED (родительское требование R2-16 · CLOSED).** Все критерии контракта учёта `POSITION_HOLD`, разграничения обычных и XEMM-строк, консолидации legacy `ONEWAY`-снимков без задвоения, сохранения `HEDGE`-позиций, обработки потери/возврата FX и отображения `N/A (FX pending)` подтверждены независимыми проверками без регрессий.

### Суть патча поверх `7a6f01b80`

- **Происхождение строк (`xemm_bucket`):** обычные позиции явно записываются с `xemm_bucket = "STANDARD"`, XEMM — с `"NET"` (`ONEWAY`) или `"BUY"`/`"SELL"` (`HEDGE`), `NULL` остаётся для legacy pre-migration строк. Автоактивация standalone `main` срабатывает только по XEMM `POSITION_HOLD` исполнителям или строкам с `xemm_bucket in ("NET", "BUY", "SELL")`.
- **Классификация legacy `NULL`-строк:**
  1. нет XEMM `POSITION_HOLD` исполнителей на рынке (или на стороне в `HEDGE`) → обычная (`value_in_usdt=False`);
  2. есть явная XEMM-строка для кандидатного бакета → обычная (`value_in_usdt=False`);
  3. есть только XEMM и нет обычных `POSITION_HOLD` исполнителей → legacy XEMM (`value_in_usdt=True`);
  4. есть оба типа исполнителей без явного XEMM-бакета → хронологический replay (допуск `Decimal("0.000001")` под `SqliteDecimal(6)`); при неоднозначности остаётся `value_in_usdt=False`, выставляется `valuation_uncertain=True` и warning.
- **Консолидация двух legacy `NULL`-строк `BUY`/`SELL` в `ONEWAY`:** наивное сложение исключено; используются полный и суффиксный кумулятивный replay (Cases A/B), проверка непересекающихся side-снимков (Case C) и безопасный fallback `valuation_uncertain=True` с пропуском сумм в тоталах отчёта (Case D). В `MarketsRecorder.update_or_store_position` устаревшие ID (`superseded_ids`) удаляются атомарно только в пределах того же рынка, только при `xemm_bucket IS NULL` и с исключением `kept_id`.
- **Защита от коллизий `db_id`:** `_hold_from_db_row` всегда сохраняет `position_hold.db_id = db_position.id`; в `update_or_store_position` для обычного scope (`NULL`/`"STANDARD"`) сначала выполняется поиск по `Position.id`, затем fallback по `Position.side`, чтобы смена направления восстановленной обычной позиции не перезаписала legacy XEMM-строку.

### Независимые проверки и результаты

Окружение: Windows Python `3.12.13` (`C:\Users\Professional\miniconda3\envs\quants-lab\python.exe`), существующая нативная сборка `C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n`, `git diff --check` exit `0`.

| Набор / сценарий | Результат | Время теста (wall) | Exit |
|---|---|---:|---:|
| `common` | **273 passed**, 0 failed, 0 skipped | 14,340 с (30,89 с) | 0 |
| `xemm` (включая усиленные R3-11 тесты) | **144 passed**, 0 failed, 0 skipped | 53,429 с (69,61 с) | 0 |
| `lighter` | **117 passed**, 0 failed, 0 skipped | 16,902 с (31,93 с) | 0 |
| `test.hummingbot.model.db_migration.test_transformations` | **9 passed**, 0 failed, 0 skipped | 1,386 с (10,51 с) | 0 |

Итого **543 уникальных штатных нативных теста** passed, 0 failures, 0 errors, 0 skips. *(Сохраняются прежние ожидаемые тестовые логи: `ClientConnectionError` / `RuntimeWarning` AsyncMock в `common`, ожидаемый warning неоднозначного legacy ONEWAY в `xemm`, отрицательный user-stream тест в `lighter`, инжектированный сбой копирования в `test_transformations`.)*

| Адверсарный SQLite-сценарий | Проверка | Результат |
|---|---|---|
| Scenario A (`ReviewMixed`) | Обычный `PositionExecutor` + `PerpXEMMExecutor` на `main`/`maker/TEST-USDC` при `USDC-USDT=0.98` во всех 3 состояниях БД (`standard`, `null_ordinary`, `all_null_legacy`), потеря/возврат FX, `StrategyV2Base.format_status()` | **PASS**: 3 позиции, `fee=0.1701`, `vol=299`, FX `None` → `(False, False, False)` и `N/A (FX pending)` во всех 10/10 ячейках, возврат `0.98` → `0.1701`/`299` |
| Scenario B (`ReviewMixed` counter XEMM) | Встречные XEMM-позиции: `ONEWAY` и `HEDGE` на maker | **PASS**: `ONEWAY` → 2 строки (`NET`/`NET`, `fee=0.1402`); `HEDGE` → 3 строки (`BUY`/`SELL`/`NET`, `fee=0.1402`) |
| Scenario C (`LegacyReview`, standalone) | `cumulative_full`, `cumulative_suffix_pruned`, `disjoint`, `missing`, `hedge` | **PASS**: `cumulative_full` (`vol=300, fee=0.09`, 1 `NET`, доп. fill → `398/0.1194/0/realized=2`), `suffix_pruned` (`300/0.09`, 1 `NET`), `disjoint` (`net=0, realized=2, 202/0.0606`, 1 `NET`), `missing` (`valuation_uncertain=True`, `(False, False, False)`, `vol=0, fee=0`, 1 `NET`), `hedge` (2 строки `BUY`/`SELL`) |
| Scenario D (матрица R3-11 2×2) | `standalone ∈ {False, True}` × `legacy ∈ {False, True}` | **PASS**: `fee=0.0701`, `vol=199`, без задвоения, смена направления сохраняет `id` |
| Scenario E (коллизия `db_id`) | Legacy `NULL` ordinary `BUY` + legacy `NULL` XEMM `SELL` на одном рынке, переворот обычной в `SELL` (включая Extra E2: сохранение только обычной строки) | **PASS**: строки обновляются независимо по своим `id`, XEMM не перезаписывается |

### Неблокирующие информационные примечания

1. `valuation_uncertain` хранится только в памяти: после сохранения консолидированной `NET`-строки (Scenario C `missing`) и удаления устаревшей `NULL`-строки повторный рестарт загружает одну `NET`-строку с `valuation_uncertain=False` (аналогично неоднозначной Case 4, сохранённой как `"STANDARD"`).
2. Если совершенно новая обычная позиция со свежим UUID сохраняется на том же рынке и стороне *до* восстановления/апгрейда legacy `NULL` XEMM-строки, side-fallback в `ordinary_scope` совпадёт с этой `NULL`-строкой; штатный запуск сначала загружает существующие строки с `db_id`.

### Контрольные SHA256 принятого патча R3-11

| Файл | SHA256 |
|---|---|
| `hummingbot/model/position.py` | `7231D5AE814F9FB2267EAA82D5D83CACBCF03CA9AA49D6EC161F0E28ADCB0743` |
| `hummingbot/connector/markets_recorder.py` | `77FF8BD9C106BEB597E2A611D4AFBC9975EB20E46701822B828C2CD35F8C2F0F` |
| `hummingbot/strategy_v2/executors/executor_orchestrator.py` | `9F9C0708EA4D4F8655C0A65A6247FDA9A060DA2B8B880B8F6D4A7A095DD39CFF` |
| `test/hummingbot/scripts/test_xemm_perp_v4_native_contracts.py` | `5A9CC30A50586FF731B4E687E6ED5BD7F3B0E00C565AB885959CBACB0594E19A` |

[Реестр](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#r3-11-closed) · [Статус очереди](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#r3-11-closed).

---


<a id="r3-11-storage-acceptance"></a>
## Повторная независимая приёмка R3-11

28.12.2026 · два независимых ревьюера. Проверен рабочий патч относительно HEAD `5ba389c36a4a0a96cb91acc8f234da6d41e68511`. Diff исправления включает 7 production-файлов (+102/−28) и три тестовых файла. В дереве также были предыдущие правки трёх документов, пользовательская правка `scripts/ancient_finch_v2/strategy_ledger.py`, один `import re` в `test_xemm_perp_v4_close_lifecycle.py` и файлы latency. Ревьюеры запускали наборы на этом снимке. При этой приёмке обновлены три документа.

**Решение — R3-11 · P2 · OPEN.** Исходный репродьюсер проходит во всех четырёх комбинациях standalone/контроллер и старые/новые строки. Сохраняются 0,0701 USDT комиссий и 199 USDT оборота, оценка после исчезновения и возврата FX. Однако два дополнительных SQLite-сценария нарушают тот же критерий согласованности и однократного учёта POSITION_HOLD. Связь с R2-16. Оба сценария остаются под R3-11.

### Обычная позиция на том же рынке получает оценку XEMM

**Воспроизведение.** Через нативный `get_all_reports → store_executor → store_all_positions` записать XEMM POSITION_HOLD и обычный PositionExecutor POSITION_HOLD на одном контроллере `main` и рынке maker `TEST-USDC`. Использовать SQLite со схемой патча и курс 0,98. XEMM создаёт две строки NET с комиссиями 0,03 USDC и 0,0407 USDT, обычная позиция создаёт строку с незаполненным `xemm_bucket` и комиссией 0,1 в прежней оценке. Загрузить новый ExecutorOrchestrator.

**Ожидалось.** Три позиции, обычная строка сохраняет прежнюю оценку, итоговая комиссия остаётся 0,1701. **Получено.** Три позиции загружены с `value_in_usdt=True`. Комиссия обычной позиции повторно пересчитана, итог 0,1681. Нативный `ReviewMixed.test_ordinary_same_market_keeps_valuation_on_restore` упал на равенстве 0,1701 и 0,1681.

**Происхождение.** Регрессия исправления R3-11 в рабочем diff относительно `5ba389c36`. Новое сопоставление использует только ключ контроллер/коннектор/пара и трактует любую строку без метки как старую XEMM, даже при наличии отдельной новой XEMM-строки. База не применяла этот вывод. Строки рабочего снимка — `executor_orchestrator.py:253–260,279–291,323–335`.

### Старые BUY и SELL одного рынка остаются двумя NET-позициями

**Воспроизведение.** В SQLite записать обычным MarketsRecorder две строки одного ONEWAY рынка `main/maker/TEST-USDT` без `xemm_bucket`, BUY с объёмом позиции 1 и SELL с объёмом 1, и сохранённый нативный XEMM POSITION_HOLD для этого рынка. Создать standalone оркестратор и вызвать `store_all_positions()`.

**Ожидался** один нетто-остаток по рынку. **Получены** два `PositionHold` с `side=None` и две повторно сохранённые строки `NET` с прежними ID. Пример с нативным оборотом 100 и 300 и комиссиями 0,03 и 0,09 дал оборот 400 и комиссию 0,12. Доказано наличие двух нетто-позиций. Характер старых снимков определяет, какие суммы можно складывать. Следующее исполнение добавляется только к первой позиции по `next(...)`. `LegacyReview.test_two_historical_net_snapshots` упал на проверке одной строки (1 != 2).

**Происхождение.** Остаток R3-11 при восстановлении старой БД. В базе recorder сопоставляет строки по стороне и мог сохранять обе стороны одного рынка. Новый loader придаёт им один логический bucket, но сохраняет ранние ID по отдельности. Строки рабочего снимка — `executor_orchestrator.py:279–291,323–355,526–550,718–719`, `markets_recorder.py:259–269`.

### Независимые проверки

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\bootstrap.py" $t common
& $p -B "$t\bootstrap.py" $t xemm
# Пролог bootstrap, модуль миграций и адресные сценарии передавались через stdin.
& $p -B - $t
~~~

| Проверка | Результат |
|---|---|
| Common, включая формат статуса при неполном обороте | 273 passed, 18,120 с, exit 0 |
| XEMM, включая штатное воспроизведение после сохранения | 142 passed, 57,078 с, exit 0 |
| Модуль миграций и отдельный тест legacy NET | 9 штатных passed, 1 дополнительный failed, 1,925 с, exit 1 |
| Адресный `ReviewMixed` | 1 passed, 1 failed, 0,761 с, exit 1 |
| `git diff --check` | exit 0 |

В нативном сценарии `ReviewMixed.test_same_market_oneway_and_hedge_no_duplicates` встречные новые XEMM-позиции проходят повторное сохранение. ONEWAY даёт 2 строки по двум рынкам, HEDGE на maker даёт 3 строки, комиссия 0,1402 сохраняется. Common сохранил известное предупреждение о невыжданном AsyncMock. Всего 424 штатных нативных теста прошли. Два падения адресных проверок зафиксированы отдельно.

Контрольные SHA256 рабочего патча:

| Файл | SHA256 |
|---|---|
| `hummingbot/connector/markets_recorder.py` | `938759988131FFAF16578670C160536A743256BA7450966D735BA0B7FC5A7564` |
| `hummingbot/model/db_migration/transformations.py` | `E7B33F7BCFDA5E549D9DC8D858308D97CFECF17CB43CFE970E7FF816CE05F13F` |
| `hummingbot/model/position.py` | `0CCD3DECB9165C4F9A688C368BD3A19E70219F890680167ED48847F64491D61F` |
| `hummingbot/model/sql_connection_manager.py` | `83E923B570EB23ADDE29893D83CE9E90E3E6B51ACE6BDD785DEFCBB0F0986F35` |
| `hummingbot/strategy/strategy_v2_base.py` | `0B640FB49C37573C4C7791FB0261AC2AA62727CB36EE3B5842E463690E2FF79D` |
| `hummingbot/strategy_v2/executors/executor_orchestrator.py` | `0A91DB9A7BC767E76DF8AB1BF4C8E8771F36BFA03C1234F39CB0FBAC3A97CB62` |
| `hummingbot/strategy_v2/models/executors_info.py` | `7DBB8604A64CA8ECA5B71288E0C9BF2DBD6B6B163A628F0B6036ABE251F33B1C` |
| `test/hummingbot/model/db_migration/test_transformations.py` | `D5D2DEC533EAA44287A2DBCB6880B65FEAEF0BD8C0CC516ADD10DA741800B99C` |
| `test/hummingbot/scripts/test_xemm_perp_v4_native_contracts.py` | `6E0E14C5BEFB3BA5A1D25834F3A584B91F95B665520E2D49AB293EA85E1FBE04` |
| `test/hummingbot/strategy/test_strategy_v2_base.py` | `35F139B34A214806D534E6E5A73260F4FF2CD52093878DEF2194303C01D81FB7` |

Из одного принятого к проверке ID возвращён один, заблокированных нет. Новых самостоятельных ID нет. [Реестр](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#r3-11-storage-acceptance) · [Следующий пакет](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#r3-11-storage-acceptance).

---

<a id="r3-11-storage-fix"></a>
## R3-11 — восстановление POSITION_HOLD из SQLite

28.12.2026 · исполнитель · рабочий патч поверх `5ba389c36a4a0a96cb91acc8f234da6d41e68511`. Причины из независимой приёмки воспроизведены по отдельности. [Прежние доказательства](#acceptance-5ba389c36).

- Схема Position хранит `xemm_bucket`: NET для общей позиции ONEWAY, BUY/SELL для отдельных позиций HEDGE. Этот признак также сохраняет необходимость FX для нативных сумм. При обновлении сохранённой позиции её ID остаётся тем же даже при смене направления нетто-позиции. Сохраняются накопленные комиссии и реализованный PnL.
- Миграция `2026122801` добавляет необязательное поле. Старые строки XEMM опознаются по сохранённым исполнениям POSITION_HOLD для того же контроллера и рынка. Оркестратор включает standalone `main` при наличии такого учёта или нового признака в Position.
- Если курс ноги недоступен, отчёт помечает общую оценку и полный оборот как недоступные. Нативный объём позиции остаётся в её строке, а числовой оборот отчёта содержит оценённую часть с признаком `volume_available=False`.

Адресный тест `test_position_hold_restores_both_legs_and_fx_from_sqlite` использует реальное сохранение и новый оркестратор. Он проверяет четыре комбинации standalone/контроллер и старые/новые строки, комиссии 0,0701 USDT и оборот 199 USDT, повторное чтение, потерю/возврат курса и обновление одной строки при смене стороны. Тест `test_upgrade_preserves_legacy_position_and_can_run_twice` проверяет переход со схемы `2026102501` и повторное применение миграции. Проверка статуса сохраняет объём обычного контроллера при недоступном PnL и показывает `N/A (FX pending)` при недоступном полном обороте.

Финальный нативный повтор на Windows Python 3.12.13 прошёл полностью. Common — 273 теста за 13,394 с, XEMM — 142 за 47,052 с, миграции — 9 за 1,314 с. Итого 424 теста, без ошибок и пропусков, exit 0. Common сохранил известное предупреждение о невыжданном AsyncMock. Для common и XEMM использован существующий bootstrap с командами из [предыдущего прогона](#remaining-fixes), модуль `test.hummingbot.model.db_migration.test_transformations` загружен тем же прологом через stdin. `git diff --check` прошёл.

Статус **FIXED_PENDING_REVIEW**. [Реестр](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#r3-11-storage-fix) · [Следующая проверка](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#r3-11-storage-fix).

---

<a id="acceptance-5ba389c36"></a>
## Независимая приёмка семи исправлений на 5ba389c36

28.12.2026 · три независимых ревьюера. Проверен HEAD `5ba389c36a4a0a96cb91acc8f234da6d41e68511` ветки `work/main`. База diff `33c62283afa66c38835347f2ef748c609d956808`. Diff включает 9 production-файлов (+292/−71), два тестовых файла и три документа. Все 11 файлов кода и тестов из пакета совпали с Git blobs коммита. Их контрольные суммы приведены в [предъявлении](#remaining-fixes).

В рабочем дереве при запуске были правка `scripts/ancient_finch_v2/strategy_ledger.py`, неотслеживаемые файлы latency и один добавленный `import re` в `test/hummingbot/scripts/test_xemm_perp_v4_close_lifecycle.py`. Ревьюер повторил весь XEMM discovery, загрузив этот тест из `git show 5ba389c36:test/hummingbot/scripts/test_xemm_perp_v4_close_lifecycle.py` в памяти. Оба прогона дали 141/141. Изменения рабочего дерева не подменяли код пакета.

| ID | Решение | Независимое доказательство |
|---|---|---|
| R3-02 | CLOSED | CLOSE на 1 зарегистрирован при минимуме 0,5 и отвергнут при 2. Отказ доставлен после изменения правил. Сохранён контекст 2, повтор при 2 заблокирован, при 0,5 отправлен. Дополнительно проверены min_notional 50 → 200 → 50 и смена поддержки MARKET. `exchange_py_base.py:442–465,526–541`, `client_order_tracker.py:395`, `hedge_manager.py:511–516,579–581`. |
| R3-11 | OPEN | Фактическая передача обеих ног и кеширование в процессе проходят, но сохранение и загрузка ломают согласованность комиссий и доступности оценки. Воспроизведение приведено ниже. |
| R2-05 | CLOSED | Нативный taker на 1, исполнение 0,96 и два обычных CANCELED. Остаток 0,04 возвращён один раз и не округлён вверх. HedgeManager получил 1/0,96 через POSITION_HOLD. `perp_executor.py:473–479,518–528,834–843`. |
| R4-001 | CLOSED | Maker исполнил 0,04 при минимуме taker 0,05. При обоих значениях partial_fill_hedge_enabled после отмены получен POSITION_HOLD без нового OPEN. Два вызова `register_completed_hedges` дали один управляемый цикл 0,04/0. `perp_executor.py:340–346,834–843`, `hedge_manager.py:862`. |
| R4-002 | CLOSED | Закрытые ноги с неоценённой комиссией BNB сохранены в реальном SQLite. Новый HedgeManager восстановил исходные данные, сохранил pending до появления курса. При BNB-USDT=500 итог 0,5, конверсия и учёт однократны. `hedge_manager.py:206–265,403–422`, `main.py:1482–1501`. |
| R4-003 | CLOSED | На общем и остановочном пути второй цикл получил CLOSE во время ожидания фоновой записи первого и при её отказе. После успешного повтора первый завершился один раз. Повторены связанные регрессии R3-07 для SQLite write, commit и восстановления. `hedge_manager.py:275–312,616–663,969–975,1096–1102`. |
| R4-004 | CLOSED | Нативный REST → ClientOrderTracker прошёл 36 вариантов BUY/SELL. Отсутствие обоих ID, null, пустые значения и конфликт второго не засчитывают fill. Один совпавший ID достаточен, проверены числовые поля и *_str. Дублированный принятый fill 0,25 засчитан один раз. `lighter_perpetual_api_utils.py:166`, `lighter_perpetual_derivative.py:465–485,1018–1040`, `client_order_tracker.py:203`. |

### R3-11 · P2 · Утрачивается согласованность учёта POSITION_HOLD после загрузки

**Критерий.** Позиции владеют переданным учётом. Комиссии и признак доступности должны совпадать до и после сохранения и загрузки. Повторное построение отчёта не удваивает позиции или суммы. Связь с R2-16. R3-09 и R3-10 сохраняют самостоятельные критерии.

**Воспроизведение.** Завершить нативный PerpXEMMExecutor с POSITION_HOLD, объём обеих ног 1, номиналы 100 USDC и 101 USDT, комиссии 0,03 USDC и 0,0407 USDT, курс USDC-USDT 0,98. Вызвать `get_all_reports()`, затем `store_executor()` и `store_all_positions()` с файловым SQLite. Создать новый ExecutorOrchestrator с тем же recorder и зарегистрированным контроллером `main`.

**Ожидаемо.** Комиссия 0,0701 USDT и оборот 199 USDT сохраняются. Если после запуска курс пропал, отчёт показывает недоступную оценку. Для standalone XEMM должны вернуться обе сохранённые ноги.

**Фактически.** До сохранения комиссия 0,0701 и оборот 199. После загрузки отчёт показывает 0,0707 и 201, а обе позиции имеют `value_in_usdt=False`. Без курса после загрузки `pnl_available` и `fees_available` остаются True. При `strategy.controllers={}` сохранённый standalone `main` даёт пустые `positions_held` и `get_all_reports()`.

**Происхождение.** Повторное нарушение канонического R3-11. Коммит добавил установку `value_in_usdt` при передаче и перевод в USDT при построении отчёта. Путь записи по-прежнему хранит суммы в валюте позиции без признака оценки, а загрузка оставляет новый признак в значении False. Это регрессия исправления на границе сохранения. Фильтр по `strategy.controllers` существовал в базе и стал виден для standalone XEMM после появления передачи. Оба сценария проверяют один контракт передачи учёта.

Строки на проверенном коммите — `executor_orchestrator.py:41,243–273,297–325,476–512,666–692,926–941`, `scripts/xemm_perp_v4/main.py:1240` и `executor_actions.py:14` для ключа `main`.

**Доказательство.** Адресный нативный `test_11_position_storage_preserves_fx_contract` через stdin завершился FAILED на `Decimal("0.0701") != Decimal("0.0707")`. Подтверждающий прогон отдельно проверил фактические неправильные значения, доступность без FX и пустой standalone-отчёт. Штатный тест внутри одного процесса прошёл.

**Вопрос проверки.** При потере FX до перезапуска объём в сводке меняется 199 → 101 → 199. `executor_orchestrator.py:928–935` исключает ногу без курса. База суммировала 201 в нативных валютах. Нужно определить отображение частичного объёма в сводке с общей валютой. Падение `format_status()` по R3-09 не воспроизведено, отдельный дефект не зарегистрирован.

### Нативные прогоны ревьюеров

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\bootstrap.py" $t common
& $p -B "$t\bootstrap.py" $t xemm
& $p -B "$t\bootstrap.py" $t lighter
# Адресные сценарии и повтор XEMM с тестовым модулем из коммита передавались через stdin.
& $p -B - $t
~~~

| Проверка | Результат |
|---|---|
| Common, Windows Python 3.12.13 с нативным .pyd | 273/273, 19,153 с, exit 0; известное предупреждение AsyncMock |
| XEMM | 141/141, 76,744 с, exit 0; повтор с модулем из коммита 141/141, 70,716 с, exit 0 |
| Lighter | 117/117, 19,798 с, exit 0 |
| XEMM адресно | 4/4, 0,216 с, включая фактический handoff пыли; проверка двух дополнительных вариантов контекста CLOSE 1/1, 0,085 с |
| Учёт адресно | 7 passed, 1 failed, 55,064 с, exit 1 по R3-11; подтверждающий сценарий 1/1, 0,404 с |
| REST → нативный трекер | 36 вариантов прошли в одном дополнительном сценарии, 0,094 с, exit 0 |
| `git diff --check 33c62283a 5ba389c36` | exit 0 |

Всего 531 уникальный штатный тест прошёл, без ошибок и пропусков. Дополнительный отказ учёта остаётся в результате приёмки. Повторы штатных тестов и варианты одного сценария не прибавлены к 531. Адресные сценарии выполнялись в памяти. Проверка использовала имитацию биржевых ответов.

**Итог.** Из семи принято 6, возвращён 1, заблокировано 0. Новых самостоятельных подтверждённых дефектов 0, дубликатов 0, вопросов проверки 1. Из исходных 11 закрыто 10, открыт R3-11. Полный цикл приёмки ещё не завершён. [Реестр переходов](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#acceptance-5ba389c36) · [Следующее задание](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#acceptance-5ba389c36).

---

<a id="remaining-fixes"></a>
## Исправления R3-02, R3-11, R2-05 и R4-001–004

28.12.2026 · Codex / исполнитель. Рабочий патч поверх HEAD `33c62283afa66c38835347f2ef748c609d956808` на work/main. Пользователь включил все семь ID в пакет исправлений. Статус по каждому — FIXED_PENDING_REVIEW. [Реестр](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#remaining-fixes) · [Критерии независимой проверки](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#remaining-fixes).

| ID | Изменение | Регрессионный тест |
|---|---|---|
| R3-02 | Снимок правил идёт с отказом CLOSE от _create_order через трекер. Повтор с теми же параметрами снова доступен после восстановления правил. | `test_local_close_retries_after_minimum_rule_changes` |
| R3-11 | get_all_reports передаёт maker и taker в PositionHold по их рынкам. Комиссии остаются в позициях. Отчёт оценивает их по свежему FX и повторная передача не удваивает суммы. | `test_position_hold_valuation_is_owned_by_position_before_and_after_caching` |
| R2-05 | Обычная отмена taker возвращает неисполненный остаток один раз. При 1/0,96 передаются фактические 1 и 0,96, без заявки на 0,04 ниже минимума. | `test_small_hedge_residual_is_handed_to_manager` |
| R4-001 | После отмены maker с остатком 0,04 ниже минимума taker исполнитель заканчивает вход и передаёт фактический объём под управление при обоих значениях partial_fill_hedge_enabled. | `test_cancelled_maker_with_dust_finishes_even_when_partial_hedging_disabled` |
| R4-002 | Снимок сохраняет незавершённую оценку комиссии, исходный токен и сумму, цену, количество и ID сделки. После восстановления курса комиссия учитывается один раз. При отсутствии исходных данных остановка помечается незавершённой. | `test_stop_persists_unknown_close_fee_and_recovers_after_restart` |
| R4-003 | Запись снимка учёта выполняется в рабочем потоке. Пока запись ждёт БД или возвращает ошибку, защитные CLOSE отправляются, новые входы ждут. Финализация применяется после commit. | `test_background_ledger_failure_does_not_delay_other_closes` |
| R4-004 | Адресное исполнение Lighter требует совпадения хотя бы одного ID и отвергает конфликт второго. null и отсутствующие поля не считаются ID. | `test_order_trade_requires_a_matching_id_and_no_conflict` |

Тесты находятся в существующих test_xemm_perp_v4_native_contracts.py и test_lighter_perpetual_derivative.py. Подтверждены нормальный и остановочный пути CLOSE при ожидании и отказе записи. Для незавершённой комиссии проверено сохранение в SQLite, восстановление новым HedgeManager и расчёт фактической комиссии BNB после появления курса. Для POSITION_HOLD путь проходит реальный get_all_reports, кеширование исполнителя и потерю и возврат FX. Позиции хранят native quote, а агрегат переводит её в USDT. При недоступном курсе агрегат показывает недоступность оценки до восстановления.

Режим восстановления старого ledger сохранён. Версия 1 читает новые поля pending_fees как необязательные. Запись получает сериализованный снимок и собственную SQLAlchemy-сессию. Итоги и очистка цикла применяются на торговом потоке только после успешного commit. Новые входы ждут результат записи и восстановления после сбоя. Защитные CLOSE продолжаются. Если исходных fee-данных нет, завершение учёта при остановке остаётся явно неподтверждённым.

### Нативная проверка исполнителя

Windows Python 3.12.13, существующая сборка с .pyd и штатное разрешение на запуск. Повтор из корня репозитория:

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\bootstrap.py" $t common
& $p -B "$t\bootstrap.py" $t xemm
& $p -B "$t\bootstrap.py" $t lighter
~~~

| Набор | Passed | Время |
|---|---:|---:|
| Общие компоненты | 273 | 13.544 с |
| XEMM | 141 | 47.932 с |
| Lighter | 117 | 14.390 с |

Итого 531 тест, failures/errors/skips 0, exit 0. В общем наборе повторилось ранее известное предупреждение о невыжданном AsyncMock. Первые прогоны выявили ошибки очистки временной SQLite-базы, трактовку null в ID и изменение журнала OPEN. В итоговом патче базы закрываются до очистки, null считается отсутствием ID, снимок правил включён только для CLOSE. Реальные биржевые заявки в тестах не размещались.

### Контрольные суммы патча

| Файл | SHA256 |
|---|---|
| hummingbot/connector/exchange_py_base.py | 318516FDEFBEC464AD3BEA1BB4135A79BC4A53B4D3E52CE6E78B835646D07B3A |
| hummingbot/connector/client_order_tracker.py | 5AA9E746A876285BBB0A5B7D52588946E61B817C2999076E966DC3DDC7BF13F5 |
| hummingbot/core/event/events.py | 821F273544AA75F13C800BFDC70077E95469F5D74697477CF62E5A642C7E1E75 |
| hummingbot/strategy_v2/executors/executor_orchestrator.py | 12DEDF19B491DBC9A529281FDB52763321B9881B42E6DB627A6547AF297ABF4D |
| hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_api_utils.py | 2F86F71C8734AE159CB2DC15A492888E1D96A5F8F795C0604A92F64D29062808 |
| hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py | 957C04239D0F6282E4D21C6EF69AF3016854957F2BB68E23467AD7B2A2AFD57D |
| scripts/xemm_perp_v4/hedge_manager.py | 14B69F5DA0ABC41C4F8857A80C87A98E4D3FB8C16F02E28E82EE988E12B2A523 |
| scripts/xemm_perp_v4/main.py | 95FE509D3A92DF951F0ABEBDB461317EFC5AECD721182495BD89D874ECEED295 |
| scripts/xemm_perp_v4/perp_executor.py | 2EA17970FBBD911DC4A9A628C39CCF2E847DAA646A71917B466BA2BC33536DE2 |
| test/hummingbot/scripts/test_xemm_perp_v4_native_contracts.py | 2C44EBEDFA3F2ED9D12E486E23A9006358C403E5CD39F5D7168F39233B56716F |
| test/hummingbot/connector/derivative/lighter_perpetual/test_lighter_perpetual_derivative.py | BFCF95879B6797F40BDAA64153DFA0134EE0747DE6E1532DDB0C2907DB1645AA |

---

<a id="acceptance-eight"></a>
## Независимая приёмка восьми R3 — принято 8 из 8

28.12.2026 · три отдельных ревьюера Codex по поручению пользователя. Проверены R3-01/03/04/05/07/08/09/10. Каждый перешёл из FIXED_PENDING_REVIEW в CLOSED на том же предъявленном исправлении. Новых патчей и попыток исправления в этой приёмке нет. [Журнал переходов](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#acceptance-eight).

### Версия и область

HEAD до и после проверки — `33c62283afa66c38835347f2ef748c609d956808`, ветка work/main, плюс предъявленное рабочее дерево W3 и четыре нативных теста R3-04. Первичное предъявление исправлений — `86d1d273f`, историческая база — `54787fd0e`. В области W3 исходник Lighter и два связанных теста сохранили ранее зафиксированные SHA256. Нативный test_xemm_perp_v4_native_contracts.py имеет SHA256 `A8DB7EFCEF1C46C6C3983068D9D5DFD6D0CEEC44E41737A79CD4EB4A86D0582B`. Отдельного commit нового рабочего патча пока нет.

В начале и конце Git показывает восемь изменённых путей и 11 неотслеживаемых файлов. Среди изменённых три документа XEMM, Lighter/source, Lighter/test, close_lifecycle/test, native_contracts/test и ancient_finch_v2/strategy_ledger.py. Ревью обновило три документа. Изменения source/test и ancient_finch сохранили контрольные суммы, снятые перед приёмкой. Git сообщил о недоступном .pytest_cache. Команда git diff --check завершилась exit 0.

### Решение по каждому критерию

В таблице указаны строки проверенного рабочего снимка. Названия файлов раскрыты в прежних карточках R4.

| ID | P | Решение | Файл/строки | Независимое доказательство |
|---|---|---|---|---|
| R3-01 | P1 | CLOSED | bybit_adapter.py:79; bybit_perpetual_derivative.py:254–258 | HTTP 200 с retCode 110007/330005/110003 прошёл RESTAssistant, runtime-адаптер, _create_order, трекер, событие и исполнителя. Сохранены стадия rejected, биржа и код. HTTP 500 и timeout с цифрами кода сохранили неопределённость. |
| R3-03 | P2 | CLOSED | client_order_tracker.py:293–295,428–450; in_flight_order.py:249–275 | BUY/SELL × FAILED/CANCELED/FILLED дали одно событие после трёх очисток кеша и регистраций, строкового JSON roundtrip и legacy JSON без terminal_events. Запись снята из active и lost. |
| R3-04 | P1 | CLOSED | main.py:885–945; perp_executor.py:331–360 | Девять адресных native-тестов подтвердили тики 2/60, однократность, свежий снимок обеих ног перед каждым maker OPEN и собственные ±0,4. Поздний RPC, смена кандидата/сессии/ready, early skip и изменение состояния при обновлении цены аннулируют допуск. |
| R3-05 | P1 | CLOSED | lighter_perpetual_derivative.py:635–639,693,1080; SDK signer_client.py:1321 | Литералы 100.00/33.33/20.00/5.00 допускают плечи 1/3/5/20 для ±0,4. Парсер даёт 1/3.000300030003000300030003000/5/20. SDK передаёт 10000/3333/2000/500 базисных пунктов. Ошибочные единицы отвергаются со сбросом. |
| R3-07 | P1 | CLOSED | hedge_manager.py:198–258,528–599; markets_recorder.py:347–365 | Два цикла при раздельных сбоях write и before_commit сохранили pending, Decimal fills и trade ID, нулевые сумму и счётчик. После восстановления БД сумма 5.6208 и счётчик 2, повтор их не увеличил. Пройден отдельный тест перезапуска в трёх процессах. |
| R3-08 | P0 | CLOSED | markets_recorder.py:232–251; executors.py:41–65; strategy_v2_base.py:814–824 | Настоящие INSERT/UPDATE/load для Position и DCA сохраняют независимые флаги доступности и custom_info. Старые записи без quote_valuation читаются с доступными оценками. DataFrame сохраняет прежние колонки. |
| R3-09 | P1 | CLOSED | strategy_v2_base.py:515–516,565–601 | Один недооценённый контроллер и смесь с известным дают GLOBAL TOTAL N/A (FX pending), объёмы 987/1987, без исключения Decimal. |
| R3-10 | P1 | CLOSED | perp_executor.py:846–907; executor_orchestrator.py:782–870 | Для BUY/SELL при отсутствии каждой ноги PnL 0, комиссии 0.07. Полный хедж даёт 0.93/−1.07 согласованно с исполнителем. После отсутствующего FX, JSON и кеширования возврат курса учитывает PnL 2.9299 и комиссии 0.0701 один раз. |

### Команды и результаты

Нативный Windows Python 3.12.13 загрузил существующие deps и event_listener.cp312-win_amd64.pyd. Ревьюеры получили штатное разрешение require_escalated для конкретных запусков.

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\bootstrap.py" $t xemm
& $p -B "$t\bootstrap.py" $t lighter
& $p -B "$t\bootstrap.py" $t common
# Адресные сценарии ревьюеров передавались через stdin с прологом bootstrap.
& $p -B - $t
~~~

| Набор | Passed | Время | Результат |
|---|---:|---|---|
| XEMM | 138 | 59.698 с | exit 0, failures/errors/skips 0 |
| Lighter | 116 | 15.194 с | exit 0, failures/errors/skips 0 |
| S3 общие компоненты | 273 | 17.013 с | exit 0, failures/errors/skips 0 |
| Дополнительные R3-01/03 | 2 | 3.328 с | exit 0 |
| Дополнительные R3-05 | 2 | 0.231 с | exit 0 |
| Адресный учёт/статус/PnL | 7 | 36.356 с | exit 0, четыре новых сценария и три повтора |

Итого 527 уникальных штатных тестов и восемь дополнительных сценариев ревьюеров. Девять адресных повторов R3-04 входят в 138 XEMM. Три повтора учёта/PnL также входят в XEMM. Их повторное выполнение не увеличивает число уникальных тестов.

Дополнительные сценарии, выполненные в памяти:

- IndependentAcceptance.test_r301_http_through_adapter_and_tracker.
- IndependentAcceptance.test_r303_both_sides_json_legacy_and_lost.
- IndependentIMFTests.test_literal_api_percentages_match_admission_and_parser.
- IndependentIMFTests.test_native_sdk_quantization_and_connector_set_leverage.
- ExtraAccounting.test_07_write_commit_two_cycles_restore_precision_ids.
- ExtraAccounting.test_08_initial_unavailable_independent_flags_legacy_and_two_v2_types.
- ExtraStatus.test_09_single_and_mixed_unavailable_preserve_volume.
- ExtraPnl.test_10_both_sides_missing_legs_and_complete_report_agree.

Для R3-04 повторены существующие методы test_native_maker_open_rechecks_state_after_price_refresh, test_native_long_tick_requires_a_new_snapshot_before_every_maker_open, test_native_late_account_reply_cannot_restore_invalidated_candidate, test_native_rotation_and_early_skip_discard_pending_and_completed_checks и пять прежних native-тестов допуска из [предъявления R3-04](#r3-04-native). Трёхпроцессный повтор учёта использовал test_pending_pnl_survives_database_restart_and_finalizes_once, сбои БД — test_settlement_retains_pending_cycle_when_database_commit_fails, возврат FX — test_aggregate_marks_missing_fx_then_revalues_once.

После S3 и при использовании штатной StrategyV2Base-фикстуры адресного прогона появилось известное RuntimeWarning о coroutine AsyncMockMixin._execute_mock_call, которая не была await. Assertions завершились успешно. Первый дополнительный сценарий событий имел конфликт двух mock HTTP-клиента. Ревьюер исправил переданный в памяти тест и получил два успешных результата. Нового дефекта продукта по этим сообщениям не зарегистрировано. Тела дополнительных сценариев и сырые журналы в репозитории не сохранялись. Повторяемые значения, пути и ожидаемые результаты приведены выше.

### Контрольные суммы и итог

| Файл | SHA256 |
|---|---|
| scripts/xemm_perp_v4/main.py | B415FAC11DB8A90A804AEE663195889D9EEC184BF9997C35F554BE67FC0E4537 |
| scripts/xemm_perp_v4/perp_executor.py | DF9E3C4721AC138EEF43F85863372FD1B2C1DA2659878383C259FA3118AE5706 |
| scripts/xemm_perp_v4/hedge_manager.py | E0D1737E4EC9D23EB7CD62ADFE1ADE5130141FCE90FD727A514868C01EB8D35A |
| hummingbot/connector/client_order_tracker.py | 0B2174BE515890DC5BF0B4878F6DD481C13C718424EBFBB6DADEA8D1E6B0FB86 |
| hummingbot/core/data_type/in_flight_order.py | BB00A6427C3CEA332E1C3172D61D3E9E2371A1D81FB09581CC064570AECB073E |
| hummingbot/connector/markets_recorder.py | 3776B8B80D05F66FADB3A112E7B798EAAEB431B85721F1A8E71F7CC371C5A53B |
| hummingbot/model/executors.py | C35DE4E465EA72FF4FD17092D52E79328D2A0EB229FA6FC58F9C6F9B042DB397 |
| hummingbot/strategy/strategy_v2_base.py | 766A846DA5ECF792CE71599ED1C4C1C9CD4F2A10EB87F5A5C01D3AA27A6A4523 |
| hummingbot/strategy_v2/executors/executor_orchestrator.py | 68502F4033AA858A99F90AF05D78A06F5E0F04C5C2DCBE96419DF1EB03C7CDB9 |

В этом пакете CLOSED 8, OPEN 0, BLOCKED 0, новых подтверждённых ID, дубликатов и самостоятельных неподтверждённых вопросов 0. Из исходных 11 теперь CLOSED 9, OPEN 2 (R3-02/11). Вне них R2-05 REOPENED и четыре R4 NEW. Осталось семь самостоятельных дефектов. Родительские требования R2-01/04/09/11 приняты по дочерним критериям. У R2-15 остаются отдельные R4-002/003, у R2-16 — R3-11. Новые P1 и повтор R2-05 продолжают блокировать итоговую готовность. Текущий раунд сократил остаток пакета на восемь ID. Финальный цикл до разрешения оставшихся дефектов не завершён.

---

<a id="w3-native-review"></a>
## Независимая повторная приёмка W3 — R3-06 CLOSED

28.12.2026 · отдельный ревьюер Codex. Проверен патч рабочего дерева поверх `33c62283afa66c38835347f2ef748c609d956808`, база сравнения W2 `4acc7ff6d`. SHA256 исходника, нативного теста Lighter и изолированной фикстуры XEMM совпали с [ранее проверенным снимком](#w3-review). В наборе XEMM присутствовали четыре добавленных теста R3-04. Приёмка R3-04 ведётся отдельно. [Переход статуса](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#w3-native-review).

Ревьюер запустил Windows Python 3.12.13 через штатное разрешение. Bootstrap загрузил `event_listener.cp312-win_amd64.pyd`. [Команды](#w3-submission) дали 116/116 Lighter и 138/138 XEMM, оба exit 0, без ошибок и пропусков. ENV-WIN-02 снят для этого прогона. Общий набор S3 вне пакета проверки.

В адресном прогоне `python -B - <путь к существующей сборке>` прошли четыре повторных теста Lighter, уже входящих в 116, и один дополнительный сценарий ревьюера. Он передал исходные HTTP-тела через RESTAssistant, RESTResponse и aiohttp с имитацией ответа. Проверены:

- 23 недопустимые формы ID, включая округляемую дробь, числовые 2.0/2e0, подчёркивания, неконечные значения, null и bool. Каждый случай дал False со сбросом подтверждения до фильтрации. Целое 2 и строки "2", "2.0" дали True с сохранением подтверждения.
- Десять вариантов отсутствующих полей и null, а также позиции +0,4 и −0,4 с явным знаком. Повреждённое тело JSON вызвало JSONDecodeError после сброса подтверждения.
- Последовательность «ошибка → корректный снимок → корректный снимок» для повреждённого ID и повреждённого JSON дала False/False/True. Стратегия установила плечо один раз на первом корректном снимке. Повреждённый JSON дал одно предупреждение с исключением.

Принят один ID. Новых подтверждённых дефектов или регрессий R3-06 на W3 нет. Связанный критерий R3-05 остаётся на приёмке.

---

<a id="r3-04-native"></a>
## R3-04 — нативная Windows-проверка по поручению владельца

28.12.2026 · Codex / исполнитель. По прямому поручению пользователя запуск перенесён в разрешённый Windows-процесс: exec_command с одобренным require_escalated. Политика ограниченного процесса ревьюера не изменялась и не обходилась внутри него; ACL, Python, пакеты и production-код не менялись. WSL не использовался. ENV-WIN-02 **снят как блокер выполнения текущего поручения**: bootstrap прочитан, загружен настоящий event_listener.cp312-win_amd64.pyd, обнаружен 61 .pyd и нативные проверки завершились exit 0. Старые EPERM остаются фактами прежнего процесса, а не основанием считать нынешние тесты незапущенными.

**Проверенная версия:** HEAD 33c62283afa66c38835347f2ef748c609d956808 плюс существующее рабочее дерево W3. Исходники R3-04 main.py и perp_executor.py совпадают с HEAD; их SHA256: B415FAC11DB8A90A804AEE663195889D9EEC184BF9997C35F554BE67FC0E4537 и DF9E3C4721AC138EEF43F85863372FD1B2C1DA2659878383C259FA3118AE5706. Пользовательские W3 Lighter/source и Lighter/test сохранили SHA256 303E0CE3C7D7EC74D694BA1156950ADF3F8D2B1F42CD3CCD74E662602AE463D6 и 6936FDBF47C51F7D6B0F5AE8D644BCA2D5A4B1BAC48752E717B34508E4A253EC. Добавлены только четыре сценария и фикстура в существующий test_xemm_perp_v4_native_contracts.py; SHA256 этого файла A8DB7EFCEF1C46C6C3983068D9D5DFD6D0CEEC44E41737A79CD4EB4A86D0582B.

**Результаты:** 9 адресных нативных тестов passed, затем 138 XEMM passed, failures/errors/skips 0. Девять входят в 138, повторно не суммируются. Логи r3_04_native.log и r3_04_xemm.log сохранены рядом с bootstrap. Полные Lighter/S3 здесь не повторялись, R3-06 и полный набор 250/520 этим запуском не принимаются.

Покрытие R3-04:
- Настоящий Clock с tick_size 2/60: ответ возрастом tick_size−0,2 с потребляется на следующем тике один раз. Возраст задаётся детерминированно через confirmed_at, без ожидания реальных 60 секунд; планировщик Clock целиком не тестируется. Истёкший ответ и другой кандидат не используются.
- Три maker OPEN-попытки после предварительного допуска: ответы одной ноги False/True/False дают накопленные количества заявок 0/1/1. Обе ноги проверяются каждый раз; собственные +0,4/−0,4 переданы в expected_amount. Предыдущая maker-заявка проведена через нативный трекер и CANCELED до замены.
- Старый RPC задержан и моделирует завершение вопреки локальной отмене. При смене кандидата/сессии, disconnect и ready=False старый ответ не восстанавливает слот и не подменяет новую отрицательную проверку.
- Нативные determine_executor_actions/on_tick удаляют и pending, и уже завершённую проверку при inactive/switching/stale/blocks_pair/halted/disabled и неготовом public data.
- Если после снимка при обновлении цены сменились сессия, ready, статус исполнителя либо stop, place_order не вызывается.
- Повторены прежние нативные проверки reconnect, подтверждения обеих ног, возраста 14 с и отсутствия user stream.

Исполнялись настоящие классы Clock/стратегии/исполнителя, коннекторы и трекер. Имитировались ответы аккаунта и установки плеча, цены и размещение ордера; это проверка жизненного цикла допуска, не реальная биржевая торговля. На адресном запуске нет Unexpected network I/O; ожидаемый REST unavailable в отдельном отрицательном тесте сохраняет warning.

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\r3_04_native.py" $t
& $p -B "$t\bootstrap.py" $t xemm
~~~

Решение исполнителя: R3-04 **BLOCKED → FIXED_PENDING_REVIEW**, без нового патча production и без увеличения числа попыток исправления. Это снимает отсутствие нативных доказательств; независимое CLOSED автор исправления не выставляет. R3-06 и прочие ID сохраняют собственные результаты приёмки. [Текущее задание](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#r3-04-native).

---

<a id="w3-review"></a>
## W3 — независимая адресная приёмка R3-06: BLOCKED

28.12.2026 · Codex / ревью. **R3-06 FIXED_PENDING_REVIEW → BLOCKED**, не CLOSED и не возврат кода в OPEN. [Реестр](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#w3-review) · [Продолжение](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#w3-review). R3-04 остаётся отдельным BLOCKED по ENV-WIN-02. Новых подтверждённых дефектов и новых ID нет; число попыток исправления не увеличено. Автоматические исправления не запускались.

### Проверяемая версия и границы

Проверен предъявленный **патч рабочего дерева W3 поверх 33c62283afa66c38835347f2ef748c609d956808**, а не исторический W2. HEAD и ветка work/main прочитаны непосредственно из .git/HEAD и refs/heads/work/main; команды Git не запустились. SHA256 исходных байтов совпали с предъявлением:

| Файл | SHA256 |
|---|---|
| hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py | 303E0CE3C7D7EC74D694BA1156950ADF3F8D2B1F42CD3CCD74E662602AE463D6 |
| test/hummingbot/connector/derivative/lighter_perpetual/test_lighter_perpetual_derivative.py | 6936FDBF47C51F7D6B0F5AE8D644BCA2D5A4B1BAC48752E717B34508E4A253EC |
| test/hummingbot/scripts/test_xemm_perp_v4_close_lifecycle.py | A3D9AD9ECCBD984299452BCDBFB088B093CBEA32F9C8C7341356A81A6287720A |

Сравнение доступных Git-объектов базы с рабочими файлами подтверждает: production меняет только импорт re и проверку market_id; изолированная фикстура — только импорт re; нативный тест расширяет таблицу и добавляет сценарий исходного JSON. RESTAssistant, RESTResponse, main.py, perpetual_derivative_py_base.py и extract_account_snapshot совпадают с индексом Git после нормализации CRLF/LF. Это чтение снимков, не выполненный git status/diff --check. Production и тесты при приёмке не менялись; обновлены только три существующих документа REVIEW/REGISTRY/TASK, история сохранена.

### Согласованный контракт и статический разбор (не тестовый PASS)

Владелец принял JSON integer 2 и строки "2", "2.0"; отказ для **числовых** JSON 2.0 и 2e0 намеренный и дефектом не считается. [Валидатор](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L623) обходит все строки до фильтрации: type(value) is int исключает bool и float, ASCII-регулярное выражение исключает подчёркивания и специальные/дробные строковые значения. ValueError приводит к False и удалению подтверждения. По исходному коду прежние контрпримеры закрыты, но это не доказательство исполнения runtime-пути.

| Адресная проверка через исходное тело JSON | Ожидание по контракту | Независимый runtime-результат |
|---|---|---|
| Корректная нулевая позиция market_id=1 рядом с market_id=2.0000000000000001, position="0.4", sign=1 | False, подтверждение снято до фильтрации | BLOCKED — процесс не запущен |
| Строки "2_", "_2", "2__0", "1__2" | False, подтверждение снято | BLOCKED |
| Строки "NaN", "sNaN", "Infinity", "-Infinity"; исходные токены NaN, Infinity, -Infinity; 1.5, "1.5", "2.0000000000000001", null, true, false | False, подтверждение снято | BLOCKED |
| 2, "2", "2.0" как ID другой позиции при корректной нулевой текущего рынка | True, подтверждение сохранено | BLOCKED |
| Числовые 2.0, 2e0; контроль округления в текущий рынок 1.0000000000000001 | False, подтверждение снято | BLOCKED |
| HTTP 200 application/json с телом «{» | JSONDecodeError после сброса; стратегия False и один warning(exc_info=True) | BLOCKED |
| Повреждённый → корректный → ещё один корректный снимок, стабильная сессия, успешная установка плеча | Стратегия False/False/True; одна установка после первого корректного снимка | BLOCKED |

[Существующий raw-body тест](test/hummingbot/connector/derivative/lighter_perpetual/test_lighter_perpetual_derivative.py#L1278) действительно вставляет токен текстом в body= до aiohttp, не создаёт 2.0000000000000001 через Python float. Однако его наличие и заявленные исполнителем 116 + 134 = 250 passed **не засчитаны** как независимая приёмка; дополнительные формы из таблицы также не исполнялись.

Статически прослежен путь RESTAssistant.execute_request → RESTResponse.json → aiohttp для application/json. Ошибка декодирования возникает внутри первого try entry_account_clear, где после pop выполняется raise, а не обработка ValueError полей. [Стратегия](scripts/xemm_perp_v4/main.py#L922) сохраняет warning(exc_info=True). После невалидного ID подтверждение отсутствует; корректный снимок вызывает _execute_set_leverage и ещё возвращает False, следующий снимок может дать True при сохранённой сессии и успешной установке. Проверены также тела is_leverage_confirmed и _execute_set_leverage. Исключение, предупреждение и восстановление **не подтверждены исполнением**.

<a id="env-win-02-w3"></a>
### ENV-WIN-02 — точная причина текущей блокировки

- Начальный exec_command в D:\hummingbot не создал процесс: CreateProcess / UnsupportedOperation("windows unelevated restricted-token sandbox cannot enforce split writable root sets directly; refusing to run unsandboxed"). Поэтому ни PowerShell-команды, ни git status/rev-parse через этот инструмент не выполнены.
- Наличие предписанного C:\Users\Professional\miniconda3\envs\quants-lab\python.exe проверено чтением метаданных (93 184 байта). Прямой запуск этого интерпретатора с -B -c "import sys; print(sys.version); print(sys.executable)" через execFile вернул **spawn EPERM**, до старта Python. Версия Python и зависимости в данном процессе не подтверждены.
- stat для каждого из C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n\bootstrap.py, deps и lib вернул **EPERM: operation not permitted**. Содержимое bootstrap и доступность .pyd этому процессу не подтверждены; существование сборки у исполнителя не отрицается.
- Approval policy = never: require_escalated не запрашивался. ACL, зависимости и окружение не менялись, другие Python не искались, WSL и боевые заявки не использовались.

**Нативных и изолированных тестов ревьюера выполнено 0; passed/failures/errors/skipped неприменимы, отказ до запуска.** Настоящий RESTAssistant на исходных телах в этом раунде не исполнялся; S1/S2/S3 и R3-04 не повторялись. Для снятия BLOCKED нужен разрешённый Windows-процесс с запуском указанного Python и чтением существующей сборки, затем собственный адресный прогон. Исправление продукта по результатам этого раунда не требуется и не поручено.

**Итог:** по целевому R3-06 принято 0, возвращено 0, заблокировано 1. Из исходных 11: CLOSED 0, OPEN 2 (02/11), FIXED_PENDING_REVIEW 7 (01/03/05/07/08/09/10), BLOCKED 2 (04/06). R2-11 и R2-09 не закрыты; R2-05 REOPENED и R4-001–004 NEW без изменений. Финальная готовность не подтверждена. Предъявление и прежние решения ниже — история соответствующих версий.

---

<a id="w3-submission"></a>
## W3 — исправление остатка R3-06

28.12.2026 · Codex / исполнитель. По просьбе пользователя возобновлена работа над R3-06. База HEAD `33c62283afa66c38835347f2ef748c609d956808`, проверен патч рабочего дерева, отдельного commit пока нет. W2 и прежние результаты ниже сохранены. Независимое CLOSED не выставляется.

**Причина и контракт.** RESTResponse.json передаёт JSON-числа с дробной частью как float. Исходные 2.0000000000000001 и 2.0 уже неразличимы. Проверка целочисленности после Decimal(str(value)) не восстанавливает точность. Кроме того, Decimal принимает подчёркивания. До фильтрации позиций теперь допускаются неотрицательный int (без bool) и строка ASCII по `[0-9]+(?:\.0+)?`. Поэтому 2, "2", "2.0" допустимы. Все float, включая JSON 2.0 и 2e0, отклоняются со сбросом подтверждения. Это сознательное ограничение допуска по неоднозначному снимку, общий декодер и другие запросы не изменены. Предыдущие ошибки API продолжают распространяться после сброса. Причина классифицируется как остаток R3-06, новых ID нет.

Исправлен LighterPerpetualDerivative.entry_account_clear. В существующем нативном тестовом файле расширена таблица повреждённых ID и добавлен test_entry_snapshot_rejects_market_ids_after_json_float_rounding. Он передаёт исходные JSON-токены через настоящий RESTAssistant и aiohttp с имитацией HTTP, проверяет результат и сброс. Проверены округление в чужой и текущий market_id, строки с подчёркиваниями, точная строковая дробь и три разрешённых формы. В изолированную фикстуру close_lifecycle добавлен импорт re, который требуется извлекаемому телу production-класса.

**Нативная проверка исполнителя.** Штатное require_escalated предоставило доступ к существующим bootstrap/deps/.pyd. До патча production набор Lighter выполнил 116 тестов и дал 9 failures в двух регрессионных методах. После патча 116 passed, failures/errors/skips 0, включая прежний JSONDecodeError с предупреждением. Общий S3/520 в этом предъявлении не повторялся. ENV-WIN-02 предыдущего независимого процесса этим не закрыт. Самостоятельный разбор границ выполнен исполнителем, независимого анализа нового патча ещё нет.

Повтор из корня репозитория в Windows PowerShell со штатным разрешением на существующую сборку:

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\bootstrap.py" $t lighter
& $p -B "$t\bootstrap.py" $t xemm
~~~

Связанный набор XEMM также завершён — 134 passed, failures/errors/skips 0. Всего в W3 прошло 250 уникальных нативных тестов (116 + 134), exit 0 у обоих наборов. S3 не повторялся.

SHA256 проверенного рабочего кода — `303E0CE3C7D7EC74D694BA1156950ADF3F8D2B1F42CD3CCD74E662602AE463D6`. Нативного тестового файла — `6936FDBF47C51F7D6B0F5AE8D644BCA2D5A4B1BAC48752E717B34508E4A253EC`. Команда git diff --check выполнена без ошибок. Пользовательские изменения вне пакета сохранены.

---

<a id="windows-native"></a>
## Windows W2 — независимая адресная приёмка 28.12.2026

**R3-06 OPEN, R3-04 BLOCKED.** Принято 0 из 2, возвращён 1, заблокирован 1. [Журнал](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#windows-native) · [Следующее действие](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#windows-native). Новых ID и регрессий относительно W1 не установлено. Автоматические исправления остановлены.

Codex / ревью, work/main. База W1 = **37f46b2e6f09aea9df9572aec87d7d7b1f6df7f3**, проверен W2 = **4acc7ff6ded4af42e3d649351f40df2d77817a1c**. Между ними — три документа W1 и два файла кода/тестов W2 (+71/−1). HEAD = **33c62283afa66c38835347f2ef748c609d956808** добавил только документацию. Пусты git diff 4acc7ff6d HEAD -- hummingbot scripts test и git diff 4acc7ff6d -- hummingbot scripts/xemm_perp_v4 test. При приёмке изменены только три документа ревью; ancient_finch, latency и OFFLINE_TEST_RESULTS.txt сохранены.

### ENV-WIN-02: доступ к сборке не получен

Из корня репозитория в PowerShell:

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B -c "from pathlib import Path; p=Path(r'$t'); (p/'bootstrap.py').read_bytes(); print('READ_OK', len(list((p/'lib').rglob('*.pyd'))))"
& $p -B -m unittest test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.EntryAndModeTests test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.AccountGateTests test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.LighterConnectorTests
~~~

Python 3.12.13: **PermissionError: [Errno 13] Permission denied** при чтении bootstrap.py по полному пути, до подсчёта .pyd. PowerShell: **Access is denied** для bootstrap.py, w2_targeted.py, deps и lib. Политика процесса «Approval policy is currently never» запрещает запрос повышенных прав; запрос не отправлялся. Владельцу среды нужно предоставить ревьюеру процесс с доступом к этой сборке. ACL и окружение не менялись, WSL и боевые заявки не использовались.

Нативные w2_targeted, targeted, XEMM и Lighter не запущены. [Результаты исполнителя](#w2-submission) не засчитаны. Discovery/RateOracle независимо не подтверждён; S3 не повторялся, исторический RuntimeWarning AsyncMock не отнесён к W2. Вторая команда: **21 изолированный тест прошёл, 0 failures/errors/skips**. Дополнительные сценарии ниже выполнены через & $p -B - с production_class из того же тестового модуля; это не нативная приёмка.

<a id="w2-06"></a>
### R3-06 · P1 · OPEN — неполная проверка market_id

На фикстуре [LighterConnectorTests](test/hummingbot/scripts/test_xemm_perp_v4_close_lifecycle.py#L1285) проверены ±0,4, ноль без sign, отсутствие/null полей и positions, некорректные знаки и IOError. Дополнительно использованы тела extract_account_snapshot, [методов подтверждения](hummingbot/connector/perpetual_derivative_py_base.py#L391), [проверки стратегии](scripts/xemm_perp_v4/main.py#L922) и настоящий RESTAssistant → RESTResponse.json → aiohttp 3.14.3 ClientResponse. Локальная имитация транспорта вернула HTTP 200 application/json; установка плеча имитировала успех.

- В [смешанном снимке W2](test/hummingbot/connector/derivative/lighter_perpetual/test_lighter_perpetual_derivative.py#L1260) все 12 указанных вариантов дали ожидаемый результат: 2, "2", "2.0" допустимы; NaN/sNaN/±Infinity, "1.5", 1.5, −1, null и true дали False со сбросом.
- Тело «{» на W1 дало False без исключения, на W2 — JSONDecodeError после сброса; стратегия вернула False, warning(exc_info=True) один раз. Для этого ответа, отсутствующих positions и "NaN" последовательность «ошибка → корректный → корректный» дала False/False/True с одной установкой плеча на втором снимке.

**Контрпример W2.** Аккаунт 10, рынок 1, ONEWAY/CROSS, 5×, подтверждение текущей сессии, orders=[], expected_amount=0. Первая строка positions: {"market_id":1,"position":"0","margin_mode":0,"initial_margin_fraction":"20.00"}. Во второй те же настройки, position="0.4", sign=1. Подать в ответе аккаунта по очереди следующие значения market_id второй строки:

| Исходный JSON | Что доходит до [проверки ID](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L623) | Результат W2 |
|---|---|---|
| 2.0000000000000001 **без кавычек** | [RESTResponse.json](hummingbot/core/web_assistant/connections/data_types.py#L129) уже вернул float 2.0, дробная часть потеряна | True, подтверждение осталось |
| "2.0000000000000001" | Точная строка, дробь распознана | False, подтверждение снято |
| "2_" либо "1__2" | Decimal удаляет подчёркивания, получаются 2 либо 12 | True, подтверждение осталось |

Для повтора взять две строки из теста выше, передать **исходное тело** через RESTAssistant как в [тесте декодера](test/hummingbot/connector/derivative/lighter_perpetual/test_lighter_perpetual_derivative.py#L1278), а не сформировать числовой ID из Python float. Ожидался отказ со сбросом до фильтрации. При числовой дроби и "2_" повреждённый и два следующих корректных снимка дали True/True/True, установок плеча 0. Невозможно подтвердить, что позиция относится к другому рынку. Сравнение тел entry_account_clear через git show: числовой случай воспроизводится на 86d1d273f, W1 и W2; строки с подчёркиваниями на 86d1d273f давали ValueError, на W1 и W2 допускаются. Это остаток R3-06, не новая регрессия W2. Перед четвёртым патчем обязателен независимый анализ контракта от исходного JSON до фильтрации.

<a id="w2-04"></a>
### R3-04 · P1 · BLOCKED — ENV-WIN-02

Код не менялся. Повторены [сценарии W1](#w1-04) изолированно: при тиках 2/60 с ответ в t=0,2 принят на следующем тике; проверены однократность, отказ при возрасте 14 с на шаге 2 с, ротация, ранние пропуски и потеря ready. При смене кандидата/сессии задержанный ответ отпущен после нового отрицательного результата: старая задача отменена, новый слот не замещён. Потеря сессии или готовности market_data_provider очистила слот. На каждом шаге три вызова [create_maker_order](scripts/xemm_perp_v4/perp_executor.py#L331) с ответами False/True/False одной ноги и True второй дали 0/1/1 накопленных имитаций OPEN, по 4 проверки каждой ноги с предварительной; последняя замена с +0,4/−0,4. Для CLOSED нужен нативный повтор, не исправление R3-06.

---

<a id="w2-submission"></a>
## История Windows W2 — повторное исправление R3-06 после адресной приёмки

28.12.2026 · исполнитель Codex · код **4acc7ff6ded4af42e3d649351f40df2d77817a1c**, база **37f46b2e6** (b4f734aca содержит только документы). Исправлены оба контрпримера под прежним R3-06; новых ID нет. Изменены только LighterPerpetualDerivative и его существующий нативный тестовый файл. История независимого отказа W1 сохранена [ниже](#w1-review).

**Анализ причины перед третьим наблюдаемым патчем:** числовое преобразование Decimal использовалось как проверка допустимости ID, хотя NaN/Infinity/дробь преобразуются успешно; фильтрация скрывала такую строку рядом с корректной. Одновременно одна область try охватывала запрос и разбор полей, поэтому JSONDecodeError запроса попадал в обработчик ValueError для полей. Решение локальное: все ID проверяются на конечность, неотрицательность и целочисленность до фильтрации; request/ensure_account_ready находятся в отдельном try, где исключение после сброса подтверждения распространяется. Ошибки полей уже декодированного снимка по-прежнему дают False со сбросом. Архитектура не менялась.

**Нативные доказательства до/после:**
- test_entry_snapshot_validates_all_market_ids_before_filtering: корректная нулевая строка рынка 1 плюс позиция 0,4 другого рынка. Проверены NaN/sNaN/±Infinity, строковая и числовая дробь, отрицательный/null/bool ID; контрольные 2, "2", "2.0" допускаются как целые ID другого рынка.
- test_entry_snapshot_propagates_json_decode_error_and_strategy_logs_warning: HTTP 200 application/json с телом "{" проходит настоящий RESTAssistant → RESTResponse.json. Проверены распространение JSONDecodeError, сброс подтверждения и warning(exc_info=True) в настоящем _check_entry_accounts. Транспорт имитирован aioresponses; боевых запросов нет.
- До правки: 2 теста, 7 failing subtests/assertions, лог w2_before.log. После: те же 2 теста passed, лог w2_after.log.
- Регрессии: **134 XEMM + 115 Lighter = 249 уникальных passed**, failures/errors/skips 0. Два адресных теста входят в 115 и повторно не прибавляются. Логи w2_xemm.log и w2_lighter.log. S3/273 в W2 не повторялся; прежние 520 не выдаются за новый полный прогон.

Windows Python quants-lab и 61 .pyd из W1 сохранены; .pyx/.pxd не менялись, пересборка не требовалась. Текущий полный путь сборки — C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n. Предварительный запуск bootstrap targeted в разрешённом процессе исполнителя дал 8 passed. Права файлов/окружение не менялись, WSL не вызывался. Из этого **не следует**, что отдельному процессу независимого ревьюера уже предоставлен доступ: ENV-WIN-02 остаётся для него до успешного повторения. Сокращённый путь PROFES~1 заменён полным в актуальных командах, но причина прежнего отказа чтения не установлена.

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\Professional\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\w2_targeted.py" $t
& $p -B "$t\bootstrap.py" $t targeted
& $p -B "$t\bootstrap.py" $t xemm
& $p -B "$t\bootstrap.py" $t lighter
~~~

R3-06 → FIXED_PENDING_REVIEW по 4acc7ff6ded4af42e3d649351f40df2d77817a1c, попытки ≥3. R3-04 сохраняет BLOCKED/ENV-WIN-02; его код в W2 не менялся. Независимых CLOSED нет. Следующая работа — [адресная приёмка W2](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#windows-native).

---

<a id="w1-review"></a>
## История W1 — независимая адресная приёмка

28.12.2026 · Codex / ревью · **R3-04 BLOCKED, R3-06 OPEN**. [Журнал](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#windows-native) · [Следующее действие](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#windows-native). Из двух принято 0, возвращён 1, заблокирован 1. Оба нарушения ниже относятся к R3-06, отдельных NEW, DUPLICATE и REOPENED нет.

Ветка `work/main`, база B=`86d1d273ff52660f0e55c60d95c7ff50b53156e3`, проверен W1=`37f46b2e6f09aea9df9572aec87d7d7b1f6df7f3`. В B → W1 два production-файла (+52/−32), три тестовых и AGENTS.md. HEAD=`b4f734aca72610780cc04947b4ea594044b57c03` добавляет только три документа; `git diff --exit-code 37f46b2e6 HEAD -- hummingbot scripts test` пуст, шесть файлов W1 совпадают с рабочими. При ревью изменены только эти три документа; правки ancient_finch, файлы latency и OFFLINE_TEST_RESULTS.txt сохранены.

### Независимый запуск Windows

Из корня репозитория, PowerShell, без боевых заявок:

~~~powershell
$p = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$t = 'C:\Users\PROFES~1\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $p -B "$t\bootstrap.py" $t targeted
& $p -B -m unittest test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.EntryAndModeTests test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.AccountGateTests test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.LighterConnectorTests
~~~

- **ENV-WIN-02:** Python 3.12.13 запустился, но чтение bootstrap.py вернуло `[Errno 13] Permission denied` до unittest. Каталог существует, PowerShell также отказал в чтении. В репозитории 0 .pyd, без временной накладки в этом Python нет lighter и Cython. Владелец среды должен предоставить процессу ревью доступ к подготовленной сборке и deps. Это не прежний ENV-WIN-01.
- **Нативно:** targeted не стартовал; S1/S2/S3 через тот же недоступный bootstrap не запускались. Данные исполнителя [ниже](#w1-submission) не засчитаны. Исчезновение ошибки discovery/RateOracle в S1 независимо не подтверждено. RuntimeWarning о неawaited AsyncMock в S3 указан исполнителем отдельно от failures/errors; новая регрессия W1 не доказана.
- **Изолированно:** вторая команда — 21 passed, 0 failures/errors/skips. Дополнительно через `& $p -B -` проверены тела методов из production_class этого же модуля с имитацией коннекторов и времени, для сравнения исходники прочитаны через `git show <SHA>:<путь>`. Ниже приведены входы и результаты. Эти проверки не заменяют нативные.

<a id="w1-04"></a>
### R3-04 · P1 · BLOCKED только по ENV-WIN-02

[main.py:885–949](scripts/xemm_perp_v4/main.py#L885) получает tick_size из TimeIterator.clock → Clock.tick_size. В AccountGateTests при 10 → 10,2 → 12 с ответ использован однократно, повтор начинает новую задачу; 14 с при шаге 2 с отвергнуты. EntryAndModeTests проверяет inactive, switching, stale, blocked, halted (:599–620, :682–800). На фикстуре AccountGateTests.strategy дополнительно проверены смена BUY → SELL, замена и потеря сессии, ready=False, on_tick с !market_data_provider.ready (:367–385). Старый результат не использован. При задержке первого ответа до завершения новой отрицательной проверки смена кандидата или сессии отменила старую задачу; слот не перезаписан.

При шагах 2 и 60 с ответ в t=0,2 принят на следующем тике (возраст 1,8 и 59,8 с). Затем трижды вызван [create_maker_order](scripts/xemm_perp_v4/perp_executor.py#L331) с имитацией завершения предыдущих ордеров, цены, размера и place_order. Ответы одной ноги False/True/False, второй всегда True. На каждой ноге 4 проверки вместе с предварительной; накопленное число OPEN 0/1/1. Для последней замены переданы собственные +0,4/−0,4. TTL относится к созданию исполнителя, не к фактическому OPEN. Нарушения не выявлено, для CLOSED нужен нативный повтор.

<a id="w1-06"></a>
### R3-06 · P1 · OPEN

На фикстуре LighterConnectorTests: аккаунт 10, рынок 1, ONEWAY/CROSS, 5×, orders пусты, подтверждение текущей сессии. Изолированно прошли 25 вариантов: ±0,4, ноль без знака, пустой/чужой рынок, отсутствующие/null positions, отсутствие/null/NaN каждого из пяти полей одной строки, sign 0/2/1,5. IOError распространяется со сбросом. Без positions через [проверку стратегии](scripts/xemm_perp_v4/main.py#L932) и тела [методов подтверждения](hummingbot/connector/perpetual_derivative_py_base.py#L391) с имитацией успешной установки: отказ со сбросом → корректный снимок и одна установка без допуска → следующий корректный снимок разрешает вход. Нативный incomplete-fields не запустился.

1. **Смешанный снимок, P1.** В [entry_account_clear:617](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L617) при expected_amount=0 передать positions из двух строк: `{"market_id":1,"position":"0","margin_mode":0,"initial_margin_fraction":"20.00"}` и такой же строки с `market_id="NaN", position="0.4", sign=1`. Ожидается False со сбросом: рынок второй позиции неизвестен. На B — ValueError, вход блокируется; на W1 — **True, подтверждение осталось**. Decimal принимает NaN, сравнение отбрасывает строку как чужую. Аналогично для "Infinity" и 1,5; контроль с null даёт отказ со сбросом, с валидным ID 2 — допуск. На W1 три вызова _check_entry_accounts (повреждённый, затем два корректных снимка) дали True/True/True без установки плеча. Проверять конечность и целочисленность ID до фильтрации.
2. **Ошибка API, P2.** Вместо ответа аккаунта подать `json.JSONDecodeError("bad", "{", 1)` из _api_get. Также воспроизведено через настоящий RESTAssistant.execute_request → RESTResponse.json с локальным aiohttp 3.14.3 ClientResponse (HTTP 200, application/json, тело `{`, транспорт имитирован). На B исключение дошло до _check_entry_accounts, warning=1. На W1 [обработчик :642–644](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L642) перехватил подкласс ValueError: подтверждение снято и вход запрещён, но вместо исключения возвращён False, warning=0. Требуется отличать ошибки запроса от повреждённых полей уже полученного снимка.

---

<a id="w1-submission"></a>
## История Windows W1 — нативная проверка и предъявление патча

28.12.2026 · исполнитель Codex · **37f46b2e6f09aea9df9572aec87d7d7b1f6df7f3**, база 86d1d273f. Исправления R3-04/R3-06 предъявлены независимому ревью. Этот раздел содержит проверки исполнителя, не решение независимого ревьюера. Тестируемые production-файлы после проверки не менялись; отдельный коммит документов может быть HEAD при неизменном коде.

### Окружение и воспроизводимость

- Интерпретатор: C:\Users\Professional\miniconda3\envs\quants-lab\python.exe, Windows Python 3.12.13.
- MSVC Build Tools 14.50.35717; Windows SDK 10.0.26100.0; Cython 3.0.12; numpy 2.2.6.
- pandas 3.0.2; Pydantic 2.13.1; SQLAlchemy 2.0.49; aiohttp 3.12.15; aioresponses 0.7.9; lighter-sdk 1.0.8; aiomqtt 2.5.1; paho-mqtt 2.1.0; aiohttp-retry 2.9.1.
- Сборка, bootstrap, накладка зависимостей и логи оставлены до адресной приёмки в **C:\Users\PROFES~1\AppData\Local\Temp\xemm-windows-x2_5ec2n**. Это стандартный временный каталог Windows; новых каталогов проектов/копий репозитория нет.
- quants-lab не изменён: недостающие/совместимые версии подключены через временный deps в sys.path. Собран **61 .pyd** из текущих .pyx/.pxd репозитория. В bootstrap есть finder для настоящих .pyd, затем загружаются .py из существующего репозитория; классы Hummingbot не подменяются.
- build_windows.py использует setup.py build_ext, Cython build_dir во временном каталоге, --build-lib lib, --build-temp objects, --parallel 4. Для Windows диагностическая сборка заменяет флаг -O0 на /Od; производственный setup.py не менялся. Компилятор подключён через существующий vcvarsall.bat, а не WSL.
- WSL не запускался, внешние сообщения не отправлялись, реальные торговые заявки не создавались.

Повторный запуск из D:\Hummingbot\hummingbot в PowerShell:

~~~powershell
$reviewPython = 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe'
$reviewRuntime = 'C:\Users\PROFES~1\AppData\Local\Temp\xemm-windows-x2_5ec2n'
& $reviewPython -B "$reviewRuntime\bootstrap.py" $reviewRuntime targeted
& $reviewPython -B "$reviewRuntime\bootstrap.py" $reviewRuntime xemm
& $reviewPython -B "$reviewRuntime\bootstrap.py" $reviewRuntime lighter
& $reviewPython -B "$reviewRuntime\bootstrap.py" $reviewRuntime shared
~~~

bootstrap.py фиксирует состав S1/S2/S3 и адресные методы, печатает фактический путь event_listener.cp312-win_amd64.pyd и возвращает ошибку при любом failure/error/skip. При необходимости пересборки: & $reviewPython -B "$reviewRuntime\build_windows.py" $reviewRuntime. Каталог временный и может быть удалён системой; тогда восстановить Windows-сборку с указанными версиями и тем же способом, сохранив запрет WSL.

### Результаты

| Набор | Passed | Failures | Errors | Skips | Лог |
|---|---:|---:|---:|---:|---|
| Адресный нативный R3-04/R3-06 и связанные сценарии | 8 | 0 | 0 | 0 | targeted.log |
| S1: XEMM v4 | 134 | 0 | 0 | 0 | xemm.log |
| S2: Lighter | 113 | 0 | 0 | 0 | lighter.log |
| S3: общие компоненты | 273 | 0 | 0 | 0 | shared.log |
| Уникальных S1+S2+S3 | **520** | **0** | **0** | **0** | Дополнительные 8 уже входят в наборы |

S3 включает штатные Bybit user stream, RateOracle, ClientOrderTracker, ExecutorOrchestrator, MarketsRecorder, StrategyV2Base, InFlightOrder, Binance/Bybit derivative и RESTAssistant. Относительно прежних 514 добавлены четыре адресные проверки без Cython, одна нативная проверка тика и одна нативная проверка неполного снимка — итого 520. Первоначальная нативная фикстура R3-06 ошибочно предполагала готовый _leverage_confirmations; исправлена её инициализация, после чего все 12 неполных/null сценариев прошли.

Ошибка discovery/RateOracle из прежнего запуска 82 тестов **не повторилась в S1** с нативными расширениями. Production discovery и RateOracle не менялись. В логах остаются ожидаемые traceback имитируемых отказов HTTP/WS; S3 также напечатал RuntimeWarning о неawaited AsyncMock после завершения. Это не failure/error/skip unittest; предупреждение не скрыто и может проверяться отдельно без расширения текущего патча.

### Границы решения

ENV-WIN-01 снят. R3-04/R3-06 переходят в FIXED_PENDING_REVIEW по 37f46b2e6f09aea9df9572aec87d7d7b1f6df7f3. Семь прежде заблокированных только средой R3 возвращены в FIXED_PENDING_REVIEW; их полные граничные критерии не объявляются независимо принятыми одним прохождением наборов. R3-02/R3-11, R2-05 и четыре R4-NEW не исправлялись и сохраняют основания. Нужна адресная независимая приёмка по [актуальному заданию](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#windows-native). Финальное широкое ревью не выполнялось.

---

<a id="windows-w1"></a>
## История W1 — локальные исправления R3-04 и R3-06

28.12.2026 · исполнитель Codex · база 86d1d273f, изменённое рабочее дерево. Пригодное окружение указал пользователь: C:\Users\Professional\miniconda3\envs\quants-lab\python.exe. Это рабочий Python 3.12.13, а не неполная установка C:\Python312. Предыдущий вывод об отсутствии доступного Windows Python был ошибочно обобщён; он заменяется этой записью. Точный интерпретатор закреплён в AGENTS.md. WSL не вызывался, установки/изменения окружения не выполнялись.

**Первопричины и правки.**
- R3-04: результат запроса готов в t=0,2, но при clock.tick_size=2 предварительный допуск проверяется только в t=2 и систематически истекает. В main._pair_leverage_ready срок предварительного подтверждения теперь равен max(1 с, длительность штатного тика). Результат относится к тому же кандидату и сессиям, потребляется однократно, отменяется при потере готовности. Это предварительный допуск к созданию исполнителя: PerpXEMMExecutor.create_maker_order по-прежнему получает отдельный новый async-снимок непосредственно перед OPEN. Фиксированное обещание «предварительный снимок всегда ≤1 с» заменено сроком одного штатного тика, чтобы устранить доказанное зависание. Этот выбор явно предъявляется независимому ревью.
- R3-06: KeyError/TypeError раньше обходили сброс подтверждения; sign по умолчанию 1 принимал неподтверждённое направление. Теперь entry_account_clear аннулирует подтверждение при неполном снимке и ошибках, проверяет конечный неотрицательный размер, явный sign ±1 для ненулевой позиции и точные Decimal-параметры CROSS/IMF. Ошибки API сохраняют распространение после аннулирования; повреждённые поля дают False. Нулевой размер не требует направления.

**До исправления:** AccountGateTests дал два отказа — стабильный кандидат не допущен и pending не очищен при ready=False. После исправления тестовой константы ACCOUNT_LOOKUP_BY_INDEX адресный тест Lighter дал 8 failing subtests и 8 errors на исходном коде (неполные поля, отсутствие/неверный sign, NaN, дробный margin_mode). Первоначальная ошибка самой фикстуры не считается дефектом продукта.

**После исправления:** команда в PowerShell из корня репозитория:

~~~powershell
& 'C:\Users\Professional\miniconda3\envs\quants-lab\python.exe' -B -m unittest test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.EntryAndModeTests test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.AccountGateTests test.hummingbot.scripts.test_xemm_perp_v4_close_lifecycle.LighterConnectorTests
~~~

21 тест прошёл, ошибок/пропусков 0. Это существующая инфраструктура исполнения production-классов без Cython с подменой внешних зависимостей. Она проверяет изменённые методы и жизненный цикл выбора кандидата, но не даёт основания для независимого нативного закрытия.

Более широкий запуск тех же lifecycle-тестов плюс execution_math и source_invariants: 82 теста, 81 passed, 1 error. test_lighter_prescan_maps_native_pairs_and_converts_quotes_in_either_role падает при разрешении hummingbot.core.rate_oracle.rate_oracle. Исходный тест из git show 86d1d273f:test/hummingbot/scripts/test_xemm_perp_v4_close_lifecycle.py повторён в памяти; та же ошибка воспроизведена, production discovery не менялся. Ошибка учтена и не скрыта исключением теста из общего результата.

Нативные регрессии добавлены в test_xemm_perp_v4_native_contracts.py (подтверждение на тике 2 с) и test_lighter_perpetual_derivative.py (сброс подтверждения при неполных полях). Они пока не запускались: event_listener в текущем пакете не найден, в выбранном окружении нет Cython и lighter-sdk. Новое полное ревью не выполнялось. Статусы двух исправляемых ID — IN_PROGRESS до коммита/предъявления и независимой нативной проверки; прочие ID не изменены.

---

<a id="windows-validation"></a>
## Уточнение после R4: разбор всех замечаний, связанных с окружением

28.12.2026 · агент разбора окружения · код B=86d1d273f не изменялся. Пользователь прямо запретил WSL. Это уточнение распространяется на все ID независимо от статуса. Прежние сведения о WSL ниже — история, не указание восстановить Linux.

В рассмотренных карточках не установлена программная зависимость дефектов от WSL. Поиск WSL, Linux-путей прежней сборки и запуска оболочки в scripts/xemm_perp_v4, реализации коннектора Lighter, затронутых MarketsRecorder/StrategyV2Base/ExecutorOrchestrator и четырёх test_xemm_perp_v4*.py совпадений не дал. Источник связи с WSL — способ прежнего тестирования и блокировка запуска независимого ревью.

Проверено непосредственно в Windows PowerShell:
- Get-Command python,py,conda,uv: доступны Python C:\Python312\python.exe и launcher C:\Windows\py.exe; conda/uv в PATH не найдены.
- py -0p указывает только Python 3.12 по указанному пути.
- C:\Python312\python.exe -I -S -c "import sys; print(sys.version); print(sys.path)" → exit 1, до выполнения команды: init_fs_encoding / ModuleNotFoundError: No module named 'encodings'. Переменные PYTHONHOME/PYTHONPATH не заданы; изолированный режим также не работает.
- В C:\Python312\Lib\encodings есть __pycache__, но нет __init__.py. Это подтверждает неполноту доступной stdlib; причина не установлена.
- Готовые .pyd/.so в пакете hummingbot текущего репозитория не найдены; альтернативные интерпретаторы в проверенных типовых путях трёх исходных проектов не найдены.

Зафиксирован один технический блокер **ENV-WIN-01**: нет доступного рабочего Windows runtime для нативной проверки. Ошибка доступа WSL больше не подлежит устранению. Системный Python, пакеты и WSL не изменялись; загрузок, установок, очистки и новых каталогов не было. Ошибки механизма запуска ограниченного Windows sandbox обойдены разрешённым локальным выполнением PowerShell; это не результат теста продукта.

[Полная матрица всех статусов](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#windows-validation): семь BLOCKED сохраняют непроверенные критерии; четыре OPEN, R2-05 REOPENED и четыре NEW сохраняют статические доказательства и требуют Windows-воспроизведения. Исторические CLOSED не переоткрываются из-за смены платформы. Итого проверены основания связи с окружением для всех 16 текущих карточек, а не только семи BLOCKED. Продуктовых статусов этот разбор не меняет.

Runtime-тесты не запускались: Windows Python не достигает unittest. Заявленные прежде 514 успешных тестов относятся к прежнему окружению и не выдаются за Windows-приёмку. Запрет WSL внесён в AGENTS.md; [актуальная задача](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#windows-only) предусматривает только Windows-проверку, начиная с P0 R3-08. Продуктовые дефекты разбираются по прежним ID после получения пригодного runtime; ожидать восстановления WSL не требуется.

---

> Текущий процесс и статусы: [постоянный реестр](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md). Основание: [задание R4](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#r4-task) на commit `86d1d273f`.
> [Итоговая сверка](#r4-decisions) · [Доказательства R4](#r4) · [Следующий пакет](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#next-package)

<a id="r4-decisions"></a>
## R4 — итоговая сверка замечаний и решений

**28.12.2026 · Codex · оформление существующего раунда.** Проверен целевой B `86d1d273ff52660f0e55c60d95c7ff50b53156e3` на `work/main`, база A `54787fd0ebc2937011ff3ac677b412200b0ffd29`. HEAD совпадает с B. До и после оформления `git status --short` показывает один изменённый файл `scripts/ancient_finch_v2/strategy_ledger.py` (+20/−2) и 11 неотслеживаемых файлов, перечисленных в [описании снимка](#r4). Среди них три документа XEMM, обновлённые при оформлении. В области проверки `git diff --name-only 86d1d273f -- hummingbot scripts/xemm_perp_v4 test conf/scripts/conf_v2_xemm_perp_tiered_scanner_v4.yml` пуст. Для A→B проверены 32 пути в статистике (+1221/−168), в том числе 22 файла рабочего кода (+507/−149). Git сообщил о недоступном каталоге `.pytest_cache/`.

**Решение по исходным 11** — 0 CLOSED, 4 OPEN, 7 BLOCKED. Для каждого ID ссылка ведёт к шагам проверки и строкам кода на B. При оформлении сверены исходники и diff. В независимом R4 команды S1–S3 завершились до запуска unittest, выполнено 0 из 514. Указанные ниже нарушения следуют из трассировок. Нового прогона при оформлении не было. [Команды и ограничение E](#r4-runtime) · [Переходы по ID](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#r4-log)

| ID | Приоритет | Решение | Решающее наблюдение или недостающее доказательство |
|---|---|---|---|
| [R3-01](#r4-01) | P1 | BLOCKED | Адаптер делегирует отправку Bybit. Требуется проверить через RESTAssistant и исполнителя различие retCode, HTTP 500 и тайм-аута. |
| [R3-02](#r4-02) | P2 | OPEN | CLOSE запоминает минимум 0,5 при регистрации. Отказ при минимуме 2 блокирует повтор после возврата к 0,5. |
| [R3-03](#r4-03) | P2 | BLOCKED | Для FAILED, CANCELED и FILLED нужны независимые счётчики событий и проверка снятия из active после JSON, истечения кеша и восстановления lost. |
| [R3-04](#r4-04) | P1 | OPEN | При тике 2 с и ответе за 0,2 с возраст 1,8 с каждый раз превышает порог 1 с. Устойчивый кандидат остаётся без входа. |
| [R3-05](#r4-05) | P1 | BLOCKED | Арифметика IMF сверена. Нет нативного результата допуска и парсинга для всех четырёх значений плеча. |
| [R3-06](#r4-06) | P1 | OPEN | Без sign принимается +0,4. Исключения при неполных полях оставляют старое подтверждение. Оба случая нарушают полноту снимка. |
| [R3-07](#r4-07) | P1 | BLOCKED | Запись предшествует очистке. Нужны сбои write и commit, повтор и чтение в новом процессе с точными суммами и ID. |
| [R3-08](#r4-08) | P0 | BLOCKED | Требуется проверить SQLite INSERT, UPDATE, чтение старых записей и колонки DataFrame для обычных V2-исполнителей. |
| [R3-09](#r4-09) | P1 | BLOCKED | Нет вывода штатного format_status для одного и нескольких контроллеров при недоступном FX. |
| [R3-10](#r4-10) | P1 | BLOCKED | Требуется сравнить отчёт и исполнителя при отсутствии каждой ноги, полном хедже и возврате FX. |
| [R3-11](#r4-11) | P2 | OPEN | Оркестратор отмечает ID до обращения к отсутствующему connector_name. Позиции и комиссии обеих ног остаются без передачи. |

### Происхождение нарушений, подтверждённых на B

В девяти комментариях ревью восемь ID. Два сценария R3-06 требуют разных проверок одного критерия. Отдельно в отчёте есть контроль ранее закрытого R2-05. **Новых самостоятельных дефектов 4** (3 P1, 1 P2), доказанных DUPLICATE 0, самостоятельных неподтверждённых подозрений 0. Семь незавершённых проверок остаются под исходными ID. У каждого сценария ниже есть ссылка на воспроизведение, ожидаемый результат и фактическую ветвь исполнения. [Происхождение исходных R3 до предъявления B](#r4-history) учитывается отдельно от причин текущего отказа.

Сравнение выполнено по командам ниже. Для неизменённых строк использованы `git show 54787fd0e:<путь>` и `git show 86d1d273f:<путь>`. В таблице P — perp_executor.py, HM — hedge_manager.py, S — main.py, LT — lighter_perpetual_derivative.py, O — executor_orchestrator.py. S1–S3 обозначают наборы для нативного повтора.

~~~text
git diff -U1 54787fd0e 86d1d273f -- scripts/xemm_perp_v4/perp_executor.py scripts/xemm_perp_v4/hedge_manager.py
git diff -U1 54787fd0e 86d1d273f -- scripts/xemm_perp_v4/main.py hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py
git diff -U1 54787fd0e 86d1d273f -- hummingbot/strategy_v2/executors/executor_orchestrator.py
~~~

| ID и связь | Происхождение | Проверка A → B и результат на B | Повтор |
|---|---|---|---|
| [R3-02](#r4-02) ← R2-03 | Остаток прежнего дефекта | A HM:333 ещё без ключа правил. В R3 повтор после изменения правил блокировался. B HM:291,425–427,491–493 берёт правила раньше фактической валидации. | S1, S3 |
| [R3-04](#r4-04) ← R2-09 | Регрессия исправления | A S:880–887 при одинаковых сессиях принимал готовый ответ через 2 с при пороге 15 с. B S:907–912,939 отбрасывает его на каждом тике. Сохранён ID критерия жизнеспособности допуска. | S1, S3 |
| [R3-06](#r4-06) ← R2-11 | Остаток при неполном снимке. Регрессия исправления для пропущенного знака | A LT:608–613 отсекал любую ненулевую позицию. B LT:615–633 допускает замену с ожидаемыми +0,4 даже без явного знака. Для отсутствующих positions или market_id исключение по-прежнему обходит сброс. | S2 |
| [R3-11](#r4-11) ← R2-16 | Ранее существовавший дефект передачи | В A O:607–610,661 уже ставит отметку перед чтением единственного connector_name. В B O:614–617,668 требует то же поле при двух рынках XEMM. B O:279–289,850–889 исключает комиссию до подтверждения передачи. | S1, S3 |
| [R2-05](#r4-control) P1 ↔ R4-001 | Остаток прежнего дефекта | A P:397,443–451 и B P:416,462–470 списывают весь запрос и не возвращают остаток при обычной отмене taker. При 1/0,96 новое условие B P:814 ложно. Нарушен исходный критерий передачи 0,04. | S1 |
| [R4-001](#r4-001) P1 ↔ R2-10, R2-05 | Регрессия исправления | A P:331–350 после отмены maker доходил до выбора объёма либо завершения. B P:337–341 возвращается раньше при 0,04. В RUNNING хедж ещё не отправлен. | S1 |
| [R4-002](#r4-002) P1 ↔ R2-15, R3-07 | Ранее существовавшая потеря состояния | A HM:428–445 откладывал расчёт, S:1426–1435 позволял завершить остановку без записи. B HM:198–205 исключает цикл с оценочной комиссией, S:1464–1479 теперь ещё и сообщает о сохранении. | S1, S3 |
| [R4-003](#r4-003) P1 ↔ R3-07, R2-15 | Регрессия исправления | В A HM:428–459,742–748,869–874 расчёт до CLOSE не зависел от SQLite. В B HM:254–258,545,575 запись может прервать оба обхода на :862 и :988 до закрытия второго цикла. | S1, S3 |
| [R4-004](#r4-004) P2 ↔ R2-07, R2-08 | Регрессия исправления | A LT:970 отклонял две пустые строки при известных ID 555/888. B LT:996–1002 проверяет только непустые поля и на :1040 подставляет 555. | S2 |

Назвать точный промежуточный патч между A и B невозможно. Рабочее дерево R3 отдельным SHA не зафиксировано. Для каждого R3 видна как минимум одна предъявленная попытка. История более ранних попыток и полные независимые журналы тестов отсутствуют.

**Автоматические исправления остановлены.** Повторно нарушен критерий R2-05, подтверждены новые P1. Зафиксирован один раунд без сокращения пакета. Два таких раунда подряд и исчерпание лимита попыток не доказаны. Финальная приёмка остаётся закрытой до разрешения всех групп. [Следующий пакет](XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md#next-package)

<a id="r4"></a>
## R4 — аудит истории и приёмка 86d1d273f

28.12.2026 · независимый ревьюер Codex · **не допущено к финальному ревью**. Из 11 принято 0, возвращено OPEN 4, REOPENED 0, BLOCKED 7. Отдельно: 4 NEW, один пересмотр исторического R2-05. OPEN основаны на конкретных трассировках кода, не на запущенных тестах. [Журнал и очередь](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#r4-log).

### Версия и границы

До и после: `work/main`, HEAD = **`86d1d273ff52660f0e55c60d95c7ff50b53156e3`** (B), база **`54787fd0ebc2937011ff3ac677b412200b0ffd29`** (A), предыдущий H = `b86bb18b986e02081d5b26791719d810a344f821`. H → A → B — прямые родители. Hummingbot 2.17.0. Проверки: `git rev-parse HEAD`, `git branch --show-current`, `git status --short`, `git log --format='%h %p %s' -5`, `git diff 54787fd0e 86d1d273f --stat`, тот же diff по путям и `--check`. В A→B 32 файла +1221/−168, из них production 22 +507/−149 (без test/ и connector/test_support/). `git diff --quiet 86d1d273f -- hummingbot scripts/xemm_perp_v4 test conf/scripts/conf_v2_xemm_perp_tiered_scanner_v4.yml` → 0. Ревью не меняло код, пакеты или торговую конфигурацию, заявок не было.

Видимый status: M только `scripts/ancient_finch_v2/strategy_ledger.py`, 11 ?? (три XEMM-документа, три LIGHTER_LATENCY, скрипт и описание latency, два его теста и OFFLINE_TEST_RESULTS). Предупреждение Git о недоступном .pytest_cache/. Сохранены чужие изменения; обновлены только этот отчёт и реестр. Проверены правила рабочей области и корневой AGENTS.md; дополнительных инструкций на путях diff не найдено.

<a id="r4-history"></a>
### A. Фиксированный состав и происхождение

Источники: архив 27.12 (рабочее дерево над H, не H), повторное ревью A, разделы 2–5 независимого R3 (дерево над A, **не** сам A), первичный аудит реестра. Нет пяти отдельных полных отчётов, Astra на 116 страниц и точных снимков двух рабочих деревьев. Проверка происхождения: `git diff b86bb18b9 54787fd0e -- scripts/xemm_perp_v4 hummingbot/connector`, `git show 54787fd0e:<путь>`, `git diff 54787fd0e 86d1d273f -- <путь>`. Нельзя весь diff A→B считать изменениями после R3. В каждой строке ≥1 — предъявление B, не число прогонов; более ранние попытки неизвестны.

| ID | Источник/родитель | Прежний критерий | Происхождение | Основание | Попытки | Версия |
|---|---|---|---|---|---|---|
| R3-01 | P0-1 → R2-01 | Доказанный отказ OPEN | Остаток | В H и A адаптер :83,134 подменяет отправку; R3 §3 сравнил с/без адаптера. В A ещё нет нового контракта order_failure. | ≥1 | B |
| R3-02 | P0-2 → R2-03 | Повтор после исправления условий CLOSE | Остаток | В A HM:333 не различал валидацию. В R3 появилась блокировка без правил. Успешный повтор при A не доказан. | ≥1 | B |
| R3-03 | P0-2 → R2-04 | Снятие без второго события | Регрессия исправления | В A Tracker:291–293 при updated=False события нет, но запись зависает; R3 §3 новый вызов снимает её и даёт 1→2→3. | ≥1 | B |
| R3-04 | P1-5 → R2-09 | Снимок только на одну попытку | Остаток | A main:880–887 допускает повтор до 15 с; R3 сократил срок, но не привязал к кандидату. | ≥1 | B |
| R3-05 | P1-4 → R2-11 | Фактическое плечо | Существовал ранее, выявлен позднее (парсер); остаток (допуск) | H:872 и A:1048 делят 1 на процент; A:595 вообще не сверяет IMF. Сравнение в долях засвидетельствовано R3. | ≥1 | B |
| R3-06 | P1-4 → R2-11 | Нужна запись рынка | Остаток | A:612–613 допускает пустой all; старый тест прямо ожидал True. R3 повторил с пустым списком. | ≥1 | B |
| R3-07 | P1-3 → R2-15 | Не потерять расчёт до фиксации | Остаток | A HM:459 без durable ledger; в R3 запись после очистки. Не доказано, что сбой commit обрабатывался корректно раньше. | ≥1 | B |
| R3-08 | P1-3 → R2-16 | Расширение модели совместимо с БД и DF | Регрессия исправления | A Recorder:244 и DF:808 получали старый набор полей; R3 §3,4 — TypeError на новом ключе и FAIL на двух добавленных колонках. | ≥1 | B |
| R3-09 | P1-3 → R2-16 | Статус с неизвестной оценкой | Регрессия исправления | A V2:582–585 разбирал числовые строки. R3 передал новый маркер N/A в тот же Decimal, зафиксирован InvalidOperation. | ≥1 | B |
| R3-10 | P1-3 → R2-16 | Не списывать номинал одной ноги | Регрессия исправления | A Orchestrator:788–791 складывал net исполнителя (0); в R3 пересчёт дал −98,0196. | ≥1 | B |
| R3-11 | P1-3 → R2-16 | Один владелец комиссий/доступности | Происхождение не установлено полностью | В A нет метрик fees/unvalued для сравнения; в R3 доказана асимметрия нового отчёта. Старый однорыночный путь передачи существовал в A:585–671. | ≥1 | B |

Сверка карты (префиксы P — R1): P0-1→01/06; P0-2→02/03/04 и условный блокер остановки→02; P0-3→08; P1-1→07; P1-2→14/17; P1-3→15/16; P1-4→11/13; P1-5→09/10; приватные ACK 12 связаны с 09/10; 05 — самостоятельная передача остатка; P1-6 — отдельный контроль исключений. Это все 17, а не 17 новых дефектов. События (01–03), актуальность допуска (04–06), атомарность ledger (07), модель/БД/отчёт (08–11) — группы контрактов, не доказанная единая причина.

Исторические регрессии по сопоставимому поведению: R3-03/08/09/10; атрибуция отдельному промежуточному коммиту невозможна. В архиве R1:P1-1 также есть два сравнительных падения тестов FILLED; это не доказательство необходимости принимать неполное исполнение. Доказанных DUPLICATE и оснований для REJECTED нет. Повтор того же нарушения в вариантах одного ID не добавляет попытку. Не подтверждены выводы о пяти неудачных патчах, росте количества ошибок, вине модели или необходимости смены архитектуры.

<a id="r4-runtime"></a>
### B. Проверки и воспроизводимость

**Общий блокер E.** В корне репозитория `wsl -l -q` и `wsl --exec python3 -V` → E_ACCESSDENIED (EnumerateDistros/CreateInstance). Подготовленная conda недоступна. `py -0p`, `where.exe python`, `python -V` → только C:\Python312\python.exe, 3.12.2; нет Lib\encodings\__init__.py, в пакете hummingbot нет *.pyd. Все три команды ниже запущены этим Python: exit 1, **Fatal Python error: init_fs_encoding**, LookupError: no codec search functions registered: can't find encoding. Это до импорта unittest, а не ошибка продукта или конфликт ClientResponse.

~~~text
python -B -m unittest discover -s test/hummingbot/scripts -p "test_xemm_perp_v4*.py"
python -B -m unittest discover -s test/hummingbot/connector/derivative/lighter_perpetual -p "test*.py"
python -B -m unittest test.hummingbot.connector.derivative.bybit_perpetual.test_bybit_perpetual_user_stream_data_source test.hummingbot.core.rate_oracle.test_rate_oracle test.hummingbot.connector.test_client_order_tracker test.hummingbot.strategy_v2.executors.test_executor_orchestrator test.hummingbot.connector.test_markets_recorder test.hummingbot.strategy.test_strategy_v2_base test.hummingbot.core.data_type.test_in_flight_order test.hummingbot.connector.derivative.binance_perpetual.test_binance_perpetual_derivative test.hummingbot.connector.derivative.bybit_perpetual.test_bybit_perpetual_derivative test.hummingbot.core.web_assistant.test_rest_assistant
~~~

| Команда по порядку | Ориентир | Выполнено / passed | fail / errors / skipped / import errors | Окружение |
|---|---:|---:|---|---|
| S1 XEMM | 129 | 0 / 0 | н/д по всем четырём | E |
| S2 Lighter | 112 | 0 / 0 | н/д по всем четырём | E |
| S3 общие | 273 | 0 / 0 | н/д по всем четырём | E |

Расхождение 514 — сбор тестов не начинался. Нет доступной нативной сборки из B, версий установленных Cython, aiohttp, aioresponses, lighter-sdk, SQLAlchemy, pandas, aiomqtt и paho-mqtt для этих запусков. Не подменялись зависимости. Данные исполнителя (WSL Python 3.13.17, aiohttp 3.12.15, SDK 1.0.8, aiomqtt 2.5.1, paho-mqtt 2.1.0) не проверены; его удалённая сборка не использовалась. Для снятия E владелец окружения предоставляет доступ к совместимому Python и расширениям из B; независимый ревьюер выполняет S1–S3 и недостающие сценарии. Ниже — результаты чтения реального пути, а не эмуляция вызовов. Для адресного повтора: `python -B -m unittest <модуль>.<класс>.<метод>`; методы по ID в [реестре](XEMM_PERP_V4_LIGHTER_REVIEW_REGISTRY_RU.md#r4-log), N/C/L/M/V — обозначения оттуда. Например `python -B -m unittest test.hummingbot.scripts.test_xemm_perp_v4_native_contracts.NativeContractsTests.test_settlement_retains_pending_cycle_when_database_commit_fails`.

Обозначения строк B: S = [main.py](scripts/xemm_perp_v4/main.py), P = [perp_executor.py](scripts/xemm_perp_v4/perp_executor.py), HM = [hedge_manager.py](scripts/xemm_perp_v4/hedge_manager.py), LT = [lighter_perpetual_derivative.py](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py), T = [client_order_tracker.py](hummingbot/connector/client_order_tracker.py), R = [markets_recorder.py](hummingbot/connector/markets_recorder.py), O = [executor_orchestrator.py](hummingbot/strategy_v2/executors/executor_orchestrator.py), V2 = [strategy_v2_base.py](hummingbot/strategy/strategy_v2_base.py). Для строк: `git show 86d1d273f:<путь> | Select-Object -Skip <первая-1> -First <число>`.

<a id="r4-01"></a>

**R3-01 · BLOCKED · S1 + S3 (N:494,470).** S:124–127 → [адаптер:79–100](scripts/xemm_perp_v4/bybit_adapter.py#L79) теперь только расширяет supported types и исправляет позиции/лимиты, не заменяет отправку. [Bybit:227–259](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_derivative.py#L227) формирует Limit/PostOnly и reduceOnly для CLOSE. При HTTP 200 с retCode 110007/330005/110003 проверка :119 бросает IOError с прикреплённым order_failure; [ExchangePyBase:520–538](hummingbot/connector/exchange_py_base.py#L520) → T:382–396 → P:530–561,618–685 различает rejection этой биржи при нуле без fills и неопределённость. Цифры в timeout не задают stage. N подменяет _api_post: реальный RESTAssistant → событие → исполнитель с адаптером и контролем HTTP 500 не запущен.

<a id="r4-02"></a>

**R3-02 · OPEN · S1 + S3 (N:445,579).** HM:272–292,414–430,477–498. При фиксированном контексте одинаковый отказ запоминается; смена min_size, min_notional или списка типов меняет ключ. **Контрпример:** Lighter CLOSE 1 @ 100 при min_size=0,5. LT:176–220 возвращает ID, планируя _create_order. HM:291 сохраняет 0,5. До исполнения задачи обновить TradingRule до 2. [Валидация:418–463](hummingbot/connector/exchange_py_base.py#L418) отклоняет по 2, но HM:425 кладёт в invalid_closes прежние 0,5. Вернуть 0,5: HM:492 блокирует уже валидный CLOSE с теми же ценой/количеством. Аналогично 50→200→50 по номиналу или доступен→нет→доступен для типа. Нужен контекст самого отказа. N:445 регистрирует уже невалидный ордер при 2 без этой асинхронной границы.

<a id="r4-03"></a>

**R3-03 · BLOCKED · S1 + S3 (N:416).** S:1497–1532 → T:143–165,267–305,428–450 → [InFlightOrder:249–275](hummingbot/core/data_type/in_flight_order.py#L249). Для FAILED/CANCELED/FILLED повтор с тем же состоянием у активного вызывает completion; если метка уже есть, запись снимается без отправки. Набор сохраняется в JSON, старое терминальное состояние без ключа считается доставленным. У lost отдельная ветка удаления. N проверяет события и active отдельно после трёх очисток кеша, в том числе from_json(to_json()); проверить также строковый JSON, SELL, обычные и lost на нативном трекере.

<a id="r4-04"></a>

**R3-04 · OPEN · S1 + S3 (N:393,240,646; C:770).** S:361–385,599–620,647–799,885–945. Ключ после выбора включает направление, обе биржи, maker_side, уровень, вес и объём. При смене ключа/сессии задача удаляется; чистка в конце покрывает неактивность, ротацию, cooldown, quality, отсутствие/слабость спреда, stale, резервы, занятость, режим, карантин, отсутствие подходящего layout/уровня/бюджета/глубины/прибыли. Halt/disabled и !MDP.ready очищают отдельно. Старая задача не записывает результат в новый слот. **Контрпример стабильного кандидата:** разрешён tick_size=2 ([настройка](hummingbot/client/config/client_config_map.py#L885) → [TradingCore](hummingbot/core/trading_core.py#L176) → [Clock](hummingbot/core/clock.pyx#L111)); при неизменных сессиях каждая успешная проверка длится 0,2 с. В t=2,4,6 возраст 1,8 с, S:907–912 удаляет результат и повторяет проверку, действия не будет никогда. При шаге 1 возраст 0,8. Нужна возможность использовать свежий ответ до истечения срока, не возвращать 15-секундный допуск. C использует изолированные методы; нативная смена кандидата с опоздавшим ответом не проверена.

<a id="r4-05"></a>

**R3-05 · BLOCKED · S2 (L:1225,1380–1396).** LT:617–623,664–709,1074–1088. В [SDK v1.0.8](https://github.com/elliottech/lighter-python/blob/v1.0.8/lighter/signer_client.py#L1321) update_leverage отправляет int(10_000 / leverage); [пример API](https://docs.lighter.xyz/api/account/account) содержит строку 20.00. Сверка для 1/3/5/20 даёт 100/33,33/20/5 %, парсер ненулевой позиции берёт 100/IMF (для 3× ≈3,00030003 из-за усечения, не 0,03). Тест L:1225 повторяет формулу, L:1383 проверяет 10.00; нативный прогон всех четырёх литералов в обоих методах отсутствует.

<a id="r4-06"></a>

**R3-06 · OPEN · S2 (L:1181,1225).** LT:615–633, S:915–945. [] / только другой рынок / нет margin_mode либо IMF в найденной строке → False и pop. **Контрпример:** при сохранённом (session,5) вернуть orders=[] и accounts=[{"index":1001}] для аккаунта 1001 либо строку без market_id. KeyError на :616 до pop (:626); при margin_mode=null — TypeError на :620. S:943 блокирует попытку, но [is_leverage_confirmed](hummingbot/connector/perpetual_derivative_py_base.py#L152) остаётся True. Следующий корректный снимок проходит без обновления подтверждения. Требуется инвалидировать его и на неполном снимке. Ещё одна граница того же критерия: при замене maker (P:342–348), expected_amount=+0,4, position="0.4", margin_mode=0, IMF="20.00" и 5×, пустых orders и отсутствии [обязательного sign](https://github.com/elliottech/lighter-python/blob/v1.0.8/lighter/models/account_position.py) строка :631 подставляет +1. Обе суммы проходят и снимок допускает вход без доказательства направления. Для ненулевой позиции требовать явный знак. После штатного сброса нужны строка именно этого рынка CROSS/IMF, ожидаемая позиция и отсутствие ордеров, успешная _execute_set_leverage в той же сессии (:391–400 базового класса), затем новый снимок. Пока строки нет, автоматического допуска нет.

<a id="r4-07"></a>

**R3-07 · BLOCKED · S1 + S3 (N:337,116).** S:142–145 → R:347–365,383–399 → HM:198–258,528–599. Для полного цикла с известными комиссиями при отсутствии FX сохраняется pending. При финализации в копии меняются сумма, счётчик, closed_ids и удаляются данные цикла; выход из session.begin() на HM:256–258 до мутаций :576–599. При write/commit исключение прерывает вызов до очистки. N:337 моделирует отдельно save и before_commit, повтор на 101/102; N:116 — SQLite в трёх процессах с ожидаемым 2,96 без комиссий. Не выполнены ни эти тесты, ни перезапуск после ошибки с точными Decimal, ID сделок, двумя циклами и повторным чтением. См. также R4-002/003 о других контрактах.

<a id="r4-08"></a>

**R3-08 · BLOCKED · S3 (M:715; V:252).** [ExecutorBase:124–146](hummingbot/strategy_v2/executors/executor_base.py#L124) и [ExecutorInfo:21–63](hummingbot/strategy_v2/models/executors_info.py#L21) → R:232–251,297–305 → [Executors:41–65](hummingbot/model/executors.py#L41) → V2:814–824. Оба флага извлекаются до INSERT/UPDATE, при необходимости идут в JSON custom_info.quote_valuation; без него default True. DF удаляет обе новые колонки. M задаёт обычный PositionExecutor и переходы legacy→False→True, V проверяет колонки. SQLite, создание сразу с недоступной оценкой, обновление, чтение старой записи и другие типы V2 не исполнены. Старый P0 не объявлен ни подтверждённым на B, ни закрытым.

<a id="r4-09"></a>

**R3-09 · BLOCKED · S3 (V:372, test_format_status).** V2:515–516,565–601. Для одного pending и для известного + pending проверять N/A в строке и GLOBAL TOTAL с сохранением объёма. Суммы теперь из чисел объектов PerformanceReport, а не из строк, доступность через all. V:372 ожидает 1000 в общей строке. Нет нативного вывода status для одного и нескольких контроллеров.

<a id="r4-10"></a>

**R3-10 · BLOCKED · S1 + S3 (N:262,305).** P:846–907, O:782–870. При нуле любой из базовых ног net=0, комиссии считаются отдельно. Для BUY Lighter 100 и SELL USDT 101 при 0,98: 101−98−0,0701=2,9299; при обратной стороне знак gross меняется до вычета комиссий. Без FX — unavailable, после восстановления pending должен быть удалён один раз. N:262 вызывает только helper при отсутствии taker, N:305 — кеш и повторный отчёт. Не выполнены симметричный случай отсутствующего maker, активный агрегат, обе роли и полный хедж. Здесь не пересматривается методика при двух ненулевых объёмах.

<a id="r4-11"></a>

**R3-11 · OPEN · S1 + S3 (N:273,194).** P:814–823 → V2:728–744 → O:754–760,592–655,668. **Контрпример:** завершить XEMM с POSITION_HOLD (например, новый выход по пыли), вызвать get_all_reports с пустым positions_held. O:614 отмечает ID до передачи; :668 читает [ExecutorInfo.connector_name](hummingbot/strategy_v2/models/executors_info.py#L57), но [XEMMExecutorConfig](hummingbot/strategy_v2/executors/xemm_executor/data_types.py#L16) имеет buying_market/selling_market, не connector_name. AttributeError перехвачен V2:743, отчёт не обновлён. Следующий вызов пропускает ID, позиции нет; P:846–877 не выдаёт held_position_orders. O:279,850,889 исключает комиссии исполнителя и до, и после кеширования, включая 0,0701 при FX=0,98, не передав их никому в отчёте. N:284–295 вручную подставляет готовую позицию. Проверять фактическую передачу, один источник комиссий и отсутствие ложного unvalued при потере/возврате FX, не создавая второе управление ногами поверх HM.

<a id="r4-control"></a>

### Связанные регрессии

**R2-05 → REOPENED отдельно от 11.** Тот же архивный сценарий при *обычном* CANCELED, не FAILED/uncertain. P:410–417 вычитает весь отправленный taker 1 из _unhedged_base. Fill 0,96 изменяет только фактическое исполнение (:498–504). При [canceled](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_constants.py#L74) обработчик :462–470 отмечает ID, но разницу 0,04 не возвращает. В SHUTTING_DOWN при шаге 0,001, min_size=0,05 либо min_notional=5 @ 100 и отсутствии иных причин остановки :813–814 дают fully_hedged=False и _unhedged_base=0. Новая передача не запускается, :832 тоже недоступна. N:194 вручную задаёт 0,04 вместо события. Это остаток пути A, не новая регрессия по дате обнаружения. Нужна проверка от отправки 1 до отмены и однократной передачи реальных 1/0,96 в HM без увеличения объёма.

Остальные контроли по исходникам, **без повторной нативной приёмки**:

- Неизвестный OPEN/CLOSE: P:530–608, HM:260–270,359–372,431–437 не считают транспортный текст доказательством. Binance 400/−5022 — отдельный структурированный путь (binance_perpetual_derivative.py:373–379, rest_assistant.py:98–109). S:1392–1403,1497–1532 ждёт сверку отмены, trade_id дедуплицируется в HM:308–325. Повторить LONG/SHORT: 1−0,4=0,6 под управлением, чужие 0,6 не трогать (C:1013); тайм-аут без новой отправки.
- LT:448–462,507–553,889–905,931–945: FILLED ожидает не меньше amount при объявленных 0/0,4/None, REST сохраняет клиентский ID при совпавшем индексе. Проверять WS/REST в обоих порядках, обычные и lost, дубли и R4-004.
- [Bybit WS:55–83,158–195](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_user_stream_data_source.py#L55): auth и четыре ACK, finally обнуляет сессию. PerpetualDerivativePyBase:147–155,391–400 допускает отсутствие трекера без ложного подтверждения. Замена maker P:337–355 сверяет ожидаемые знаковые объёмы ±0,4 и сессии; LT:628–633, Bybit:501–529, Binance:718–736. Незакрытая частичная нога — R4-001.
- [YAML](conf/scripts/conf_v2_xemm_perp_tiered_scanner_v4.yml#L5) без изменений (Bybit/Binance, ONEWAY/CROSS 5×). Для Lighter ↔ Bybit и Lighter ↔ Binance при перестановке ролей и BUY/SELL меняются нативная пара, знак, FX и флаги (S:1213–1227, LT:309–337, P:687–718); контроль Bybit ↔ Binance без USDC. Смена направления не меняет протокол commit или JSON трекера. Проверить также исключённые пары N:680, RESTAssistant в discovery.py:185–196, свежесть RateOracle :380–386 и execution_math.py:24–33. Полная матрица, в том числе контроль смены курса и PostOnly/reduce-only, не запущена.

**Адресные команды R4** (PowerShell, выполнены, без подмены Python): расчёт IMF/обратного плеча, ручной контроль цикла по курсу при финализации и возраст ответа при тиках 1/2 с; для точек ветвления — поиск в B.

~~~powershell
1,3,5,20 | % { $imf=[math]::Floor(10000d/$_)/100d; "$_ $imf $(100d/$imf)" }
(40.4d+61.2d-100d-0.0200d-0.0202d-0.0306d)*0.98d+101d-100d-0.0505d-0.0500d
1,2 | % { $dt=$_; 1..3 | % { $age=$_*$dt-(($_-1)*$dt+0.2d); "$dt $age $($age -le 1)" } }
git grep -nE 'validation_context|invalid_closes|failure_stage' 86d1d273f -- scripts/xemm_perp_v4/hedge_manager.py hummingbot/connector/exchange_py_base.py
git grep -nE 'def _update_positions_from_done_executors|executor_info.connector_name|_determine_position_side|held_position_orders|config.side' 86d1d273f -- hummingbot/strategy_v2/executors/executor_orchestrator.py
git grep -nE 'def process_order_canceled_event|_unhedged_base|_hedge_requested' 86d1d273f -- scripts/xemm_perp_v4/perp_executor.py
git grep -nE 'persist_accounting|_estimated_close_fees|managed_closed' 86d1d273f -- scripts/xemm_perp_v4
~~~

Арифметика Decimal: 1/3/5/20 → 100/33,33/20/5; возраст 0,8 проходит, 1,8 не проходит на всех трёх шагах. Контроль **2,398116 USDT** — независимо пересчитанная сумма, не запуск _round_trip_projection. Принятое правило оценки накопленных нативных сумм по свежему курсу при финализации не изменено.

### Новые находки (вне 11)

<a id="r4-001"></a>

**R4-001 · P1 · Частичное исполнение maker блокирует продолжение входа.** P:331–341,397–417,462–497,565–567,814. A→B, проверка замены maker (R2-10), не R2-05. RUNNING, цель 1, fill maker 0,04 при минимуме taker 0,05 и шаге 0,001, затем обычная отмена maker для перестановки. _flush_partial_hedge не отправляет, maker_order=None, _unhedged_base=0,04. При свежих книгах каждый control_task (:184–194) попадает в новый return :340; без uncertain нет повторного flush и до SHUTTING_DOWN дело не доходит. В A этот guard отсутствовал. Нужен прогресс после подтверждённой отмены без округления вверх: безопасная замена с учётом своего остатка либо передача факта под управление. Проверить также partial_fill_hedge_enabled=False.

<a id="r4-002"></a>

**R4-002 · P1 · Остановка сообщает о сохранении исключённого цикла.** S:584–595,1464–1479; HM:198–205,310–325,348–358,532–535. A→B, новая фильтрация ledger, связано с R2-15. Обе ноги закрыты, нет live, но комиссия Binance в третьем токене (например BNB) без курса. [Binance:413–414](hummingbot/connector/derivative/binance_perpetual/binance_perpetual_derivative.py#L413) → [trade_fee:222–224](hummingbot/core/data_type/trade_fee.py#L222) → ValueError при отсутствии курса → fee_quote=None, оценка в _estimated_close_fees. До восстановления курса HM не финализирует **и исключает весь цикл из pending**. managed_closed=True, commit пустого pending, STOP-ACCOUNTING-PENDING утверждает, что данные сохранены. После рестарта нечего восстановить. Нужны восстановимые данные о комиссии/сделке до успешной остановки либо явная незавершённость с продолжением сверки, не признание оценки фактом.

<a id="r4-003"></a>

**R4-003 · P1 · Сбой ledger прерывает защитные действия других циклов.** HM:254–258,540–547,575,859–866,986–993; S:374–379,401–410,1272–1276. A→B, синхронная запись в тике, не порядок commit R3-07. Один завершённый цикл готов к записи, у второго требуется закрытие. При database is locked или OSError из N:337 _try_settle выбрасывает исключение до цикла _balance_close и отмен; при повторе ошибка блокирует каждый тик. При остановке force_close_all тоже вызывает _try_settle раньше отправки CLOSE. Даже ожидание блокировки SQLite занимает поток цикла. Сохранить pending и запрет новых рисков, но отделить повтор записи от обработки уже открытых позиций. Проверить второй цикл и восстановление БД без двойной фиксации.

<a id="r4-004"></a>

**R4-004 · P2 · REST принимает исполнение без обоих идентификаторов.** LT:474–486,996–1012,1038–1042; T:203–218. A→B, связанное с R2-07/08 ослабление проверки. Для BUY 555/888 передать в адресном ответе запись своего bid_account_id и того же рынка с новым trade_id, timestamp, size=1, price=100, но без bid_client_id, bid_id и их *_str. [own_trade_details:176–181](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_api_utils.py#L176) даёт две пустые строки; оба условия конфликта ложны. Из order берётся 555, T принимает объём по клиентскому ID. A отбрасывал несовпадение обоих. Нужен хотя бы один совпавший ID без конфликта второго. Это случай неполного сырого HTTP-ответа, не утверждение о штатной выдаче [модели SDK](https://github.com/elliottech/lighter-python/blob/v1.0.8/lighter/models/trade.py).

### Решение и следующий шаг

Один раунд B: **0 CLOSED / 4 OPEN / 0 REOPENED / 7 BLOCKED** по 11. Вне знаменателя — R2-05 REOPENED, 4 NEW (3 P1, 1 P2), 0 дубликатов. P1 блокируют готовность независимо от окружения; P0 R3-08 остаётся непроверенным. Зафиксирован первый раунд пакета без уменьшения остатка, второй по неизвестной истории не приписывается. Не запускать автоматический патч: передать владельцу повтор R2-05 и причины отказов для решения, восстановить E, подтвердить трассировки на нативных событиях, приёмку продолжить по неизменным ID. Новые ID не включены автоматически. Финальное независимое ревью и торговый запуск не разрешены.

---

## Независимое ревью исправлений 01–17 от 28 декабря 2026 года

**Решение — отложить реальный запуск.** Все 9 заявленных тестовых наборов (442 уникальных теста) прошли в совместимом окружении с собранными Cython-расширениями и `aiohttp 3.12.15`, а 10 из 17 замечаний устранены полностью. Однако сквозная проверка штатных путей вызовов, общих компонентов Hummingbot и контракта API Lighter выявила **11 новых/оставшихся дефектов (`R3-01`–`R3-11`): 1 уровня P0, 7 уровня P1 и 3 уровня P2**, включая поломку сохранения всех V2-исполнителей в SQLite, падение `StrategyV2Base.format_status()` при недоступном FX, несовпадение единиц `initial_margin_fraction` с реальным API Lighter и перезапись структурированных отказов Bybit адаптером `bybit_adapter.py`.

### 1. Проверенная версия и состояние рабочего дерева

- **HEAD:** `54787fd0ebc2937011ff3ac677b412200b0ffd29` (совпадает с базой задания).
- **Ветка:** `work/main`.
- **Состояние рабочего дерева до и после проверки:** 26 изменённых отслеживаемых файлов (`+855 / -98` строк, включая внескоуповое изменение `scripts/ancient_finch_v2/strategy_ledger.py`) и 10 неотслеживаемых файлов (исследование задержек Lighter, `XEMM_PERP_V4_LIGHTER_REVIEW_RU.md`, `XEMM_PERP_V4_LIGHTER_REVIEW_TASK_RU.md`).
- **Границы:** код проекта не изменялся; все временные сборки, накладки зависимостей и тестовые SQLite БД размещались в `/var/tmp` (WSL); торговые проверки выполнялись на нативных классах Hummingbot и имитациях ответов бирж без боевых заявок.

### 2. Таблица статусов пунктов 01–17

| Пункт | Статус | Актуальные строки кода | Доказательство и остаток |
|---|---|---|---|
| 01. Достоверность отказа создания OPEN | **Частично устранено** | [rest_assistant.py, 101–108](hummingbot/core/web_assistant/rest_assistant.py#L101), [binance_perpetual_derivative.py, 374–378](hummingbot/connector/derivative/binance_perpetual/binance_perpetual_derivative.py#L374), [bybit_perpetual_derivative.py, 251–257](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_derivative.py#L251), [bybit_adapter.py, 82–134](scripts/xemm_perp_v4/bybit_adapter.py#L82), [perp_executor.py, 547–555](scripts/xemm_perp_v4/perp_executor.py#L547) | Транспортные `OSError` с `330005`, `110007`, `-2019`, `-2027`, `-5022`, HTTP 500, текст/HTML, несовпадение `exchange`, частичное 0,4 → хедж 0,6 и запрет повтора после 1,0 проверены. **Но:** `install_bybit_runtime_fixes()` в `main.py:127` подменяет `BybitPerpetualDerivative._place_order` на `_place_order_v4`, который не прикрепляет `error.order_failure` → **R3-01 (P1)**. |
| 02. Сверка CLOSE при остановке | **Устранено** | [main.py, 1320–1391](scripts/xemm_perp_v4/main.py#L1320), [main.py, 1490–1520](scripts/xemm_perp_v4/main.py#L1490) | Воспроизведено для LONG и SHORT (управляемые 1 + сторонние 0,6, `flatten_external_positions_on_stop=False`, исполнение 0,4 при отмене с пустой историей на первом опросе): стратегия дождалась 0,4, закрыла ровно 0,6 и сохранила сторонние 0,6; тайм-аут прервал закрытие с 0 заявками; ожидающий MARKET и дубль сделки после отмены обработаны корректно. |
| 03. Локальные отказы CLOSE до отправки | **Частично устранено** | [exchange_py_base.py, 442–463](hummingbot/connector/exchange_py_base.py#L442), [hedge_manager.py, 402–417](scripts/xemm_perp_v4/hedge_manager.py#L402), [hedge_manager.py, 477–479](scripts/xemm_perp_v4/hedge_manager.py#L477) | Локальные отказы (`min_order_size`, `min_notional_size`, неподдерживаемый `order_type`) передают `failure_stage="validation"`, снимают резерв (`reserve=0`), сохраняют остаток и блокируют неизменившийся повтор; смена цены/количества разблокирует отправку. **Но:** `invalid_closes` не учитывает изменение торговых правил → **R3-02 (P2)**. |
| 04. Восстановленный FAILED в активном трекере | **Частично устранено** | [client_order_tracker.py, 293–295](hummingbot/connector/client_order_tracker.py#L293), [main.py, 1500–1519](scripts/xemm_perp_v4/main.py#L1500) | Повторно зарегистрированный после истечения кеша `FAILED` (`canceled-too-much-slippage`) покидает `active_orders`, получает `terminal=True` и `reserve=0`; повторный REST-вызов при живом кеше не создаёт лишнего события. **Но:** при первом восстановлении из просроченного кеша (и при каждом последующем истечении кеша) трекер повторно испускает `MarketOrderFailureEvent` → **R3-03 (P2)**. |
| 05. Передача неторгуемого остатка хеджа | **Устранено** | [perp_executor.py, 814–823](scripts/xemm_perp_v4/perp_executor.py#L814), [hedge_manager.py, 166–184](scripts/xemm_perp_v4/hedge_manager.py#L166), [hedge_manager.py, 738–806](scripts/xemm_perp_v4/hedge_manager.py#L738) | Проверено для `min_order_size=0.05` (шаг `0.001`) и `min_notional_size=5` при цене `100`: исполнитель завершается (`POSITION_HOLD`), передаёт фактические `1` и `0.96` без округления вверх; остаток `0.04` блокирует повторный вход (`blocks_pair=True`); повторная регистрация идемпотентна. |
| 06. Окончательный отказ Binance PostOnly | **Устранено** | [binance_perpetual_derivative.py, 374–378](hummingbot/connector/derivative/binance_perpetual/binance_perpetual_derivative.py#L374), [perp_executor.py, 547–555](scripts/xemm_perp_v4/perp_executor.py#L547), [perp_executor.py, 677–684](scripts/xemm_perp_v4/perp_executor.py#L677) | HTTP 400 с `{"code": -5022}` проходит `RESTAssistant` → `BinancePerpetualDerivative` → `ClientOrderTracker` → `PerpXEMMExecutor`, подтверждает нулевое исполнение, очищает `self.maker_order` для переоценки и не попадает в `_uncertain_order_ids`. Текстовый `-5022` и HTTP 500 остаются неопределёнными. |
| 07. Полнота исполнений Lighter (`FILLED`) | **Устранено** | [lighter_perpetual_derivative.py, 474–493](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L474), [lighter_perpetual_derivative.py, 507–554](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L507) | Проверено для BUY/SELL, локальных `0`/`0.4`, объявленных `"0.4"`, `"0"`, `None` и отсутствующего поля по WS и REST: `FILLED` отложен до полного `1.0`; пагинация >100 чужих сделок, ошибка следующей страницы, повтор курсора, дубли и комиссия `0.022000 USDC` подтверждены. |
| 08. REST-статус Lighter по одному `order_index` | **Устранено** | [lighter_perpetual_derivative.py, 455–461](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L455), [lighter_perpetual_derivative.py, 549](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L549), [lighter_perpetual_derivative.py, 886–905](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L886) | REST-запись `order_index=888` без `client_order_id` сохраняет клиентский ID `555` и завершает сверку без `KeyError`; конфликты клиентского/биржевого ID, несовпадающий индекс `999`, временный ID `555 → 888` и чужие сделки обработаны корректно. |
| 09. Повторный допуск по снимку аккаунта | **Частично устранено** | [main.py, 679–718](scripts/xemm_perp_v4/main.py#L679), [main.py, 767–785](scripts/xemm_perp_v4/main.py#L767), [main.py, 888–900](scripts/xemm_perp_v4/main.py#L888) | 15-секундное окно сокращено до `<= 1 с`, сценарий 14-й секунды (`reused_at_14s=False`) и смена сессии блокируются, исчезновение кандидатов отменяет задачу. **Но:** кеш `_entry_account_checks` индексирован только по `pair` и не сбрасывается при смене кандидата/направления, ротации или ранних выходах цикла (`reused_within_1s=True`) → **R3-04 (P1)**. |
| 10. Maker OPEN после потери приватной сессии | **Устранено** | [perp_executor.py, 337–355](scripts/xemm_perp_v4/perp_executor.py#L337) | `create_maker_order()` блокирует OPEN при потере `private_connection_id` или `ready=False` любой из ног и при переходе в остановку/не-RUNNING в ходе проверок; уже исполненный объём продолжает хеджироваться; штатная замена maker с собственными частичными позициями (`±0.4`) передаёт `expected_amount` и не зависает. |
| 11. Фактические параметры Lighter (`imf`, `margin_mode`) | **Не устранено** | [lighter_perpetual_derivative.py, 616–632](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L616), [lighter_perpetual_derivative.py, 1072–1081](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L1072) | Код сравнивает `initial_margin_fraction == Decimal("1") / leverage` (`0.2` для 5×, `1` для 1×), тогда как API Lighter возвращает проценты (`"20.00"` для 5×, `"100.00"` для 1×) → на реальном API допуск всегда аннулируется (**R3-05, P1**). При пустом списке `positions: []` `all(...)` даёт `True` без проверки настроек (**R3-06, P1**). |
| 12. Приватная сессия Bybit до ACK подписок | **Устранено** | [bybit_perpetual_user_stream_data_source.py, 54–198](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_user_stream_data_source.py#L54) | Проверено: `connection_id` появляется только после `op=auth` и всех 4 ACK (`order`, `position`, `execution`, `wallet` по `req_id`) при любом порядке и дублях; отказ (`success=False`) и тайм-аут сбрасывают сессию с `IOError`; переподключение выдаёт новый объект `connection_id`. |
| 13. Установка плеча без `UserStreamTracker` | **Устранено** | [perpetual_derivative_py_base.py, 147–150](hummingbot/connector/perpetual_derivative_py_base.py#L147), [perpetual_derivative_py_base.py, 390–401](hummingbot/connector/perpetual_derivative_py_base.py#L390) | Проверено для `_user_stream_tracker=None` (Injective V2) и отсутствующего `data_source`: `private_connection_id` возвращает `None`, `_execute_set_leverage` вызывается ровно один раз, сохраняет обработку ошибки биржи и не подтверждает отсутствующую сессию. |
| 14. Единый свежий курс для действующей котировки | **Устранено** | [perp_executor.py, 687–715](scripts/xemm_perp_v4/perp_executor.py#L687), [execution_math.py, 22–31](scripts/xemm_perp_v4/execution_math.py#L22) | При Maker BUY `100 USDC`, Taker `101 USDT`, свежем `USDC-USDT=1.02` и устаревшем `USDT-USDC=1` получен спред `-0.980392%` и отмена убыточной котировки. Обе роли Lighter, BUY/SELL и снятие котировки при потере/старении курса подтверждены. |
| 15. Отложенный PnL между процессами | **Частично устранено** | [hedge_manager.py, 193–243](scripts/xemm_perp_v4/hedge_manager.py#L193), [hedge_manager.py, 518–572](scripts/xemm_perp_v4/hedge_manager.py#L518), [main.py, 142–145](scripts/xemm_perp_v4/main.py#L142), [main.py, 1463–1468](scripts/xemm_perp_v4/main.py#L1463) | Межпроцессная SQLite-проверка (4 процесса, 2 ожидающих цикла, повторное сохранение без FX, восстановление FX при сторонней позиции, изоляция конфигураций, точность `Decimal`) пройдена. **Но:** `_finalize_realized()` изменяет память до commit БД и при сбое записи/commit не повторяет сохранение → **R3-07 (P1)**. |
| 16. Недоступная оценка в модели и агрегаторе | **Не устранено** | [executors_info.py, 30–31](hummingbot/strategy_v2/models/executors_info.py#L30), [markets_recorder.py, 232–246](hummingbot/connector/markets_recorder.py#L232), [executors.py, 11–62](hummingbot/model/executors.py#L11), [strategy_v2_base.py, 568–585](hummingbot/strategy/strategy_v2_base.py#L568), [executor_orchestrator.py, 278–292](hummingbot/strategy_v2/executors/executor_orchestrator.py#L278), [executor_orchestrator.py, 782–860](hummingbot/strategy_v2/executors/executor_orchestrator.py#L782) | Сломано сохранение **всех** V2-исполнителей в БД (**R3-08, P0**), падает `StrategyV2Base.format_status()` при `pnl_available=False` (**R3-09, P1**), искажается `unrealized_pnl_quote` незахеджированного исполнителя (**R3-10, P1**) и расходятся комиссии/`unvalued_executors` для `POSITION_HOLD` между активным и кешированным отчётом (**R3-11, P2**). |
| 17. Нативные источники данных | **Устранено** | [lighter_perpetual_api_order_book_data_source.py, 29–40](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_api_order_book_data_source.py#L29), [discovery.py, 185–196](scripts/xemm_perp_v4/discovery.py#L185), [discovery.py, 380–386](scripts/xemm_perp_v4/discovery.py#L380) | Метаданные Lighter идут через `RESTAssistant` с `throttler_limit_id="/api/v1/orderBookDetails"` и закрытием фабрики при успехе и ошибке. `discovery.py` берёт `USDC-USDT` из `RateOracle.get_fresh_pair_rate("USDC-USDT", 120)` без прямого HTTP-запроса к Binance, корректно обрабатывая неготовность, устаревание и восстановление курса. |

### 3. Подтверждённые дефекты (`R3-01`–`R3-11`)

#### R3-01. P1 · `bybit_adapter.py` перезаписывает `_place_order` и теряет структурированные отказы Bybit

- **Где:** [main.py, 124–127](scripts/xemm_perp_v4/main.py#L124), [bybit_adapter.py, 82–134](scripts/xemm_perp_v4/bybit_adapter.py#L82), [bybit_perpetual_derivative.py, 251–257](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_derivative.py#L251).
- **Условия:** штатный запуск `XEMMPerpTieredScanner` с коннектором `bybit_perpetual` (любая связка Lighter ↔ Bybit или Bybit ↔ Binance) и биржевой отказ создания заявки с `retCode` `110007`, `330005` или `110003`.
- **Минимальное воспроизведение:** создать `BybitPerpetualDerivative`, вызвать `install_bybit_runtime_fixes(connector)` (как в `XEMMPerpTieredScanner.__init__`), вернуть из `_api_post` ответ `{"retCode": 110007, "retMsg": "Insufficient available balance", "result": {}}` и выполнить `_create_order(..., OrderType.LIMIT_MAKER, ..., PositionAction.OPEN)` с подписанным `PerpXEMMExecutor`.
- **Фактический результат:** `_place_order_v4` вызывает `_validate_exchange_response()` без установки `error.order_failure`. В `PerpXEMMExecutor` получено `is_confirmed_zero_fill_rejection=False`, ордер помещён в `_uncertain_order_ids`, `close_type=None` (для немодифицированного `BybitPerpetualDerivative` без адаптера тот же сценарий дал `confirmed=True`, `close_type=CloseType.INSUFFICIENT_BALANCE`).
- **Ожидаемый результат:** в штатном контуре XEMM v4 структурированные коды отказа Bybit (`110007`, `330005`, `110003`) сохраняют `failure_stage="rejected"`, `exchange` и `error_code`.
- **Последствие:** исправление пункта 01 для Bybit не работает в боевом контуре XEMM v4 — отказы по марже и режиму маржи переводят исполнителя в вечную неопределённость вместо штатного завершения с `INSUFFICIENT_BALANCE` / освобождением резерва.

#### R3-02. P2 · Блокировка `invalid_closes` не сбрасывается при обновлении торговых правил

- **Где:** [hedge_manager.py, 412–415](scripts/xemm_perp_v4/hedge_manager.py#L412), [hedge_manager.py, 477–479](scripts/xemm_perp_v4/hedge_manager.py#L477).
- **Условия:** заявка CLOSE получила локальный отказ валидации (`min_order_size` / `min_notional_size`), после чего торговые правила биржи обновились и та же пара `(quantized, reference, post_only)` стала допустимой.
- **Минимальное воспроизведение:** при `min_order_size=2` отправить локально невалидный CLOSE на `1 TOKEN` по `100`; затем обновить `trading_rules[PAIR]` до `min_order_size=0.5` и вызвать `hm._send_close("e1", info, "maker", Decimal("1"), 1005)` при прежней цене `100`.
- **Фактический результат:** `_send_close()` вернул `None`, так как сигнатура `invalid_closes[leg] = (quantized, reference, post_only)` не включает параметры `TradingRule` (при смене цены на `101` отправка проходит).
- **Ожидаемый результат:** изменение торговых правил (`min_order_size`, `min_notional_size`, `supported_order_types`) должно позволять продолжить закрытие остатка.
- **Последствие:** при неизменной цене и снижении минимумов на бирже остаток позиции остаётся заблокированным от закрытия.

#### R3-03. P2 · Повторная регистрация терминального ордера в `ClientOrderTracker` дублирует `MarketOrderFailureEvent`

- **Где:** [client_order_tracker.py, 293–295](hummingbot/connector/client_order_tracker.py#L293), [main.py, 1500–1512](scripts/xemm_perp_v4/main.py#L1500).
- **Условия:** ордер уже перешёл в `FAILED` (выпустил событие #1), вышел из `_cached_orders` и повторно зарегистрирован в `active_orders` через `start_tracking_order(order)` в `_reconcile_native_order()`.
- **Минимальное воспроизведение:** завершить `InFlightOrder` с `OrderState.FAILED` (`fail_events=1`), удалить из `_cached_orders`, вызвать `_reconcile_native_order()` с тем же статусом `FAILED`, затем снова удалить из `_cached_orders` и повторить сверку.
- **Фактический результат:** `in_active=False`, `terminal=True`, `reserve=0`, но счётчик `MarketOrderFailureEvent` вырос `1 → 2` после первой сверки из просроченного кеша (`2 → 2` при живом кеше и `2 → 3` после повторного истечения кеша).
- **Ожидаемый результат:** снятие повторно зарегистрированного уже терминального ордера из `active_orders` не должно выпускать повторное терминальное событие `OrderFailure` / `OrderCancelled` / `OrderCompleted`.
- **Последствие:** повторная доставка `OrderFailure` слушателям (включая `MarketsRecorder` и счётчики ошибок/логи стратегии). Для обычных (открытых) и потерянных ордеров других коннекторов регрессия не выявлена (открытые уже имели `updated=True`, потерянные не находятся в `active_orders`).

#### R3-04. P1 · Кеш допуска `_entry_account_checks` переиспользуется при смене кандидата и ротации пары в окне 1 с

- **Где:** [main.py, 679–718](scripts/xemm_perp_v4/main.py#L679), [main.py, 767–785](scripts/xemm_perp_v4/main.py#L767), [main.py, 888–900](scripts/xemm_perp_v4/main.py#L888).
- **Условия:** завершённая положительная проверка `_entry_account_checks[pair]` хранится до `1 с`, индексируется только по `pair` и отменяется только при `not candidates` (строка 767) или смене сессии. При ротации пары (`_switching_pairs`, `best_spread < min_eligible * 0.5`), раннем `continue` (например `STALE_BOOK`, `blocks_pair`) или смене кандидата (BUY ↔ SELL / другой `layout`) проверка не сбрасывается.
- **Минимальное воспроизведение:** завершить `_pair_leverage_ready(PAIR)` с `entry_account_clear=True`; затем в пределах `<= 1 с` смоделировать появление неизвестного ордера (`entry_account_clear=False`) и смену кандидата/возврат пары и вызвать `_pair_leverage_ready(PAIR)`.
- **Фактический результат:** `_pair_leverage_ready(PAIR)` вернул `True` без повторного REST-запроса (`reused_within_1s_on_candidate_or_rotation=True`).
- **Ожидаемый результат:** положительное подтверждение должно быть привязано к конкретной попытке/кандидату и немедленно сбрасываться при его смене или выходе пары из активного набора.
- **Последствие:** создаётся лишний исполнитель и захватываются `_entry_reservations` / `_oneway_reservations` по устаревшему допуску (выставление самого maker OPEN дополнительно перехватывается проверкой в `create_maker_order()`).

#### R3-05. P1 · Несовпадение единиц и точности `initial_margin_fraction` Lighter с контрактом API/SDK

- **Где:** [lighter_perpetual_derivative.py, 616–623](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L616), [lighter_perpetual_derivative.py, 1072–1081](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L1072).
- **Условия:** в `lighter-sdk` (`signer_client.py:1321`) плечо отправляется как `imf = int(10_000 / leverage)` (б.п.: 5× → `2000`, 1× → `10000`), а REST API `GET /api/v1/account` (`AccountPosition.initial_margin_fraction`) возвращает процентную строку (`"20.00"` для 5×, `"100.00"` для 1×, `"5.00"` для 20×). Код коннектора сравнивает `Decimal(row["initial_margin_fraction"]) == Decimal("1") / leverage`.
- **Минимальное воспроизведение:** передать в `entry_account_clear()` снимок с `margin_mode=0` и реальным значением API Lighter `"20.00"` (для `leverage=5`) или `"100.00"` (для `leverage=1`); также проверить `leverage=3` с `"0.3333"` и `_parse_position()` с `"20.00"`.
- **Фактический результат:** `entry_account_clear()` вернул `False` для `"20.00"` (5×), `False` для `"100.00"` (1×) и удалил `_leverage_confirmations`; для 3× точное `==` не совпало даже в долях (`"0.3333" != Decimal("1")/3`); `_parse_position()` вычислил `leverage=0.05` вместо `5`.
- **Ожидаемый результат:** нормализовать `initial_margin_fraction` согласно контракту API Lighter (проценты `100 / leverage` с учётом квантования `int(10_000 / leverage) / 100`) как в `entry_account_clear()`, так и в `_parse_position()`.
- **Последствие:** на реальном API Lighter проверка допуска `entry_account_clear()` будет постоянно возвращать `False` и сбрасывать подтверждение плеча, блокируя торговлю либо требуя бесконечной переустановки плеча; в `Position.leverage` записывается неверное значение (`0.05` вместо `5`).

#### R3-06. P1 · Пустой список `positions` в снимке Lighter пропускает проверку `margin_mode` и `initial_margin_fraction`

- **Где:** [lighter_perpetual_derivative.py, 616–623](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L616).
- **Условия:** аккаунт Lighter не имеет открытой позиции по рынку, и `account["positions"]` не содержит записи для `market.market_id` (`rows == []`).
- **Минимальное воспроизведение:** вернуть из `GET /api/v1/account` `{"accounts": [{"index": 1001, "positions": []}]}` и вызвать `entry_account_clear(LIGHTER_PAIR, PositionMode.ONEWAY, "CROSS", 5)`.
- **Фактический результат:** `all(... for row in [])` вакуумно возвращает `True`, `entry_account_clear()` вернул `True` без проверки фактических `margin_mode` и `initial_margin_fraction`.
- **Ожидаемый результат:** при отсутствии записи рынка в `positions` не считать параметры маржи/плеча подтверждёнными (или требовать явную запись/подтверждение) и не допускать ложноположительного прохода при `expected_amount == 0`.
- **Последствие:** при смене настроек другим клиентом на рынке без открытой позиции (если биржа не возвращает нулевую строку в `positions`) стратегия пройдёт проверку допуска без аннулирования старого разрешения.

#### R3-07. P1 · Неатомарная финализация PnL в `HedgeManager._finalize_realized()` при сбое записи/commit БД

- **Где:** [hedge_manager.py, 553–572](scripts/xemm_perp_v4/hedge_manager.py#L553).
- **Условия:** восстановленный или текущий цикл финализируется в `_finalize_realized()`, но `persist_accounting()` падает на записи/commit в SQLite (например `database is locked` или ошибка ввода-вывода).
- **Минимальное воспроизведение:** смоделировать исключение в `session.begin().__exit__` при вызове `hm._try_settle(100)` с ожидающим циклом в `hm.settling`, затем снять сбой БД и снова вызвать `hm._try_settle(101)`.
- **Фактический результат:** до вызова `persist_accounting()` память уже изменена (`realized_hedge_count=1`, `settling=[]`, `close_fills` очищен, `closed_executor_ids` обновлён); при сбое commit исключение выходит из `_try_settle`; на следующем тике после восстановления БД `persist_accounting()` не вызывается (`retried_persist_on_next_tick=0`), в БД остаётся старое нефинализированное состояние.
- **Ожидаемый результат:** сначала фиксировать новое состояние в БД (или откатывать мутации памяти / хранить флаг грязного состояния с повторной записью на следующем тике), чтобы сбой commit не рассинхронизировал память и БД.
- **Последствие:** при временном сбое SQLite и последующей аварийной остановке или `flatten_on_stop=False` завершённый цикл остаётся несохранённым в БД и после перезапуска будет переоценён повторно по новому курсу.

#### R3-08. P0 · Регрессия общих компонентов: `ExecutorInfo` ломает сохранение ВСЕХ V2-исполнителей в SQLite и DataFrame-контракт `StrategyV2Base`

- **Где:** [executors_info.py, 30–31](hummingbot/strategy_v2/models/executors_info.py#L30), [markets_recorder.py, 232–246](hummingbot/connector/markets_recorder.py#L232), [executors.py, 11–62](hummingbot/model/executors.py#L11).
- **Условия:** любое сохранение любого V2-исполнителя (`PositionExecutor`, `PerpXEMMExecutor`, `GridExecutor`, и т.д.) через `MarketsRecorder.store_or_update_executor()`, а также вызов `StrategyV2Base.executors_info_to_df()`.
- **Минимальное воспроизведение:** запустить штатные тесты Hummingbot `python -B -m unittest test.hummingbot.connector.test_markets_recorder` и `test.hummingbot.strategy.test_strategy_v2_base`, либо вызвать `MarketsRecorder.store_or_update_executor(executor)` на реальной SQLite.
- **Фактический результат:**
  1. `MarketsRecorder.store_or_update_executor()` падает с `TypeError: 'pnl_available' is an invalid keyword argument for Executors` (таблица `Executors` не содержит колонок `pnl_available` и `fees_available`, а `executor_dict` передаётся в `Executors(**executor_dict)` напрямую). Штатный тест `MarketsRecorderTests.test_store_or_update_executor` упал с `ERROR`.
  2. Штатный тест `TestStrategyV2Base.test_executors_info_to_df` упал с `AssertionError` из-за двух новых колонок `pnl_available`, `fees_available`.
- **Ожидаемый результат:** `ExecutorInfo` должен корректно сохраняться и загружаться через `MarketsRecorder` / `Executors` без поломки существующей схемы БД и контрактов других типов исполнителей.
- **Последствие:** критическая регрессия всего фреймворка Strategy V2 — ни один V2-исполнитель не может быть сохранён в SQLite БД.

#### R3-09. P1 · Падение `StrategyV2Base.format_status()` с `decimal.InvalidOperation` при `pnl_available=False`

- **Где:** [strategy_v2_base.py, 565–585](hummingbot/strategy/strategy_v2_base.py#L565).
- **Условия:** стратегия на базе `StrategyV2Base` с контроллерами, у одного из которых `performance_report.pnl_available == False`.
- **Минимальное воспроизведение:** вызвать `StrategyV2Base.format_status()` с контроллером, возвращающим `PerformanceReport(pnl_available=False, fees_available=False, unvalued_executors=1)`.
- **Фактический результат:** строки 568–569 записывают `"N/A (FX pending)"` в `performance_data`, а строка 582 выполняет `sum(Decimal(p["Realized PnL"]) for p in performance_data)` → необработанное исключение `decimal.InvalidOperation: [<class 'decimal.ConversionSyntax'>]`.
- **Ожидаемый результат:** при `pnl_available=False` у любого контроллера строка `GLOBAL TOTAL` должна также выводить `N/A (FX pending)` (или суммировать доступные значения без парсинга строкового маркера `Decimal("N/A (FX pending)")`).
- **Последствие:** команда `status` в Hummingbot падает с исключением при недоступном курсе FX.

#### R3-10. P1 · `_refresh_quote_valuation()` искажает `unrealized_pnl_quote` незахеджированного исполнителя

- **Где:** [executor_orchestrator.py, 782–811](hummingbot/strategy_v2/executors/executor_orchestrator.py#L782), [perp_executor.py, 894–900](scripts/xemm_perp_v4/perp_executor.py#L894).
- **Условия:** активный `PerpXEMMExecutor` уже имеет исполнение maker (`maker_filled_notional_native=100`, `maker_filled_base=1`), но нога taker ещё не исполнена (`taker_filled_notional_native=0`, `taker_filled_base=0`), курс `USDC-USDT=0.98` доступен.
- **Минимальное воспроизведение:** создать активный `PerpXEMMExecutor` с `maker_filled_quote=100`, `taker_filled_quote=0`, `maker_fees_quote=0.02`, вызвать `ExecutorOrchestrator.generate_performance_report("main")`.
- **Фактический результат:** `PerpXEMMExecutor.get_net_pnl_quote()` возвращает `0`, но `_refresh_quote_valuation()` безусловно считает `gross = taker_quote - maker_quote = 0 - 98 = -98` и записывает в отчёт `unrealized_pnl_quote = -98.0196 USDT`.
- **Ожидаемый результат:** при отсутствии исполнения одной из ног (`maker_filled_base <= 0` или `taker_filled_base <= 0`) согласованно с `PerpXEMMExecutor.get_net_pnl_quote()` не превращать номинал открытой ноги в убыток `-100%`.
- **Последствие:** в сводном отчёте оркестратора для активных или частично незахеджированных XEMM-исполнителей отображается ложный убыток на полный номинал ноги.

#### R3-11. P2 · Расхождение комиссий и статуса `POSITION_HOLD` между активным и кешированным `PerformanceReport`

- **Где:** [executor_orchestrator.py, 279–289](hummingbot/strategy_v2/executors/executor_orchestrator.py#L279), [executor_orchestrator.py, 842–858](hummingbot/strategy_v2/executors/executor_orchestrator.py#L842).
- **Условия:** завершённый исполнитель с `close_type == CloseType.POSITION_HOLD` присутствует в `active_executors`, затем переносится в кеш (`_update_cached_performance`).
- **Минимальное воспроизведение:** сформировать `generate_performance_report("main")` с завершённым `POSITION_HOLD` (`maker=100`, `taker=101`, комиссии `0.02` и `0.0505`, `USDC-USDT=0.98`) в `active_executors`, затем перенести его в `_update_cached_performance()` и снова построить отчёт.
- **Фактический результат:** в активном списке `cum_fees_quote = 0.0701`, а после переноса в кеш `cum_fees_quote = 0` (в строке 845 `cum_fees_quote` прибавляется до проверки `close_type != POSITION_HOLD`, а в строке 284 — только внутри `if close_type != POSITION_HOLD`). Кроме того, при недоступном FX кешированный `POSITION_HOLD` добавляется в `_pending_quote_valuations` (строка 282), переводя весь отчёт в `pnl_available=False`, хотя его PnL не включается в `cached.realized_pnl_quote`.
- **Ожидаемый результат:** единое правило учёта комиссий и `unvalued_executors` для `POSITION_HOLD` до и после переноса в кеш без двойного начисления с `positions_held`.
- **Последствие:** скачок отображаемых комиссий и ложный флаг недоступности PnL после очистки активного списка исполнителей.

### 4. Результаты нативных тестовых наборов и окружение

**Окружение запуска:** WSL Ubuntu, conda-окружение `quants-lab` (`Python 3.12.13`, `lighter-sdk 1.0.8`, `aiomqtt 2.5.1`, `paho-mqtt 2.1.0`, `aioresponses 0.7.9`, `pydantic 2.13.4`, `SQLAlchemy 2.0.51`). В `/var/tmp/hb_review_run` развёрнута символическая копия текущего рабочего дерева с 61 скомпилированным `.cpython-312-x86_64-linux-gnu.so` расширением (проверено: 0 отличий в `.pyx` относительно проверяемого репозитория). В `/var/tmp/hb_review_deps` временно подключён `aiohttp 3.12.15` через `PYTHONPATH` (с предустановленным `aiohttp 3.14.3` библиотека `aioresponses 0.7.9` падает с `TypeError: ClientResponse.__init__() missing 1 required keyword-only argument: 'stream_writer'`, что вызывало 21 сбой в Lighter, 23 в Binance и 2 в RESTAssistant).

| Набор и команда | Заявлено | Прошло | Упало | Пропущено | Ошибки импорта |
|---|---:|---:|---:|---:|---:|
| XEMM v4: `python -B -m unittest discover -s test/hummingbot/scripts -p 'test_xemm_perp_v4*.py'` | 121 | 121 | 0 | 0 | 0 |
| Lighter: `python -B -m unittest discover -s test/hummingbot/connector/derivative/lighter_perpetual -p 'test*.py'` | 112 | 112 | 0 | 0 | 0 |
| Bybit user stream: `python -B -m unittest test.hummingbot.connector.derivative.bybit_perpetual.test_bybit_perpetual_user_stream_data_source` | — | 6 | 0 | 0 | 0 |
| RateOracle: `python -B -m unittest test.hummingbot.core.rate_oracle.test_rate_oracle` | — | 15 | 0 | 0 | 0 |
| ClientOrderTracker: `python -B -m unittest test.hummingbot.connector.test_client_order_tracker` | — | 35 | 0 | 0 | 0 |
| ExecutorOrchestrator: `python -B -m unittest test.hummingbot.strategy_v2.executors.test_executor_orchestrator` | — | 38 | 0 | 0 | 0 |
| *Подытог общих компонентов (4 набора)* | *94* | *94* | *0* | *0* | *0* |
| Binance derivative: `python -B -m unittest test.hummingbot.connector.derivative.binance_perpetual.test_binance_perpetual_derivative` | — | 51 | 0 | 0 | 0 |
| Bybit derivative: `python -B -m unittest test.hummingbot.connector.derivative.bybit_perpetual.test_bybit_perpetual_derivative` | — | 61 | 0 | 0 | 0 |
| RESTAssistant: `python -B -m unittest test.hummingbot.core.web_assistant.test_rest_assistant` | — | 3 | 0 | 0 | 0 |
| *Подытог Binance/Bybit и RESTAssistant (3 набора)* | *115* | *115* | *0* | *0* | *0* |
| **Итого 9 заявленных наборов (уникальные тесты)** | **442** | **442** | **0** | **0** | **0** |
| **Доп. регрессия БД:** `python -B -m unittest test.hummingbot.connector.test_markets_recorder` | — | 20 | **1 (ERROR)** | 0 | 0 |
| **Доп. регрессия V2:** `python -B -m unittest discover -s test/hummingbot/strategy -p '*v2*.py'` | — | 25 | **1 (FAIL)** | 0 | 0 |

### 5. Проверка БД в отдельных процессах, однократность учёта и контрольные регрессии

- **Межпроцессная проверка SQLite (`MarketsRecorder` / `MarketState`, временный файл в `/var/tmp`):**
  1. **Процесс 1 (`cfg_a.yml`, без FX):** закрыты 2 цикла (`cycle-1`, `cycle-2`) + 1 уже завершённый (`already-done`), сохранены в `MarketState` (`count=0`, `pending=2`, `4` fill_ids, `4` order_cycles).
  2. **Процесс 2 (`cfg_a.yml`, без FX):** восстановление из SQLite и повторное `persist_accounting()` — `count=0`, `pending=2`, все `4` `fill_ids` и `4` `order_cycles` сохранились без потерь, заявок `0`.
  3. **Процесс 3 (`cfg_a.yml`, FX=`0.98`, на аккаунте открыта сторонняя позиция `0.5 TEST-USDC`):** оба цикла финализированы однократно (`count=2`, `pending=[]`, `orders_sent=0`, точный `Decimal('4.899789')` = `2.819908 + 2.079881`).
  4. **Процесс 4 (`cfg_a.yml`, FX=`0.98`):** повторная загрузка сохранила `count=2`, `4.899789`, `orders_sent=0`.
  5. **Процесс 5 (`cfg_b.yml`, та же БД):** полная изоляция конфигураций (`count=0`, `pending=[]`).
  6. **Сбой commit БД:** воспроизведён дефект **R3-07** (память мутируется до commit, повторной записи на следующем тике нет).
- **Контрольный цикл исходного отчёта (курс `0.98`):** получен точный итог **`2.398116 USDT`**, `realized_hedge_count=1`, расхождение `0.000000`.
- **Регрессии:** нативные символы `USDC`/`USDT`, прежний YAML [conf_v2_xemm_perp_tiered_scanner_v4.yml](conf/scripts/conf_v2_xemm_perp_tiered_scanner_v4.yml) (Bybit ↔ Binance, `ONEWAY`, `CROSS`, `5×`) и исключённые пары проверены и работают штатно.

### 6. Ограничения проверки и оставшиеся блокеры запуска

- **Ограничения:** реальные сетевые ордера и приватные биржевые аккаунты не использовались (проверка выполнялась на нативных классах и имитациях HTTP/WS/SQLite). Контракт единиц `initial_margin_fraction` Lighter сверен с `lighter-sdk 1.0.8` (`signer_client.py`) и официальной документацией API Lighter (`apidocs.lighter.xyz`), без приватного live-запроса аккаунта.
- **Блокеры запуска (требуют исправления и повторной приёмки):**
  - [ ] **R3-08 (P0):** починить сохранение/загрузку `ExecutorInfo` в `MarketsRecorder` / `Executors` и регрессию `test_markets_recorder` + `test_strategy_v2_base`.
  - [ ] **R3-01 (P1):** пробросить структурированные отказы Bybit (`error.order_failure`) через `bybit_adapter._place_order_v4` (или перестать дублировать `_place_order`).
  - [ ] **R3-05, R3-06 (P1):** привести единицы `initial_margin_fraction` в `LighterPerpetualDerivative.entry_account_clear()` и `_parse_position()` к реальному процентному контракту API Lighter с допуском квантования и закрыть пропуск проверки при `positions == []`.
  - [ ] **R3-04 (P1):** привязать `_entry_account_checks` к конкретному кандидату/попытке и сбрасывать при ротации и ранних пропусках цикла.
  - [ ] **R3-07 (P1):** сделать финализацию PnL и запись в SQLite устойчивой к сбою commit (не терять повторную запись после ошибки БД).
  - [ ] **R3-09, R3-10 (P1):** устранить падение `StrategyV2Base.format_status()` при `pnl_available=False` и ложный убыток незахеджированной ноги в `_refresh_quote_valuation()`.
  - [ ] **R3-02, R3-03, R3-11 (P2):** учитывать изменение `TradingRule` в `invalid_closes`, не дублировать `MarketOrderFailureEvent` при восстановлении уже терминального ордера и выровнять учёт `POSITION_HOLD` в `ExecutorOrchestrator`.

---

## Повторное ревью от 28 декабря 2026 года

**Решение — отложить реальный запуск.** Остаются риски повторного OPEN, закрытия чужого объёма при остановке, входа по устаревшему разрешению и потери отложенного PnL. Повторная проверка выявила **17 замечаний, из них 14 уровня P1 и 3 уровня P2**. В первую очередь следует воспроизвести пункты 01, 02, 07, 09 и 10.

Проверенный коммит — `54787fd0ebc2937011ff3ac677b412200b0ffd29`. Ветка `work/main` опережала `jp/upgrade-v2.17.0` на три коммита. Незакоммиченное изменение `scripts/ancient_finch_v2/strategy_ledger.py` и восемь неотслеживаемых файлов сохранялись до и после проверки. Код не менялся. Боевые заявки не выставлялись.

В этом разделе записаны результаты переданного повторного ревью. Номера 01–17 соответствуют исходному порядку комментариев. Обозначения вида P0-1 относятся к [первоначальному отчёту](#archive-2026-12-27), сохранённому ниже. Критерии приёмки описывают требуемое поведение после исправления. Они не входят в число пройденных тестов.

### Что изменилось с прошлого ревью

| Прежний пункт | Состояние | Подтверждено в повторной проверке | Что осталось |
|---|---|---|---|
| P0-1. Повторный OPEN | Частично | Обычный `TimeoutError` блокирует замену. При полном исполнении повторов нет, после 0,4 и подтверждённой отмены запрошено 0,6 | 01, 05, 06 |
| P0-2. Резерв CLOSE | Частично | Транспортная ошибка сохраняет 1, после исполнения 0,4 остаётся 0,6 даже при истечении кеша | 02–04 |
| P0-3. Биржевой ID | Частично | Замена 555 → 888, позднее сопоставление сделки и защита от дублей сработали | 08 |
| P1-1. FILLED и сделки | Частично | Адресный поиск с пагинацией прошёл проверки BUY и SELL | 07 |
| P1-2. Возраст курса | Частично | Проверка свежести в RateOracle работает на границе срока | 14, 17 |
| P1-3. Выход и учёт без FX | Частично | Принудительное закрытие без курса работает в доступных проверках | 15, 16 |
| P1-4. Подтверждение плеча | Частично | Для 1× и 5× проверяется состояние транзакции | 10–13 |
| P1-5. Занятость аккаунта | Частично | REST выявляет позицию, обычную и условную заявку. Ошибка запроса блокирует вход | 09, 10, 12 |
| P1-6. Исключённые пары | Устранено в проверенной области | При ручном и автоматическом режиме после исключения AA остаётся только ZZ. Перестановка бирж результат не изменила | Сохранить регрессионные проверки |

Маршрутизация прошла для всех 12 комбинаций. Проверены Lighter ↔ Bybit, Lighter ↔ Binance и Bybit ↔ Binance с перестановкой maker/taker и сторонами BUY/SELL. Результаты для исключений относятся к [main.py, 68–118](scripts/xemm_perp_v4/main.py#L68) и [spread_engine.py, 350–381](scripts/xemm_perp_v4/spread_engine.py#L350).

### Условия и ограничения повторной проверки

| Набор | Прошло | Упало | Пропущено | Ошибки импорта |
|---|---:|---:|---:|---:|
| XEMM v4 | 75 | 0 | 35 | 0 |
| Нативный Lighter | 0 | 0 | 0 | 6 |

**Ни один нативный тест Lighter не выполнился.** В повторном ревью WSL вернул `E_ACCESSDENIED`. Доступный Python 3.12.16 не содержал необходимых собранных расширений и совместимых зависимостей. Ориентир в 254 нативных теста не подтверждён. Числа из первоначального отчёта относятся к другой версии.

Адресные сценарии воспроизводились в памяти с методами рабочего кода и имитациями. Полное восстановление из БД, сквозной нативный цикл и реальное взаимодействие с биржами не проверены. Ссылки на код в этом разделе относятся к указанному выше коммиту.

### Ордерный цикл и остановка

#### 01. P1 · Повторный OPEN из-за цифр в клиентском ID

[perp_executor.py, 532–541](scripts/xemm_perp_v4/perp_executor.py#L532) · [lighter_perpetual_derivative.py, 341–344](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L341)

**Как проверить.** Для хеджа на 1 TOKEN передать `OSError` с сообщением `Error submitting Lighter order 1233300050000: timeout`. Локальный ордер помечен `FAILED`, исполнений пока нет. Цифры `330005` входят в клиентский ID. Lighter включает ID в `IOError`, которым оборачивает ошибки SDK.

**Наблюдение и риск.** Поиск подстроки в сообщении принял часть ID за код окончательного отказа. Исполнитель запросил второй OPEN на 1 TOKEN. Если исходная заявка исполнится, возникнет избыточная позиция. Защита, сработавшая для обычного `TimeoutError`, это сочетание типа ошибки и текста пропускает.

**Критерии приёмки.** Принимать отказ по структурированному коду ответа соответствующей биржи с учётом операции. При неизвестном исходе сохранять резерв. Проверить коды `330005`, `110007`, `-2019` и `-2027` внутри произвольного текста и идентификаторов. Ни одно совпадение в тексте не разрешает повтор. После подтверждённого полного исполнения новых OPEN нет, после исполнения 0,4 и отмены допускается только 0,6.

#### 02. P1 · Остановка может закрыть посторонний объём того же инструмента

[main.py, 1362](scripts/xemm_perp_v4/main.py#L1362) · [main.py, 1376–1381](scripts/xemm_perp_v4/main.py#L1376) · [main.py, 1441–1473](scripts/xemm_perp_v4/main.py#L1441)

**Как проверить.** Задать `flatten_external_positions_on_stop=False`. На аккаунте 1 TOKEN под управлением XEMM и 0,6 TOKEN сторонней позиции. При отмене CLOSE исполняется 0,4. REST уже отражает исполненный объём, но история сделок пока пуста. Фактическая позиция равна 1,2.

**Наблюдение и риск.** `_reconcile_native_order()` возвращает `False`, но на строке 1362 результат игнорируется. Стратегия отправляет MARKET на 1 вместо 0,6. После исполнения сторонний остаток составит 0,2 вместо 0,6. Защита reduce-only сама по себе не разделяет объёмы разных владельцев одной позиции.

**Критерии приёмки.** До успешной сверки отменённого CLOSE не отправлять новую заявку по спорному объёму. Получить недостающую сделку, один раз вычесть 0,4 из управляемой позиции, закрыть ровно 0,6 и сохранить сторонние 0,6. При исчерпании времени ожидания явно сообщить о незавершённой сверке. Повторить для длинной и короткой позиции.

#### 03. P1 · Резерв CLOSE остаётся после локального отказа до отправки

[hedge_manager.py, 333–342](scripts/xemm_perp_v4/hedge_manager.py#L333) · [main.py, 557](scripts/xemm_perp_v4/main.py#L557) · [exchange_py_base.py, 455–460](hummingbot/connector/exchange_py_base.py#L455)

**Как проверить.** Создать CLOSE на 1 TOKEN с номиналом ниже разрешённого минимума. Имитировать локальный `ValueError` проверки торговых правил. Коннектор отклоняет заявку до отправки на биржу. Передать событие `did_fail_order()` и продолжить цикл сверки.

**Наблюдение и риск.** `did_fail_order()` передаёт только ID, а `record_close_failure()` помечает исход неопределённым. Через 700 секунд резерв всё ещё равен 1, пара помещена в карантин. REST не сможет найти заявку, которая никогда не отправлялась.

**Критерии приёмки.** Передать достоверную причину и этап отказа. При доказанном локальном отказе завершить запись с нулевым исполнением, освободить резерв и передать фактический остаток на обработку с учётом минимума. Не повторять без изменений заведомо недопустимую заявку. Для транспортной ошибки сохранить резерв даже при исчезновении записи из кеша.

#### 04. P1 · Восстановленный FAILED остаётся в активном трекере

[main.py, 1460–1485](scripts/xemm_perp_v4/main.py#L1460) · [in_flight_order.py, 327–346](hummingbot/core/data_type/in_flight_order.py#L327) · [client_order_tracker.py, 267](hummingbot/connector/client_order_tracker.py#L267)

**Как проверить.** Дождаться истечения кеша локального `FAILED`. Сохранённый объект снова зарегистрировать через `start_tracking_order()`. Пусть REST подтверждает тот же статус, например `canceled-too-much-slippage` на Lighter. Биржевой ID уже установлен в начале сверки.

**Наблюдение и риск.** При совпадении ID и состояния `InFlightOrder.update_with_order_update()` возвращает `False`. Трекер не снимает запись. Две последовательные сверки вернули `True`, но ордер оставался активным, `terminal=False`, резерв равнялся 1.

**Критерии приёмки.** После авторитетного терминального ответа и полного учёта сделок завершать повторно зарегистрированный ордер даже без смены состояния. Проверить отсутствие ордера в активных, `terminal=True` и отсутствие лишнего резерва. Повторная сверка не создаёт второго события, повторной комиссии или повторного закрытия.

#### 05. P1 · Неторгуемый остаток хеджа удерживает исполнителя в SHUTTING_DOWN

[perp_executor.py, 582–588](scripts/xemm_perp_v4/perp_executor.py#L582) · [perp_executor.py, 378](scripts/xemm_perp_v4/perp_executor.py#L378) · [perp_executor.py, 184](scripts/xemm_perp_v4/perp_executor.py#L184)

**Как проверить.** Исполнить maker на 1 TOKEN, затем исполнить 0,96 хеджа и подтвердить отмену оставшейся части. Минимальный размер равен 0,05, шаг количества — 0,001. Остаток 0,04 лежит на сетке количества, но меньше минимума.

**Наблюдение и риск.** `_flush_partial_hedge()` не отправляет ордер. После 500 вызовов `control_task()` все заявки терминальны, исполнитель остаётся в `SHUTTING_DOWN`, счётчик ошибок равен 1 и `stop()` не вызван. Лимит повторов недостижим, так как новых отправок нет.

**Критерии приёмки.** Когда исход всех заявок подтверждён, передать в HedgeManager фактические объёмы 1 и 0,96 с остатком 0,04. Завершить исполнителя после принятия остатка под управление. Не округлять объём вверх, не терять риск и не учитывать его повторно. Проверить отдельно ограничение минимального номинала.

#### 06. P1 · Окончательный отказ Binance PostOnly блокирует исполнителя

[perp_executor.py, 537–544](scripts/xemm_perp_v4/perp_executor.py#L537) · [perp_executor.py, 184](scripts/xemm_perp_v4/perp_executor.py#L184)

**Как проверить.** В контрольной связке Bybit ↔ Binance отклонить maker-заявку Binance GTX с ответом `-5022`. Исполнений и биржевого ID нет. После события отказа вызвать `control_task()`.

**Наблюдение и риск.** Код отсутствует в списке распознаваемых отказов. Заявка попадает в `_uncertain_order_ids`, штатная обработка исполнителя останавливается. При отказе создания на бирже может не существовать записи для последующего REST-поиска.

**Критерии приёмки.** Распознавать структурированный окончательный отказ Binance при создании PostOnly с нулевым исполнением. Снять резерв отклонённой заявки и разрешить штатную переоценку котировки. Повторить с `-5022` только в тексте транспортной ошибки. Во втором случае исход остаётся неопределённым, как в пункте 01.

### Сверка исполнений Lighter

#### 07. P1 · Неполный объём принимается за FILLED

[lighter_perpetual_derivative.py, 502–506](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L502) · [lighter_perpetual_derivative.py, 508](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L508)

**Как проверить.** Создать заявку на 1 TOKEN и накопить 0,4 исполнения. Передать WS-сообщение со статусом `filled` и `filled_base_amount=0.4`. Проверить также значение 0 и преобразование `None` в ноль.

**Наблюдение и риск.** `_order_awaits_fills()` заменяет ожидаемую единицу меньшим значением из ответа. В воспроизведении уже при 0,4 или нулевом объявленном объёме коннектор передал терминальный `FILLED`. Неучтённые 0,6 могут остаться без хеджа или преждевременно освободить резерв.

**Критерии приёмки.** Для FILLED дождаться полного объёма заявки и сверить противоречивую информацию. При отмене после частичного исполнения сверять только фактически исполненную часть. Проверить WS и REST, задержку оставшихся 0,6, повторы сообщений, ноль, `None` и пропущенное поле. Терминальное событие выпускается однократно после сверки.

#### 08. P2 · REST-статус Lighter по одному биржевому ID вызывает KeyError

[lighter_perpetual_derivative.py, 543–546](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L543) · [lighter_perpetual_derivative.py, 869](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L869)

**Как проверить.** Для отслеживаемого ордера с клиентским ID 555 и подтверждённым биржевым индексом 888 вернуть из REST запись с `order_index=888` без поля `client_order_id`.

**Наблюдение и риск.** `_match_order()` находит запись по индексу, затем `_request_order_status()` безусловно читает `order_data['client_order_id']`. Получен `KeyError`. Успешное восстановление сделки по индексу не гарантирует завершения сверки статуса.

**Критерии приёмки.** При достоверном совпадении по биржевому ID сохранить клиентский ID 555 из отслеживаемой заявки. Проверить отсутствие клиентского поля, конфликт идентификаторов и несовпадающий индекс. Не привязывать чужую сделку. Для обеих сторон ордера повторная доставка не должна изменять объём и комиссию.

### Допуск к торговле и приватные сессии

#### 09. P1 · Положительный снимок аккаунта повторно разрешает вход в течение 15 секунд

[main.py, 880–888](scripts/xemm_perp_v4/main.py#L880) · [main.py, 892](scripts/xemm_perp_v4/main.py#L892)

**Как проверить.** Получить чистый снимок аккаунта до выбора прибыльного кандидата. На 14-й секунде создать неизвестную активную заявку на том же инструменте, не добавляя её в локальный трекер. Повторить проверку перед входом для всех шести перестановок бирж.

**Наблюдение и риск.** `_pair_leverage_ready()` повторно вернул `True` без второго запроса во всех шести случаях. Положительный результат доступен до 15 секунд. За это время инструмент может стать занятым. Отдельные REST-проверки правильно блокировали уже существующую позицию, обычную заявку, условную заявку Binance и ошибку запроса.

**Критерии приёмки.** Получать актуальное подтверждение для конкретной попытки после выбора кандидата. Не использовать результат повторно после изменения занятости, смены сессии или ротации. В сценарии с заявкой на 14-й секунде провести новую сверку и отказать во входе. Проверить, что поздний ответ старой проверки не разрешает следующий вход.

#### 10. P1 · Работающий исполнитель создаёт maker OPEN после потери приватной сессии

[perp_executor.py, 336–342](scripts/xemm_perp_v4/perp_executor.py#L336) · [main.py, 867](scripts/xemm_perp_v4/main.py#L867)

**Как проверить.** Создать исполнитель при готовых коннекторах. Затем установить для обоих `private_connection_id=None` и `ready=False`, оставив свежие публичные стаканы и комиссии. Вызвать `create_maker_order()` для очередной котировки.

**Наблюдение и риск.** Несмотря на отсутствие приватной сессии, зафиксирован вызов `place_order(..., position_action=OPEN)`. Первоначальная проверка при создании исполнителя не защищает следующие maker-заявки после разрыва или переподключения.

**Критерии приёмки.** Проверять готовность и идентичность обеих приватных сессий непосредственно перед каждым новым maker OPEN, включая замену ордера. После смены сессии повторно сверить настройки и занятость. Проверить отключение каждой ноги по отдельности. Защита не должна запрещать хеджирование уже состоявшегося исполнения и управление существующей позицией.

#### 11. P1 · Фактические параметры Lighter могут противоречить разрешению на вход

[lighter_perpetual_derivative.py, 608–614](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L608) · [lighter_perpetual_derivative.py, 595](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L595)

**Как проверить.** Подтвердить установку плеча. Затем в той же приватной сессии вернуть снимок с нулевой позицией, `initial_margin_fraction=0.1` и `margin_mode=1`, противоречащими запросу стратегии. Смоделировать изменение параметров другим клиентом.

**Наблюдение и риск.** `entry_account_clear()` вернул `True`. Аргумент `leverage` не сравнивается с фактическими данными, а проверка маржи использует переданное значение. Ожидание транзакции работает для 1× и 5×. Последовательность статусов 1 → 2 дала успех, 1 → 0 дала отказ. Последующее изменение настроек всё ещё способно сделать старое подтверждение недействительным.

**Критерии приёмки.** Сопоставлять доступные фактические параметры конкретного рынка и аккаунта с запрошенными, учитывая единицы и формат Lighter. При противоречии аннулировать разрешение до повторной настройки и сверки. Проверить нулевую позицию, обе величины плеча, смену режима без переподключения и отсутствие отдельных полей.

#### 12. P1 · Bybit публикует готовую сессию до подтверждения приватных подписок

[bybit_perpetual_user_stream_data_source.py, 54–58](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_user_stream_data_source.py#L54) · [bybit_perpetual_user_stream_data_source.py, 148–154](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_user_stream_data_source.py#L148) · [bybit_perpetual_user_stream_data_source.py, 171](hummingbot/connector/derivative/bybit_perpetual/bybit_perpetual_user_stream_data_source.py#L171)

**Как проверить.** Подключить приватный WS Bybit. Отправить запросы авторизации и подписки, задержать подтверждение и затем передать `op=subscribe, success=False`. Проверить `connection_id` после каждой стадии.

**Наблюдение и риск.** `connection_id` присваивается сразу после отправки запросов. При отрицательном подтверждении подписки обработчик записывает ошибку, но сохраняет идентификатор. REST-проверка входа может пройти при отсутствии потока исполнений.

**Критерии приёмки.** Разрешать использование сессии после успешной авторизации и подтверждения всех необходимых приватных подписок. При отказе, разрыве или неполном подтверждении сессия не должна разрешать новые входы. Проверить отрицательный ответ, задержку, частичный успех, повторное подключение и выдачу нового идентификатора.

#### 13. P1 · Общий класс ломает установку плеча для коннектора без UserStreamTracker

[perpetual_derivative_py_base.py, 147–149](hummingbot/connector/perpetual_derivative_py_base.py#L147) · [perpetual_derivative_py_base.py, 390–398](hummingbot/connector/perpetual_derivative_py_base.py#L390) · [injective_v2_perpetual_derivative.py, 897–899](hummingbot/connector/derivative/injective_v2_perpetual/injective_v2_perpetual_derivative.py#L897)

**Как проверить.** Использовать поведение `InjectiveV2PerpetualDerivative._create_user_stream_tracker()`, возвращающего `None`. Вызвать метод общего класса `_execute_set_leverage()` для такого коннектора.

**Наблюдение и риск.** Свойство `private_connection_id` обращается к `_user_stream_tracker.data_source` до безопасного получения атрибута. Получен `AttributeError: 'NoneType' object has no attribute 'data_source'`. Ошибка возникает до установки плеча и затрагивает коннектор за пределами XEMM.

**Критерии приёмки.** При отсутствии трекера или источника вернуть отсутствие подтверждаемой сессии. Сохранить прежнее выполнение установки плеча для таких коннекторов. Проверить вызов установки ровно один раз, ошибку биржи, наличие нормального трекера и отсутствие ложного подтверждения сессии.

### Курс, финансовый учёт и рыночные данные

#### 14. P1 · Действующая котировка оценивается по устаревшему обратному курсу

[perp_executor.py, 673–680](scripts/xemm_perp_v4/perp_executor.py#L673) · [xemm_executor.py, 221](hummingbot/strategy_v2/executors/xemm_executor/xemm_executor.py#L221) · [xemm_executor.py, 333](hummingbot/strategy_v2/executors/xemm_executor/xemm_executor.py#L333) · [rate_oracle.py, 274–282](hummingbot/core/rate_oracle/rate_oracle.py#L274)

**Как проверить.** Разместить maker BUY по 100 USDC при taker 101 USDT. Задать свежий `USDC-USDT=1.02` и устаревший `USDT-USDC=1`. Запустить контроль прибыльности уже размещённой заявки.

**Наблюдение и риск.** Унаследованный `update_current_trade_profitability()` получает курс через `get_pair_rate()` без ограничения возраста. Результат до комиссий равен +1% вместо `(101 / (100 × 1.02) − 1) × 100% = −0,980392%`. Знак спреда меняется, и убыточная котировка может остаться активной.

**Критерии приёмки.** Использовать одинаковый проверенный курс при размещении и сопровождении котировки. Если требуется обратное направление, получить его из того же свежего значения. При отсутствии допустимого курса прекратить новые входы и снять зависимую от него котировку с учётом гонки отмены. Проверить обе роли Lighter и обе стороны maker.

#### 15. P1 · При остановке без курса теряется незавершённый расчёт PnL

[main.py, 1426–1436](scripts/xemm_perp_v4/main.py#L1426) · [hedge_manager.py, 428](scripts/xemm_perp_v4/hedge_manager.py#L428) · [hedge_manager.py, 459](scripts/xemm_perp_v4/hedge_manager.py#L459)

**Как проверить.** Закрыть обе ноги без доступного USDC/USDT, обработать исполнения и инициировать остановку. Проверить содержимое `settling`, `close_fills`, счётчик завершённых циклов и текст результата. Для приёмки затем перезапустить процесс и восстановить курс.

**Наблюдение и риск.** Получено сообщение `Requested quantities closed; close fills reconciled` при `realized_hedge_count=0` и оставшейся записи в `settling`. Условие `managed_closed` позволяет выйти после закрытия количества. Сохранение данных для отложенной финализации между запусками не обнаружено. Потеря расчёта при перезапуске следует из этого пути. Полное восстановление БД в ревью не выполнялось.

**Критерии приёмки.** Раздельно сообщать о закрытии объёма и завершении финансового учёта. Сохранить идентификатор цикла, нативные объёмы, суммы, комиссии, идентификаторы исполнений и статус ожидающего расчёта. После перезапуска и восстановления курса признать результат ровно один раз. Повторная загрузка не меняет счётчик и не создаёт новых заявок.

#### 16. P2 · Недоступный PnL превращается в нулевой результат сводного отчёта

[perp_executor.py, 841–853](scripts/xemm_perp_v4/perp_executor.py#L841) · [executor_base.py, 124–139](hummingbot/strategy_v2/executors/executor_base.py#L124) · [executor_orchestrator.py, 280](hummingbot/strategy_v2/executors/executor_orchestrator.py#L280) · [executor_orchestrator.py, 791–797](hummingbot/strategy_v2/executors/executor_orchestrator.py#L791)

**Как проверить.** Отключить курс при нативных номиналах 100 и 101 и комиссиях 0,02 и 0,0505. Для обеих ролей Lighter получить `executor_info`, сериализовать модель Pydantic и проверить поля, которые агрегирует `ExecutorOrchestrator`.

**Наблюдение и риск.** Исполнитель возвращает `Decimal('NaN')`, но `ExecutorBase.executor_info` заменяет нечисловые значения на ноль. Получено `net_pnl_quote=0` и `cum_fees_quote=0`. В `custom_info` сохранились нативные суммы и комиссии, а общая оценка представлена строкой `NaN`. Агрегатор читает верхнеуровневые поля. Пользователь видит нулевой результат и нулевые комиссии.

**Критерии приёмки.** Явно обозначить недоступность или неполноту оценки в модели и её потребителях. Сохранять доступные данные каждой ноги и отличать неизвестное значение от фактического нуля. Проверить сериализацию, сводный отчёт с несколькими исполнителями и пересчёт после восстановления курса без двойного начисления.

#### 17. P2 · Автообнаружение использует отдельные HTTP-запросы вместо штатных источников

[discovery.py, 382–388](scripts/xemm_perp_v4/discovery.py#L382) · [discovery.py, 185–196](scripts/xemm_perp_v4/discovery.py#L185) · [AGENTS.md, 32–34](AGENTS.md#L32)

**Как проверить.** Проследить получение курса в `fetch_conversion_rate()` и загрузку рынков в `_async_fetch_lighter_markets()` при запуске автообнаружения. Сравнить этот путь с получением курса для торговли через MarketDataProvider и RateOracle.

**Наблюдение и риск.** По коду `fetch_conversion_rate()` напрямую обращается к Binance из стратегии, а метаданные Lighter загружаются отдельным клиентом стратегии. Запросы обходят штатный механизм лимитов коннектора. Ранжирование и вход могут использовать разные по времени значения курса. Это замечание основано на анализе кода.

**Критерии приёмки.** Использовать нативный источник данных, а необходимые сетевые вызовы разместить в инфраструктуре коннектора или источника данных. Проверить старт до готовности курса, временную недоступность, срабатывание лимитов и восстановление. Ранжирование и торговые решения должны использовать согласованные правила свежести и направления курса.

### Контрольные результаты для следующего прогона

- **Сделки Lighter.** Проверены BUY и SELL, WS до REST и REST до WS. Ранняя сделка без клиентского ID восстановлена при замене 555 → 888. Повтор не увеличил объём. В адресной проверке пагинации использовались 100 посторонних сделок, повтор курсора, ошибка следующей страницы и повторная доставка.
- **Комиссия.** При номинале 100 USDC и ставках 200 и 20 ticks поступило 0,022000 USDC. Расчёт равен `100 × (200 + 20) / 1 000 000`.
- **Свежесть.** `get_fresh_pair_rate()` принял возраст 120 секунд и отклонил 121 секунду, ноль, отрицательное значение, NaN и Infinity. Новая котировка с прежней ценой обновила возраст. Повторное чтение того же кешированного объекта возраст не изменило. Пункт 14 касается отдельного пути контроля уже активной котировки.
- **PnL.** Для цикла из первоначального отчёта при 0,98 получено 2,398116 USDT. При последовательности 1,01 → 0,97 → 0,99 → 0,98 получен тот же итог с однократной финализацией после восстановления курса в работающем процессе. Это согласуется с оценкой накопленных сумм по последнему курсу. Сохранение результата между процессами требует проверки из пункта 15.

### Что проверить перед реальным запуском

- [ ] Воспроизвести пункты 01–08 с имитациями бирж и нативным трекером. Убедиться, что неопределённый исход сохраняет резерв, доказанный отказ его снимает, а неполные исполнения не теряются.
- [ ] Повторить остановку с дополнительными 0,6 TOKEN и поздним исполнением 0,4. Проверить остаток сторонней позиции после всех ответов REST и WS.
- [ ] Повторить пункты 09–13 при ротации, отказе подписки и переподключении. Сохранить установку плеча у коннекторов без UserStreamTracker.
- [ ] Проверить пункты 14–17, включая реальный перезапуск тестового процесса с восстановлением БД, поздний расчёт PnL и сериализацию сводного отчёта.
- [ ] Запустить полные нативные наборы XEMM и Lighter в совместимом окружении. Сверить фактическое число тестов с ориентиром 254 и указать причины любых пропусков. Повторить контроль Bybit ↔ Binance, прежний YAML и сохранённые конфигурации исполнителей. Не отправлять заявки на боевые аккаунты.

---

<a id="archive-2026-12-27"></a>

## Архив первоначального ревью от 27 декабря 2026 года

Ниже сохранён предыдущий отчёт. Его номера строк, результаты тестов и список открытых замечаний относятся к состоянию до повторной проверки. Актуальная оценка приведена в начале файла.

27 декабря 2026 г. · Hummingbot · `scripts/xemm_perp_v4`

**Решение — не запускать на реальном аккаунте до устранения блокирующих замечаний.** В воспроизведённых сценариях стратегия повторно запрашивает хедж после тайм-аута, освобождает резерв закрытия до подтверждения биржи и пропускает исполнение, в котором указан только биржевой ID.

## Границы проверки

Проверено рабочее дерево относительно `b86bb18b986e02081d5b26791719d810a344f821`. Номера строк относятся к проверенной версии с незакоммиченными изменениями. В область ревью входят XEMM v4, коннектор Lighter и связанные механизмы Hummingbot. Изменения `ancient_finch_v2` и отдельные исследования задержек Lighter не оценивались.

Проверены сочетания Lighter с Bybit Perpetual и Binance Perpetual, обе роли maker/taker и оба направления BUY/SELL. Контрольная связка — Bybit ↔ Binance. Использовались нативные классы Hummingbot, тестовые объекты и имитация ответов бирж. Боевые ордера не выставлялись. Проверка описывает состояние до исправлений.

| Приоритет | Замечание | Основание |
|---|---|---|
| P0-1 | Повторный OPEN после транспортной ошибки | Воспроизведён вызов повторной отправки |
| P0-2 | Снятие резерва CLOSE при неизвестном исходе | Воспроизведён нулевой резерв |
| P0-3 | Пропуск исполнения по биржевому ID | Воспроизведено на нативном трекере |
| P1-1 | Два новых падения при FILLED до получения сделок | Сравнение рабочего дерева и HEAD |
| P1-2 | Нет контроля возраста USDC/USDT | Анализ кода стратегии и RateOracle |
| P1-3 | Потеря курса блокирует выход по времени и обнуляет отчёт | Воспроизведена блокировка выхода, проверен код отчёта |
| P1-4 | Локальное плечо принимается за подтверждённое | Воспроизведено при 1× |
| P1-5 | После перезапуска возможен вход при активной заявке | Анализ пути восстановления |
| P1-6 | Исключённая пара попадает в WS | Воспроизведено при ручном и автоматическом выборе |
| Условный блокер | Остановка закрывает посторонние позиции | Анализ действующей настройки и кода |
| Ограничение учёта | Ранее исполненные части пересчитываются по последнему курсу | Анализ формулы и контрольный расчёт при фиксированном курсе |

P0 означает непосредственный риск незапланированной экспозиции или потери учёта заявки. P1 требует исправления и повторной проверки до запуска с реальными средствами. Только два падения нативных тестов ниже доказаны сравнением с HEAD как новые регрессии. Часть рисков относится к ранее существовавшей общей логике XEMM.

## P0-1. Повторное открытие хеджа после тайм-аута

**Где проверять.** [perp_executor.py, строки 514–540](scripts/xemm_perp_v4/perp_executor.py#L514), [повторная отправка, 581–593](scripts/xemm_perp_v4/perp_executor.py#L581), [exchange_py_base.py, 462–529](hummingbot/connector/exchange_py_base.py#L462), [client_order_tracker.py, 87–91](hummingbot/connector/client_order_tracker.py#L87) и [146–148](hummingbot/connector/client_order_tracker.py#L146).

**Воспроизведение**

1. Maker покупает 1 TOKEN. Исполнитель отправляет MARKET SELL на 1 TOKEN для хеджирования.
2. Смоделировать потерю ответа после отправки. Вернуть `TimeoutError` до прихода WS-сделки.
3. Оставить ордер в кеше трекера со статусом `FAILED`, без биржевого ID и известных исполнений. В `lost_orders` его нет.
4. Вызвать `_classify_order_failure()` и перехватить `place_taker_order()` при тестовой цене 100.

**Получено.** Повторная отправка запрошена на 1 TOKEN по опорной цене 100. Флаг `transport_failure` предотвращает классификацию как подтверждённого отказа без исполнения, но управление всё равно передаётся в `_process_confirmed_order_failure()`. Объём возвращается в `_unhedged_base`, затем вызывается `_flush_partial_hedge()`. Кешированные ордера входят в `all_fillable_orders`.

**Последствие.** Если биржа приняла обе заявки, при +1 TOKEN на maker и −2 TOKEN на taker остаётся суммарная короткая позиция −1 TOKEN. В проверке зафиксирован повторный вызов. Двойное исполнение — возможный исход.

**Ожидаемое поведение и приёмка.** При неизвестном исходе сохранить резерв, запретить замену и восстановить ID, сделки и позицию. Если первая заявка исполнена полностью, новых OPEN должно быть ноль. Если подтверждены исполнение 0,4 и отмена остатка, допустим один хедж на 0,6 с учётом торговых правил. Повторное WS-событие или ответ REST с тем же ID сделки не должен увеличивать объём. Отдельно проверить однозначный отказ биржи с нулевым исполнением.

## P0-2. Преждевременное освобождение резерва закрытия

**Где проверять.** [hedge_manager.py, 191–201](scripts/xemm_perp_v4/hedge_manager.py#L191), [258–290](scripts/xemm_perp_v4/hedge_manager.py#L258), [331–337](scripts/xemm_perp_v4/hedge_manager.py#L331) и [main.py, 468–495](scripts/xemm_perp_v4/main.py#L468).

**Воспроизведение**

1. Зарегистрировать reduce-only CLOSE на 1 TOKEN.
2. Смоделировать транспортную ошибку. В кеше оставить `is_done=True`, `is_filled=False`, `is_failure=True`, без биржевого ID и известных сделок. Активный и потерянный списки пусты.
3. Вызвать `record_close_failure()`, затем `_reconcile_close_orders()` до получения ответа REST.
4. Проверить признак завершения, резерв и условия постановки на фоновую сверку.

**Получено.** `terminal=True`, `reserved=0`. Проверка неопределённости охватывает потерянные и отсутствующие записи, но пропускает локальный отказ в кеше. Планировщик пропускает терминальную запись с нулевым резервом. Следующая попытка CLOSE становится возможной.

**Последствие.** Повторный reduce-only ордер может конкурировать с исходным. Даже при защите от переворота позиции возможны лишние заявки, асимметричное закрытие ног и неверный расчёт оставшегося объёма.

**Ожидаемое поведение и приёмка.** До подтверждения исхода первой заявки резерв равен возможному неучтённому объёму. После исполнения 0,4 и до подтверждения отмены зарезервировано 0,6. Повторные тайм-ауты и удаление записи из кеша не снимают резерв. После подтверждения отмены разрешается закрыть только остаток. После полного исполнения повторный CLOSE запрещён. Проверить штатный цикл и остановку.

## P0-3. Потеря исполнения, содержащего только биржевой идентификатор

**Где проверять.** [lighter_perpetual_derivative.py, 345](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L345), [447–472](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L447), [887–901](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L887), [in_flight_order.py, 327–341](hummingbot/core/data_type/in_flight_order.py#L327) и [main.py, 1363–1404](scripts/xemm_perp_v4/main.py#L1363).

**Воспроизведение на нативном трекере**

1. Создать заявку с `client_order_id=555`. Начальное подтверждение содержит временный `exchange_order_id=555`.
2. Передать обновление OPEN с тем же клиентским ID и настоящим биржевым ID `888`.
3. Передать сделку для своего аккаунта с `bid_id=888` без клиентского ID. Повторить с `bid_client_id=555`.
4. В отдельном проходе вернуть через REST запись заявки с `order_index=888` и сделку по этому индексу.

| Наблюдение | Результат |
|---|---|
| Биржевой ID в ордере после OPEN | Остался 555 |
| Поиск только по биржевому ID 888 | Возвращён `None` |
| Поиск по клиентскому ID 555 | Сделка найдена |
| Адресное восстановление через REST | Получена одна сделка |

**Причина и риск.** Базовый `InFlightOrder` заполняет биржевой ID при значении `None`. Временный ID уже заполнен. При отсутствии клиентского ID поиск по реальному биржевому ID не находит заявку. Это способно задержать хедж или закрытие.

**Ожидаемое поведение и приёмка.** После достоверного подтверждения Lighter трекер должен знать ID 888 и продолжать находить ордер по 555. Сделка, пришедшая раньше подтверждения ID, должна восстанавливаться позднее. Проверить BUY и SELL, WS до REST и REST до WS. Объём, комиссия и хедж учитываются однократно.

## P1-1. Статус FILLED приходит раньше информации об исполнениях

**Где проверять.** [lighter_perpetual_derivative.py, 276–281](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L276), [419–472](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L419), [485–518](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L485) и [830–843](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L830).

**Воспроизведение.** Получить от биржи `filled_base_amount=1`, пока локально исполнено 0. В первом варианте задержать сделку, во втором вернуть ошибку запроса истории. Для проверки глубины истории смоделировать более 100 последующих сделок на рынке.

**Получено.** Если биржевой объём превышает локальный, REST выдаёт `PARTIALLY_FILLED`, а обработчик WS откладывает терминальное событие. Обычное обновление истории запрашивает последние 100 сделок рынка. Адресный метод с пагинацией существует, но обычный путь опроса не гарантирует его вызов для пропущенной сделки.

Два теста прошли на HEAD и упали в рабочем дереве.

| Тест | Упавшая проверка |
|---|---|
| `test_update_order_status_when_filled` | [perpetual_derivative_test.py, 434](hummingbot/connector/test_support/perpetual_derivative_test.py#L434) — `order.is_done` |
| `test_update_order_status_when_filled_correctly_processed_even_when_trade_fill_update_fails` | [exchange_connector_test.py, 1334](hummingbot/connector/test_support/exchange_connector_test.py#L1334) — `order.is_filled` |

[Нативная фикстура Lighter, 159–164](test/hummingbot/connector/derivative/lighter_perpetual/test_lighter_perpetual_derivative.py#L159) отключает ожидание HTTP-исполнений в проверке статуса. Тесты фиксируют расхождение с прежним контрактом. Сценарий выпадения сделки за пределы страницы выявлен по коду.

**Ожидаемое поведение и приёмка.** Сохранить защиту от преждевременного завершения. При расхождении объёмов выполнять адресную сверку по `order_index` с пагинацией. Покрыть задержку, ошибку запроса, последующее восстановление и отмену после частичного исполнения. После сверки должна остаться одна запись на сделку и одно терминальное событие. Согласовать ожидания нативных тестов с безопасным порядком обработки событий.

## P1-2. Курс USDC/USDT может устареть без блокировки новых входов

**Где проверять.** [main.py, 141–142](scripts/xemm_perp_v4/main.py#L141), [execution_math.py, 24–32](scripts/xemm_perp_v4/execution_math.py#L24) и [rate_oracle.py, 260–270](hummingbot/core/rate_oracle/rate_oracle.py#L260).

**Сценарий по коду.** Сохранить 0,98 в RateOracle. Остановить успешные обновления именно этой пары, сохранив свежие стаканы и комиссии. Продолжить сканирование. Проверка принимает конечное положительное значение без проверки времени его последнего обновления. Обновления других пар не доказывают актуальность USDC/USDT.

**Риск.** Недостоверная оценка спреда, лимита номинала, цены входа и прибыли. Ошибка способна превратить убыточный вход в формально прибыльный.

**Ожидаемое поведение и приёмка.** Отслеживать возраст последнего успешного курса конкретной пары. Определить допустимую задержку. При её превышении блокировать новые входы, снимать зависящие от курса устаревшие котировки и сохранять управление открытыми позициями. Проверить пропуск обновлений, восстановление, ноль, отрицательное значение и NaN. Новое достоверное значение с неизменившейся ценой должно обновлять время.

## P1-3. Отсутствие курса блокирует принудительный выход и искажает отчёт

**Где проверять.** [hedge_manager.py, 504–522](scripts/xemm_perp_v4/hedge_manager.py#L504), [756–775](scripts/xemm_perp_v4/hedge_manager.py#L756), [419–435](scripts/xemm_perp_v4/hedge_manager.py#L419) и [perp_executor.py, 788–812](scripts/xemm_perp_v4/perp_executor.py#L788).

**Воспроизведение.** Установить `max_holding_time=300` и `force_market_close_on_timeout=True`. Оставить сбалансированные позиции по 1 TOKEN с доступными стаканами и комиссиями. При возрасте позиции 350 секунд вернуть ошибку получения курса. В исходном YAML принудительный выход по тайм-ауту отключён. В проверке его включили специально.

**Получено.** Снимок выхода невалиден. Количество отправленных закрытий на обеих ногах равно нулю. Ветка с `continue` выполняется до проверки времени удержания и лимита потерь. В отчёте исполнителя при ошибке конвертации обе ставки становятся нулевыми, даже для ноги USDT. При этом окончательный расчёт HedgeManager откладывается до возвращения курса.

**Ожидаемое поведение и приёмка.** Независимые от FX условия сокращения позиции должны оставаться доступны. Сначала сверить незавершённые заявки, затем отправлять reduce-only только на подтверждённый остаток. Сохранить нативные суммы и комиссии, отобразить недоступность оценки в USDT. При возврате курса завершить расчёт один раз. Проверить отсутствие повторной отправки при нескольких последовательных тиках без курса.

## P1-4. Проверка плеча может пройти до подтверждения настройки

**Где проверять.** [main.py, 857–859](scripts/xemm_perp_v4/main.py#L857), [risk_manager.py, 289–292](scripts/xemm_perp_v4/risk_manager.py#L289), [perpetual_trading.py, 24](hummingbot/connector/perpetual_trading.py#L24), [perpetual_derivative_py_base.py, 147–148](hummingbot/connector/perpetual_derivative_py_base.py#L147) и [Lighter, 594–620](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L594).

**Воспроизведение.** Создать два нативных объекта `PerpetualTrading` без подтверждённых настроек. Задать стратегии плечо 1×. Вызвать `_pair_leverage_ready()` до ответа биржи.

**Получено.** Метод вернул `True`. Значение по умолчанию равно 1. Вызов `set_leverage()` запускает асинхронную операцию, а стратегия сравнивает значение кеша с конфигурацией. Для плеча 5× в существующем YAML начальное значение отличается. После повторного подключения возможен аналогичный риск при совпадении старой настройки с запрошенной.

**Ожидаемое поведение и приёмка.** До подтверждения режима ONEWAY, маржи CROSS и заданного плеча на обоих нативных инструментах вход должен оставаться заблокированным. Проверить 1× и 5×, задержку, отказ, переподключение и перевод новой пары из REST в WS. Успешное подтверждение одной биржи не должно автоматически разрешать вторую.

## P1-5. Незавершённая заявка после перезапуска может не блокировать вход

**Где проверять.** [main.py, 849–855](scripts/xemm_perp_v4/main.py#L849), [929–948](scripts/xemm_perp_v4/main.py#L929), [Lighter, 743–767](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L743) и [823–829](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L823).

**Сценарий по коду.** Оставить на Lighter открытый лимитный ордер TOKEN-USDC без исполнения. После аварийного перезапуска локальный трекер пуст, позиция нулевая, в стратегии нет незавершённого исполнителя. Передать WS-событие с незнакомым клиентским ID. Проверить занятость TOKEN-USDT.

**Наблюдение.** Локально известные заявки и позиции учитываются с правильным нативным символом. Обработчик WS пропускает неизвестный ордер. Поиск через `_find_order()` рассчитан на уже известную заявку. Если восстановление трекера неполное, проверка занятости не видит ордер на бирже.

**Ожидаемое поведение и приёмка.** Сверять активные заявки и позиции при запуске и восстановлении связи. До завершения сверки не разрешать повторный вход. Неизвестная заявка блокирует соответствующий инструмент, включая его альтернативное обозначение. Проверить незнакомую заявку, заявку восстановленного исполнителя, занятую позицию, ошибку REST и подтверждённое отсутствие активных ордеров.

## P1-6. Исключения обходятся при нормализации и ранжировании пар

**Где проверять.** [config.py, 471–480](scripts/xemm_perp_v4/config.py#L471), [main.py, 68–114](scripts/xemm_perp_v4/main.py#L68) и [main.py, 150–152](scripts/xemm_perp_v4/main.py#L150).

**Ручной режим.** Воспроизведено на следующем наборе параметров.

```yaml
maker_connector: bybit_perpetual
taker_connector: lighter_perpetual
position_mode: ONEWAY
margin_mode: CROSS
auto_discover_pairs: false
scan_pairs: AA-USDC,ZZ-USDC
rest_discovery_pairs: ''
excluded_pairs: AA-USDT
max_ws_pairs: 1
```

Проверка исключений выполняется до преобразования AA-USDC в AA-USDT. После нормализации список не фильтруется повторно. WS-слот получили AA-USDT на Bybit и AA-USDC на Lighter. Ожидалась пара ZZ.

**Автоматический режим.** Вернуть из обнаружения AA-USDT и ZZ-USDT с рейтингом 0,2 и 0,1 соответственно. Сохранить исключение AA-USDT и один WS-слот. В `discovered_pairs` осталась ZZ-USDT, но WS-подписка создана для AA. Причина — исходный `spread_rank` не фильтруется после вычитания исключений из `all_pairs`.

**Ожидаемое поведение и приёмка.** Привести списки WS, REST и исключений к единому обозначению до сравнения. Строить рейтинг только из разрешённых инструментов. Исключённая пара не должна появляться в подписках, ротации, активных парах или действиях исполнителя ни под одним обозначением. Повторить проверки при перестановке бирж.

## Остановка на общем аккаунте

**Где проверять.** [Настройка flatten_on_stop](conf/scripts/conf_v2_xemm_perp_tiered_scanner_v4.yml#L66), [main.py, 1221–1227](scripts/xemm_perp_v4/main.py#L1221), [1295–1352](scripts/xemm_perp_v4/main.py#L1295) и [1413–1453](scripts/xemm_perp_v4/main.py#L1413).

**Сценарий по коду.** XEMM управляет BTC. На том же аккаунте имеется независимая позиция ETH. При `flatten_on_stop: true` остановка перебирает отслеживаемые лимитные заявки и все доступные позиции. Объём сверх управляемого попадает в `external`, после чего для него может быть отправлен MARKET CLOSE.

**Оценка.** Закрытие всех позиций соответствует [описанию действующего параметра](scripts/xemm_perp_v4/config.py#L315). Это ранее существовавшее поведение. Оно блокирует запуск на общем аккаунте, если пользователь намерен сохранять сторонние позиции.

**Критерий допуска.** Использовать выделенный аккаунт либо явно разграничить закрытие позиций стратегии и всего аккаунта. Проверить остановку с отдельной позицией ETH, с дополнительным объёмом того же BTC, с ожидающей MARKET-заявкой и с исполнением, опередившим отмену. Для общего аккаунта требуется согласованное правило принадлежности объёмов. Простое отключение `flatten_on_stop` оставляет открытые позиции без автоматического закрытия при остановке.

## Комиссии и проверка PnL

### Единицы комиссий Lighter

Проверены [загрузка accountLimits](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L395) и [обработка фактических сделок](hummingbot/connector/derivative/lighter_perpetual/lighter_perpetual_derivative.py#L909). Структуры полей сверены с моделями SDK [AccountLimits](https://raw.githubusercontent.com/elliottech/lighter-python/main/lighter/models/account_limits.py) и [Trade](https://raw.githubusercontent.com/elliottech/lighter-python/main/lighter/models/trade.py). Масштаб ставок и порядок округления дополнительно сопоставлены с [описанием интеграции Lighter в MetaMask](https://github.com/MetaMask/core/blob/main/packages/perps-controller/docs/venues/lighter/capabilities.md). Использованы тестовые значения. Индивидуальные тарифы боевого аккаунта не запрашивались.

| Проверка | Результат |
|---|---|
| Ставки `current_maker_fee_tick` и `current_taker_fee_tick` | Деление на 1 000 000 |
| `maker_fee` и `taker_fee` в исполнении | Выбор роли, тот же масштаб |
| `integrator_maker_fee` и `integrator_taker_fee` | Отдельное начисление с последующим суммированием |
| Положительные комиссии | Каждый компонент округляется вниз до 6 знаков USDC |
| Учёт в Hummingbot | При передаче фактической фиксированной комиссии процент равен нулю |

На нативном коннекторе при `usd_amount=100`, `maker_fee=200` и `integrator_maker_fee=20` получено `0.022000 USDC`. Ручная проверка даёт 100 × 200 / 1 000 000 + 100 × 20 / 1 000 000 = 0,022 USDC.

### Один полный цикл с частичным выходом

[Формула проекции и учёт накопленных исполнений](scripts/xemm_perp_v4/hedge_manager.py#L111) и [окончательное признание результата](scripts/xemm_perp_v4/hedge_manager.py#L419).

Для контрольного расчёта выбраны Lighter в роли maker и Binance в роли taker. Курс фиксирован на уровне 1 USDC = 0,98 USDT. Тестовые комиссии входа составляют 0,02% на Lighter и 0,05% на Binance. Выходы обеих ног оплачиваются по 0,05%. Цены уже являются ценами исполнения. Фандинг в примере отсутствует.

| Операция | TOKEN | Цена | Номинал | Комиссия |
|---|---:|---:|---:|---:|
| Lighter BUY, вход | 1 | 100 USDC | 100 USDC | 0,0200 USDC |
| Binance SELL, вход | 1 | 101 USDT | 101 USDT | 0,0505 USDT |
| Lighter SELL, выход 1 | 0,4 | 101 USDC | 40,4 USDC | 0,0202 USDC |
| Lighter SELL, выход 2 | 0,6 | 102 USDC | 61,2 USDC | 0,0306 USDC |
| Binance BUY, выход | 1 | 100 USDT | 100 USDT | 0,0500 USDT |

Обе ноги закрыты полностью. Средняя цена выхода Lighter равна 101,6 USDC. Первое исполнение оставляет 0,6 TOKEN на этой ноге, второе обнуляет её.

```text
Lighter gross = 0.4 × 101 + 0.6 × 102 − 100 = 1.6000 USDC
Lighter net   = 1.6000 − 0.0200 − 0.0202 − 0.0306 = 1.5292 USDC
              = 1.5292 × 0.98 = 1.498616 USDT

Binance net   = 101 − 100 − 0.0505 − 0.0500 = 0.899500 USDT
Итого         = 1.498616 + 0.899500 = 2.398116 USDT
```

| Показатель | USDT |
|---|---:|
| Валовый PnL | 2,568000 |
| Комиссии входа | 0,070100 |
| Комиссии выхода | 0,099784 |
| Чистый PnL вручную | **2,398116** |
| Чистый PnL по `_round_trip_projection()` | **2,398116** |
| Расхождение | **0,000000** |

### Ограничение при меняющемся курсе

[Строки 120–149 hedge_manager.py](scripts/xemm_perp_v4/hedge_manager.py#L120) применяют текущий курс к накопленным суммам, включая предыдущие частичные выходы и комиссии. Получается текущая оценка накопленного результата в USDT. Исторические курсы отдельных исполнений не сохраняются.

Если отчёт должен показывать результат на момент каждой реализации, нужно согласовать правило конвертации с учётом комиссий. Контрольный тест должен применять разные курсы на входе, первом и втором закрытии и при финализации. Совпадение при фиксированном курсе не подтверждает корректность выбранной методики для меняющегося курса.

## Матрица проверок

### Маршрутизация и бюджет

В таблице BUY и SELL обозначают сторону maker. Для каждой комбинации проверены построение конфигурации, соответствие нативных символов и сохранение с повторной загрузкой модели. Для Lighter дополнительно проверен расчёт доступного количества с нативными проверяющими бюджета. Сквозное исполнение на биржах не проводилось.

| Maker | Taker | BUY | SELL |
|---|---|---|---|
| Lighter | Bybit | Пройдено | Пройдено |
| Bybit | Lighter | Пройдено | Пройдено |
| Lighter | Binance | Пройдено | Пройдено |
| Binance | Lighter | Пройдено | Пройдено |
| Bybit | Binance | Пройдено | Пройдено |
| Binance | Bybit | Пройдено | Пройдено |

[Расчёт размера](scripts/xemm_perp_v4/main.py#L861) проверен при цене 100, плече 5×, курсе 0,98, лимите цикла 15 USDT, шагах 0,003 и 0,002 TOKEN и минимальном номинале 5 на каждой бирже. Общий шаг равен 0,006 TOKEN. При доступных 10 USDC на Lighter получено 0,150 TOKEN. При 1 USDC доступный объём с учётом комиссии и округления не прошёл минимальный номинал, результат равен нулю. Все восемь комбинаций Lighter дали одинаковый результат.

### Результаты остальных проверок

| Область | Результат и границы |
|---|---|
| Обнаружение и ручной список | TOKEN-USDC и TOKEN-USDT сопоставлены. Исключения требуют исправления P1-6 |
| Перевод REST → WS | Для четырёх назначений бирж проверены снятие старой подписки и запрос новой с нативными символами через имитацию MarketDataProvider |
| Стаканы и позиции | Используются нативные пары. Известная позиция и локально отслеживаемая заявка блокируют вход. Ограничение после перезапуска описано в P1-5 |
| Режимы | Для Lighter конфигурация требует ONEWAY и CROSS. Подтверждение плеча требует исправления P1-4 |
| Ордерные флаги | На имитации подписывающего клиента BUY и SELL проверены с post-only для LIMIT_MAKER. MARKET и LIMIT_MAKER при CLOSE получают reduce-only |
| Частичные исполнения и отмена | Штатные тесты хеджирования и гонки исполнения с отменой прошли. Транспортные ошибки рассмотрены в P0-1 и P0-2 |
| Восстановление | По клиентскому ID и в адресной REST-проверке исполнение найдено. Только по биржевому ID воспроизведён P0-3 |
| Расчёт PnL | Контрольный цикл совпал. Недоступный и устаревший курс рассмотрены в P1-2 и P1-3 |
| Остановка | Прошли существующие сценарии ожидания MARKET и исполнения во время отмены. Остаётся ограничение общего аккаунта |
| Регрессия Bybit ↔ Binance | [Существующий YAML](conf/scripts/conf_v2_xemm_perp_tiered_scanner_v4.yml#L1) загружен с ONEWAY, CROSS и плечом 5×. Модели исполнителя прошли сериализацию и обратную загрузку. Восстановление реальной исторической БД не проверялось |

## Нативные тесты и воспроизводимость

Использовались WSL Ubuntu, conda-окружение `hummingbot` и Python 3.13.17. Сборка Cython выполнена из проверяемого рабочего дерева во временных файлах WSL. Недостающие зависимости подключались временно. Постоянное окружение проекта не менялось.

Первоначальный запуск без собранных модулей пропускал 30 тестов XEMM. В conda был доступен `aioresponses`, но установленный `aiohttp 3.14.5` приводил к ошибкам HTTP-моков из-за аргумента `stream_writer`. В [setup/environment.yml, строка 20](setup/environment.yml#L20) указано ограничение `aiohttp < 3.14`. Для итогового сравнения Lighter использован `aiohttp 3.12.15`, а также совместимые зависимости MQTT и `lighter-sdk 1.0.8`.

| Набор | Всего | Прошло | Упало | Пропущено |
|---|---:|---:|---:|---:|
| XEMM v4 без собранных расширений | 102 | 72 | 0 | 30 |
| XEMM v4 в нативном окружении | 102 | 102 | 0 | 0 |
| Lighter с модулями коннектора из HEAD | 109 | 109 | 0 | 0 |
| Lighter с модулями рабочего дерева | 109 | 107 | 2 | 0 |
| **Текущая версия, два нативных набора** | **211** | **209** | **2** | **0** |

Для контрольного прогона в памяти загружены версии трёх изменённых модулей Lighter из HEAD. Остальное окружение и тесты одинаковы. Рабочее дерево не переключалось. В итог 211 входят только нативные наборы текущей версии. Отдельные воспроизведения из этого отчёта в число тестов не включены.

Команды повторного запуска из корня репозитория в активном окружении с собранными расширениями и совместимыми зависимостями приведены ниже. Они не выполняют сборку и не подключают временные файлы предыдущей проверки.

```bash
python -B -m unittest discover -s test/hummingbot/scripts -p 'test_xemm_perp_v4*.py'
python -B -m unittest discover -s test/hummingbot/connector/derivative/lighter_perpetual -p 'test*.py'
```

Основные наборы для добавления регрессионных сценариев — [жизненный цикл XEMM](test/hummingbot/scripts/test_xemm_perp_v4_close_lifecycle.py), [нативные контракты XEMM](test/hummingbot/scripts/test_xemm_perp_v4_native_contracts.py) и [коннектор Lighter](test/hummingbot/connector/derivative/lighter_perpetual/test_lighter_perpetual_derivative.py).

## Условия повторного допуска к запуску

- [ ] Закрыть P0-1 и P0-2. При потере ответа запрещены повторный OPEN и преждевременное освобождение резерва CLOSE.
- [ ] Закрыть P0-3 и P1-1. Проверить оба ID, задержки WS и REST, пропущенные страницы сделок и повторную доставку.
- [ ] Закрыть P1-2 и P1-3. Проверить возраст курса, выход при его отсутствии и однократное признание PnL после восстановления.
- [ ] Закрыть P1-4 и P1-5. Подтвердить настройки и занятость обеих ног до входа, включая перезапуск.
- [ ] Закрыть P1-6. Убедиться, что исключённые инструменты не возвращаются через рейтинг и ротацию.
- [ ] Согласовать границы остановки на общем аккаунте и методику оценки PnL при изменении курса.
- [ ] Повторить оба нативных набора без пропусков и новых падений, включая исправленные сценарии и контроль Bybit ↔ Binance. Все торговые проверки проводить на имитациях без боевых ордеров.
