# CdpProxy

Локальный CDP-прокси: держит **одно** постоянное WebSocket-подключение к Chrome (через который Chrome один раз спрашивает «Разрешить удалённую отладку?») и раздаёт стандартный CDP-интерфейс на `http://127.0.0.1:9223` любому числу локальных клиентов.

```
Chrome 159 (127.0.0.1:9222, gated remote debugging)
        ▲  один WebSocket (DevToolsActivePort), одно разрешение
        │
   cdp-proxy (127.0.0.1:9223)
   ├─ HTTP: /json/version, /json/list, /json/new, /json/close, /proxy/status, ...
   └─ WS:   /devtools/browser/<id>, /devtools/page/<targetId>
        ▲  много клиентов, без диалогов Chrome
        ├─ chrome-devtools-mcp (MCP для ИИ, через mcp_launcher.py)
        ├─ Puppeteer / Playwright (--browserUrl http://127.0.0.1:9223)
        └─ любые скрипты, использующие CDP
```

## Зачем

Chrome 144+ при включённом remote debugging (chrome://inspect/#remote-debugging) показывает диалог разрешения на каждое новое WebSocket-подключение к `ws://127.0.0.1:<port>/devtools/browser/<id>`. `chrome-devtools-mcp --auto-connect` открывает новое подключение при каждом старте MCP (каждая сессия/чат), поэтому приходится каждый раз нажимать «Разрешить».

Прокси открывает подключение один раз и мультиплексирует всех клиентов через него:

- каждый браузерный клиент получает собственную логическую сессию на каждый target (через `Target.attachToTarget` с `flatten: true`);
- browser-level `Target.setAutoAttach` эмулируется через явные attach-сессии, а session-level `Target.setAutoAttach` (tab → page/workers) идёт в Chrome нативно;
- session id никогда не разделяются между клиентами (кроме дочерних сессий, auto-attached в рамках родительской сессии одного клиента);
- запросы клиентов перенумеровываются, ответы и события маршрутизируются обратно точно своему клиенту;
- `Browser.close` и `Browser.crash` от клиентов заблокированы, чтобы один MCP-клиент не закрыл общий браузер;
- при обрыве связи с Chrome все клиентские WS закрываются, прокси переподключается с backoff (при этом Chrome снова может спросить разрешение один раз);
- одновременный старт нескольких лаунчеров сериализуется файловой блокировкой `ensure-<port>.lock`, а на Windows порт занимается эксклюзивно — дубликаты прокси не создаются;
- если Chrome ещё не разрешил подключение, handshake может получить HTTP 403; это нормально — прокси повторит попытку (2 с, 3.2 с, 5 с, ... до 30 с), пока пользователь не нажмёт «Разрешить».

## Файлы

| Файл | Назначение |
| --- | --- |
| `cdp_proxy.py` | сам прокси + CLI (`serve`, `status`, `stop`), HTTP/WebSocket API и `/dashboard` |
| `stats_store.py` | SQLite-хранилище статистики (фоновый писатель, WAL, агрегаты, очистка) |
| `dashboard.html` | веб-дашборд (`GET /dashboard`), без внешних зависимостей |
| `ensure_proxy.py` | поднять прокси в фоне (detached, через `pythonw.exe`), если он не запущен |
| `mcp_launcher.py` | запуск `chrome-devtools-mcp` с `--browserUrl http://127.0.0.1:9223` после `ensure_proxy` |
| `tests/proxy_selftest.py` | интеграционный тест прокси на изолированном headless Chrome (сам поднимает Chrome и прокси) |
| `tests/load_test.py` | нагрузочный тест: 100 вкладок + iframe/worker на каждой, 3 одновременных `chrome-devtools-mcp`, проверка throttling и отсутствия крашей |
| `tests/mcp_smoke.py` | два одновременных `chrome-devtools-mcp` через прокси (нужен запущенный прокси и Chrome) |
| `tests/launcher_smoke.py` | проверка `mcp_launcher.py` |
| `tests/mcp_harness.py` | минимальный MCP stdio-клиент для тестов |

Требования: Python 3.10+ (проверено на 3.14) и `aiohttp` (уже установлен; см. `requirements.txt`), Node.js с глобально установленным `chrome-devtools-mcp`.

## Запуск и управление

Обычно запускать вручную не нужно: `mcp_launcher.py` сам вызывает `ensure_proxy` при старте MCP-сервера.

```powershell
# поднять прокси в фоне (если ещё не запущен) и показать статус
python D:\Projects\CdpProxy\ensure_proxy.py --print-status

# статус (JSON: upstream.connected/ready, clients, targets, last_error)
python D:\Projects\CdpProxy\cdp_proxy.py status

# остановить
python D:\Projects\CdpProxy\cdp_proxy.py stop

# запуск в переднем плане для отладки (логи в stderr)
python D:\Projects\CdpProxy\cdp_proxy.py serve --log-level DEBUG
```

По умолчанию:

- прокси слушает `127.0.0.1:9223`;
- upstream определяется из `%LOCALAPPDATA%\Google\Chrome\User Data\DevToolsActivePort` (порт + путь `/devtools/browser/<uuid>`), файл перечитывается при каждом переподключении;
- лог пишется в `%LOCALAPPDATA%\CdpProxy\proxy.log` (ротация 5 МБ × 3);
- статистика пишется в `%LOCALAPPDATA%\CdpProxy\stats.db` (SQLite, WAL); сырые запросы хранятся 14 дней, агрегаты по дням/методам — бессрочно.

Полезные параметры `serve`:

- `--port 9223`, `--host 127.0.0.1`
- `--user-data-dir <путь>` — другой Chrome-профиль с `DevToolsActivePort`
- `--upstream-url http://127.0.0.1:9333` — обычный Chrome с `--remote-debugging-port` (используется в тестах)
- `--upstream-ws ws://...` — фиксированный upstream WS
- `--log-file <путь>`, `--log-level DEBUG|INFO|WARNING|ERROR`
- `--http-wait 20` — сколько секунд `/json/version` ждёт готовности upstream
- `--stats-db <путь>` — путь к SQLite-базе статистики (по умолчанию `%LOCALAPPDATA%\CdpProxy\stats.db`)
- `--stats-retention-days 14` — сколько дней хранить сырые строки запросов (`0` — бессрочно; агрегаты хранятся всегда)
- `--auto-attach-concurrency 4` — максимум одновременно выполняемых эмулированных browser-level auto-attach запросов к Chrome
- `--auto-attach-interval-ms 10` — минимальный интервал между отправкой эмулированных `Target.attachToTarget` (мс)

## Безопасность auto-attach (после падения Chrome 159)

Browser-level `Target.setAutoAttach` в CDP — глобальный на подключение, поэтому прокси эмулирует его явными `Target.attachToTarget` для каждого клиента. Раньше фильтр Puppeteer `[{type:"page",exclude:true}, {}]` («всё, кроме page») превращался в attach **всех** не-page целей — tab, iframe, worker, shared_worker, service_worker, browser_ui, background_page. На браузере с 200–300 целями это давало ~150–200 attach-команд за миллисекунды; плюс Puppeteer на каждую такую сессию слал session-level `setAutoAttach`/`runIfWaitingForDebugger`/`detach`, а service worker’ы постоянно пересоздавались. В Chrome 159.0.8154.113 такой всплеск при подключении нового клиента совпал с падением браузерного процесса (`0xC0000005`, null-deref).

Что изменено (v0.3.0):

- **Только корневые цели.** При browser-level auto-attach прокси теперь привязывает только `tab` (для фильтра Puppeteer, исключающего page) либо только `page` (для legacy/page-only фильтра). `iframe`, `worker`, `shared_worker`, `service_worker`, `browser_ui`, `background_page` на browser-уровне не привязываются — их, как и в нативном Chrome, привязывает session-level auto-attach от tab/page-сессии.
- **Троттлинг.** Эмулированные auto-attach запросы идут через глобальную очередь: не более `--auto-attach-concurrency` (по умолчанию 4) в полёте и не чаще одного раза в `--auto-attach-interval-ms` (по умолчанию 10 мс ≈ 100 запросов/с). На Windows таймер даёт фактический шаг ~15 мс; 100 вкладок подключаются ~1.5–2 с вместо одного залпа. Задачи для исчезнувших целей или отключившихся клиентов отменяются до отправки. `Target.setAutoAttach` ждёт завершения очереди пропорционально числу целей (до 60 с).
- **Безопасные значения по умолчанию.** Уменьшать интервал/увеличивать concurrency не стоит; при большом числе вкладок лучше закрыть лишние.

Нагрузочный тест (`tests/load_test.py --tabs 100 --mcp-clients 3`): 408 целей, 3 одновременных `chrome-devtools-mcp`; browser-level auto-attach создал только 101 tab-сессию на клиента (404 `Target.attachToTarget` с `detail=auto-attach`, все `target_type=tab`), `max_in_100ms=8`, `min_spacing=11.1 мс`, `max_concurrent=3` при лимите 4, Chrome жив, Crashpad-дампов нет.

## Дашборд и статистика

Открыть в браузере: **http://127.0.0.1:9223/dashboard**

Дашборд обновляется автоматически (live — раз в секунду, статистика — раз в 3 секунды) и показывает:

- состояние upstream (Chrome, браузер, цели, сессии, pending, последняя ошибка), версию/pid/uptime прокси;
- **активные подключения**: id, тип (browser/page), peer, цель, число сессий с разбивкой по типам, число запросов/ошибок, in-flight, флаги `discover`/`auto-attach`, сколько «висит»;
- **запросы в работе (in-flight)**: метод, клиент/прокси, цель, URL, сколько выполняется;
- **статистику запросов**: фильтры по источнику (`Клиенты` / `Прокси` / `Все`), периоду (`всё время`, `1ч`, `24ч`, `7д`, `30д`), методу, статусу и лимиту строк; итоги, таблицу по методам (кол-во, ошибки, отмены, среднее/суммарное время), почасовой график за 24 часа и последние запросы (время, клиент, метод, цель/URL, статус, длительность, ошибка);
- **историю подключений** (SQLite): когда подключился/отключился, длительность, причина закрытия, число запросов, признак текущего запуска.

Что пишется в SQLite (`stats.db`):

- `connections` — открытие/закрытие каждого WebSocket-клиента, причина закрытия; при старте прокси незакрытые строки прошлых запусков помечаются `proxy restarted`;
- `requests` — завершённые CDP-запросы: `source` (`client`/`proxy`), метод/домен, клиент, `session_id`, цель (`target_id/type/url/title`), `detail` (например, URL навигации/создаваемой вкладки), время начала, длительность, статус (`ok`/`error`/`cancelled`), код/текст ошибки;
- `aggregates` — дневные счётчики по `source/method/status` (не удаляются при чистке сырых строк).

Учитываются как запросы клиентов (включая виртуализированные `Target.setDiscoverTargets`, `Target.setAutoAttach`, `Target.attachToTarget`), так и внутренние запросы прокси (`proxy`: инициализация, auto-attach, detach, HTTP-эндпоинты). Содержимое параметров (скрипты, payload'ы) не сохраняется — только метаданные и URL-подобный `detail`.

API дашборда:

- `GET /dashboard/api/live` — живое состояние (прокси, upstream, клиенты, in-flight, последние подключения);
- `GET /dashboard/api/stats?source=client|proxy|all&window=all|1h|24h|7d|30d&method=...&status=ok|error|cancelled&client_id=...&limit=100` — агрегаты, методы, последние запросы, таймлайн и подключения.

## Подключение chrome-devtools-mcp

Конфигурация MCP в OpenCode (`C:\Users\stas\.config\opencode\opencode.json`):

```json
"chrome-devtools": {
  "type": "local",
  "command": [
    "C:\\Python314\\python.exe",
    "D:\\Projects\\CdpProxy\\mcp_launcher.py",
    "--port", "9223",
    "--log-file", "C:\\Users\\stas\\AppData\\Local\\CdpProxy\\proxy.log",
    "--",
    "--no-usage-statistics",
    "--no-performance-crux",
    "--screenshot-format", "jpeg",
    "--screenshot-quality", "80"
  ],
  "timeout": { "startup": 60000 }
}
```

`mcp_launcher.py` добавляет к аргументам `chrome-devtools-mcp` флаг `--browserUrl http://127.0.0.1:9223`. Набор инструментов и их имена не меняются, поэтому существующие скиллы, которые используют `tools["chrome-devtools"].*`, продолжают работать без изменений.

Для других клиентов (Playwright/Puppeteer/скриптов) достаточно:

- Chrome DevTools MCP: `chrome-devtools-mcp --browserUrl http://127.0.0.1:9223`
- Puppeteer: `puppeteer.connect({ browserURL: 'http://127.0.0.1:9223' })`
- Playwright: `chromium.connectOverCDP('http://127.0.0.1:9223')`
- вручную: `GET http://127.0.0.1:9223/json/version` → `webSocketDebuggerUrl`, либо `GET /json/list` → `webSocketDebuggerUrl` конкретной страницы.

## HTTP/WebSocket API прокси

- `GET /json/version` — стандартный ответ Chrome, `webSocketDebuggerUrl` указывает на прокси.
- `GET /json/list` (и `GET /json`) — список target'ов (как у Chrome; без `tab` и `browser`), `webSocketDebuggerUrl` ведёт на `ws://127.0.0.1:9223/devtools/page/<id>`.
- `PUT /json/new?url=...` — создать вкладку; `GET` возвращает 405, как Chrome.
- `GET /json/activate/<id>`, `GET /json/close/<id>`.
- `GET /proxy/status` — состояние прокси (не требует готовности upstream; включает `stats.enabled/db/inflight`).
- `GET /dashboard` — HTML-дашборд; `GET /dashboard/api/live` и `GET /dashboard/api/stats` — его JSON API.
- `GET /healthz` — 200, когда upstream подключён и инициализирован, иначе 503.
- `POST /proxy/shutdown` — штатная остановка (статистика и SQLite-очередь дописываются).
- `WS /devtools/browser/<anything>` — browser-level CDP-клиент (Puppeteer/Playwright).
- `WS /devtools/page/<targetId>` — page-level CDP-клиент.
- `/json/protocol` не отдаётся (404) — Puppeteer/Playwright его не используют.

Безопасность: прокси слушает только localhost, проверяет заголовок `Host` (только `127.0.0.1:<port>` / `localhost:<port>`) и отклоняет запросы с чужим `Origin` (403), чтобы веб-страницы не могли подключиться к CDP через WebSocket; `Origin`, совпадающий с адресом самого прокси (дашборд), разрешён. Node-клиенты (Puppeteer, Playwright, MCP) `Origin` не отправляют.

## Особенности и ограничения

- Браузер общий: вкладки, cookies, профиль, разрешения видны всем MCP-сессиям и клиентам одновременно. Это осознанная плата за одно подключение и отсутствие диалогов.
- `Browser.close` и `Browser.crash` возвращают ошибку CDP `Blocked by cdp-proxy...`.
- `Target.autoAttachRelated` не поддерживается (возвращает ошибку); `Target.setAutoAttach` на browser- и session-уровне поддержан.
- Поддерживается только `flatten: true` для `Target.attachToTarget` / `Target.setAutoAttach`.
- `waitForDebuggerOnStart` для новых target'ов при browser-level auto-attach эмулируется attach-сессией без реальной паузы target'а: клиент получает `waitingForDebugger: false`, `Runtime.runIfWaitingForDebugger` выполняется без ошибки. Для tab → page это не мешает (проверено с `chrome-devtools-mcp` 1.13.0 / Puppeteer).
- Page-level WS-клиент с вложенными flat-сессиями (auto-attach внутри `/devtools/page/...`) поддерживается ограниченно; основной сценарий — browser-level клиенты через `/json/version` / `/devtools/browser/...`.
- Если Chrome перезапущен, прокси переподключится сам; Chrome может ещё раз показать диалог разрешения (один раз на новое подключение прокси). Если вкладка `chrome://inspect/#remote-debugging` сбрасывает разрешение при рестарте — включите переключатель снова.
- `take_screenshot` фоновой вкладки в headless/некоторых режимах Chrome может не завершаться (Chrome не рисует кадры для фоновой вкладки) — это не связано с прокси; переведите вкладку вперёд (`select_page bringToFront: true`).

## Проверка

```powershell
# 1. Самодостаточный тест: поднимает изолированный headless Chrome и прокси на случайных портах
python D:\Projects\CdpProxy\tests\proxy_selftest.py

# 2. Сквозной тест с двумя одновременными chrome-devtools-mcp (прокси и Chrome уже запущены)
python D:\Projects\CdpProxy\tests\mcp_smoke.py http://127.0.0.1:9223

# 3. Проверка лаунчера
python D:\Projects\CdpProxy\tests\launcher_smoke.py 9223

# 4. Нагрузочный тест (сам поднимает изолированный Chrome: 100 вкладок, iframe/worker, 3 MCP-клиента)
python D:\Projects\CdpProxy\tests\load_test.py --tabs 100 --mcp-clients 3
```

`proxy_selftest.py` проверяет: HTTP API, отклонение чужих Host/Origin, два браузерных клиента с независимыми auto-attach сессиями, одинаковые id команд, создание новой вкладки и её auto-attach к обоим клиентам, явный attach/detach и ошибки, блокировку `Browser.close`/`Browser.crash`, page-level WS, `/json/new` и `/json/close`, дашборд и SQLite-статистику (live/stats API, фильтры, записи в `connections`/`requests`/`aggregates`, закрытие подключений), очистку сессий при отключении клиента, переподключение после перезапуска Chrome и штатную остановку.

`load_test.py` проверяет на 100 вкладках с 100 iframe и 100 worker: browser-level auto-attach создаёт сессии только для `tab`-целей (ни одного iframe/worker/page на browser-уровне), `Target.attachToTarget` идут с ограничением параллельности и интервалом, 3 одновременных `chrome-devtools-mcp` видят все 101 страницу и выполняют `evaluate_script`, изолированный Chrome остаётся жив, Crashpad-дампов нет.
