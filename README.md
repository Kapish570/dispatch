# Диспетчерська допомоги - спільний проєкт курсів «Обмін даними у Web-застосунках» і «Розподілені та паралельні обчислення»

## 1. Курс і тема

Курси: «Обмін даними у Web-застосунках» (Web) і «Розподілені та паралельні обчислення» (DPC);
Тема: C30. Диспетчерська допомоги - спільна тема;
Команда: Малюта А. В., ІТІН-23-2

## 2. Проєкт

Люди подають заявки на допомогу (доставка ліків, супровід, продукти), диспетчерська призначає вільну волонтерську
команду району. Сайт (частина Web) дає заявнику подання заявки, список своїх заявок, передачу команді й сповіщення
наживо. Гаряча лінія (частина DPC) приймає дзвінки через обмежену чергу з пулом обробників (з ЛР3 - задачі Ray).
Обидва канали ділять той самий ресурс - команди району. Головна складність - одна команда не може поїхати на дві заявки.

| Елемент | У цьому проєкті |
|---|---|
| Ролі (Web) | заявник (`user`); персонал - диспетчер (`staff`: зняти команду з чергування, позначити виконання, черга) |
| Головна операція (Web) | `POST /v1/requests` - заявка з одночасним призначенням вільної команди району; заявка одразу `assigned` |
| Операція гарячої лінії (DPC) | `POST /v1/assignment-requests` - дзвінок у чергу (202); обробник робить «зв'язок із командою» (200-900 мс) і призначає команду |
| Ресурс | команди району: `team.status` і лічильник `district_teams` (`teams_total`, `busy`) |
| Інваріант | **команда виконує одну заявку**: частковий унікальний індекс `help_request(team_id) WHERE status IN (assigned, on_way)`; `invariant_ok` у `GET /v1/district-teams/{id}` (DPC) |
| Спільне правило | функція бази `assign_team(district, kits)` - блокування рядка району, перевірка вільної команди й зміна ресурсу атомарно в транзакції каналу ([db/migrations/001_core.sql](db/migrations/001_core.sql)) |
| Точні величини | набори допомоги `kits` - цілі, видається не більше, ніж є в команди (`CHECK kits_available >= 0`) |
| Час | команда підтверджує призначення до `accept_deadline` = `created_at` + 10 хв; рівно на межі строк сплив - під час передачі команді заявка переходить іншій команді. Моменти - `timestamptz`, у JSON - RFC 3339 зі зміщенням, клієнт показує в зоні `Europe/Kyiv` |
| Зовнішня система (Web ЛР4) | симулятор «зв'язок із командою» `POST /dispatch`: 1-5 с, 10 % «не відповідає» (503) |
| Розрахунок (DPC ЛР2) | λ(t) = A·t·e^(−t/τ) на [0; 12] (A = 40 заявок/год, τ = 3 год) - кількість заявок за перші 12 год; еталон через первісну −Aτ(t+τ)e^(−t/τ) |
| Звіт (DPC ЛР4), потік (DPC ЛР5) | заявки й час виконання за районами (гарячий ключ - район із 40 % рядків); тема `team-status`, заявки в роботі за районом на кінець кожного 15-хвилинного інтервалу |
| Роль (DPC ЛР6) | диспетчер команд; захищений запис - призначення команди на завдання |
| Зміна ЛР6 (Web) | пріоритет заявок (1 - терміново); запит без пріоритету (клієнт попередньої версії) = 2 |

### Модель області (Web О1.1)

Сутності: `district` (район), `team` (команда району, `status` free/busy/off, набори `kits_available`), `district_teams`
(ресурс району для DPC), `help_request` (заявка; канал `web` або `hotline`), `app_user` (заявник або диспетчер),
`assignment_request` (дзвінок гарячої лінії в черзі DPC), `operation` (довга операція «передати команді»).

```mermaid
stateDiagram-v2
    [*] --> assigned: POST /v1/requests (сайт) - команду призначено в тій самій транзакції
    [*] --> assigned: дзвінок гарячої лінії (DPC)
    new --> assigned
    assigned --> on_way: передати команді - симулятор підтвердив (ЛР4)
    assigned --> assigned: строк підтвердження сплив - інша команда
    on_way --> done: диспетчер позначив виконання
    assigned --> done: диспетчер позначив виконання
    new --> cancelled: заявник скасував
    assigned --> cancelled: заявник скасував (команда звільняється один раз)
    done --> [*]
    cancelled --> [*]
```

Команду займають стани `assigned` і `on_way`; `done` і `cancelled` її звільняють (`release_team()`). Заявка без
вільної команди отримує 409 і не створюється. Дзвінок гарячої лінії: `queued → processing → done | rejected | failed`.

**Навчальні припущення (числові параметри).** Строк підтвердження - 10 хв; пріоритет 1-3; наборів у заявці 0-20;
тестові райони: `center` - 500 команд (навантаження), `saltivka`, `test-race`, `test-unprotected` - по 3 (гонки),
`coord`, `coord-unfenced` - по 6 (ЛР6 DPC); черга гарячої лінії - 50, 4 обробники; «зв'язок із командою» в DPC -
200-900 мс, у симуляторі Web - 1-5 с.

## 3. Архітектура

Загальна схема: дві частини не викликають одна одну, а зустрічаються в спільній базі та в Kafka.

```mermaid
flowchart LR
    site["Сайт заявника"] --> web["Web<br/>app-a, app-b"]
    hot["Гаряча лінія"] --> dpc["DPC<br/>dpc :8000"]
    web -- "assign_team()" --> pg[("PostgreSQL")]
    dpc -- "assign_team()" --> pg
    web -- "team-status" --> kafka[("Kafka")]
    kafka <-- "team-status" --> dpc
```

**Web** - сайт, події, зовнішня система, сповіщення:

```mermaid
flowchart TB
    site["Сайт<br/>client/ :8081"] -- "HTTP, Bearer" --> nginx["nginx :8080<br/>least_conn"]
    nginx --> app["app-a, app-b"]
    nginx -- "/v1/ws" --> gw["gateway-a, gateway-b<br/>WebSocket"]
    app -- "заявка + outbox<br/>в одній транзакції" --> pg[("PostgreSQL")]
    pg -- "outbox" --> pub["publisher"]
    pub --> kafka[("Kafka")]
    kafka -- "notifications" --> gw
    kafka -- "domain-events" --> worker["worker"]
    worker -- "POST /dispatch" --> sim["external-sim"]
```

**DPC** - черга, Ray, Spark, координація:

```mermaid
flowchart LR
    hot["Гаряча лінія<br/>scenarios/"] -- "HTTP, Bearer" --> dpc["dpc :8000<br/>черга + диспетчери"]
    dpc <-- "задача / ефект" --> ray["Ray<br/>head + workers"]
    dpc -- "заявка hotline" --> pg[("PostgreSQL")]
    dpc -- "POST /jobs" --> runner["spark-runner"] --> spark["Spark<br/>master + 2 workers"]
    kafka[("Kafka")] -- "team-status" --> stream["stream<br/>Structured Streaming"] -- "панель" --> pg
    etcd[("etcd")] <-- "lease, роль" --> coord["coordinator-a, coordinator-b"]
    coord -- "захищений запис" --> dpc
```

| Процес | Частина | Що робить | ЛР |
|---|---|---|---|
| `nginx` | Web | Балансування між `app-a`/`app-b` і шлюзами WebSocket | Web ЛР1, ЛР5 |
| `app-a`, `app-b` | Web | HTTP API сайту, стан лише в базі | Web ЛР1-3, ЛР6 |
| `publisher` | Web | Читає `outbox` і публікує події в Kafka | Web ЛР4 |
| `worker` | Web | Обробляє події, викликає `external-sim` | Web ЛР4 |
| `gateway-a`, `gateway-b` | Web | Доставляють сповіщення через WebSocket | Web ЛР5 |
| `dpc` | DPC | Черга дзвінків, диспетчери, розрахунок, звіти, панель | DPC ЛР1-5 |
| `ray-head`, `ray-worker` | DPC | Розподілене виконання задач | DPC ЛР3 |
| `spark-*`, `stream` | DPC | Пакетний звіт і потокова панель | DPC ЛР4-5 |
| `coordinator-a`, `coordinator-b` | DPC | Вибір активного виконавця через etcd | DPC ЛР6 |
| `postgres`, `kafka`, `etcd` | спільне | База, брокер подій, координація | - |

Усі процеси Web і DPC запускаються з одного образу `server/` (пакет `dispatch`, шари `api → services → repositories → domain/infra`);
Spark - з образу `spark/`.

Технології: Docker Compose; nginx 1.31; Python 3.14 + FastAPI + psycopg 3 (async); PostgreSQL 17 (одна база, версійні
SQL-міграції); Kafka 4.3 (KRaft); Ray 2.59; PySpark 4.2; etcd 3.7.

**Шлях головної операції (сайт).** Браузер → nginx → `app-a` або `app-b` (стан лише в базі) → одна транзакція: ключ
ідемпотентності, `SELECT assign_team(...)` блокує рядок району й займає вільну команду, `INSERT help_request`, події
в `outbox`, сповіщення в стрічку; `COMMIT` → лише тепер `201 Created` + `Location`. Відмови: 404 (району немає),
409 (немає вільної команди), 422 (неправильні дані), 400 (пошкоджений JSON або немає `Idempotency-Key`).

**Шлях дзвінка гарячої лінії.** `POST /v1/assignment-requests` → `put_nowait` у чергу (повна - одразу 429 + `Retry-After`)
→ `202`; диспетчер подає задачу Ray (не більше `IN_FLIGHT_LIMIT`), задача робить повільний виклик і передає ефект
приймачу `/internal/effects`; приймач в одній транзакції: захист від повтору за `request_id`, та сама `assign_team()`,
заявка `hotline`, рішення.

**Шлях сповіщення.** Транзакція ефекту пише сповіщення в стрічку й подію в `outbox` → publisher → тема `notifications`
→ кожен шлюз (власна група споживачів) → з'єднання цього користувача. Пропущене клієнт дочитує з `GET /v1/me/notifications`.

### Спільний проєкт

| Питання | Рішення |
|---|---|
| Хто змінює стан | Заявки сайту (`channel = web`) створює й змінює лише Web; дзвінки гарячої лінії (`assignment_request`, заявки `channel = hotline`) - лише DPC. Ресурс (команди району) змінюють обидві частини, але **тільки** через спільну функцію `assign_team()` у своїй транзакції - однакове правило, перевірене атомарно в базі |
| Як інша частина дізнається | Через спільну базу: DPC бачить заявки сайту в тому самому районі (`GET /v1/district-teams/{id}` → `active_assignments`). Статуси команд обидві частини публікують у тему `team-status`, а потокова задача DPC рахує з неї панель |
| Спільні ідентифікатори й ключі повтору | `request_id`, `team_id`, район (картка DPC, розд. 6). Ключ ефекту гарячої лінії - `request_id` (`assignment_effect` PK); ключ ідемпотентності сайту - `Idempotency-Key`; ключ постачальника - id операції |
| Контракти | Web: [openapi/web.yaml](openapi/web.yaml); DPC: [openapi/dpc.yaml](openapi/dpc.yaml); спільна схема: [db/migrations/](db/migrations/) |
| Недоступність | Частини не викликають одна одну синхронно: якщо DPC недоступний, сайт працює, і навпаки |
| Наскрізний приклад | 6 одночасних звернень у район `test-race` (3 команди): 3 із сайту, 3 з гарячої лінії → зайнято рівно 3 команди, `invariant_ok=true` ([results/joint.txt](results/joint.txt), сценарій - [checks.yaml](checks.yaml) `scenario`) |

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| `compose.yaml`, `.env.example` | спільний запуск усіх сервісів обох курсів; параметри з типовими значеннями |
| `db/migrations/` | **спільна** схема й демодані: `001_core` (таблиці, `assign_team()`), `002_dpc_queue`, `003_idempotency`, `004_seed`, `005_auth`, `006_async_operations` (outbox, операції, стрічка, `release_team()`), `007_dpc_effects`, `008_dpc_panel_coordination`, `009_priority_expand`, `010_priority_contract` |
| `db/migrate.sh`, `db/reset_test.sql` | застосування міграцій (з каркаса); скидання тестових районів перед дослідами |
| `server/dispatch/api/` | шар HTTP: маршрути Web (`web_requests`, `web_auth`) і DPC (`dpc_assignments`, `dpc_compute`, `dpc_analytics`, `dpc_coordination`), помилки → Problem Details |
| `server/dispatch/services/` | сценарії й транзакції: `help_requests`, `idempotency`, `auth` (**Web ЛР1-ЛР3**); `outbox_publisher`, `dispatch_worker`, `notify` (**Web ЛР4**); `gateway_hub`, `feed` (**Web ЛР5**); `assignment_queue` (**DPC ЛР1**), `compute` (**DPC ЛР2**), `ray_tasks`, `effects` (**DPC ЛР3**), `reports` (**DPC ЛР4**), `panel` (**DPC ЛР5**), `coordination` (**DPC ЛР6**) |
| `server/dispatch/repositories/` | уся робота з SQL |
| `server/dispatch/domain/` | чисті правила без вводу-виводу: `time_rules`, `cursor`, `integral`, `passwords`, `tokens`, `errors` |
| `server/dispatch/infra/` | налаштування, пул БД, журнал JSON, метрики, Kafka, etcd, керовані відмови, коректне завершення |
| `server/dispatch/*_main.py` | точки входу процесів: `web_main` (app-a/b), `publisher_main`, `worker_main`, `gateway_main`, `dpc_main`, `coordinator_main` |
| `server/tests/` | 21 модульний тест; перевірки розробника без брокера (`*_without_broker.py`) |
| `openapi/` | контракти Web і DPC (ролі `x-course` для засобу check), лінтер - `redocly.yaml` |
| `client/` | сайт заявника (`index.html`, `api.js`) і тести Node (`retry.test.mjs`, `feed.test.mjs`) |
| `spark/` | образ Spark і `runner.py` (каркас DPC); `jobs/report.py` (**DPC ЛР4**), `jobs/stream.py` (**DPC ЛР5**) |
| `deploy/` | `nginx.conf`, `kafka-topics.sh` |
| `scenarios/` | досліди: сценарії для `tools/workload` (`web_*.py`, `dpc_*.py`, `joint_flow.py`, `compat_v1.py`), скрипти `dpc_lab1-6.sh`, `web_faults.sh`, `lab6_priority.sh`, `run_all.sh` |
| `tools/` | засоби каркасів: `workload/`, `load.py`, `bench_table.py`, `spark_stages.py`, `jsonl_to_kafka.py`, `generator/` (+ специфікації C30), `external-sim/`, `rolling-update.sh`, `evil-origin/` |
| `results/` | результати дослідів |
| `checks.yaml` | налаштування засобу check для обох курсів і наскрізний сценарій |

## 5. Збирання й запуск

**Середовище:** Docker Desktop (Engine 27+, Compose v2), 10-12 ГБ пам'яті для Docker, 4+ ядра; для дослідів -
[uv](https://docs.astral.sh/uv/) (сам завантажує Python 3.14) і Node.js 22; скрипти `scenarios/*.sh` запускаються в
`sh` (на Windows - Git Bash), `psql` викликається в контейнері postgres.

**Усі команди - з кореня репозиторію.** Секретів у репозиторії немає; `.env` створюється з прикладу.

```bash
cp .env.example .env
```

```bash
uv run tools/generator/generate_history.py tools/generator/history.c30.json --out data --extend tools/generator/columns_c30.py
```

```bash
docker compose up -d --build
```

Перша команда створює налаштування, друга - дані звіту Spark (200 000 рядків, seed 30, ~4 МБ у `data/`), третя збирає
образи й запускає всі сервіси; міграції застосовує сервіс `migrate`. Перевірка: `curl -i http://localhost:8080/ready`,
`curl -i http://localhost:8000/health`. Скидання бази до демоданих: `docker compose down -v`, потім знову `up`.

**Клієнт** (окремий термінал): сайт заявника - http://localhost:8081.

```bash
python -m http.server 8081 --bind 127.0.0.1 --directory client
```

**Облікові записи демоданих.** Заявники `applicant1` / `applicant1-pass`, `applicant2` / `applicant2-pass`, диспетчер
`dispatcher` / `dispatcher-pass`. Токен DPC - `dev-token`.

| Що | Адреса |
|---|---|
| API Web через nginx; `app-a`, `app-b` напряму | http://localhost:8080; :8001, :8002 |
| шлюзи WebSocket напряму | ws://localhost:8011, ws://localhost:8012 |
| API DPC | http://localhost:8000 |
| симулятор «зв'язок із командою» | http://localhost:8090 |
| панель Ray; Spark master, задача, потік, історія | :8265; :8280, :4040, :4041, :18080 |
| PostgreSQL (`app`/`app`, база `app`); Kafka з хоста; etcd | localhost:5432; localhost:9094; localhost:2379 |

Параметри (типові значення - у `.env.example`): `PRIORITY_ENABLED=on` (прапорець ЛР6 Web), `MIGRATE_TO=` (наприклад
`009` - лише розширення схеми), `SIM_DELAY_MS=1000-5000`, `SIM_ERROR_SHARE=0.1`; DPC - `QUEUE_CAPACITY=50`, `WORKERS=4`,
`RESOURCE_MODE=locked|unprotected` (лише `EXECUTION=local`), `EXECUTION=ray|local`, `IN_FLIGHT_LIMIT=8`,
`WATERMARK_MINUTES=10`, `LEASE_TTL_S=5`, `FENCING=on|off`. Зміна режиму: `EXECUTION=local RESOURCE_MODE=unprotected docker compose up -d dpc`.

**Частина без іншої.** Лише Web: `docker compose up -d --build nginx publisher worker external-sim`. Лише DPC:
`docker compose up -d --build dpc ray-worker spark-runner spark-worker-1 spark-worker-2 stream coordinator-a coordinator-b`.

**Перевірки й досліди:**

```bash
cd server && uv run python -m unittest discover -s tests && cd ..
npx @redocly/cli lint openapi/web.yaml openapi/dpc.yaml
export API_TOKEN=dev-token
sh scenarios/run_all.sh          # усі сценарії; або run_all.sh web | dpc
```

## 6. Лабораторні роботи

### Web ЛР1. Контракт, модель і перша операція

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О1.1 Ядро. Модель області | розд. 2 «Модель області»: сутності, діаграма станів, інваріант, числові припущення | цей README |
| О1.2 Ядро. Схема БД | [db/migrations/001_core.sql](db/migrations/001_core.sql): PK, FK, `NOT NULL`, `CHECK` (стани, канал, `kits`, `busy ≥ 0`, `assigned ⇒ team_id`), `UNIQUE` (`login`, частковий індекс інваріанта); моменти - `timestamptz`, зона району - окреме поле `tz` | міграції застосовує `migrate` |
| О1.3 Ядро. Контракт API | [openapi/web.yaml](openapi/web.yaml): службові маршрути, `x-course: main, list, object, update, cancel, staff-action, long-operation`, приклади `normal`/`scarce`/`missing`/`forbidden`, Problem Details | `npx @redocly/cli lint` → valid, 0 помилок |
| О1.4 Ядро. Головна операція | `create` у [services/help_requests.py](server/dispatch/services/help_requests.py): `assign_team()` + `INSERT` в одній транзакції, 201 + `Location` після фіксації; 400/404/409/422; id - рядки | `scenarios/web_flow.py`: 6/6 - 201 + Location, ETag; відсутня заявка 404; неправильний `kind` 422; без ключа 400 |
| О1.5 Список із курсором | `list_page`: лише власні, `ORDER BY created_at DESC, id DESC`, `limit` 1-50, непрозорий `next_cursor` ([domain/cursor.py](server/dispatch/domain/cursor.py)); пошкоджений курсор 400 | `web_flow.py`: сторінки не перетинаються; модульні тести курсора |
| О1.6 Система, `/health`, журнал | одна команда запускає nginx, app-a, app-b, postgres; `/health` без бази; [infra/middleware.py](server/dispatch/infra/middleware.py): `X-Request-ID`, рядок JSON на запит (`time, instance, route, status, duration_ms`), без паролів і токенів | `docker compose logs app-a` |
| О1.7 Ядро. Клієнт | [client/index.html](client/index.html): заявка, результат, Problem Details, «Мої заявки» читає всі сторінки; невідомі поля ігноруються | у браузері |
| Д1.1 Правило за часом | [domain/time_rules.py](server/dispatch/domain/time_rules.py) - чиста функція, поточний час параметром; застосовується в `_reassign_if_expired` | модульні тести; [results/web-lab1-3.txt](results/web-lab1-3.txt): прострочене призначення `saltivka-t1` → `saltivka-t2` |

### Web ЛР2. Конкуренція та повторення запитів

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О2.1 Ядро. Інваріант за одночасних запитів | `assign_team()` блокує рядок району (`SELECT … FOR UPDATE`) і в тій самій транзакції перевіряє й займає команду; частковий унікальний індекс - другий рубіж. Блокування обрано, бо воно однаково серіалізує обидва екземпляри й обидві частини проєкту без повтору транзакції | `scenarios/web_race.py`: 10 заявок на 3 команди через app-a і app-b - 3 × 201, 7 × 409, команд із кількома заявками 0 |
| О2.2 Ядро. Механізм ідемпотентності | [services/idempotency.py](server/dispatch/services/idempotency.py), таблиця `idempotency_key`: користувач, операція, ключ, відбиток (SHA-256 канонічного JSON), стан, відповідь, строк 24 год - `INSERT … ON CONFLICT` у тій самій транзакції; без ключа 400, інше тіло 422, обробляється 409 + `Retry-After`; прибирання порціями `SKIP LOCKED` | `web_idempotency.py` 3/3: повтор через інший екземпляр - та сама заявка, `Idempotent-Replayed: true`; інше тіло 422; без ключа 400 |
| О2.3 Повтор після втраченої відповіді | `fault("after_commit_before_response")` одразу після COMMIT | спроба 1 - 502 (`fault.hit` у журналі), спроба 2 з тим самим ключем - 201, та сама заявка |
| О2.4 Повторні спроби в клієнті | `callWithRetry` у [client/api.js](client/api.js): один ключ на всі спроби, exponential backoff + jitter, не менше `Retry-After`, ≤ 5 спроб і ≤ 15 с, «Результат невідомий» | `client/tests/retry.test.mjs`: сервер недоступний - 4 спроби, далі «Результат невідомий» |
| Д2.4 Умовна зміна | `PATCH /v1/requests/{id}` з `If-Match`: перевірка версії й запис - один `UPDATE … WHERE version = %s` | `web_flow.py`: без заголовка 428, застаріла 412, поточна 200 + новий ETag |
| Д2.5 Повторне скасування | `cancel`: рядок блокується, `release_team()` лише при переході до `cancelled` | `web_flow.py`: повтор - той самий стан, команда звільнена один раз |

### Web ЛР3. Вхід і доступ

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О3.1 Ядро. Вхід | [services/auth.py](server/dispatch/services/auth.py): `POST /v1/auth/login`, `/logout`, `GET /v1/me`; непрозорий токен, у базі - SHA-256 (`user_session`), строк 8 год, вихід знищує сесію; `X-User-Id` не приймається | `web_flow.py`: без токена 401; вхід через app-a діє на app-b; після виходу 401 |
| О3.2 Ядро. Доступ і функції персоналу | власник - у самому SQL-запиті; чужа й відсутня - однаковий 404; зміна полів власника, стану, версії - 422; `POST /v1/teams/{id}/off` - лише `staff`, іншим 403 | `web_flow.py`: чужа 404, `{"status":"done"}` 422, заявник 403 |
| О3.3 Захист браузерних запитів | CORS лише `CLIENT_ORIGIN`, без `*`, OPTIONS; токен у `sessionStorage` (не cookie) - запит стороннього сайту не несе облікових даних | preflight зі стороннього Origin - без `Access-Control-Allow-Origin`; сторінка `tools/evil-origin` |
| О3.4 Сценарії в клієнті | вхід, вихід, кнопки «чужа заявка» (404) і «функція персоналу» (403) | у браузері |

### Web ЛР4. Довгі операції, події й зовнішня система

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О4.1 Ядро. Асинхронна операція | `POST /v1/requests/{id}/dispatches` → 202 + `Location: /v1/operations/{op}` + `Retry-After`; повтор ключа - та сама операція; стан лише власнику | `scenarios/web_dispatch.py` |
| О4.2 Ядро. Outbox і публікатор | подія в `outbox` у транзакції зміни; [services/outbox_publisher.py](server/dispatch/services/outbox_publisher.py): порції `FOR UPDATE SKIP LOCKED`, позначка після `acks=all`, стабільний id, ключ - id сутності | `server/tests/flow_without_broker.py` |
| О4.3 Ядро. Обробник | [services/dispatch_worker.py](server/dispatch/services/dispatch_worker.py): симулятор із ключем = id операції й тайм-аутом; стан операції, заявки, позначка «обробник - подія», сповіщення - одна транзакція; зсув - після фіксації; успіх / відхилення / 503 з повтором | операція `succeeded`, ефектів за ключем 1 ([results/web-lab4-5-no-broker.txt](results/web-lab4-5-no-broker.txt)) |
| О4.4 Відновлення після відмов | `publisher_before_send`, `after_external_before_commit` | `scenarios/web_faults.sh`; без брокера: 5 подій лишились неопублікованими, після перезапуску ті самі id; після повтору ефектів 1, сповіщень 1 |
| О4.5 Клієнт операції | `runOperation` у [client/api.js](client/api.js): опитування з дотриманням `Retry-After` | у браузері |

### Web ЛР5. Сповіщення через WebSocket

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О5.1 Ядро. Авторизоване підключення | `POST /v1/ws-tickets` - квиток 30 с; [gateway_main.py](server/dispatch/gateway_main.py) перевіряє Origin і квиток до прийняття (інакше 403); вихід - подія `session.closed`, з'єднання сесії закриваються кодом 1008 | сторонній Origin і повторний квиток - відмова; `tests/test_gateway_hub.py` |
| О5.2 Ядро. Два шлюзи | `gateway-a`, `gateway-b` за nginx; кожен - власна група теми `notifications`, надсилає лише з'єднанням потрібного користувача | `scenarios/ws_two_gateways.py`; `test_gateway_hub.py`: два з'єднання одного користувача отримали позицію 7, чуже - нічого |
| О5.3 Стрічка й відновлення | `GET /v1/me/notifications?after=`, `/head`; позиції видає лічильник користувача під блокуванням його рядка | `client/tests/feed.test.mjs`: сповіщення між підпискою й читанням межі + повторна доставка → 1, 2, 3, 4 без пропусків і дублів |
| О5.4 Клієнт сповіщень | `NotificationFeed` у [client/api.js](client/api.js): підписка → буфер → межа → історія → буфер; перепідключення з дочитуванням | у браузері |

### Web ЛР6. Зміна системи та поступове оновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О6.1 Ядро. Зміна й повернення | `009` - колонка `priority` без NOT NULL; заповнення порціями `python -m dispatch.tools.backfill_priority`; прапорець `PRIORITY_ENABLED`; `010` - `NOT NULL DEFAULT 2` лише після заповнення | `scenarios/lab6_priority.sh` ([results/web-lab6-priority.txt](results/web-lab6-priority.txt)): 010 до заповнення відхилено; NULL після заповнення 0; повернення після 010 працює |
| О6.2 Сумісність | збережені запити клієнта v1 [scenarios/compat/client-v1.json](scenarios/compat/client-v1.json) (формат check --replay) | `compat_v1.py`: 5/5 кроків, `priority` за замовчуванням 2 |
| О6.3 Ядро. Коректне завершення | [infra/lifecycle.py](server/dispatch/infra/lifecycle.py): SIGTERM → `/ready` 503 → дочікування розпочатих запитів; worker доробляє повідомлення; шлюз закриває з'єднання 1012 | журнал `process.draining` |
| О6.4 Поступове оновлення | `tools/rolling-update.sh` (каркас) + навантаження `scenarios/web_load.py`, правило підрахунку - `error_rate.py` | [results/web-lab6-rolling.txt](results/web-lab6-rolling.txt): 1791 операція, технічних помилок 0 (0,00 % ≤ 0,5 %) |

### DPC ЛР1. Сервіс із чергою та модель виконання

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О1.1 Ядро. Приймання запитів | [services/assignment_queue.py](server/dispatch/services/assignment_queue.py): 202 + `Location`; стани `queued → processing → done \| rejected \| failed`; `GET /v1/assignment-requests/{id}`, `GET /v1/district-teams/{id}` | `scenarios/dpc_hotline.py` |
| О1.2 Ядро. Обмежена черга | `asyncio.PriorityQueue(maxsize=QUEUE_CAPACITY)`; обробник чекає в `await queue.get()`; `put_nowait`, повна - одразу 429 + `Retry-After` | 3000 запитів, 20 клієнтів: 79 × 202, 2921 × 429; p95 `/health` = 29 мс |
| О1.3 Ядро. Пул обробників | рівно `WORKERS` задач; повільний виклик 200-900 мс - `await`, приймання не блокується | `/metrics`: `workers=4`, `processing=4` |
| О1.4 Ядро. Захист ресурсу | `locked`: перевірка й зміна в одній транзакції з блокуванням, повільний виклик поза нею; `unprotected` - окреме читання й запис (лише `test-unprotected`) | 10 дзвінків на 3 команди: `locked` - 3 призначення, `invariant_ok=true`; `unprotected` - одна команда на двох заявках, `invariant_ok=false` |
| О1.5 Час і метрики | [domain/timing.py](server/dispatch/domain/timing.py): монотонний годинник; `/metrics`: `queue_length`, `in_flight`, `processing`, `rejected`, p50/p95/p99 повного виконання | повний час p50 3,3 с, p95 7,5 с |
| Д1.4 Завершення роботи | SIGTERM: нові запити 503, прийняті обробляються (`drain`) | `docker compose stop dpc` з повною чергою |

### DPC ЛР2. Паралельний чисельний розрахунок

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О2.1 Ядро. Паралельне інтегрування | [services/compute.py](server/dispatch/services/compute.py), [domain/integral.py](server/dispatch/domain/integral.py): поділ без перекриття, пул процесів, локальні суми, об'єднання в порядку частин; послідовна частина - `pool_start_s`, `combine_s` | 1, 2, 4 процеси - у допуску 1e-6 |
| О2.2 Дослідження точності | похибка для n і 2n трьох методів | прямокутники й трапеції - відношення 4,0; Сімпсон - 16 |
| О2.3 Ядро. Прискорення | `scenarios/speedup.sh` → `tools/bench_table.py`; профіль частин (`parts_profile`) | S₂ = 1,99, S₄ = 1,68 (2 ядра); гіпотеза «межа - кількість ядер» підтверджена (розд. 7) |
| О2.4 Ядро. Спільна сума | `mode`: `none` / `lock` / `local` | `none` - похибка 1,2·10²; `lock` - 7·10⁻¹¹ за 4,3 с; `local` - 7·10⁻¹¹ за 0,23 с |

### DPC ЛР3. Розподілена обробка в Ray і відновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О3.1 Ядро. Задачі Ray | [services/ray_tasks.py](server/dispatch/services/ray_tasks.py): `max_retries=3, retry_exceptions=False`; задача робить повільний виклик і передає ефект приймачу, ресурс не змінює; ключ ефекту - `request_id` | `scenarios/dpc_lab3.sh` |
| О3.2 Межа незавершених задач | `IN_FLIGHT_LIMIT` диспетчерів, кожен тримає одну задачу й обробляє її щойно готова; решта - у черзі ЛР1 | 200 дзвінків, 50 клієнтів: `in_flight` ≤ 8 |
| О3.3 Ядро. Атомарне приймання ефекту | [services/effects.py](server/dispatch/services/effects.py), таблиця `assignment_effect` (PK `request_id`): захист від повтору, `assign_team()`, заявка й рішення - одна транзакція | повторна доставка - збережене рішення, `attempts` + 1 |
| О3.4 Ядро. Відмова після запису ефекту | `fault("after_effect_before_ack")` у задачі | `attempts = 2`, на кожну команду одна заявка, `invariant_ok=true` ([results/dpc-lab3.txt](results/dpc-lab3.txt)) |

### DPC ЛР4. Пакетний звіт у Spark

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О4.1 Дані | генератор каркаса + [tools/generator/history.c30.json](tools/generator/history.c30.json), `columns_c30.py` | 200 000 рядків, 20 районів, seed 30, ~3,8 МБ; частка гарячого району 0,399 |
| О4.2 Ядро. Звіт через API | [spark/jobs/report.py](spark/jobs/report.py) (з'єднання й групування DataFrame) через spark-runner; `POST /v1/reports/main/refresh`, `GET /v1/reports/main`; атомарна заміна вказівника | `scenarios/dpc_lab4.sh` |
| О4.3 Ядро. Незалежний еталон | [services/reports.py](server/dispatch/services/reports.py) `compute_reference` (pyarrow, без Spark); порівняння за ключами, лічильники й суми точно, середнє = сума / кількість, допуск 1e-9 | звіт = еталон (20 районів) |
| О4.4 План і перекіс | `_plan.txt` кожного запуску; без розсилання довідника: без AQE, з AQE, соління 8 | без AQE: max/med записів 86030/12696; соління: 44168/24410 (розд. 7) |

### DPC ЛР5. Потокова обробка, запізнення й відновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О5.1 Дублікати | `dropDuplicatesWithinWatermark(event_id)`; набори генератора каркаса (`events.c30.json`, `events_c30.py`) | 5 % дублів - результат як для `normal` |
| О5.2 Ядро. Агрегування за часом події | [spark/jobs/stream.py](spark/jobs/stream.py): вікно 15 хв `[початок, кінець)`, accepted +1 / done −1, стан на межу - накопичена сума; `GET /v1/panel` - лише фіналізовані межі; межу для останніх меж просуває подія `tick` | `scenarios/dpc_lab5.sh` |
| О5.3 Вплив запізнення | `WATERMARK_MINUTES` 2 і 15 на тому самому `late.jsonl`, одна партиція | 2 хв: відкинуто 185 (3,85 %); 15 хв: 0, межі пізніше |
| О5.4 Ядро. Відновлення | контрольна точка; upsert за (район, межа) у `foreachBatch` | `kill -9` після 3 мікропакетів, перезапуск - результат = без відмови, один запис на межу |
| О5.5 Ядро. Порівняння з пакетним | `GET /v1/panel/batch` - інший алгоритм: останній статус до межі | 24 межі збігаються ([results/dpc-lab5.txt](results/dpc-lab5.txt)) |

### DPC ЛР6. Координація виконавців

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О6.1 Ядро. Роль через оренду | [coordinator_main.py](server/dispatch/coordinator_main.py): оренда etcd TTL 5 с, продовження кожні TTL/3, ключ ролі - транзакцією «якщо немає»; `GET /v1/coordinator` | перехід ролі 4,6 с |
| О6.2 Ядро. Перевірка покоління | покоління = `create_revision` ключа ролі; [services/coordination.py](server/dispatch/services/coordination.py): реєстрація й перевірка покоління в транзакції запису разом з історією | запис старого покоління - 409 |
| О6.3 Пауза й історія | пауза власника довше TTL; `GET /v1/history`, `/v1/history/check`; той самий сценарій із `FENCING=off` | з перевіркою `ok=true`; без - команда на двох завданнях, `ok=false` ([results/dpc-lab6.txt](results/dpc-lab6.txt)) |

## 7. Досліди

Умови: [results/](results/) отримано на стенді розробки (2 vCPU, PostgreSQL 16, nginx, Ray і Spark `local[2]`, ті самі
процеси без Docker); доставку Kafka там відтворено в процесі (`server/tests/*_without_broker.py`), потік - файловим
джерелом із тим самим порядком доставки. У Docker Compose ті самі досліди запускає `sh scenarios/run_all.sh`.

| Дослід | Режим і команда | Що видно / посилання на результат |
|---|---|---|
| Перевірка Web ЛР1-ЛР3 | `tools/workload/run.py scenarios/web_flow.py --base web=http://localhost:8080 --runs 6` | 6/6, 92 запити - [results/web-lab1-3.txt](results/web-lab1-3.txt) |
| 10 заявок на 3 команди (Web О2.1) | `web_race.py --base a=…:8001 --base b=…:8002 --runs 10 --concurrency 10` | 3 × 201, 7 × 409, дублів команд 0 |
| Втрачена відповідь (Web О2.3, О2.4) | `docker compose exec app-a touch /faults/after_commit_before_response`; `node client/tests/retry.test.mjs` | 502 → 201 з тим самим ключем, заявка одна |
| Відмови ЛР4 (Web О4.4) | `sh scenarios/web_faults.sh` | події з тими самими id після перезапуску; ефектів 1, сповіщень 1 - [results/web-lab4-5-no-broker.txt](results/web-lab4-5-no-broker.txt) |
| Пріоритет (Web О6.1) | `MIGRATE_TO=009 PRIORITY_ENABLED=off docker compose up -d`; `sh scenarios/lab6_priority.sh` | [results/web-lab6-priority.txt](results/web-lab6-priority.txt) |
| Поступове оновлення (Web О6.4) | `web_load.py --duration 40 --rate 15`; паралельно `sh tools/rolling-update.sh app-a app-b` | 1791 операція, 0 технічних помилок - [results/web-lab6-rolling.txt](results/web-lab6-rolling.txt) |
| Два канали на один район (спільний) | `joint_flow.py --set district=test-race --runs 6 --concurrency 6` | зайнято рівно 3 команди, `invariant_ok=true` - [results/joint.txt](results/joint.txt) |
| Черга й гонка (DPC ЛР1) | `sh scenarios/dpc_lab1.sh`; без захисту - `EXECUTION=local RESOURCE_MODE=unprotected docker compose up -d dpc` | [results/dpc-lab1.txt](results/dpc-lab1.txt), [dpc-lab1-unprotected.txt](results/dpc-lab1-unprotected.txt) |
| Точність, спільна сума, прискорення (DPC ЛР2) | `sh scenarios/dpc_lab2.sh` | [results/dpc-lab2.txt](results/dpc-lab2.txt) |
| Відмова виконавця Ray, межа задач (DPC ЛР3) | `sh scenarios/dpc_lab3.sh` | [results/dpc-lab3.txt](results/dpc-lab3.txt) |
| Звіт, план і перекіс (DPC ЛР4) | `sh scenarios/dpc_lab4.sh`; `python3 tools/spark_stages.py http://localhost:18080 --app <id>` | [results/dpc-lab4.txt](results/dpc-lab4.txt) |
| Потік: дублі, відновлення, запізнення (DPC ЛР5) | `sh scenarios/dpc_lab5.sh` | [results/dpc-lab5.txt](results/dpc-lab5.txt) |
| Перехід ролі й пауза власника (DPC ЛР6) | `sh scenarios/dpc_lab6.sh` | [results/dpc-lab6.txt](results/dpc-lab6.txt) |

Скидання тестових районів перед гонками: `docker compose exec -T postgres psql -U app -d app < db/reset_test.sql`.

#### Прискорення й гіпотеза (DPC О2.3)

| Поле | Зміст |
|---|---|
| Умови | n = 2·10⁷, середні прямокутники, по 3 виміри для p = 1, 2, 4; стенд - 2 фізичні ядра; час - поле `wall_s` відповіді (запуск пулу + розрахунок + об'єднання) |
| Вимірювання | T₁ = 3,44 с, T₂ = 1,73 с, T₄ = 2,05 с (медіани); S₂ = 1,99, S₄ = 1,68, E₄ = 0,42. Запуск пулу - 0,02-0,04 с |
| Профіль | p = 4: кожна частина cpu ≈ 0,86 с при wall ≈ 1,80 с - процес отримує половину ядра |
| Гіпотеза й зміна | прискорення обмежене кількістю ядер; змінено один параметр - пул 2 процеси при тих самих 4 частинах і точності: 2,26 / 1,96 / 2,39 с - той самий час. Гіпотезу підтверджено |

#### Перекіс даних (DPC О4.4)

| Поле | Зміст |
|---|---|
| Прогноз | без розсилання довідника гарячий район (40 %, ~80 тис. рядків) потрапить в одну частину з'єднання |
| Вимірювання | a) без AQE: стадія з'єднання max/med записів 86030/12696, тривалість 1024/118 мс - перекіс; b) AQE: малі частини об'єднано в одну задачу (200020 записів), поділ перекошених частин не спрацював - частини < 256 МБ; c) соління 8: 44168/24410. Звіт = еталон в усіх варіантах |
| Висновок | для малого довідника розсилання прибирає перетасування з'єднання; соління зменшує нерівномірність без зміни результату; AQE skew join потребує великих частин |

#### Запізнення (DPC О5.3)

| Поле | Зміст |
|---|---|
| Умови | `late.jsonl`: 4800 подій, 10 % затримано на 1-10 хв у порядку доставки; 48 мікропакетів; одна партиція |
| Прогноз | з 2 хв частина затриманих подій прийде після фіналізації свого вікна; з 15 хв враховано все, але пізніше |
| Вимірювання | 2 хв: враховано 4615, відкинуто 185 (3,85 %), перші межі - у 7-му мікропакеті; 15 хв: відкинуто 0, перші межі - у 13-му |
| Пояснення | межа часу подій оновлюється між мікропакетами (максимальний час події мінус затримка), тож подія поблизу межі ще враховується, поки її вікно не фіналізоване |

## 8. Межі гарантій і керовані відмови

Відмову вмикає файл `/faults/<місце>` (`FAULTS=on`): процес забирає прапорець видаленням (з кількох процесів гине один),
пише `fault.hit` і аварійно завершується; Docker перезапускає його (`restart: unless-stopped`).

| Місце | Увімкнення | Що доводить |
|---|---|---|
| `after_commit_before_response` | `docker compose exec app-a touch /faults/after_commit_before_response` | повтор із тим самим ключем повертає збережену відповідь |
| `publisher_before_send` | `docker compose exec publisher touch /faults/publisher_before_send` | події лишаються в outbox і публікуються після перезапуску з тими самими id |
| `after_external_before_commit` | `docker compose exec worker touch /faults/after_external_before_commit` | повтор із ключем постачальника не створює другого ефекту й сповіщення |
| `after_effect_before_ack` | `docker compose exec ray-head touch /faults/after_effect_before_ack` | повтор задачі Ray не змінює ресурс удруге |
| пауза координатора | `docker compose pause coordinator-a; sleep 9; docker compose unpause coordinator-a` | ресурс відхиляє записи старого покоління |

- **Доставка подій - щонайменше раз**; дублі відкидає пара «обробник - подія», сповіщення мають стабільний `event_id`.
  Не охоплено: втрату бази й розділення мережі.
- **Ідемпотентність** діє, поки існує рядок ключа (24 год).
- **Пріоритет (Web О6.1)**: незворотного кроку немає - 010 нічого не видаляє, `DEFAULT 2` лишає попередню версію
  робочою; повернення можливе з будь-якого кроку.
- **Черга DPC** живе в пам'яті процесу: після аварії `dpc` дзвінки `queued` лишаються незавершеними (О1.1 цього не вимагає).
- **Fencing** захищає записи, що проходять через ресурс; відмову цілого вузла (Д6.4) не перевірено.
- **Стенд** має 2 ядра, тому прискорення обмежене двома ядрами; на 4 ядрах вимірювання повторюються тією самою командою.

## 9. Внесок учасників

| Учасник | Реалізовані пункти й виконані досліди |
|---|---|
| Малюта А. В. | Web ЛР1-ЛР6, DPC ЛР1-ЛР6, спільний сценарій, усі досліди розд. 7 |

### Використані бібліотеки

Точні версії: `server/uv.lock`, `spark/requirements.txt`.

| Бібліотека | Для чого використана | Місце застосування |
|---|---|---|
| FastAPI, Pydantic, uvicorn | маршрути, перевірка тіл (`extra="forbid"` → 422), ASGI-сервер | `server/dispatch/api/`, `*_main.py` |
| psycopg 3 (async) + psycopg_pool | транзакції, виклик `assign_team()` | `server/dispatch/repositories/` |
| PostgreSQL 17 | спільний ресурс, обмеження, функції правила | `db/migrations/` |
| nginx | балансування `least_conn` app-a/app-b і шлюзів | `deploy/nginx.conf` |
| aiokafka, Kafka 4.3 | публікатор, обробник, шлюзи | `infra/broker.py` (каркас Web) |
| httpx | виклик симулятора, доставка ефекту з задачі Ray, spark-runner | `dispatch_worker.py`, `ray_tasks.py`, `reports.py` |
| `asyncio`, `concurrent.futures` | обмежена черга й пул обробників; пул процесів розрахунку | `assignment_queue.py`, `compute.py` |
| Ray 2.59 | задачі з повтором після відмови виконавця | `ray_tasks.py` |
| PySpark 4.2, pyarrow | звіт і потокова задача; еталон без Spark | `spark/jobs/`, `services/reports.py` |
| etcd 3.7 (JSON-шлюз) | оренда й ключ ролі | `infra/etcd.py` (каркас DPC), `coordinator_main.py` |
| Redocly CLI | лінтер контрактів | `npx @redocly/cli lint` |
| Каркаси курсів | засоби дослідів, генератори, симулятор, spark-runner, міграції, rolling update | `tools/`, `spark/runner.py`, `db/migrate.sh` |
