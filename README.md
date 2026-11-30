# C30 «Диспетчерська допомоги»

## 1. Курс і тема

Спільний проєкт двох курсів: «Обмін даними у Web-застосунках» (Web) і «Розподілені та паралельні обчислення» (DPC).
Тема C30 «Диспетчерська допомоги». Виконано ЛР1–ЛР6 обох курсів: ядро й вибрані пункти (розділ 6).

Склад команди: Малюта А. В., ІТІН-23-2.

## 2. Проєкт

Люди подають заявки на допомогу (доставка ліків, супровід, продукти). Система призначає вільну волонтерську команду
району. Заявки надходять двома каналами: сайт (частина Web) і дзвінки на гарячу лінію (черга DPC). Обидва канали
змінюють **один ресурс** — команди районів — за одним правилом у базі. DPC також обчислює потрібну кількість команд
(інтеграл інтенсивності заявок), будує звіт Spark за історією та панель «заявки в роботі» з потоку статусів команд.

| Елемент | Значення |
|---|---|
| Ролі | `user` — заявник; `staff` — диспетчер (зняти команду з чергування, позначити виконання, черга) |
| Головна операція | `POST /v1/requests`: подати заявку й одразу призначити вільну команду району |
| Інваріант | **команда виконує одну заявку**: часткова унікальна умова `help_request(team_id) WHERE status IN (assigned, on_way)` + функція `assign_team()` |
| Точні величини | набори допомоги `kits` — цілі, видається не більше, ніж є в команди (`CHECK kits_available >= 0`) |
| Час | команда підтверджує призначення до `accept_deadline = created_at + 10 хв`; рівно на межі строк сплив і під час передачі команді заявка переходить іншій вільній команді (`domain/time_rules.py` — чиста функція, `help_requests._reassign_if_expired`) |
| Пріоритет (ЛР6) | 1 — терміново, 2 — звичайний, 3 — низький; заявки без пріоритету — 2 |
| DPC: повільний виклик | «зв'язок із командою», 200–900 мс; ефект — підтверджене призначення, ключ `request_id` |
| DPC: розрахунок ЛР2 | λ(t) = A·t·e^(−t/τ), A = 40 заявок/год, τ = 3 год, [0; 12]; еталон через первісну −Aτ(t+τ)e^(−t/τ) |
| DPC: звіт ЛР4 | заявки й час виконання за районами; гарячий ключ — густонаселений район (40 % рядків) |
| DPC: потік ЛР5 | тема `team-status`; заявки в роботі за районом на кінець кожного 15-хвилинного інтервалу |
| DPC: роль ЛР6 | «диспетчер команд»; захищений запис — призначення команди |

```mermaid
stateDiagram-v2
    [*] --> assigned: POST /v1/requests (команду призначено в тій самій транзакції)
    new --> assigned
    assigned --> on_way: POST …/dispatches → симулятор підтвердив
    on_way --> done: персонал POST …/done
    assigned --> done: персонал POST …/done
    new --> cancelled: POST …/cancel
    assigned --> cancelled: POST …/cancel (команда звільняється один раз)
```

Стан `new` передбачено моделлю. Заявка без вільної команди отримує 409 і не створюється.

## 3. Архітектура

```mermaid
flowchart LR
    C[клієнт client/] --> N[nginx :8080]
    N -->|/| A1[app-a] & A2[app-b]
    N -->|/v1/ws| G1[gateway-a] & G2[gateway-b]
    A1 & A2 --> PG[(PostgreSQL)]
    PG -. outbox .-> P[publisher] --> K[(Kafka)]
    K -->|domain-events| W[worker] --> S[external-sim /dispatch]
    W --> PG
    K -->|notifications| G1 & G2
    H[гаряча лінія] --> D[dpc :8000]
    D -->|задачі| R[Ray head + workers] -->|ефект| D
    D --> PG
    K -->|team-status| ST[stream: Spark Structured Streaming] --> PG
    D -->|POST /jobs| SR[spark-runner] --> SM[Spark master + 2 workers]
    E[(etcd)] --- CA[coordinator-a] & CB[coordinator-b] -->|покоління, записи| D
```

| Компонент | Технологія | Роль |
|---|---|---|
| app-a, app-b | Python 3.14, FastAPI, psycopg 3 | API Web; стан — лише в базі |
| nginx | nginx `least_conn` | балансування app-a/app-b і шлюзів WebSocket |
| PostgreSQL | 17 | спільна база обох частин, міграції `db/migrations` |
| publisher, worker | aiokafka | таблиця вихідних подій → Kafka; обробник `dispatch.requested` |
| external-sim | симулятор із каркаса Web | «зв'язок із командою»: 1–5 с, 10 % не відповідає (503) |
| gateway-a, gateway-b | FastAPI WebSocket | доставка сповіщень; кожен шлюз — власна група споживачів |
| dpc | FastAPI, asyncio, ProcessPoolExecutor | черга гарячої лінії, розрахунок, звіт, панель, ресурс для координаторів |
| ray-head, ray-worker | Ray 2.59 | задачі обробки дзвінків (ЛР3) |
| spark-* , stream | PySpark 4.2 (образ каркаса DPC) | звіт (ЛР4), потокова задача (ЛР5), сервер історії |
| etcd, coordinator-a/b | etcd 3.7 | оренда ролі й покоління (ЛР6) |

**Шлях головної операції:** клієнт → nginx → app-a|app-b → одна транзакція: ключ ідемпотентності, `assign_team()`
(`SELECT … FOR UPDATE` рядка району), заявка, події в `outbox`, сповіщення → 201. **Шлях сповіщення:** publisher читає
`outbox` (`FOR UPDATE SKIP LOCKED`) → тема `notifications` → обидва шлюзи → з'єднання користувача. Клієнт дочитує
пропущене з `GET /v1/me/notifications`.

**Хто що змінює (картка DPC, розділ 6):** заявки сайту приймає й обробляє Web, дзвінки гарячої лінії — черга DPC.
Обидві частини викликають ту саму функцію БД `assign_team()`, тож перевірка й зміна ресурсу атомарні. Спільні
ідентифікатори: `request_id`, `team_id`, район. Статуси команд обидві частини публікують у тему `team-status`, а
потік DPC рахує панель.

## 4. Структура репозиторію

```text
server/dispatch/          один пакет Python, один образ; залежності спрямовані вниз
  api/                    HTTP: маршрути, схеми Pydantic, помилки → Problem Details (RFC 9457)
  services/               сценарії й транзакції: help_requests, auth, idempotency, outbox_publisher,
                          dispatch_worker, gateway_hub, feed, assignment_queue, effects, ray_tasks,
                          compute, reports, panel, coordination
  repositories/           уся робота з SQL
  domain/                 чисті правила: time_rules, cursor, integral, passwords, tokens, errors
  infra/                  конфігурація, пул БД, журнал JSON, метрики, Kafka, etcd, відмови, lifecycle
  web_main.py, publisher_main.py, worker_main.py, gateway_main.py, dpc_main.py, coordinator_main.py
server/tests/             модульні тести; перевірки розробника без брокера
db/                       міграції 001–010, migrate.sh (з каркаса), reset_test.sql
openapi/                  web.yaml, dpc.yaml (ролі x-course для check)
client/                   вебклієнт (index.html, api.js) і тести Node
spark/                    образ Spark і runner.py з каркаса DPC; jobs/report.py, jobs/stream.py
deploy/                   nginx.conf, kafka-topics.sh
scenarios/                досліди: сценарії tools/workload і скрипти; compat/client-v1.json
tools/                    з каркасів: workload, load.py, bench_table.py, spark_stages.py, jsonl_to_kafka.py,
                          generator/ (+ специфікації C30), external-sim, rolling-update.sh, evil-origin
results/                  результати останнього прогону
checks.yaml               налаштування засобу check (обидва курси)
```

## 5. Збирання й запуск

Потрібні Docker Engine 27+ і Compose v2, 10–12 ГБ пам'яті для Docker, 4+ ядра. Для дослідів також
[uv](https://docs.astral.sh/uv/) (сам завантажує Python 3.14) і Node.js 22; скрипти `scenarios/*.sh` — `sh`
(на Windows — Git Bash або WSL), `psql` викликається в контейнері postgres. Вільні порти: 8080, 8000–8002, 8011–8012, 8090, 5432, 9094,
2379, 8265, 8280, 4040–4041, 18080.

```sh
cp .env.example .env
uv run tools/generator/generate_history.py tools/generator/history.c30.json --out data \
    --extend tools/generator/columns_c30.py            # дані ЛР4: 200 000 рядків, seed 30, ~4 МБ
docker compose up -d --build                           # міграції застосовує сервіс migrate
curl localhost:8080/ready && curl localhost:8000/health
python -m http.server 8081 --bind 127.0.0.1 --directory client   # клієнт: http://localhost:8081
```

Облікові записи: `applicant1 / applicant1-pass`, `applicant2 / applicant2-pass`, `dispatcher / dispatcher-pass`.
Токен DPC: `Authorization: Bearer dev-token`. Параметри з типовими значеннями наведено в `.env.example`
(`QUEUE_CAPACITY=50`, `WORKERS=4`, `EXECUTION=ray`, `IN_FLIGHT_LIMIT=8`, `WATERMARK_MINUTES=10`, `LEASE_TTL_S=5`,
`PRIORITY_ENABLED=on`). Для роботи лише з Web можна зупинити DPC:
`docker compose stop ray-head ray-worker spark-master spark-worker-1 spark-worker-2 spark-runner spark-history stream coordinator-a coordinator-b`.

Перевірки:

```sh
cd server && uv run python -m unittest discover -s tests && cd ..     # 21 модульний тест
npx @redocly/cli lint openapi/web.yaml openapi/dpc.yaml
export API_TOKEN=dev-token
sh scenarios/run_all.sh            # усі підготовлені сценарії (або: run_all.sh web | dpc)
```

## 6. Лабораторні роботи

### Web

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О1.1–О1.4 ядро | модель (розд. 2), `db/migrations/001`, `openapi/web.yaml`, `services/help_requests.create` | `scenarios/web_flow.py` |
| О1.5 список із курсором | `domain/cursor.py`, пара (created_at, id) | `web_flow.py` (сторінки не перетинаються, 400 на зіпсований курсор) |
| О1.6 система, журнал | `infra/middleware.py`: X-Request-ID, рядок JSON на запит | `docker compose logs app-a` |
| О1.7 клієнт | `client/index.html`: заявка, Problem Details, усі сторінки списку | клієнт |
| О2.1 інваріант | `assign_team()` — блокування рядка району (обґрунтування: розд. 8) | `web_race.py`: 3×201, 7×409 |
| О2.2 ідемпотентність | `services/idempotency.py`: ключ у тій самій транзакції; 400/422/409; прибирання порціями | `web_idempotency.py` |
| О2.3 втрачена відповідь | відмова `after_commit_before_response` | `client/tests/retry.test.mjs` |
| О2.4 повтори клієнта | `client/api.js callWithRetry`: той самий ключ, backoff + jitter, Retry-After, «результат невідомий» | `retry.test.mjs` |
| О3.1 вхід | `services/auth.py`: непрозорий токен, SHA-256 у `user_session`, строк 8 год, вихід знищує сесію | `web_flow.py` (401 без токена) |
| О3.2 доступ | власник у SQL; чужа = відсутня (404); заборонені поля — 422; `teams/{id}/off` — лише staff (403) | `web_flow.py` |
| О3.3 браузерні запити | CORS лише `CLIENT_ORIGIN` без `*`; токен у `sessionStorage`, не cookie, тому CSRF неможливий | `tools/evil-origin`, preflight зі стороннього Origin — без ACAO |
| О3.4 клієнт | вхід/вихід, кнопки «чужа заявка» (404) і «функція персоналу» (403) | клієнт |
| О4.1–О4.3 ядро | `POST …/dispatches` → 202 + Location + Retry-After; outbox + publisher; worker + симулятор | `web_dispatch.py`, `tests/flow_without_broker.py` |
| О4.4 відмови | `publisher_before_send`, `after_external_before_commit` | `scenarios/web_faults.sh`, `tests/faults_without_broker.py` |
| О4.5 клієнт операції | `runOperation`: опитування з Retry-After | клієнт |
| О5.1–О5.2 ядро | квиток 30 с, перевірка Origin до прийняття; два шлюзи, власні групи; вихід → 1008 | `ws_two_gateways.py`, `tests/test_gateway_hub.py` |
| О5.3 стрічка | позиції під блокуванням рядка користувача; `/notifications?after=`, `/head` | `client/tests/feed.test.mjs` |
| О5.4 клієнт сповіщень | `NotificationFeed`: підписка → межа → історія → буфер; перепідключення | клієнт, `feed.test.mjs` |
| О6.1 зміна | пріоритет: 009 розширення → заповнення → прапорець → 010 звуження | `scenarios/lab6_priority.sh` |
| О6.2 сумісність | `scenarios/compat/client-v1.json` (формат check --replay) | `compat_v1.py` |
| О6.3 завершення | `infra/lifecycle.py`: SIGTERM → `/ready` 503 → дочекатися запитів; worker доробляє повідомлення; шлюз — 1012 | `web_load.py` під час `tools/rolling-update.sh` |
| О6.4 оновлення | `tools/rolling-update.sh` (каркас) + `scenarios/web_load.py`, `error_rate.py` | розд. 7 |
| Д1.1, Д2.4, Д2.5 | чиста функція часу; PATCH з If-Match (412/428); повторне скасування | тести, `web_flow.py` |
| Правило часу картки | прострочене призначення → інша команда в транзакції передачі | `results/web-lab1-3.txt` |

### DPC

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О1.1–О1.4 ядро | `services/assignment_queue.py`: `asyncio.PriorityQueue(maxsize)`, WORKERS обробників, повільний виклик поза критичною секцією; `RESOURCE_MODE=locked/unprotected` | `scenarios/dpc_lab1.sh` |
| О1.5 метрики | `domain/timing.py`, `/metrics` (queue_length, in_flight, processing, rejected, p50/p95/p99 повного часу) | `dpc_lab1.sh` |
| Д1.4 завершення | SIGTERM → 503 новим, прийняті обробляються (`assignment_queue.drain`) | `docker compose stop dpc` з повною чергою |
| О2.1–О2.4 | `services/compute.py`, `domain/integral.py`: поділ без перекриття, локальні суми, режими none/lock/local | `scenarios/dpc_lab2.sh`, `speedup.sh` |
| О3.1, О3.3 ядро | `services/ray_tasks.py` (max_retries=3), приймач `services/effects.py` (`assignment_effect`, ключ `request_id`) | `scenarios/dpc_lab3.sh` |
| О3.2 межа задач | IN_FLIGHT_LIMIT диспетчерів, кожен тримає одну задачу; решта чекає в черзі ЛР1 | `dpc_lab3.sh` (in_flight ≤ 8) |
| О3.4 відмова | `after_effect_before_ack` у виконавці Ray | `dpc_lab3.sh` (attempts = 2, один ефект) |
| О4.1 дані | генератор каркаса + `tools/generator/history.c30.json`, `columns_c30.py` | розд. 7 |
| О4.2–О4.3 ядро | `spark/jobs/report.py` через spark-runner; еталон `services/reports.compute_reference` (pyarrow) | `scenarios/dpc_lab4.sh` |
| О4.4 план і перекіс | `_plan.txt` кожного запуску; `--broadcast off`, AQE, соління | `dpc_lab4.sh`, `tools/spark_stages.py` |
| О5.1 дублі | `dropDuplicatesWithinWatermark(event_id)` | `scenarios/dpc_lab5.sh` |
| О5.2, О5.4, О5.5 ядро | `spark/jobs/stream.py`: вікно 15 хв, watermark, upsert за (район, межа); `/v1/panel/batch` — інший алгоритм | `dpc_lab5.sh` |
| О5.3 запізнення | два `WATERMARK_MINUTES` на тому самому `late.jsonl` | `dpc_lab5.sh` |
| О6.1–О6.2 ядро | `coordinator_main.py`: оренда TTL 5 с, покоління = create_revision; `services/coordination.py` перевіряє покоління в транзакції запису | `scenarios/dpc_lab6.sh` |
| О6.3 пауза | пауза власника довше TTL; `/v1/history/check`; той самий сценарій з `FENCING=off` | `dpc_lab6.sh`, `fencing_demo.py` |

Не виконано: Web Д1.2–Д1.5, Д2.1–Д2.3, Д2.6–Д2.7, Д3.x, Д4.x, Д5.x, Д6.x; DPC Д1.1–Д1.3, Д2.x, Д3.x, О4.5, Д4.x, Д5.x, Д6.x.

## 7. Досліди

Результати в `results/` отримано на стенді розробки: 2 vCPU, ті самі процеси, PostgreSQL 16, nginx, Ray і Spark
`local[2]` без Docker. Доставку через Kafka там відтворювали в процесі (`server/tests/*_without_broker.py`), а
потік — файловим джерелом (`STREAM_SOURCE=files`) з тим самим порядком доставки. На стенді `docker compose`
ті самі досліди запускає `sh scenarios/run_all.sh`.

| Дослід | Режим і команда | Дані | Результат |
|---|---|---|---|
| 10 заявок на 3 команди (Web) | `web_race.py` через app-a і app-b | saltivka, 3 команди | 3×201, 7×409, дублів команд 0 |
| Втрачена відповідь | `after_commit_before_response` + `retry.test.mjs` | — | спроба 1: 502, спроба 2: 201 `Idempotent-Replayed`, та сама заявка |
| Відмови ЛР4 | `faults_without_broker.py` / `web_faults.sh` | — | неопубліковані події після аварії: 5, після перезапуску ті самі id; ефектів за ключем 1, сповіщень 1 |
| Пріоритет (О6.1) | `lab6_priority.sh` | 3 заявки старої версії | 010 до заповнення відхилено; після backfill NULL = 0; повернення після 010 працює |
| Поступове оновлення | `web_load.py` 40 с, 15 сценаріїв/с + SIGTERM app-a, потім app-b | — | 1791 операція, технічних помилок 0 (0,00 % ≤ 0,5 %) |
| 10 дзвінків на 3 команди (DPC) | `dpc_hotline.py`, locked / unprotected | test-race / test-unprotected | locked: 3 призначення, `invariant_ok=true`; unprotected: команда на 2 заявках, `invariant_ok=false` |
| Повна черга | `load.py` 3000 запитів, 20 клієнтів; паралельно 400 `/health` | черга 50, 4 обробники | 79×202, 2921×429; `/health` p95 = 29 мс |
| Точність n / 2n | `dpc_lab2.sh` | n = 100, 200 | середні прямокутники 2.53e-2 → 6.33e-3 (×4.0), трапеції ×4.0, Сімпсон 9.66e-7 → 6.04e-8 (×16) |
| Спільна сума | none / lock / local, n = 2·10⁶ | — | похибка 1.2·10², 7·10⁻¹¹ (4.3 с), 7·10⁻¹¹ (0.23 с) |
| Прискорення | `speedup.sh`, n = 2·10⁷, по 3 виміри | 2 ядра | S₂ = 1.99, S₄ = 1.68; профіль частин p = 4: cpu ≈ wall/2. Гіпотеза «межа — кількість ядер»: при processes = 2 час той самий (≈2.2 с) — підтверджено |
| Ray, відмова виконавця | `dpc_lab3.sh` | 5 дзвінків на 3 команди | повтор задачі: `attempts=2`, ефект і заявка одні, інваріант збережено |
| Межа незавершених задач | `load.py` 200 дзвінків, 50 клієнтів | IN_FLIGHT_LIMIT = 8 | `in_flight` не більше 8, решта в черзі (до 16) або 429 |
| Звіт Spark | `dpc_lab4.sh` | 200 000 рядків, частка saltivka 0.399 | звіт = еталон (20 районів; лічильники й суми точно, середнє з допуском 1e-9) |
| Перекіс (О4.4) | без broadcast, AQE off / on / соління 8 | те саме | без AQE стадія з'єднання: max/med записів 86030/12696, тривалість 1024/118 мс; AQE на малому наборі об'єднує частини в одну (поділ не спрацьовує, частини < 256 МБ); соління: 44168/24410 |
| Потік = пакет | `normal`, `duplicates` | 4800 подій, райони ctl-* | 24 межі збігаються; 5 % дублів не змінюють результат |
| Відновлення потоку | kill -9 після 3 мікропакетів, та сама контрольна точка | normal | 24 межі = пакет; на (район, межу) один запис |
| Запізнення | late, WATERMARK 2 і 15 хв | 10 % подій затримано на 1–10 хв | 2 хв: відкинуто 185 (3.85 %), перші межі в 7-му мікропакеті; 15 хв: відкинуто 0, перші межі в 13-му |
| Перехід ролі | зупинка власника | TTL 5 с | новий власник через 4.6 с (від зупинки до появи ключа ролі нового власника) |
| Пауза старого власника | SIGSTOP 9 с | — | записи старого покоління відхилено (409), `history/check ok=true`; без перевірки покоління — команда на двох завданнях, `ok=false` |

Подія, що просуває межу часу подій для останніх перевірюваних меж, — `tick` (на 30 хв пізніше кінця набору,
`tools/generator/events.c30.json`). Подія поблизу межі ще враховується, якщо її вікно не фіналізоване. Межа часу
подій оновлюється лише між мікропакетами (максимальний час події мінус затримка), тож запізніла подія в тому самому
мікропакеті не відкидається.

## 8. Межі гарантій і керовані відмови

Відмови вмикає файл `/faults/<місце>` (`FAULTS=on`). Процес забирає прапорець видаленням (з кількох процесів гине
один), пише `fault.hit` і аварійно завершується. Docker перезапускає його (`restart: unless-stopped`).

| Місце | Увімкнути | Що доводить |
|---|---|---|
| `after_commit_before_response` | `docker compose exec app-a touch /faults/after_commit_before_response` | повтор із тим самим ключем повертає збережену відповідь |
| `publisher_before_send` | `docker compose exec publisher touch /faults/publisher_before_send` | події лишаються в outbox і публікуються після перезапуску з тими самими id |
| `after_external_before_commit` | `docker compose exec worker touch /faults/after_external_before_commit` | повтор із ключем постачальника не створює другого ефекту й сповіщення |
| `after_effect_before_ack` | `docker compose exec ray-head touch /faults/after_effect_before_ack` | повтор задачі Ray не змінює ресурс удруге |
| пауза координатора | `docker compose pause coordinator-a; sleep 9; docker compose unpause coordinator-a` | ресурс відхиляє записи старого покоління |

Початковий стан тестових районів відновлює `docker compose exec -T postgres psql -U app -d app < db/reset_test.sql`.

- **Вибір механізму інваріанта (О2.1).** Блокування рядка `district_teams` у `assign_team()` серіалізує призначення
  в районі для обох частин і обох екземплярів. Часткова унікальна умова — другий рубіж. Повтор транзакції не потрібен.
- **Доставка подій — щонайменше раз.** Дублі відкидає пара «обробник — подія» (`processed_message`). Сповіщення мають
  стабільний `event_id`, тож дубль у стрічці не з'являється. Не охоплено: втрату самої бази й розділення мережі.
- **Пріоритет (О6.1).** Незворотного кроку немає: 010 нічого не видаляє, `DEFAULT 2` лишає попередню версію робочою.
  Повернення можливе з будь-якого кроку (`PRIORITY_ENABLED=off` або попередній образ). Дані з `priority` лишаються,
  попередня версія їх не читає.
- **Fencing (ЛР6).** Захищає лише записи, що проходять через ресурс із перевіркою покоління в тій самій транзакції.
  Відмову цілого вузла не перевірено (Д6.4).
- **Межі стенда.** Стенд розробки має 2 vCPU, тому прискорення обмежене двома ядрами. На 4 ядрах результати ЛР2
  треба повторити тією самою командою.

## 9. Внесок і використані готові рішення

Малюта А. В.: модель, схема, контракти, сервер обох частин, клієнт, задачі Spark, координатори, досліди, README.

Із каркасів курсів взято без змін логіки: `tools/workload`, `tools/load.py`, `tools/bench_table.py`,
`tools/spark_stages.py`, `tools/jsonl_to_kafka.py`, генератори `tools/generator/*` (власні — лише специфікації й
функції полів C30), `tools/external-sim`, `tools/rolling-update.sh`, `tools/evil-origin`, `spark/Dockerfile`,
`spark/runner.py`, `db/migrate.sh`, `deploy/kafka-topics.sh`. Взято й доповнено: `infra/broker.py`, `infra/etcd.py`,
`infra/background.py`, основи `spark/jobs/*.py`, `gateway_main.py`, `coordinator_main.py` і `nginx.conf`.
