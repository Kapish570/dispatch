-- DPC ЛР4–ЛР6: стан звіту Spark, результати потоку team-status, координація ролі «диспетчер команд».

-- ЛР4: запуски звіту (сам результат — Parquet у /data/reports/runs/<run>, вказівник — current).
CREATE TABLE report_run (
  run         text PRIMARY KEY,
  state       text NOT NULL CHECK (state IN ('running', 'done', 'failed')),
  started_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  detail      jsonb
);

-- ЛР5: зміна кількості заявок у роботі за 15-хвилинний інтервал [window_start, window_end)
-- (accepted = +1, done = −1). Стан на межу = накопичена сума всіх фіналізованих інтервалів до неї,
-- тому новий інтервал не обнуляє стан. Ключ (district, window_end) робить запис ідемпотентним.
CREATE TABLE panel_delta (
  district     text NOT NULL,
  window_end   timestamptz NOT NULL,
  delta        integer NOT NULL,
  events       integer NOT NULL,
  batch_id     bigint NOT NULL,
  written_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (district, window_end)
);

-- ЛР6: зареєстровані покоління (ревізія etcd ключа ролі) та історія операцій ресурсу.
CREATE TABLE coordinator_generation (
  generation    bigint PRIMARY KEY,
  owner         text NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);

-- Захищений запис ролі — призначення команди на завдання диспетчера.
CREATE TABLE dispatch_task (
  id          text PRIMARY KEY,
  district_id text NOT NULL REFERENCES district (id),
  team_id     text REFERENCES team (id),
  generation  bigint,
  assigned_at timestamptz,
  released_at timestamptz
);

CREATE TABLE operation_history (
  id          bigserial PRIMARY KEY,
  at          timestamptz NOT NULL DEFAULT clock_timestamp(),
  owner       text NOT NULL,
  generation  bigint,
  op          text NOT NULL,                        -- register | assign
  task_id     text,
  team_id     text,
  accepted    boolean NOT NULL,
  reason      text
);

-- Окремі тестові райони для дослідів координації (з перевіркою покоління й без неї).
INSERT INTO district (id, name) VALUES ('coord', 'Тестовий: координація'), ('coord-unfenced', 'Тестовий: без fencing');
INSERT INTO team (id, district_id, name, kits_available)
SELECT d || '-t' || n, d, initcap(d) || '-' || n, 10
  FROM unnest(ARRAY['coord', 'coord-unfenced']) AS d, generate_series(1, 6) AS n;
INSERT INTO district_teams (district_id, teams_total) VALUES ('coord', 6), ('coord-unfenced', 6);
