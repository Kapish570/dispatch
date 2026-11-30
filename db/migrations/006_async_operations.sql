-- Web ЛР4–ЛР5: довгі операції, таблиця вихідних подій (Transactional Outbox), позначки обробника
-- й сповіщення користувача зі зростаючою позицією.

-- Довга операція «передати команді» (POST /v1/requests/{id}/dispatches → 202).
CREATE TABLE operation (
  id          text PRIMARY KEY,                    -- він же ключ ідемпотентності постачальника
  user_id     text NOT NULL REFERENCES app_user (id),
  request_id  text NOT NULL REFERENCES help_request (id),
  kind        text NOT NULL CHECK (kind IN ('dispatch')),
  state       text NOT NULL CHECK (state IN ('pending', 'running', 'succeeded', 'failed')),
  version     bigint NOT NULL DEFAULT 1 CHECK (version > 0),
  result      jsonb,
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  CHECK (state IN ('pending', 'running') OR result IS NOT NULL)
);
CREATE INDEX operation_request ON operation (request_id);

-- Вихідні події. Запис — у тій самій транзакції, що змінює предметний стан; публікує окремий процес.
CREATE TABLE outbox (
  id            text PRIMARY KEY,                  -- стабільний id події: повторна публікація його зберігає
  topic         text NOT NULL,
  key           text NOT NULL,                     -- ключ повідомлення — ідентифікатор сутності
  type          text NOT NULL,
  payload       jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;

-- Пара «обробник — подія»: повторна доставка не виконує обробку вдруге.
CREATE TABLE processed_message (
  handler      text NOT NULL,
  event_id     text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (handler, event_id)
);

-- Стрічка сповіщень (О5.3). Позицію видає лічильник користувача під блокуванням його рядка,
-- тож транзакції одного користувача фіксуються в порядку позицій: пізніше зафіксований запис
-- не може отримати меншу позицію, ніж уже прочитаний.
ALTER TABLE app_user ADD COLUMN notification_seq bigint NOT NULL DEFAULT 0;
CREATE TABLE notification (
  user_id     text NOT NULL REFERENCES app_user (id),
  position    bigint NOT NULL CHECK (position > 0),
  event_id    text NOT NULL UNIQUE,                -- повторна доставка не створює дубля
  type        text NOT NULL,
  payload     jsonb NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, position)
);

-- Звільнення команди (скасування, виконання, зняття з чергування) — одне правило для обох частин,
-- дзеркальне до assign_team(): під тим самим блокуванням рядка district_teams.
CREATE FUNCTION release_team(p_team text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  v_district text;
BEGIN
  SELECT district_id INTO v_district FROM team WHERE id = p_team;
  PERFORM 1 FROM district_teams WHERE district_id = v_district FOR UPDATE;
  UPDATE team SET status = 'free', version = version + 1 WHERE id = p_team AND status = 'busy';
  IF FOUND THEN
    UPDATE district_teams SET busy = busy - 1 WHERE district_id = v_district;
  END IF;
END;
$$;
