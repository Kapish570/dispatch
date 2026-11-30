-- Web ЛР3: вхід (непрозорий токен у заголовку Authorization: Bearer) і квитки WebSocket (ЛР5).
-- Зберігається лише SHA-256 токена: витік бази не дає готових токенів.
CREATE TABLE user_session (
  id          text PRIMARY KEY,                     -- відкритий ідентифікатор сесії (журнали, шлюзи)
  token_hash  text NOT NULL UNIQUE,
  user_id     text NOT NULL REFERENCES app_user (id),
  created_at  timestamptz NOT NULL DEFAULT now(),
  expires_at  timestamptz NOT NULL,
  CHECK (expires_at > created_at)
);
CREATE INDEX user_session_user ON user_session (user_id);
CREATE INDEX user_session_expires ON user_session (expires_at);

-- Одноразовий квиток на підключення WebSocket (О5.1): строк 30 с, використовується один раз.
CREATE TABLE ws_ticket (
  ticket_hash text PRIMARY KEY,
  user_id     text NOT NULL REFERENCES app_user (id),
  session_id  text NOT NULL REFERENCES user_session (id) ON DELETE CASCADE,
  expires_at  timestamptz NOT NULL,
  used_at     timestamptz
);
