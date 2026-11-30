-- Web ЛР6, крок 3 (звуження): лише після заповнення всіх рядків і коли попередня версія більше не працює.
-- DEFAULT 2 залишає старий клієнт і старий сервер сумісними; NOT NULL фіксує, що NULL більше немає.
-- Міграція не видаляє даних: повернення до попередньої версії сервера можливе й після неї.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM help_request WHERE priority IS NULL) THEN
    RAISE EXCEPTION 'priority is not backfilled yet: run python -m dispatch.tools.backfill_priority';
  END IF;
END $$;
ALTER TABLE help_request ALTER COLUMN priority SET DEFAULT 2, ALTER COLUMN priority SET NOT NULL;
UPDATE assignment_request SET priority = 2 WHERE priority IS NULL;
ALTER TABLE assignment_request ALTER COLUMN priority SET DEFAULT 2, ALTER COLUMN priority SET NOT NULL;
DROP INDEX help_request_priority_null;
