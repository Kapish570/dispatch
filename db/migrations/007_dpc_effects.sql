-- DPC ЛР3 (О3.3): приймач ефектів задач Ray. Ключ ефекту — request_id: у всіх спробах однієї задачі
-- він той самий, тож повторна доставка повертає збережене рішення без другої предметної зміни.
CREATE TABLE assignment_effect (
  request_id  text PRIMARY KEY REFERENCES assignment_request (id),
  decision    text NOT NULL CHECK (decision IN ('assigned', 'rejected')),
  team_id     text,
  attempts    integer NOT NULL DEFAULT 1,          -- скільки разів ефект доставляли (повтори Ray)
  created_at  timestamptz NOT NULL DEFAULT now(),
  CHECK (decision = 'rejected' OR team_id IS NOT NULL)
);
ALTER TABLE assignment_request DROP CONSTRAINT assignment_request_mode_check;
ALTER TABLE assignment_request ADD CONSTRAINT assignment_request_mode_check
  CHECK (mode IN ('locked', 'unprotected', 'ray'));
