-- Web ЛР6, крок 1 (розширення): пріоритет заявки, щоб термінові обслуговувались першими.
-- Колонка додається без NOT NULL і без значення за замовчуванням: попередня версія сервера, яка
-- про неї не знає, продовжує вставляти рядки (NULL). Нова версія читає NULL як звичайний пріоритет 2.
-- Заповнення наявних рядків — порціями: python -m dispatch.tools.backfill_priority
ALTER TABLE help_request ADD COLUMN priority smallint CHECK (priority BETWEEN 1 AND 3);
ALTER TABLE assignment_request ADD COLUMN priority smallint CHECK (priority BETWEEN 1 AND 3);
CREATE INDEX help_request_priority_null ON help_request (id) WHERE priority IS NULL;
