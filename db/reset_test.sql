-- Повертає тестові райони до початкового стану (команди вільні, заявок немає) перед повторним дослідом.
-- psql "$DATABASE_URL" -f db/reset_test.sql
BEGIN;
DELETE FROM assignment_effect WHERE request_id IN (
  SELECT id FROM assignment_request WHERE district_id IN ('saltivka', 'test-race', 'test-unprotected'));
DELETE FROM assignment_request WHERE district_id IN ('saltivka', 'test-race', 'test-unprotected');
DELETE FROM operation WHERE request_id IN (
  SELECT id FROM help_request WHERE district_id IN ('saltivka', 'test-race', 'test-unprotected'));
DELETE FROM help_request WHERE district_id IN ('saltivka', 'test-race', 'test-unprotected');
DELETE FROM idempotency_key;
UPDATE team SET status = 'free', kits_available = 10 WHERE district_id IN ('saltivka', 'test-race', 'test-unprotected');
UPDATE district_teams SET busy = 0 WHERE district_id IN ('saltivka', 'test-race', 'test-unprotected');
-- ЛР6 DPC: координація
DELETE FROM dispatch_task;
DELETE FROM operation_history;
DELETE FROM coordinator_generation;
UPDATE team SET status = 'free' WHERE district_id IN ('coord', 'coord-unfenced');
COMMIT;
