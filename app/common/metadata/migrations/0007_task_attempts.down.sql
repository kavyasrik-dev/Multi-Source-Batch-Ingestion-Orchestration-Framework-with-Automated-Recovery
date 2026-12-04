DROP INDEX task_attempt_category_idx;
DROP INDEX task_attempt_run_idx;
DROP INDEX task_attempt_batch_idx;
DROP TRIGGER task_attempt_touch ON task_attempt;
DROP TABLE task_attempt;
