-- Operational monitoring views over Databricks system tables. Re-runnable.
-- Requires access to system.lakeflow (granted to workspace admins by default).

CREATE OR REPLACE VIEW insurance_dev.ops.v_pipeline_updates AS
WITH names AS (
  SELECT pipeline_id, max_by(name, change_time) AS pipeline_name
  FROM system.lakeflow.pipelines
  GROUP BY pipeline_id
),
updates AS (
  SELECT
    pipeline_id,
    update_id,
    min(period_start_time) AS started_at,
    max(period_end_time)   AS ended_at,
    max_by(result_state, period_end_time) FILTER (WHERE result_state IS NOT NULL) AS result_state,
    max_by(update_type, period_end_time)  AS update_type,
    max_by(trigger_type, period_end_time) AS trigger_type
  FROM system.lakeflow.pipeline_update_timeline
  GROUP BY pipeline_id, update_id
)
SELECT
  regexp_replace(n.pipeline_name, '^\\[[^\\]]*\\]\\s*', '') AS pipeline,
  u.update_id, u.update_type, u.trigger_type, u.started_at, u.ended_at,
  unix_timestamp(u.ended_at) - unix_timestamp(u.started_at) AS duration_seconds,
  coalesce(u.result_state, 'RUNNING') AS result_state
FROM updates u JOIN names n USING (pipeline_id)
WHERE n.pipeline_name LIKE '%insurance-%-dev';

CREATE OR REPLACE VIEW insurance_dev.ops.v_job_runs AS
WITH names AS (
  SELECT job_id, max_by(name, change_time) AS job_name
  FROM system.lakeflow.jobs
  GROUP BY job_id
),
runs AS (
  SELECT
    job_id, run_id,
    min(period_start_time) AS started_at,
    max(period_end_time)   AS ended_at,
    max_by(result_state, period_end_time) FILTER (WHERE result_state IS NOT NULL) AS result_state,
    max_by(trigger_type, period_end_time) AS trigger_type
  FROM system.lakeflow.job_run_timeline
  WHERE run_type = 'JOB_RUN'
  GROUP BY job_id, run_id
)
SELECT
  regexp_replace(n.job_name, '^\\[[^\\]]*\\]\\s*', '') AS job,
  r.run_id, r.trigger_type, r.started_at, r.ended_at,
  unix_timestamp(r.ended_at) - unix_timestamp(r.started_at) AS duration_seconds,
  coalesce(r.result_state, 'RUNNING') AS result_state
FROM runs r JOIN names n USING (job_id)
WHERE n.job_name LIKE '%insurance-%-dev';

CREATE OR REPLACE VIEW insurance_dev.ops.v_pipeline_health_daily AS
SELECT
  cast(started_at AS DATE) AS day,
  pipeline,
  count(*) AS updates,
  sum(CASE WHEN result_state = 'COMPLETED' THEN 1 ELSE 0 END) AS succeeded,
  sum(CASE WHEN result_state IN ('FAILED', 'CANCELED') THEN 1 ELSE 0 END) AS failed,
  round(avg(duration_seconds), 1) AS avg_duration_seconds
FROM insurance_dev.ops.v_pipeline_updates
GROUP BY cast(started_at AS DATE), pipeline;
