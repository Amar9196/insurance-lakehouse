-- Fails the job if any ERROR-severity data quality check failed.
-- WARN-severity failures are reported in ops.dq_gold_checks but do not stop the job.
SELECT assert_true(
  count(*) = 0,
  concat('Gold data quality gate failed: ', coalesce(string(collect_list(check_name)), ''))
) AS gate
FROM insurance_dev.ops.dq_gold_checks
WHERE status = 'FAIL' AND severity = 'ERROR';
