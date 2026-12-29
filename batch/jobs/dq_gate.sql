-- Fails the job if any ERROR-severity data quality check failed, or if the checks table is empty.
-- WARN-severity failures are reported in ops.dq_gold_checks but do not stop the job.
-- The catalog name arrives as the task parameter :catalog.
SELECT assert_true(
  count(*) > 0
  AND count(CASE WHEN status = 'FAIL' AND severity = 'ERROR' THEN 1 END) = 0,
  CASE WHEN count(*) = 0
       THEN 'Gold data quality gate failed: ops.dq_gold_checks is empty'
       ELSE concat('Gold data quality gate failed: ',
                   coalesce(string(collect_list(
                     CASE WHEN status = 'FAIL' AND severity = 'ERROR' THEN check_name END)), ''))
  END
) AS gate
FROM IDENTIFIER(:catalog || '.ops.dq_gold_checks');
