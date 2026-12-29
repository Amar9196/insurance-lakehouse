"""Generates insurance_kpis.lvdash.json (the AI/BI dashboard definition).

Run: python dashboards/build_dashboard.py
"""
import json

def f(name, expr): return {"name": name, "expression": expr}
def m(name): return f(f"measure({name})", f"MEASURE(`{name}`)")
def q(ds, fields, dis=False): return [{"name": "main_query", "query": {"datasetName": ds, "fields": fields, "disaggregated": dis}}]
def pos(x, y, w, h): return {"x": x, "y": y, "width": w, "height": h}

def counter(name, title, ds, measure, fmt):
    return {"widget": {"name": name, "queries": q(ds, [m(measure)]),
        "spec": {"version": 2, "widgetType": "counter",
                 "encodings": {"value": {"fieldName": f"measure({measure})", "displayName": title, "format": fmt}},
                 "frame": {"showTitle": True, "title": title}}}}

def bar(name, title, ds, dim, measure, fmt, horizontal=False):
    dim_enc = {"fieldName": dim, "scale": {"type": "categorical", "sort": {"by": "value"}} if False else {"type": "categorical"}}
    val_enc = {"fieldName": f"measure({measure})", "scale": {"type": "quantitative"}, "displayName": measure, "format": fmt}
    return {"widget": {"name": name, "queries": q(ds, [f(dim, f"`{dim}`"), m(measure)]),
        "spec": {"version": 3, "widgetType": "bar",
                 "encodings": {"x": dim_enc, "y": val_enc},
                 "frame": {"showTitle": True, "title": title}}}}

USD = {"type": "number-currency", "currencyCode": "USD", "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 2}}
PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}
PLAIN0 = {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 0}}
PLAIN1 = {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 2}}

datasets = [
  {"name": "ds_loss", "displayName": "Loss ratio mart",
   "queryLines": ["SELECT month, region, coverage_code, earned_premium, incurred_loss, claim_count ", "FROM mart_loss_ratio"],
   "columns": [
     {"displayName": "Earned Premium", "description": "Sum of earned premium", "expression": "SUM(`earned_premium`)"},
     {"displayName": "Incurred Loss", "description": "Sum of non-rejected claim amounts", "expression": "SUM(`incurred_loss`)"},
     {"displayName": "Claim Count", "description": "Non-rejected claims", "expression": "SUM(`claim_count`)"},
     {"displayName": "Loss Ratio", "description": "Incurred loss divided by earned premium", "expression": "SUM(`incurred_loss`) / SUM(`earned_premium`)"}]},
  {"name": "ds_freq", "displayName": "Claim frequency mart",
   "queryLines": ["SELECT month, region, coverage_code, active_policies, claim_count ", "FROM mart_claim_frequency"],
   "columns": [{"displayName": "Claims per 100 Policy-Months", "description": "Claims divided by active policies, times 100",
                "expression": "SUM(`claim_count`) * 100.0 / SUM(`active_policies`)"}]},
  {"name": "ds_sev", "displayName": "Claim severity mart",
   "queryLines": ["SELECT month, region, claim_type, claim_count, total_claim_amount ", "FROM mart_claim_severity"],
   "columns": [{"displayName": "Avg Claim Amount", "description": "Total claim amount divided by claim count",
                "expression": "SUM(`total_claim_amount`) / SUM(`claim_count`)"}]},
  {"name": "ds_dq", "displayName": "Gold data quality checks",
   "queryLines": ["SELECT check_name, checked_rows, failed_rows, status, severity ", "FROM ops.dq_gold_checks ", "ORDER BY check_name"]},
]

header = {"widget": {"name": "header", "multilineTextboxSpec": {"lines": [
  "## Personal Auto Insurance: Loss, Frequency and Severity\n", "\n",
  "Built from the Gold KPI marts. Loss ratio is incurred losses (non-rejected claims) divided by earned premium. Claim frequency and severity count all reported claims. Claims whose policy did not resolve appear under the region UNKNOWN. Use the Filters page to slice by region and month."]}},
  "position": pos(0, 0, 12, 2)}

layout = [header]
layout += [dict(counter("kpi-premium", "Earned Premium", "ds_loss", "Earned Premium", USD), position=pos(0, 2, 3, 3)),
           dict(counter("kpi-loss", "Incurred Loss", "ds_loss", "Incurred Loss", USD), position=pos(3, 2, 3, 3)),
           dict(counter("kpi-ratio", "Loss Ratio", "ds_loss", "Loss Ratio", PCT), position=pos(6, 2, 3, 3)),
           dict(counter("kpi-claims", "Claims", "ds_loss", "Claim Count", PLAIN0), position=pos(9, 2, 3, 3))]

line = {"widget": {"name": "loss-ratio-trend", "queries": q("ds_loss", [f("monthly(month)", 'DATE_TRUNC("MONTH", `month`)'), m("Loss Ratio")]),
  "spec": {"version": 3, "widgetType": "line",
    "encodings": {"x": {"fieldName": "monthly(month)", "scale": {"type": "temporal"}, "displayName": "Month"},
                  "y": {"fieldName": "measure(Loss Ratio)", "scale": {"type": "quantitative", "domainMin": 0}, "displayName": "Loss Ratio", "format": PCT}},
    "annotations": [{"type": "horizontal-line", "encodings": {"y": {"dataValue": "0.65", "dataType": "DOUBLE"}, "label": {"value": "Target 65%"}, "color": {"value": "#FF7E5C"}}}],
    "frame": {"showTitle": True, "title": "Loss ratio by month"}}},
  "position": pos(0, 5, 8, 6)}
layout.append(line)
layout.append(dict(bar("loss-by-region", "Loss ratio by region", "ds_loss", "region", "Loss Ratio", PCT), position=pos(8, 5, 4, 6)))
layout.append(dict(bar("loss-by-coverage", "Loss ratio by coverage", "ds_loss", "coverage_code", "Loss Ratio", PCT), position=pos(0, 11, 4, 6)))
layout.append(dict(bar("severity-by-type", "Average claim amount by type", "ds_sev", "claim_type", "Avg Claim Amount", USD), position=pos(4, 11, 4, 6)))
layout.append(dict(bar("freq-by-region", "Claims per 100 policy-months by region", "ds_freq", "region", "Claims per 100 Policy-Months", PLAIN1), position=pos(8, 11, 4, 6)))

dq_cols = ["check_name", "checked_rows", "failed_rows", "status", "severity"]
dq = {"widget": {"name": "dq-table", "queries": q("ds_dq", [f(c, f"`{c}`") for c in dq_cols], True),
  "spec": {"version": 2, "widgetType": "table",
    "encodings": {"columns": [
      {"fieldName": "check_name", "displayName": "Check"},
      {"fieldName": "checked_rows", "displayName": "Rows checked"},
      {"fieldName": "failed_rows", "displayName": "Rows failed"},
      {"fieldName": "status", "displayName": "Status", "style": {"type": "basic", "rules": [
         {"condition": {"operand": {"type": "data-value", "value": "FAIL"}, "operator": "=="}, "backgroundColor": {"hex": "#FF7E5C"}}]}},
      {"fieldName": "severity", "displayName": "Severity"}]},
    "frame": {"showTitle": True, "title": "Gold data quality checks"}}},
  "position": pos(0, 17, 12, 6)}
layout.append(dq)


# ---------------- streaming page ----------------
datasets += [
  {"name": "ds_rt", "displayName": "Real-time claims (5 min)",
   "queryLines": ["SELECT window_start, claims_opened, amount_opened, claims_approved, claims_rejected, claims_paid ",
                  "FROM mart_realtime_claims_5min"]},
  {"name": "ds_fraud", "displayName": "Fraud alerts",
   "queryLines": ["SELECT alert_id, policy_id, claim_id, rule, severity, detail, event_ts ", "FROM fraud_alerts"]},
  {"name": "ds_quar", "displayName": "Quarantined events",
   "queryLines": [
     "SELECT 'claim-events' AS stream, r AS failed_rule, count(*) AS events ",
     "FROM ops.quarantine_claim_events LATERAL VIEW explode(_failed_rules) t AS r GROUP BY r ",
     "UNION ALL ",
     "SELECT 'telematics-events' AS stream, r AS failed_rule, count(*) AS events ",
     "FROM ops.quarantine_telematics_events LATERAL VIEW explode(_failed_rules) t AS r GROUP BY r"]},
]

def counter_raw(name, title, ds, expr_name, expr, fmt):
    return {"widget": {"name": name, "queries": q(ds, [f(expr_name, expr)]),
        "spec": {"version": 2, "widgetType": "counter",
                 "encodings": {"value": {"fieldName": expr_name, "displayName": title, "format": fmt}},
                 "frame": {"showTitle": True, "title": title}}}}

s_layout = [{"widget": {"name": "s-header", "multilineTextboxSpec": {"lines": [
  "## Streaming: Real-time Claims and Fraud Alerts\n", "\n",
  "Events arrive through Kinesis, are validated and deduplicated in Silver, and feed the 5-minute KPIs and fraud rules. Window counts exclude events later than the 10 minute watermark."]}},
  "position": pos(0, 0, 12, 2)}]
s_layout += [
  dict(counter_raw("s-kpi-opened", "Claims opened", "ds_rt", "sum(claims_opened)", "SUM(`claims_opened`)", PLAIN0), position=pos(0, 2, 3, 3)),
  dict(counter_raw("s-kpi-amount", "Amount opened", "ds_rt", "sum(amount_opened)", "SUM(`amount_opened`)", USD), position=pos(3, 2, 3, 3)),
  dict(counter_raw("s-kpi-alerts", "Fraud alerts", "ds_fraud", "count(alert_id)", "COUNT(`alert_id`)", PLAIN0), position=pos(6, 2, 3, 3)),
  dict(counter_raw("s-kpi-quar", "Quarantined events", "ds_quar", "sum(events)", "SUM(`events`)", PLAIN0), position=pos(9, 2, 3, 3)),
]
s_layout.append({"widget": {"name": "s-claims-trend", "queries": q("ds_rt", [f("window_start", "`window_start`"), f("sum(claims_opened)", "SUM(`claims_opened`)"), f("sum(claims_paid)", "SUM(`claims_paid`)")]),
  "spec": {"version": 3, "widgetType": "line",
    "encodings": {"x": {"fieldName": "window_start", "scale": {"type": "temporal"}, "displayName": "Window"},
                  "y": {"scale": {"type": "quantitative"}, "fields": [
                      {"fieldName": "sum(claims_opened)", "displayName": "Opened"},
                      {"fieldName": "sum(claims_paid)", "displayName": "Paid"}]}},
    "frame": {"showTitle": True, "title": "Claims per 5 minutes"}}},
  "position": pos(0, 5, 8, 6)})
s_layout.append({"widget": {"name": "s-alerts-by-rule", "queries": q("ds_fraud", [f("rule", "`rule`"), f("count(alert_id)", "COUNT(`alert_id`)")]),
  "spec": {"version": 3, "widgetType": "bar",
    "encodings": {"x": {"fieldName": "rule", "scale": {"type": "categorical"}, "displayName": "Rule"},
                  "y": {"fieldName": "count(alert_id)", "scale": {"type": "quantitative"}, "displayName": "Alerts"}},
    "frame": {"showTitle": True, "title": "Fraud alerts by rule"}}},
  "position": pos(8, 5, 4, 6)})
fraud_cols = ["event_ts", "policy_id", "claim_id", "rule", "severity", "detail"]
s_layout.append({"widget": {"name": "s-alert-table", "queries": q("ds_fraud", [f(c, f"`{c}`") for c in fraud_cols], True),
  "spec": {"version": 2, "widgetType": "table",
    "encodings": {"columns": [{"fieldName": c, "displayName": c.replace("_", " ").title()} for c in fraud_cols]},
    "frame": {"showTitle": True, "title": "Fraud alerts"}}},
  "position": pos(0, 11, 8, 7)})
s_layout.append({"widget": {"name": "s-quarantine", "queries": q("ds_quar", [f("failed_rule", "`failed_rule`"), f("sum(events)", "SUM(`events`)")]),
  "spec": {"version": 3, "widgetType": "bar",
    "encodings": {"x": {"fieldName": "failed_rule", "scale": {"type": "categorical"}, "displayName": "Failed rule"},
                  "y": {"fieldName": "sum(events)", "scale": {"type": "quantitative"}, "displayName": "Events"}},
    "frame": {"showTitle": True, "title": "Quarantined events by failed rule"}}},
  "position": pos(8, 11, 4, 7)})

# ---------------- pipeline health page ----------------
datasets += [
  {"name": "ds_health", "displayName": "Pipeline health (daily)",
   "queryLines": ["SELECT day, pipeline, updates, succeeded, failed, avg_duration_seconds ",
                  "FROM ops.v_pipeline_health_daily"],
   "columns": [
     {"displayName": "Update Success Rate", "description": "Succeeded updates divided by all updates",
      "expression": "SUM(`succeeded`) * 1.0 / SUM(`updates`)"}]},
  {"name": "ds_jobruns", "displayName": "Job runs",
   "queryLines": ["SELECT job, run_id, started_at, duration_seconds, result_state ",
                  "FROM ops.v_job_runs ORDER BY started_at DESC"]},
]
h_layout = [{"widget": {"name": "h-header", "multilineTextboxSpec": {"lines": [
  "## Pipeline Health\n", "\n",
  "Pipeline updates and job runs from the Databricks system tables. Failed updates trigger an email through the job notification settings."]}},
  "position": pos(0, 0, 12, 2)}]
h_layout += [
  dict(counter_raw("h-kpi-updates", "Pipeline updates", "ds_health", "sum(updates)", "SUM(`updates`)", PLAIN0), position=pos(0, 2, 3, 3)),
  dict(counter_raw("h-kpi-failed", "Failed updates", "ds_health", "sum(failed)", "SUM(`failed`)", PLAIN0), position=pos(3, 2, 3, 3)),
  dict(counter("h-kpi-rate", "Update success rate", "ds_health", "Update Success Rate", PCT), position=pos(6, 2, 3, 3)),
  dict(counter_raw("h-kpi-dur", "Avg update duration (s)", "ds_health", "avg(avg_duration_seconds)", "AVG(`avg_duration_seconds`)", PLAIN0), position=pos(9, 2, 3, 3)),
]
h_layout.append({"widget": {"name": "h-updates-by-pipeline", "queries": q("ds_health", [f("pipeline", "`pipeline`"), f("sum(succeeded)", "SUM(`succeeded`)"), f("sum(failed)", "SUM(`failed`)")]),
  "spec": {"version": 3, "widgetType": "bar",
    "encodings": {"x": {"fieldName": "pipeline", "scale": {"type": "categorical"}, "displayName": "Pipeline"},
                  "y": {"scale": {"type": "quantitative"}, "fields": [
                      {"fieldName": "sum(succeeded)", "displayName": "Succeeded"},
                      {"fieldName": "sum(failed)", "displayName": "Failed"}]}},
    "frame": {"showTitle": True, "title": "Updates by pipeline"}}},
  "position": pos(0, 5, 6, 6)})
h_layout.append({"widget": {"name": "h-duration", "queries": q("ds_health", [f("pipeline", "`pipeline`"), f("avg(avg_duration_seconds)", "AVG(`avg_duration_seconds`)")]),
  "spec": {"version": 3, "widgetType": "bar",
    "encodings": {"x": {"fieldName": "pipeline", "scale": {"type": "categorical"}, "displayName": "Pipeline"},
                  "y": {"fieldName": "avg(avg_duration_seconds)", "scale": {"type": "quantitative"}, "displayName": "Avg seconds"}},
    "frame": {"showTitle": True, "title": "Average update duration (seconds)"}}},
  "position": pos(6, 5, 6, 6)})
run_cols = ["started_at", "job", "result_state", "duration_seconds", "run_id"]
h_layout.append({"widget": {"name": "h-job-runs", "queries": q("ds_jobruns", [f(c, f"`{c}`") for c in run_cols], True),
  "spec": {"version": 2, "widgetType": "table",
    "encodings": {"columns": [{"fieldName": c, "displayName": c.replace("_", " ").title()} for c in run_cols]},
    "frame": {"showTitle": True, "title": "Job runs"}}},
  "position": pos(0, 11, 12, 6)})

# ---------------- claim severity model page ----------------
datasets += [
  {"name": "ds_pred", "displayName": "Claim severity predictions",
   "queryLines": ["SELECT claim_id, claim_type, status, actual_amount, predicted_amount, abs_error ",
                  "FROM claim_severity_predictions"]},
  {"name": "ds_metrics", "displayName": "Model evaluation",
   "queryLines": ["SELECT model_version, training_rows, baseline_cv_mae, model_cv_mae, improvement_pct ",
                  "FROM ml.claim_severity_metrics WHERE promoted IS NOT FALSE ORDER BY trained_at DESC LIMIT 1"]},
]
m_layout = [{"widget": {"name": "m-header", "multilineTextboxSpec": {"lines": [
  "## Claim Severity Model\n", "\n",
  "Gradient boosting model on claim, policy, vehicle and customer attributes, registered in Unity Catalog. Errors are 5-fold cross-validated against a baseline that predicts the geometric mean (the mean on the log scale), and shown for the current champion. Predictions below are scored on the training claims, so use the cross-validated numbers for accuracy."]}},
  "position": pos(0, 0, 12, 2)}]
m_layout += [
  dict(counter_raw("m-kpi-model", "Model CV error (MAE)", "ds_metrics", "avg(model_cv_mae)", "AVG(`model_cv_mae`)", USD), position=pos(0, 2, 3, 3)),
  dict(counter_raw("m-kpi-base", "Baseline CV error (MAE)", "ds_metrics", "avg(baseline_cv_mae)", "AVG(`baseline_cv_mae`)", USD), position=pos(3, 2, 3, 3)),
  dict(counter_raw("m-kpi-imp", "Improvement over baseline (%)", "ds_metrics", "avg(improvement_pct)", "AVG(`improvement_pct`)", PLAIN1), position=pos(6, 2, 3, 3)),
  dict(counter_raw("m-kpi-rows", "Training claims", "ds_metrics", "sum(training_rows)", "SUM(`training_rows`)", PLAIN0), position=pos(9, 2, 3, 3)),
]
m_layout.append({"widget": {"name": "m-actual-vs-pred", "queries": q("ds_pred", [f("claim_type", "`claim_type`"), f("avg(actual_amount)", "AVG(`actual_amount`)"), f("avg(predicted_amount)", "AVG(`predicted_amount`)")]),
  "spec": {"version": 3, "widgetType": "bar",
    "encodings": {"x": {"fieldName": "claim_type", "scale": {"type": "categorical"}, "displayName": "Claim type"},
                  "y": {"scale": {"type": "quantitative"}, "fields": [
                      {"fieldName": "avg(actual_amount)", "displayName": "Actual"},
                      {"fieldName": "avg(predicted_amount)", "displayName": "Predicted"}]}},
    "mark": {"layout": "group"},
    "frame": {"showTitle": True, "title": "Average actual vs predicted claim amount by type"}}},
  "position": pos(0, 5, 7, 6)})
m_layout.append({"widget": {"name": "m-error-by-type", "queries": q("ds_pred", [f("claim_type", "`claim_type`"), f("avg(abs_error)", "AVG(`abs_error`)")]),
  "spec": {"version": 3, "widgetType": "bar",
    "encodings": {"x": {"fieldName": "claim_type", "scale": {"type": "categorical"}, "displayName": "Claim type"},
                  "y": {"fieldName": "avg(abs_error)", "scale": {"type": "quantitative"}, "displayName": "Mean absolute error"}},
    "frame": {"showTitle": True, "title": "Mean absolute error by type (training claims)"}}},
  "position": pos(7, 5, 5, 6)})
open_cols = ["claim_id", "claim_type", "status", "actual_amount", "predicted_amount"]
m_layout.append({"widget": {"name": "m-open-claims", "queries": q("ds_pred", [f(c, f"`{c}`") for c in open_cols], True),
  "spec": {"version": 2, "widgetType": "table",
    "encodings": {"columns": [{"fieldName": c, "displayName": c.replace("_", " ").title()} for c in open_cols]},
    "frame": {"showTitle": True, "title": "Claims with predicted amount"}}},
  "position": pos(0, 11, 12, 7)})

def filt(name, wtype, title, field, display, dsets):
    return {"widget": {"name": name,
      "queries": [{"name": f"{name}_{d}", "query": {"datasetName": d, "fields": [f(field, f"`{field}`")], "disaggregated": False}} for d in dsets],
      "spec": {"version": 2, "widgetType": wtype,
               "encodings": {"fields": [{"fieldName": field, "displayName": display, "queryName": f"{name}_{d}"} for d in dsets]},
               "frame": {"showTitle": True, "title": title}}}}

filters = [dict(filt("filter-month", "filter-date-range-picker", "Month", "month", "Month", ["ds_loss", "ds_freq", "ds_sev"]), position=pos(0, 0, 4, 2)),
           dict(filt("filter-region", "filter-multi-select", "Region", "region", "Region", ["ds_loss", "ds_freq", "ds_sev"]), position=pos(4, 0, 4, 2))]

dash = {"datasets": datasets,
  "pages": [
    {"name": "overview", "displayName": "Overview", "layout": layout, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1"},
    {"name": "streaming", "displayName": "Streaming", "layout": s_layout, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1"},
    {"name": "health", "displayName": "Pipeline health", "layout": h_layout, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1"},
    {"name": "model", "displayName": "Claim severity model", "layout": m_layout, "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1"},
    {"name": "filters", "displayName": "Filters", "layout": filters, "pageType": "PAGE_TYPE_GLOBAL_FILTERS", "layoutVersion": "GRID_V1"}],
  "uiSettings": {"theme": {
    "canvasBackgroundColor": {"light": "#FCFCFC", "dark": "#1F272D"},
    "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11171C"},
    "fontColor": {"light": "#11171C", "dark": "#E8ECF0"},
    "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
    "visualizationColors": ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#D55E00", "#56B4E9", "#F0E442"],
    "widgetHeaderAlignment": "LEFT"}}}
import pathlib
out = pathlib.Path(__file__).with_name("insurance_kpis.lvdash.json")
json.dump(dash, open(out, "w"), indent=2)
print("ok")
