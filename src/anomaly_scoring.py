"""Transparent IQR anomaly heuristic on delivery delay + documented operational risk formula (POC heuristic, not a trained model).

Reference population = delay_hours of all shipments delivered and visible in the SAME snapshot (point-in-time safe).
threshold = max(Q3 + k*IQR, min_threshold_hours)      score = (delay - Q3) / IQR        (IQR-distance above Q3)
If baseline_n < min_baseline_n or IQR = 0 -> NOT_SCORED (no fabricated score).
risk_score = w_anom*is_anomaly + w_overdue*is_overdue_undelivered + w_missing*missing_event_indicator ; HIGH if >= high_risk_at
"""
from sql_client import CONFIG, execute

SQL = """
MERGE INTO raja_b.gold.operational_risk t USING (
  WITH f AS (SELECT * FROM raja_b.gold.shipment_features WHERE snapshot_id = :snap),
  base AS (SELECT count(delay_hours) AS n, percentile(delay_hours, 0.25) AS q1, percentile(delay_hours, 0.5) AS med, percentile(delay_hours, 0.75) AS q3
           FROM f WHERE is_delivered),
  s AS (SELECT f.*, base.n, base.q1, base.med, base.q3, base.q3 - base.q1 AS iqr,
          greatest(base.q3 + CAST(:k AS DOUBLE) * (base.q3 - base.q1), CAST(:minthr AS DOUBLE)) AS thr,
          (base.n >= CAST(:minn AS INT) AND base.q3 - base.q1 > 0) AS scorable FROM f CROSS JOIN base)
  SELECT snapshot_id, as_of_timestamp, knowledge_cutoff, current_timestamp() AS feature_generated_at, shipment_id,
         'delay_hours' AS input_metric, delay_hours AS metric_value, n AS baseline_n, q1 AS baseline_q1, med AS baseline_median,
         q3 AS baseline_q3, iqr AS baseline_iqr, CASE WHEN scorable THEN thr END AS threshold,
         CASE WHEN scorable AND is_delivered THEN round((delay_hours - q3) / iqr, 3) END AS anomaly_score,
         CASE WHEN NOT is_delivered THEN 'NOT_APPLICABLE_UNDELIVERED' WHEN NOT scorable THEN 'NOT_SCORED_INSUFFICIENT_BASELINE'
              WHEN delay_hours > thr THEN 'ANOMALY' ELSE 'NORMAL' END AS anomaly_status,
         (is_delivered AND scorable AND delay_hours > thr) AS is_anomaly,
         CASE WHEN NOT is_delivered THEN 'No delivery observed by cutoff; metric undefined'
              WHEN NOT scorable THEN concat('Baseline n=', n, ' < ', :minn, ' or IQR=0; not scored')
              WHEN delay_hours > thr THEN concat('delay_hours ', delay_hours, ' > threshold ', round(thr,2), ' (max(Q3 ', round(q3,2), ' + ', :k, ' x IQR ', round(iqr,2), ', min ', :minthr, '); baseline n=', n, ')')
              ELSE concat('delay_hours ', delay_hours, ' <= threshold ', round(thr,2)) END AS anomaly_reason,
         is_overdue_undelivered, missing_event_indicator,
         round(CAST(:wa AS DOUBLE) * CAST(is_delivered AND scorable AND delay_hours > thr AS INT) + CAST(:wo AS DOUBLE) * CAST(is_overdue_undelivered AS INT) + CAST(:wm AS DOUBLE) * CAST(missing_event_indicator AS INT), 3) AS risk_score,
         CASE WHEN CAST(:wa AS DOUBLE) * CAST(is_delivered AND scorable AND delay_hours > thr AS INT) + CAST(:wo AS DOUBLE) * CAST(is_overdue_undelivered AS INT) + CAST(:wm AS DOUBLE) * CAST(missing_event_indicator AS INT) >= CAST(:hi AS DOUBLE) THEN 'HIGH'
              WHEN CAST(:wa AS DOUBLE) * CAST(is_delivered AND scorable AND delay_hours > thr AS INT) + CAST(:wo AS DOUBLE) * CAST(is_overdue_undelivered AS INT) + CAST(:wm AS DOUBLE) * CAST(missing_event_indicator AS INT) > 0 THEN 'MEDIUM' ELSE 'LOW' END AS risk_level,
         'IQR heuristic (POC, uncalibrated)' AS method
  FROM s) s
ON t.snapshot_id = s.snapshot_id AND t.shipment_id = s.shipment_id
WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"""

def score(snapshot_id):
    a, w = CONFIG["anomaly"], CONFIG["risk_weights"]
    execute(SQL, {"snap": snapshot_id, "k": a["iqr_multiplier"], "minthr": a["min_threshold_hours"], "minn": a["min_baseline_n"],
                  "wa": w["anomaly"], "wo": w["overdue_undelivered"], "wm": w["missing_event"], "hi": w["high_risk_at"]})
