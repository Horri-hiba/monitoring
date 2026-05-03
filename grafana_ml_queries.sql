# ============================================================
# GRAFANA — Requêtes Trino pour les panels ML Gold
# Datasource : Trino (déjà configuré dans ton Grafana)
# Catalog    : iceberg
# ============================================================


# ──────────────────────────────────────────────────────────────
# PANEL 1 : Time series — score d'anomalie moyen par heure
# Type Grafana : Time series
# ──────────────────────────────────────────────────────────────
SELECT
    date_trunc('hour', ts)          AS time,
    round(avg(anomaly_score), 3)    AS avg_anomaly_score,
    sum(is_ml_anomaly)              AS nb_ml_anomalies,
    sum(rule_anomaly)               AS nb_rule_anomalies
FROM iceberg.gold.fg_anomaly_scores
WHERE ts >= now() - interval '7' day
GROUP BY date_trunc('hour', ts)
ORDER BY time;


# ──────────────────────────────────────────────────────────────
# PANEL 2 : Table — Top 20 IPs les plus suspectes (ML)
# Type Grafana : Table
# ──────────────────────────────────────────────────────────────
SELECT
    srcip,
    count(*)                            AS nb_events,
    round(avg(anomaly_score), 3)        AS avg_score,
    sum(is_ml_anomaly)                  AS ml_anomalies,
    sum(rule_anomaly)                   AS rule_anomalies,
    round(avg(latency), 2)              AS avg_latency_ms,
    sum(total_bytes)                    AS total_bytes,
    max(ts)                             AS derniere_activite
FROM iceberg.gold.fg_anomaly_scores
GROUP BY srcip
ORDER BY avg_score DESC
LIMIT 20;


# ──────────────────────────────────────────────────────────────
# PANEL 3 : Stat — Comparaison ML vs règle
# Type Grafana : Stat (2 valeurs côte à côte)
# ──────────────────────────────────────────────────────────────
SELECT
    round(100.0 * sum(rule_anomaly)   / count(*), 1) AS pct_regle,
    round(100.0 * sum(is_ml_anomaly)  / count(*), 1) AS pct_ml
FROM iceberg.gold.fg_anomaly_scores;


# ──────────────────────────────────────────────────────────────
# PANEL 4 : Bar chart — Distribution des catégories LLM
# Type Grafana : Bar chart
# ──────────────────────────────────────────────────────────────
SELECT
    category,
    sum(nb_occurrences)     AS total_occurrences,
    count(*)                AS nb_messages_distincts
FROM iceberg.gold.fg_log_labels
GROUP BY category
ORDER BY total_occurrences DESC;


# ──────────────────────────────────────────────────────────────
# PANEL 5 : Table enrichie — Messages avec résumé LLM
# Type Grafana : Table
# ──────────────────────────────────────────────────────────────
SELECT
    l.category,
    l.resume_fr,
    l.nb_occurrences,
    l.message_text
FROM iceberg.gold.fg_log_labels l
ORDER BY l.nb_occurrences DESC
LIMIT 50;


# ──────────────────────────────────────────────────────────────
# PANEL 6 : Top catégories parmi les anomalies ML
# Type Grafana : Pie chart
# (jointure entre les deux tables Gold)
# ──────────────────────────────────────────────────────────────
SELECT
    l.category,
    count(*)                AS nb_anomalies_ml
FROM iceberg.gold.fg_anomaly_scores s
JOIN iceberg.gold.fg_log_labels l
    ON s.service = l.message_text
    OR s.srcip   = l.message_text  -- fallback
WHERE s.is_ml_anomaly = 1
GROUP BY l.category
ORDER BY nb_anomalies_ml DESC;


# ──────────────────────────────────────────────────────────────
# PANEL 7 : Heatmap — score anomalie par IP × heure
# Type Grafana : Heatmap
# ──────────────────────────────────────────────────────────────
SELECT
    hour(ts)                        AS heure,
    srcip,
    round(avg(anomaly_score), 3)    AS score
FROM iceberg.gold.fg_anomaly_scores
GROUP BY hour(ts), srcip
ORDER BY score DESC;
