USE iceberg.logs_db;

CREATE TABLE traffic_summary
WITH (format = 'PARQUET') AS
SELECT
    DATE(timestamp) AS date,
    HOUR(timestamp) AS hour,
    COUNT(*) AS total_endpoints,
    COUNT(DISTINCT clientip) AS unique_users,
    SUM(bytes) AS total_bytes
FROM cleaned_logs
GROUP BY
    DATE(timestamp),
    HOUR(timestamp);

CREATE TABLE bot_traffic
WITH (format = 'PARQUET') AS
SELECT DATE(timestamp) AS date, SUM(
        CASE
            WHEN is_bot THEN 1
            ELSE 0
        END
    ) AS bot_hits, SUM(
        CASE
            WHEN is_bot THEN 0
            ELSE 1
        END
    ) AS human_hits
FROM cleaned_logs
GROUP BY
    DATE(timestamp),
    HOUR(timestamp);

CREATE TABLE device_usage
WITH (format = 'PARQUET') AS
SELECT device, COUNT(*) AS hits, COUNT(DISTINCT clientip) AS unique_users
FROM cleaned_logs
WHERE
    is_bot = false
GROUP BY
    device;

CREATE TABLE http_errors
WITH (format = 'PARQUET') AS
SELECT response, COUNT(*) AS error_count
FROM cleaned_logs
WHERE
    response >= 400
GROUP BY
    response;

CREATE TABLE redirects
WITH (format = 'PARQUET') AS
SELECT endpoint, COUNT(*) AS redirects
FROM cleaned_logs
WHERE
    response IN (301, 302)
GROUP BY
    endpoint;

-- Với Trino/Presto
CREATE TABLE user_session
WITH (format = 'PARQUET') AS
SELECT
    clientip,
    session_id,
    MIN(timestamp) AS session_start,
    MAX(timestamp) AS session_end,
    COUNT(*) AS pages_viewed
FROM (
        SELECT *, SUM(new_session_flag) OVER (
                PARTITION BY
                    clientip
                ORDER BY timestamp
            ) AS session_id
        FROM (
                SELECT
                    *, CASE
                        WHEN date_diff (
                            'minute', LAG(timestamp) OVER (
                                PARTITION BY
                                    clientip
                                ORDER BY timestamp
                            ), timestamp
                        ) > 30 THEN 1
                        ELSE 0
                    END AS new_session_flag
                FROM cleaned_logs
            )
    )
GROUP BY
    clientip,
    session_id;

CREATE TABLE top_endpoints
WITH (format = 'PARQUET') AS
SELECT endpoint, COUNT(*) AS hits
FROM cleaned_logs
WHERE
    is_bot = false
GROUP BY
    endpoint;

CREATE TABLE top_products
WITH (format = 'PARQUET') AS
SELECT
    product,
    SUM(
        CASE
            WHEN is_bot then 1
            ELSE 0
        END
    ) AS bot_views,
    SUM(
        CASE
            WHEN is_bot then 0
            else 1
        END
    ) AS human_views
FROM cleaned_logs
GROUP BY
    product;