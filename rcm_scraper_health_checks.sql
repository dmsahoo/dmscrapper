-- Databricks notebook source
-- MAGIC %md
-- MAGIC # RCM scraper health checks (external workspace)
-- MAGIC Read only checks for every regulator: what is collected, the bookmark (watermark), failures, versions and the malware scan.
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Where to run** | External workspace (databrickswsext smbcsg devai), on a SQL warehouse or serverless |
-- MAGIC | **Tables** | scraping_catalog (one row per document, current version and scan verdict), scraping_audit_log (every run, category, item and file) |
-- MAGIC | **Changes data ?** | No. Every query is a SELECT |
-- MAGIC | **How to use** | Run all, or run one cell at a time. Each cell says what it shows and how to read it |

-- COMMAND ----------

/* Step 0: point every query at the scraper schema */
USE CATALOG ucaiextdev;
USE SCHEMA sng_rcm_ai;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part A: What is collected per regulator

-- COMMAND ----------

/* A1. Overview per regulator.
   documents         : different documents (links) collected
   with_versions     : documents that changed at least once (current_version above 1)
   oldest / newest   : the period covered, by the regulator's own date (item_date)
   first_collected   : when our scraper first saved a document of this regulator
   last_changed      : the last time something new or changed was saved
   last_seen         : the last time a run looked at this regulator (also when everything was SKIPPED) */
SELECT regulator_id,
       count(*)                                                  AS documents,
       count_if(content_format = 'PDF')                          AS pdf_documents,
       count_if(content_format = 'HTML')                         AS html_documents,
       count_if(current_version > 1)                             AS with_versions,
       min(item_date)                                            AS oldest_published,
       max(item_date)                                            AS newest_published,
       min(first_seen_sgt)                                       AS first_collected,
       max(last_changed_sgt)                                     AS last_changed,
       max(last_seen_sgt)                                        AS last_seen
FROM scraping_catalog
GROUP BY regulator_id
ORDER BY regulator_id;

-- COMMAND ----------

/* A2. Documents per regulator and category.
   Shows which website sections (categories from the regulator config) produced documents. */
SELECT regulator_id, category_id, content_format,
       count(*)        AS documents,
       max(item_date)  AS newest_published
FROM scraping_catalog
GROUP BY regulator_id, category_id, content_format
ORDER BY regulator_id, category_id, content_format;

-- COMMAND ----------

/* A3. Documents per month of publication, from 2026.
   A month with no row for a regulator that normally publishes every month is a gap. */
SELECT regulator_id,
       date_format(item_date, 'yyyy-MM')  AS published_month,
       count(*)                           AS documents
FROM scraping_catalog
WHERE item_date >= DATE'2026-01-01'
GROUP BY regulator_id, date_format(item_date, 'yyyy-MM')
ORDER BY regulator_id, published_month;

-- COMMAND ----------

/* A4. Documents collected per day (when our scraper saved them), last 30 days.
   A backfill shows as one big day. Daily runs show small numbers every day. */
SELECT to_date(last_changed_sgt)  AS collected_day,
       regulator_id,
       count(*)                   AS documents
FROM scraping_catalog
WHERE last_changed_sgt >= current_date() - INTERVAL 30 DAYS
GROUP BY to_date(last_changed_sgt), regulator_id
ORDER BY collected_day DESC, regulator_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part B: Runs and the bookmark (watermark)

-- COMMAND ----------

/* B1. The bookmark per regulator and the 31 day check.
   last_success_end : scan end date of the last fully successful scrape run (the bookmark)
   days_behind      : days between the bookmark and today
   state            : NEEDS_BACKFILL when above 31 days, so the next INCREMENTAL run will stop on purpose.
                      Fix: one CUSTOM run from last_success_end to today.
   A regulator with no successful run at all shows NO_SUCCESS_YET. */
WITH regs AS (
    SELECT DISTINCT regulator_id FROM scraping_audit_log WHERE stage = 'SCRAPE'
),
ok AS (
    SELECT regulator_id,
           max(scan_end_date)   AS last_success_end,
           max(event_time_sgt)  AS last_success_run
    FROM scraping_audit_log
    WHERE stage = 'SCRAPE' AND record_type = 'RUN' AND status = 'SUCCESS'
    GROUP BY regulator_id
)
SELECT r.regulator_id,
       o.last_success_end,
       o.last_success_run,
       datediff(current_date(), o.last_success_end)  AS days_behind,
       CASE WHEN o.last_success_end IS NULL THEN 'NO_SUCCESS_YET'
            WHEN datediff(current_date(), o.last_success_end) > 31 THEN 'NEEDS_BACKFILL'
            ELSE 'OK' END                             AS state
FROM regs r
LEFT JOIN ok o ON o.regulator_id = r.regulator_id
ORDER BY days_behind DESC NULLS FIRST;

-- COMMAND ----------

/* B2. The last 10 finished scrape runs per regulator, with their counts.
   RUNNING rows are left out: every run writes one when it starts and one more when it ends. */
SELECT regulator_id, run_id, status, scan_start_date, scan_end_date,
       items_found, documents_found, documents_new, documents_changed,
       documents_skipped, documents_failed, start_time_sgt, end_time_sgt, error_details
FROM (
    SELECT *, row_number() OVER (PARTITION BY regulator_id ORDER BY event_time_sgt DESC) AS n
    FROM scraping_audit_log
    WHERE stage = 'SCRAPE' AND record_type = 'RUN' AND status <> 'RUNNING'
)
WHERE n <= 10
ORDER BY regulator_id, end_time_sgt DESC;

-- COMMAND ----------

/* B3. Run results per day and regulator, last 14 days.
   A quick view of which regulators fail often. */
SELECT to_date(event_time_sgt)  AS run_day,
       regulator_id,
       count_if(status = 'SUCCESS')          AS success,
       count_if(status = 'PARTIAL_SUCCESS')  AS partial,
       count_if(status = 'FAILED')           AS failed
FROM scraping_audit_log
WHERE stage = 'SCRAPE' AND record_type = 'RUN' AND status <> 'RUNNING'
  AND event_time_sgt >= current_date() - INTERVAL 14 DAYS
GROUP BY to_date(event_time_sgt), regulator_id
ORDER BY run_day DESC, regulator_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part C: Failures

-- COMMAND ----------

/* C1. Failures in the last 7 days, grouped by reason.
   How to read error_category:
   SOURCE_UNAVAILABLE, timeouts, 403 : website or WAF, usually fixed by a later run
   INVALID_CONTENT                   : a link returned something that is not the expected file
   CONTENT_NOT_FOUND                 : an HTML page had no body text, check the page selectors
   Same regulator, same error, every day : likely code or a website layout change */
SELECT regulator_id, record_type, error_category,
       count(*)            AS failures,
       min(error_details)  AS example_error,
       max(event_time_sgt) AS last_seen
FROM scraping_audit_log
WHERE stage = 'SCRAPE' AND status = 'FAILED'
  AND event_time_sgt >= current_date() - INTERVAL 7 DAYS
GROUP BY regulator_id, record_type, error_category
ORDER BY failures DESC;

-- COMMAND ----------

/* C2. Failure details in the last 7 days (one row per failed category, item or file). */
SELECT event_time_sgt, regulator_id, run_id, record_type, category_id,
       item_title, document_url, error_category, error_details
FROM scraping_audit_log
WHERE stage = 'SCRAPE' AND status = 'FAILED' AND record_type <> 'RUN'
  AND event_time_sgt >= current_date() - INTERVAL 7 DAYS
ORDER BY event_time_sgt DESC;

-- COMMAND ----------

/* C3. Website sections (categories) that failed in the latest run of each regulator. */
WITH latest AS (
    SELECT regulator_id, max(run_id) AS run_id
    FROM scraping_audit_log
    WHERE stage = 'SCRAPE' AND record_type = 'RUN'
    GROUP BY regulator_id
)
SELECT a.regulator_id, a.run_id, a.category_id, a.category_name, a.status,
       a.items_found, a.documents_found, a.documents_failed, a.error_details
FROM scraping_audit_log a
JOIN latest l ON l.regulator_id = a.regulator_id AND l.run_id = a.run_id
WHERE a.record_type = 'CATEGORY'
ORDER BY a.regulator_id, a.category_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part D: Versioning and duplicates

-- COMMAND ----------

/* D1. Documents that changed at least once (same link, new content), newest change first.
   current_version 2 or more means the regulator changed the document after we first collected it. */
SELECT regulator_id, item_title, file_name, content_format, current_version,
       scrape_status, first_seen_sgt, last_changed_sgt, document_url
FROM scraping_catalog
WHERE current_version > 1
ORDER BY last_changed_sgt DESC;

-- COMMAND ----------

/* D2. NEW, CHANGED and SKIPPED files per regulator, last 30 days.
   After a backfill, NEW is high once. In daily runs most files are SKIPPED, and CHANGED is small. */
SELECT regulator_id,
       count_if(status = 'NEW')      AS new_files,
       count_if(status = 'CHANGED')  AS changed_files,
       count_if(status = 'SKIPPED')  AS skipped_files,
       count_if(status = 'FAILED')   AS failed_files
FROM scraping_audit_log
WHERE stage = 'SCRAPE' AND record_type = 'FILE'
  AND event_time_sgt >= current_date() - INTERVAL 30 DAYS
GROUP BY regulator_id
ORDER BY regulator_id;

-- COMMAND ----------

/* D3. Why files were skipped, last 30 days.
   SAME_URL_SAME_HASH  : same document, no change (normal)
   SAME_HASH_OTHER_URL : the same content is already stored under another link (duplicate)
   DUPLICATE_IN_RUN    : the same link or content appeared twice in one run */
SELECT regulator_id, skip_reason, count(*) AS files
FROM scraping_audit_log
WHERE stage = 'SCRAPE' AND record_type = 'FILE' AND status = 'SKIPPED'
  AND event_time_sgt >= current_date() - INTERVAL 30 DAYS
GROUP BY regulator_id, skip_reason
ORDER BY regulator_id, files DESC;

-- COMMAND ----------

/* D4. Version history of one document (change the title text to the one you want).
   One row per NEW or CHANGED event: shows when each version was saved. */
SELECT regulator_id, item_title, version, status, content_hash_sha256,
       file_size_bytes, event_time_sgt, run_id
FROM scraping_audit_log
WHERE stage = 'SCRAPE' AND record_type = 'FILE' AND status IN ('NEW', 'CHANGED')
  AND lower(item_title) LIKE lower('%Notice 652%')
ORDER BY item_title, version;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part E: Malware scan (Defender for Storage verdicts)
-- MAGIC The copy job only copies files whose verdict is **No threats found**. Anything else stays in the external zone.

-- COMMAND ----------

/* E1. Scan verdicts per regulator.
   WAITING          : no verdict read yet (the scan verdict job runs at 02:00 and 05:00)
   No threats found : clean, will be copied to the internal workspace
   Any other value  : not clean or scan problem, never copied (see E3) */
SELECT regulator_id,
       coalesce(malware_scan_verdict, 'WAITING')  AS verdict,
       count(*)                                   AS documents
FROM scraping_catalog
GROUP BY regulator_id, coalesce(malware_scan_verdict, 'WAITING')
ORDER BY regulator_id, verdict;

-- COMMAND ----------

/* E2. Files waiting for a verdict, with how long they have waited.
   Waiting more than 24 hours usually means the scan verdict job did not run, or has no access
   to the landing storage (the credential grant), or Defender has not tagged the blob yet. */
SELECT regulator_id, file_name, current_version, last_changed_sgt,
       round((unix_timestamp(current_timestamp()) - unix_timestamp(last_changed_sgt)) / 3600, 1)  AS hours_waiting,
       raw_file_path
FROM scraping_catalog
WHERE malware_scan_verdict IS NULL
ORDER BY last_changed_sgt;

-- COMMAND ----------

/* E3. SECURITY CHECK: files with a verdict other than clean.
   Expected result: no rows. Any row must be reported to the security team, and the file is not copied. */
SELECT regulator_id, file_name, current_version, malware_scan_verdict,
       scan_timestamp_sgt, document_url, raw_file_path
FROM scraping_catalog
WHERE malware_scan_verdict IS NOT NULL
  AND malware_scan_verdict <> 'No threats found'
ORDER BY scan_timestamp_sgt DESC;

-- COMMAND ----------

/* E4. The last 10 scan verdict runs (all regulators). */
SELECT run_id, regulator_id, status, start_time_sgt, end_time_sgt,
       documents_found, documents_failed, error_details
FROM (
    SELECT *, row_number() OVER (ORDER BY event_time_sgt DESC) AS n
    FROM scraping_audit_log
    WHERE stage = 'SCAN' AND record_type = 'RUN' AND status <> 'RUNNING'
)
WHERE n <= 10
ORDER BY end_time_sgt DESC;

-- COMMAND ----------

/* E5. Scan results per file in the last 7 days.
   SCANNED : verdict read. WAITING : Defender has no result yet, tried again on the next run. FAILED : could not read the tag. */
SELECT regulator_id, status, malware_scan_verdict, count(*) AS files,
       min(error_details) AS example_error
FROM scraping_audit_log
WHERE stage = 'SCAN' AND record_type = 'FILE'
  AND event_time_sgt >= current_date() - INTERVAL 7 DAYS
GROUP BY regulator_id, status, malware_scan_verdict
ORDER BY regulator_id, status;

-- COMMAND ----------

/* E6. Time from collection to clean verdict, per regulator (documents changed in the last 30 days).
   Shows how long a new document waits before it can be copied to the internal workspace. */
SELECT regulator_id,
       count(*)  AS scanned_documents,
       round(avg((unix_timestamp(scan_timestamp_sgt) - unix_timestamp(last_changed_sgt)) / 3600), 1)  AS avg_hours_to_verdict,
       round(max((unix_timestamp(scan_timestamp_sgt) - unix_timestamp(last_changed_sgt)) / 3600), 1)  AS max_hours_to_verdict
FROM scraping_catalog
WHERE scan_timestamp_sgt IS NOT NULL
  AND last_changed_sgt >= current_date() - INTERVAL 30 DAYS
GROUP BY regulator_id
ORDER BY regulator_id;
