/* ============================================================================
   SMBC RCM UC1: daily pipeline check, from scraping to the app
   Where to run : INTERNAL workspace, SQL Editor (it can read the external catalog read only)
   Changes data : No. Every query is a SELECT
   Which day    : today in Singapore time. For another day, replace the first line of each query:
                  SELECT DATE'2026-12-21' AS d
   Note         : the scan verdict job runs at 02:00 and 05:00. Documents collected after the
                  05:00 run get their verdict the next morning, so they show WAITING until then.
   ============================================================================ */


/* Q1. Scraper runs today, per regulator.
   Pass: every regulator SUCCESS. documents_new plus documents_changed is what goes down the pipeline. */
WITH p AS (SELECT to_date(from_utc_timestamp(current_timestamp(), 'Asia/Singapore')) AS d)
SELECT a.regulator_id, a.status, a.scan_start_date, a.scan_end_date,
       a.documents_found, a.documents_new, a.documents_changed, a.documents_skipped, a.documents_failed,
       a.end_time_sgt, a.error_details
FROM ucaiextdev.sng_rcm_ai.scraping_audit_log a, p
WHERE a.stage = 'SCRAPE' AND a.record_type = 'RUN' AND a.status <> 'RUNNING'
  AND a.event_time_sgt >= p.d
ORDER BY a.regulator_id, a.end_time_sgt;


/* Q2. The funnel: documents collected today (new or changed), and how far each stage got.
   One row per regulator plus a TOTAL row.
   How to read: each column should be equal to the one before it, unless the document is still
   waiting (verdict) or a stage failed. Q3 lists the documents that stopped, with the reason. */
WITH p AS (SELECT to_date(from_utc_timestamp(current_timestamp(), 'Asia/Singapore')) AS d),
docs AS (
    SELECT c.regulator_id, c.document_id, c.current_version AS version, c.malware_scan_verdict
    FROM ucaiextdev.sng_rcm_ai.scraping_catalog c, p
    WHERE c.last_changed_sgt >= p.d
),
chunks AS (
    SELECT document_id, version, COUNT(*) AS chunks
    FROM ucaidev.sng_rcm_gold.document_chunks
    GROUP BY document_id, version
),
s AS (
    SELECT d.*, cl.copy_status, dc.parse_status, ch.chunks, a.analysis_status,
           CASE WHEN v.document_id IS NOT NULL THEN 1 ELSE 0 END AS in_app
    FROM docs d
    LEFT JOIN ucaidev.sng_rcm_bronze.document_copy_log cl
           ON cl.document_id = d.document_id AND cl.version = d.version
    LEFT JOIN ucaidev.sng_rcm_silver.document_content dc
           ON dc.document_id = d.document_id AND dc.version = d.version
    LEFT JOIN chunks ch
           ON ch.document_id = d.document_id AND ch.version = d.version
    LEFT JOIN ucaidev.sng_rcm_gold.document_analysis a
           ON a.document_id = d.document_id AND a.version = d.version
    LEFT JOIN ucaidev.sng_rcm_gold.v_document_analysis_latest v
           ON v.document_id = d.document_id AND v.version = d.version
)
SELECT coalesce(regulator_id, 'TOTAL')                                                   AS regulator_id,
       COUNT(*)                                                                           AS s1_collected,
       COUNT_IF(malware_scan_verdict IS NULL)                                             AS s2a_waiting_verdict,
       COUNT_IF(malware_scan_verdict = 'No threats found')                                AS s2b_verdict_clean,
       COUNT_IF(malware_scan_verdict IS NOT NULL AND malware_scan_verdict <> 'No threats found') AS s2c_not_clean,
       COUNT_IF(copy_status = 'COPIED')                                                   AS s3_copied,
       COUNT_IF(parse_status = 'PARSED')                                                  AS s4a_parsed,
       COUNT_IF(parse_status = 'FAILED')                                                  AS s4b_parse_failed,
       COUNT_IF(chunks > 0)                                                               AS s5a_chunked_docs,
       SUM(coalesce(chunks, 0))                                                           AS s5b_chunks,
       COUNT_IF(analysis_status = 'VALIDATED')                                            AS s6a_validated,
       COUNT_IF(analysis_status = 'FLAGGED')                                              AS s6b_flagged,
       SUM(in_app)                                                                        AS s7_in_app
FROM s
GROUP BY ROLLUP(regulator_id)
ORDER BY regulator_id NULLS LAST;


/* Q3. Documents collected today that did NOT reach the app, with the stage where they stopped
   and the reason. Pass: no rows, or only 1_WAITING_VERDICT rows (they continue tomorrow). */
WITH p AS (SELECT to_date(from_utc_timestamp(current_timestamp(), 'Asia/Singapore')) AS d),
docs AS (
    SELECT c.regulator_id, c.document_id, c.current_version AS version, c.item_title,
           c.malware_scan_verdict, c.last_changed_sgt
    FROM ucaiextdev.sng_rcm_ai.scraping_catalog c, p
    WHERE c.last_changed_sgt >= p.d
),
chunks AS (
    SELECT document_id, version, COUNT(*) AS chunks
    FROM ucaidev.sng_rcm_gold.document_chunks
    GROUP BY document_id, version
),
s AS (
    SELECT d.*, cl.copy_status, cl.copy_error_details, dc.parse_status, dc.parse_error, ch.chunks,
           a.analysis_status, a.check_problems,
           CASE WHEN v.document_id IS NOT NULL THEN 1 ELSE 0 END AS in_app
    FROM docs d
    LEFT JOIN ucaidev.sng_rcm_bronze.document_copy_log cl
           ON cl.document_id = d.document_id AND cl.version = d.version
    LEFT JOIN ucaidev.sng_rcm_silver.document_content dc
           ON dc.document_id = d.document_id AND dc.version = d.version
    LEFT JOIN chunks ch
           ON ch.document_id = d.document_id AND ch.version = d.version
    LEFT JOIN ucaidev.sng_rcm_gold.document_analysis a
           ON a.document_id = d.document_id AND a.version = d.version
    LEFT JOIN ucaidev.sng_rcm_gold.v_document_analysis_latest v
           ON v.document_id = d.document_id AND v.version = d.version
),
staged AS (
    SELECT *,
           CASE WHEN malware_scan_verdict IS NULL                      THEN '1_WAITING_VERDICT'
                WHEN malware_scan_verdict <> 'No threats found'        THEN '2_NOT_CLEAN'
                WHEN copy_status IS NULL                               THEN '3_NOT_COPIED_YET'
                WHEN copy_status <> 'COPIED'                           THEN '3_COPY_FAILED'
                WHEN parse_status IS NULL                              THEN '4_NOT_PARSED_YET'
                WHEN parse_status <> 'PARSED'                          THEN '4_PARSE_FAILED'
                WHEN coalesce(chunks, 0) = 0                           THEN '5_NOT_CHUNKED'
                WHEN analysis_status IS NULL                           THEN '6_NOT_ANALYSED_YET'
                WHEN analysis_status = 'FLAGGED'                       THEN '6_FLAGGED'
                WHEN in_app = 0                                        THEN '7_NOT_IN_APP'
                ELSE 'COMPLETE' END AS stopped_at
    FROM s
)
SELECT stopped_at, regulator_id, document_id, version, item_title, last_changed_sgt,
       coalesce(copy_error_details, parse_error, check_problems) AS reason
FROM staged
WHERE stopped_at <> 'COMPLETE'
ORDER BY stopped_at, regulator_id, item_title;


/* Q4. Vector index check.
   Compare total_chunks with the row count of the index sng_rcm_ai.idx_document_chunks
   (Catalog Explorer, the index page, Overview). Pass: the two numbers are equal. */
SELECT COUNT(*) AS total_chunks
FROM ucaidev.sng_rcm_gold.document_chunks;
