-- Databricks notebook source
-- MAGIC %md
-- MAGIC # RCM scraper: coverage checks against the AIO regulator prompts (external workspace)
-- MAGIC Read only checks that every regulator collected the right data for the categories its AIO prompt asks for.
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Where to run** | External workspace (databrickswsext smbcsg devai), SQL warehouse or serverless |
-- MAGIC | **Tables** | ucaiextdev.sng_rcm_ai.scraping_catalog and scraping_audit_log |
-- MAGIC | **Changes data ?** | No. Every query is a SELECT |
-- MAGIC | **Scan period** | Set the two widgets at the top (scan_start, scan_end). Only these values change between runs |
-- MAGIC | **Companion file** | rcm_scraper_health_checks.sql (runs, bookmark, failures, malware scan) |
-- MAGIC
-- MAGIC **How the prompts map to the scraper:** each AIO prompt has a coverage checklist (for example MAS: 9 categories).
-- MAGIC Each checklist item is one category_id in the regulator config. Part 0 holds that list. If a prompt changes, update Part 0 first.

-- COMMAND ----------

CREATE WIDGET TEXT scan_start DEFAULT '2026-11-01';
CREATE WIDGET TEXT scan_end   DEFAULT '2026-11-30';

-- COMMAND ----------

USE CATALOG ucaiextdev;
USE SCHEMA sng_rcm_ai;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 0: Expected coverage from the AIO prompts
-- MAGIC One row per prompt category. expected_format says what the category should produce:
-- MAGIC PDF (documents only), HTML (page snapshot only) or ANY (both allowed).

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW expected_coverage AS
SELECT * FROM VALUES
  ('MAS', '1_NOTICES',                                'Notices (new Notices and amendments)',          'PDF'),
  ('MAS', '2_CONSULTATION_PAPERS',                    'Consultation Papers',                           'PDF'),
  ('MAS', '3_RESPONSES_TO_FEEDBACK',                  'Responses to Feedback',                         'PDF'),
  ('MAS', '4_GUIDELINES',                             'Guidelines (new and revised)',                  'PDF'),
  ('MAS', '5_INFORMATION_PAPERS',                     'Information Papers',                            'PDF'),
  ('MAS', '6_CIRCULARS_AND_ADVISORIES',               'Circulars and Advisories',                      'PDF'),
  ('MAS', '7_ENFORCEMENT_ACTIONS',                    'Enforcement Actions',                           'ANY'),
  ('MAS', '8_SPEECHES',                               'Speeches by MD, DMDs, AMDs',                    'ANY'),
  ('MAS', '9_MEDIA_RELEASES',                         'Press Releases and Media Statements',           'ANY'),
  ('ACRA', '1A_PRACTICE_DIRECTIONS',                  'Practice Directions',                           'ANY'),
  ('ACRA', '1B_REGISTRARS_INTERPRETATIONS',           'Registrar Interpretations',                     'ANY'),
  ('ACRA', '1C_AUDIT_PRACTICE_BULLETINS',             'Audit Practice Bulletins',                      'ANY'),
  ('ACRA', '2_NOTICES_AND_CIRCULARS',                 'Notices and Circulars',                         'ANY'),
  ('ACRA', '3_LEGISLATION_UPDATES',                   'Legislation Updates',                           'ANY'),
  ('ACRA', '4_POLICY_AND_CONSULTATIONS',              'Policy and Consultations',                      'ANY'),
  ('ACRA', '5_NEWS_ANNOUNCEMENTS',                    'News Announcements',                            'ANY'),
  ('MHA', '1_INTERNAL_SECURITY_ACT_ORDERS',           'Internal Security Act Orders',                  'ANY'),
  ('MHA', '2_JOINT_ADVISORIES_AND_GUIDANCE',          'Joint Advisories and Guidance',                 'ANY'),
  ('MHA', '3_PRESS_RELEASES_AND_MINISTERIAL_STATEMENTS', 'Press Releases and Ministerial Statements',  'HTML'),
  ('MHA', '4_COUNTER_TERRORISM_DESIGNATIONS',         'Counter Terrorism Designations',                'HTML'),
  ('MOM', '1_WORK_PASS_POLICY',                       'Work Pass Policy and Thresholds',               'ANY'),
  ('MOM', '2_EMPLOYMENT_LEGISLATION',                 'Employment Legislation and Tripartite Standards','ANY'),
  ('MOM', '3_NEWSROOM',                               'Newsroom',                                      'ANY'),
  ('MOM', '4_WORKPLACE_SAFETY_AND_HEALTH',            'Workplace Safety and Health',                   'ANY'),
  ('MOM', '5_OPERATIONAL_ESERVICES',                  'Operational eServices',                         'ANY'),
  ('PARLIAMENT', '1_FS_CROSS_CUTTING_BILLS',          'FS and Cross Cutting Bills (Tiers 1 and 2)',    'PDF'),
  ('PARLIAMENT', '2_NON_FS_BILLS',                    'Non FS Bills (Tier 2 awareness)',               'PDF'),
  ('PARLIAMENT', '3_MINISTERIAL_STATEMENTS_HANSARD_FS', 'Ministerial Statements and Hansard on FS',    'HTML'),
  ('PARLIAMENT', '4_COMMENCEMENT_GAZETTED_ACTS',      'Commencement Notifications and Gazetted Acts',  'PDF'),
  ('PDPC', '1_MEDIA_RELEASES',                        'Press Releases and Media Statements',           'ANY'),
  ('PDPC', '2_ADVISORY_GUIDELINES',                   'Advisory Guidelines',                           'ANY'),
  ('PDPC', '3_PUBLIC_CONSULTATIONS',                  'Public Consultations',                          'ANY'),
  ('PDPC', '4_RESPONSES_TO_FEEDBACK',                 'Responses to Feedback',                         'PDF'),
  ('PDPC', '5_COMMISSION_DECISIONS',                  'Commission Decisions',                          'ANY'),
  ('PDPC', '6_VOLUNTARY_UNDERTAKINGS',                'Voluntary Undertakings',                        'ANY'),
  ('PDPC', '7A_ADVISORIES',                           'Advisories',                                    'ANY'),
  ('PDPC', '7B_SECTOR_GUIDANCE',                      'Sector Specific Guidelines',                    'ANY'),
  ('REACH', '1_FINANCIAL_SECTOR_CONSULTATIONS',       'Financial Sector Consultations',                'ANY'),
  ('REACH', '2_CROSS_CUTTING_CONSULTATIONS_FS_IMPACT','Cross Cutting Consultations with FS Impact',    'ANY'),
  ('REACH', '3_UPCOMING_AND_ONGOING_CONSULTATIONS',   'Upcoming and Ongoing Consultations',            'ANY'),
  ('SSO', '1_ACTS_SUPPLEMENT_NEW_ACTS',               'Acts Supplement (New Acts)',                    'ANY'),
  ('SSO', '2_ACTS_SUPPLEMENT_AMENDMENT_ACTS',         'Acts Supplement (Amendment Acts)',              'ANY'),
  ('SSO', '3_SL_SUPPLEMENT',                          'SL Supplement (Subsidiary Legislation)',        'ANY'),
  ('SSO', '4_BILLS_SUPPLEMENT',                       'Bills Supplement',                              'ANY')
AS t(regulator_id, category_id, prompt_category, expected_format);

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW regulator_hosts AS
SELECT * FROM VALUES
  ('MAS', 'www.mas.gov.sg'),
  ('ACRA', 'www.acra.gov.sg'), ('ACRA', 'isomer-user-content.by.gov.sg'),
  ('MHA', 'www.mha.gov.sg'),
  ('MOM', 'www.mom.gov.sg'),
  ('PDPC', 'www.pdpc.gov.sg'),
  ('REACH', 'www.reach.gov.sg'),
  ('SSO', 'sso.agc.gov.sg'),
  ('PARLIAMENT', 'www.parliament.gov.sg'), ('PARLIAMENT', 'sprs.parl.gov.sg'), ('PARLIAMENT', 'www.egazette.gov.sg')
AS t(regulator_id, host);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 1: Was every prompt category scanned ?

-- COMMAND ----------

/* 1.1 COVERAGE LOG for the scan period, in the same shape the AIO prompt asks for:
   every prompt category with its item count, or No items found in scan period.
   last_status : the status of that category in the latest run that overlaps the period.
   covered_from, covered_to : the dates successful runs of this category actually scanned.
   NOT SCANNED : the category never ran for this period. This is a coverage gap, not an empty month.
   PARTIAL     : successful runs did not cover the whole period (for example ACRA before the firewall fix). */
WITH cover AS (
    SELECT regulator_id, category_id,
           min(scan_start_date) AS covered_from, max(scan_end_date) AS covered_to
    FROM scraping_audit_log
    WHERE stage = 'SCRAPE' AND record_type = 'CATEGORY' AND status IN ('SUCCESS', 'PARTIAL_SUCCESS')
      AND scan_start_date <= CAST(:scan_end AS DATE)
      AND scan_end_date   >= CAST(:scan_start AS DATE)
    GROUP BY regulator_id, category_id
),
runs AS (
    SELECT a.regulator_id, a.category_id, a.status, a.items_found, a.documents_found,
           a.error_details,
           row_number() OVER (PARTITION BY a.regulator_id, a.category_id ORDER BY a.event_time_sgt DESC) AS n
    FROM scraping_audit_log a
    WHERE a.stage = 'SCRAPE' AND a.record_type = 'CATEGORY' AND a.status <> 'RUNNING'
      AND a.scan_start_date <= CAST(:scan_end AS DATE)
      AND a.scan_end_date   >= CAST(:scan_start AS DATE)
),
items AS (
    SELECT regulator_id, category_id, count(DISTINCT coalesce(source_url, document_url)) AS items_in_period,
           count(*) AS documents_in_period
    FROM scraping_catalog
    WHERE item_date BETWEEN CAST(:scan_start AS DATE) AND CAST(:scan_end AS DATE)
    GROUP BY regulator_id, category_id
)
SELECT e.regulator_id, e.category_id, e.prompt_category,
       coalesce(i.items_in_period, 0)      AS items_in_period,
       coalesce(i.documents_in_period, 0)  AS documents_in_period,
       coalesce(r.status, 'NOT SCANNED')   AS last_status,
       v.covered_from, v.covered_to,
       CASE WHEN r.status IS NULL THEN 'GAP: category not scanned for this period'
            WHEN v.covered_from IS NULL THEN 'GAP: no successful run for this period, see error'
            WHEN v.covered_from > CAST(:scan_start AS DATE) OR v.covered_to < CAST(:scan_end AS DATE)
                 THEN 'PARTIAL: period only partly scanned'
            WHEN coalesce(i.items_in_period, 0) = 0 THEN 'No items found in scan period'
            ELSE 'OK' END                  AS coverage_result,
       r.error_details
FROM expected_coverage e
LEFT JOIN runs r  ON r.regulator_id = e.regulator_id AND r.category_id = e.category_id AND r.n = 1
LEFT JOIN items i ON i.regulator_id = e.regulator_id AND i.category_id = e.category_id
LEFT JOIN cover v ON v.regulator_id = e.regulator_id AND v.category_id = e.category_id
ORDER BY e.regulator_id, e.category_id;

-- COMMAND ----------

/* 1.2 Summary per regulator for the scan period. Expected: gaps = 0 for every enabled regulator.
   ACRA and PARLIAMENT show gaps until the firewall for isomer and e-Gazette is opened. */
WITH runs AS (
    SELECT regulator_id, category_id, max_by(status, event_time_sgt) AS status
    FROM scraping_audit_log
    WHERE stage = 'SCRAPE' AND record_type = 'CATEGORY' AND status <> 'RUNNING'
      AND scan_start_date <= CAST(:scan_end AS DATE)
      AND scan_end_date   >= CAST(:scan_start AS DATE)
    GROUP BY regulator_id, category_id
)
SELECT e.regulator_id,
       count(*)                                                       AS prompt_categories,
       count_if(r.status IN ('SUCCESS', 'PARTIAL_SUCCESS'))           AS scanned,
       count_if(r.status = 'FAILED')                                  AS failed,
       count_if(r.status IS NULL)                                     AS not_scanned,
       count_if(r.status IS NULL OR r.status = 'FAILED')              AS gaps
FROM expected_coverage e
LEFT JOIN runs r ON r.regulator_id = e.regulator_id AND r.category_id = e.category_id
GROUP BY e.regulator_id
ORDER BY gaps DESC, e.regulator_id;

-- COMMAND ----------

/* 1.3 Categories collected that are NOT in any prompt checklist.
   Expected: no rows. A row means a config category was added without a prompt behind it,
   or the category was renamed in the config. */
SELECT c.regulator_id, c.category_id, count(*) AS documents, max(c.item_date) AS newest
FROM scraping_catalog c
LEFT ANTI JOIN expected_coverage e ON e.regulator_id = c.regulator_id AND e.category_id = c.category_id
GROUP BY c.regulator_id, c.category_id
ORDER BY c.regulator_id, c.category_id;

-- COMMAND ----------

/* 1.4 Count reconciliation per category in the latest run that overlaps the period
   (same idea as the prompt Count Reconciliation table).
   Expected: documents_found = new + changed + skipped + failed on every row. */
WITH latest AS (
    SELECT *, row_number() OVER (PARTITION BY regulator_id, category_id ORDER BY event_time_sgt DESC) AS n
    FROM scraping_audit_log
    WHERE stage = 'SCRAPE' AND record_type = 'CATEGORY' AND status <> 'RUNNING'
      AND scan_start_date <= CAST(:scan_end AS DATE)
      AND scan_end_date   >= CAST(:scan_start AS DATE)
)
SELECT regulator_id, category_id, status, items_found, documents_found,
       documents_new, documents_changed, documents_skipped, documents_failed,
       documents_found - (coalesce(documents_new, 0) + coalesce(documents_changed, 0)
                          + coalesce(documents_skipped, 0) + coalesce(documents_failed, 0)) AS difference,
       CASE WHEN documents_found = coalesce(documents_new, 0) + coalesce(documents_changed, 0)
                                  + coalesce(documents_skipped, 0) + coalesce(documents_failed, 0)
            THEN 'OK' ELSE 'CHECK' END AS reconciliation
FROM latest
WHERE n = 1
ORDER BY reconciliation, regulator_id, category_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 2: Is what was collected correct ?

-- COMMAND ----------

/* 2.1 Items with no date, or a date outside the scan period that was asked for.
   No date: the item cannot be placed in a period, so it may be missed or reported twice.
   Outside the period: the page date filter was ignored (see LISTING_FILTER_IGNORED in the runbook). */
SELECT a.regulator_id, a.category_id, a.item_title, a.item_date, a.item_date_label,
       a.scan_start_date, a.scan_end_date, a.source_url,
       CASE WHEN a.item_date IS NULL THEN 'NO DATE' ELSE 'OUTSIDE PERIOD' END AS issue
FROM scraping_audit_log a
WHERE a.stage = 'SCRAPE' AND a.record_type = 'ITEM' AND a.status <> 'FAILED'
  AND a.scan_start_date <= CAST(:scan_end AS DATE)
  AND a.scan_end_date   >= CAST(:scan_start AS DATE)
  AND (a.item_date IS NULL OR a.item_date < a.scan_start_date OR a.item_date > a.scan_end_date)
ORDER BY a.regulator_id, a.category_id, a.item_date;

-- COMMAND ----------

/* 2.2 Format check against the prompt categories.
   PDF  categories should hold PDFs only, HTML categories page snapshots only.
   Expected: no rows. */
SELECT c.regulator_id, c.category_id, e.expected_format, c.content_format, count(*) AS documents
FROM scraping_catalog c
JOIN expected_coverage e ON e.regulator_id = c.regulator_id AND e.category_id = c.category_id
WHERE e.expected_format <> 'ANY' AND c.content_format <> e.expected_format
GROUP BY c.regulator_id, c.category_id, e.expected_format, c.content_format
ORDER BY c.regulator_id, c.category_id;

-- COMMAND ----------

/* 2.3 Source check: every document must come from its regulator's own website (the approved allow list).
   Expected: no rows. A row means a link to another site was followed. */
SELECT c.regulator_id, parse_url(c.document_url, 'HOST') AS host, count(*) AS documents,
       min(c.document_url) AS example_url
FROM scraping_catalog c
LEFT ANTI JOIN regulator_hosts h
  ON h.regulator_id = c.regulator_id AND h.host = parse_url(c.document_url, 'HOST')
GROUP BY c.regulator_id, parse_url(c.document_url, 'HOST')
ORDER BY documents DESC;

-- COMMAND ----------

/* 2.4 Suspicious files: very small files are often error pages, cookie banners or empty snapshots.
   Below 2 KB for a PDF, or below 500 bytes for HTML, should be opened and checked. */
SELECT regulator_id, category_id, content_format, item_title, file_name,
       file_size_bytes, document_url
FROM scraping_catalog
WHERE (content_format = 'PDF'  AND file_size_bytes < 2048)
   OR (content_format = 'HTML' AND file_size_bytes < 500)
   OR file_size_bytes IS NULL
ORDER BY file_size_bytes;

-- COMMAND ----------

/* 2.5 Same title collected in more than one category of the same regulator.
   Not always wrong (one item can fit two checklist items), but each case should be explainable. */
SELECT regulator_id, item_title, count(DISTINCT category_id) AS categories,
       collect_set(category_id) AS category_ids
FROM scraping_catalog
WHERE item_title IS NOT NULL
GROUP BY regulator_id, item_title
HAVING count(DISTINCT category_id) > 1
ORDER BY categories DESC, regulator_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 3: Prompt specific scope rules

-- COMMAND ----------

/* 3.1 Exclusions in the prompts: Tax and CPF items are out of CPDAP CPL scope.
   The scraper collects them (the agent excludes them later), so this list is for awareness:
   check the regulator agent marked them as excluded, not materially relevant. */
SELECT regulator_id, category_id, item_title, item_date, document_url
FROM scraping_catalog
WHERE item_date BETWEEN CAST(:scan_start AS DATE) AND CAST(:scan_end AS DATE)
  AND (lower(item_title) RLIKE '\\btax\\b|\\bgst\\b|\\bcpf\\b|central provident fund|income tax')
ORDER BY regulator_id, item_date;

-- COMMAND ----------

/* 3.2 MAS: the content type Guidance is out of scope (decision 12 Oct 2026). Only Guidelines are collected.
   Expected: no rows in 4_GUIDELINES whose title says Guidance but not Guidelines. */
SELECT regulator_id, category_id, item_title, item_date, document_url
FROM scraping_catalog
WHERE regulator_id = 'MAS' AND category_id = '4_GUIDELINES'
  AND lower(item_title) LIKE '%guidance%' AND lower(item_title) NOT LIKE '%guideline%'
ORDER BY item_date DESC;

-- COMMAND ----------

/* 3.3 MHA: the prompt asks only for sanctions, counter terrorism and internal security items.
   Items in the MHA categories without any of these words should be reviewed for relevance. */
SELECT regulator_id, category_id, item_title, item_date, document_url
FROM scraping_catalog
WHERE regulator_id = 'MHA'
  AND item_date BETWEEN CAST(:scan_start AS DATE) AND CAST(:scan_end AS DATE)
  AND NOT (lower(item_title) RLIKE 'terror|sanction|internal security|designat|financing|extremis|radical|restriction order|detention')
ORDER BY item_date DESC;

-- COMMAND ----------

/* 3.4 ACRA: the prompt requires every enforcement action as a separate item (Enforcement Enumeration Rule).
   Lists the enforcement related items in the period, one row each, to compare with the ACRA website. */
SELECT category_id, item_title, item_date, document_url
FROM scraping_catalog
WHERE regulator_id = 'ACRA'
  AND item_date BETWEEN CAST(:scan_start AS DATE) AND CAST(:scan_end AS DATE)
  AND lower(item_title) RLIKE 'enforcement|disciplin|penalt|fine|composition|reprimand|struck off|sanction'
ORDER BY item_date;

-- COMMAND ----------

/* 3.5 CALA Act tranches (ACRA, SSO, PARLIAMENT prompts): every tranche commencement must be captured.
   Lists every CALA related item in the period across these regulators. */
SELECT regulator_id, category_id, item_title, item_date, document_url
FROM scraping_catalog
WHERE regulator_id IN ('ACRA', 'SSO', 'PARLIAMENT')
  AND item_date BETWEEN CAST(:scan_start AS DATE) AND CAST(:scan_end AS DATE)
  AND (lower(item_title) LIKE '%corporate and accounting laws%' OR lower(item_title) RLIKE '\\bcala\\b'
       OR lower(item_title) LIKE '%commencement%')
ORDER BY item_date;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 4: Manual spot check against the websites
-- MAGIC Use these to compare with what the regulator websites show for the same period (the count validation sheet).

-- COMMAND ----------

/* 4.1 Count sheet: items per regulator and category per month, for the scan period.
   Copy the result into the count validation sheet and fill in the website count next to it. */
SELECT c.regulator_id, c.category_id, e.prompt_category,
       date_format(c.item_date, 'yyyy-MM')                     AS published_month,
       count(DISTINCT coalesce(c.source_url, c.document_url))  AS items,
       count(*)                                                AS documents
FROM scraping_catalog c
JOIN expected_coverage e ON e.regulator_id = c.regulator_id AND e.category_id = c.category_id
WHERE c.item_date BETWEEN CAST(:scan_start AS DATE) AND CAST(:scan_end AS DATE)
GROUP BY c.regulator_id, c.category_id, e.prompt_category, date_format(c.item_date, 'yyyy-MM')
ORDER BY c.regulator_id, c.category_id, published_month;

-- COMMAND ----------

/* 4.2 Random sample: up to 3 documents per regulator and category in the period, with links.
   Open each link and confirm: right regulator, right category, date inside the period, file opens. */
SELECT regulator_id, category_id, item_title, item_date, content_format, file_name, document_url
FROM (
    SELECT *, row_number() OVER (PARTITION BY regulator_id, category_id ORDER BY rand()) AS n
    FROM scraping_catalog
    WHERE item_date BETWEEN CAST(:scan_start AS DATE) AND CAST(:scan_end AS DATE)
)
WHERE n <= 3
ORDER BY regulator_id, category_id;
