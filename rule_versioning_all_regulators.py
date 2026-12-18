# Databricks notebook source
# MAGIC %md
# MAGIC # Rule versioning for all regulators except MAS
# MAGIC
# MAGIC 1. Run once with WRITE_TO_GOLD = False: preview only, nothing is written.
# MAGIC 2. Check the previews. Then set WRITE_TO_GOLD = True and run again: rules are written to rule_versions.
# MAGIC
# MAGIC MAS rows are never touched. SME decisions (CONFIRMED, REJECTED) are never overwritten.
# MAGIC New links are NEEDS_REVIEW, so the daily job does not send them to the model for comparison.

# COMMAND ----------

WRITE_TO_GOLD = False      # change to True for the second run, after the previews look right

CATALOG_TABLE = 'ucaiextdev.sng_rcm_ai.scraping_catalog'
CONTENT_TABLE = 'ucaidev.sng_rcm_silver.document_content'
RULE_VERSIONS = 'ucaidev.sng_rcm_gold.rule_versions'
TIMELINE_VIEW = 'ucaidev.sng_rcm_gold.v_rule_timeline'

# COMMAND ----------

# Rule patterns and the linking logic (standard library plus yaml, no import os)
import re
import yaml
from pyspark.sql import functions as F

spark.conf.set('spark.sql.session.timeZone', 'Asia/Singapore')

RULE_PATTERNS_YAML = r"""
# Rule versioning patterns, regulator agnostic.
# Fingerprint versioning (same URL, new content hash) always runs for every document.
# This file only decides RULE versioning: which documents at different links are editions of the same rule.
#
# mechanism values
#   mas_patterns      existing MAS logic in rule_linking.py
#   title_rule        rule found from the title with a profile below
#   fingerprint_only  no rule linking, fingerprint versions only
#   none              one off items (news, decisions, Hansard), no rule linking

mechanisms:
  MAS:
    default: mas_patterns
  SSO:
    default: title_rule:sg_legislation
  PARLIAMENT:
    1_FS_CROSS_CUTTING_BILLS: title_rule:sg_legislation
    2_NON_FS_BILLS: title_rule:sg_legislation
    default: none
  ACRA:
    3_LEGISLATION_UPDATES: title_rule:sg_legislation
    2_NOTICES_AND_CIRCULARS: fingerprint_only
    default: none
  PDPC:
    2_ADVISORY_GUIDELINES: title_rule:pdpc_guideline
    3_PUBLIC_CONSULTATIONS: title_rule:pdpc_guideline
    default: none
  MOM:
    1_WORK_PASS_POLICY: fingerprint_only
    2_EMPLOYMENT_LEGISLATION: fingerprint_only
    4_WORKPLACE_SAFETY_AND_HEALTH: fingerprint_only
    5_OPERATIONAL_SERVICES: fingerprint_only
    default: none
  MHA:
    default: fingerprint_only
  REACH:
    default: fingerprint_only
  default:
    default: fingerprint_only

profiles:
  sg_legislation:
    # Acts, Bills and subsidiary legislation. A Bill (PARLIAMENT) and its Act (SSO) get the same rule_id.
    strip_file_size: '\s*\((?:pdf|html|docx?)\b[^)]*\)\s*$'
    strip_year: '\s+(?:19|20)\d{2}\s*$'
    strip_amendment: '\(\s*(?:miscellaneous\s+)?amendments?(?:\s+no\.?\s*\d+)?\s*\)'
    kind: '\s+(act|bill|order|regulations|rules|notification)\s*$'
    act_kinds: [ACT, BILL]
    act_rule_id: 'SG_ACT_{key}'
    sl_rule_id: 'SG_SL_{kind}_{key}'
    review_if: 'miscellaneous\s+amendments|\u2014\s*exemption|exemption\s+for\b|related\s+matters'
    edition_reference: '^S?(\d{1,4})\D((?:19|20)\d{2})$'
    confidence: MEDIUM
  pdpc_guideline:
    # Guideline editions share a rule_id. A consultation is linked as CONSULTATION_FOR, never as a version.
    strip_file_size: '\s*\((?:pdf|html|docx?)\b[^)]*\)\s*$'
    consultation_prefix: '^public\s+consultation\s+on\s+(?:the\s+)?(?:proposed\s+)?'
    guideline: '^advisory\s+guidelines\s+(?:on|for)\s+(?:the\s+)?(.+?)\s*$'
    rule_id: 'PDPC_AG_{key}'
    confidence: MEDIUM

mas_file_name_check:
  # Fix for the 643A case: the notice number in the file name wins over the title.
  notice_in_file_name: 'notice\W*(\d{2,4}[a-z]?)\b'
"""
RULE_CFG = yaml.safe_load(RULE_PATTERNS_YAML)



_WS = re.compile(r'\s+')
_NON_ALNUM = re.compile(r'[^A-Z0-9]+')


def _key(text):
    return _NON_ALNUM.sub('_', text.upper()).strip('_')


def mechanism_for(cfg, regulator_id, category_id):
    table = cfg['mechanisms']
    reg = table.get((regulator_id or '').upper(), table['default'])
    return reg.get(category_id or '', reg.get('default', 'fingerprint_only'))


def _sg_legislation(p, title, item_reference):
    t = re.sub(p['strip_file_size'], '', title, flags=re.I)
    is_corrigendum = bool(re.search(r'\s*corrigendum\s*$', t, re.I))
    t = re.sub(r'\s*corrigendum\s*$', '', t, flags=re.I)
    t = re.sub(p['strip_year'], '', t, flags=re.I)
    review = bool(re.search(p['review_if'], t, re.I))
    t = re.sub(p['strip_amendment'], '', t, flags=re.I)
    t = _WS.sub(' ', t).strip()
    m = re.search(p['kind'], t, re.I)
    if not m:
        return None
    kind = m.group(1).upper()
    key = _key(t[:m.start()])
    if not key:
        return None
    if kind in p['act_kinds']:
        rule_id = p['act_rule_id'].format(key=key)
    else:
        rule_id = p['sl_rule_id'].format(kind=kind, key=key)
    edition = None
    if item_reference:
        e = re.match(p['edition_reference'], item_reference.strip(), re.I)
        if e:
            edition = e.group(1) + ' of ' + e.group(2)
    if is_corrigendum:
        return {'rule_id': rule_id, 'stage': 'CORRIGENDUM', 'relation': 'CORRIGENDUM_FOR',
                'edition_label': edition, 'review': True}
    return {'rule_id': rule_id, 'stage': kind, 'relation': 'VERSION_OF',
            'edition_label': edition, 'review': review}


def _pdpc_guideline(p, title, item_reference):
    t = re.sub(p['strip_file_size'], '', title, flags=re.I).strip()
    is_consultation = bool(re.match(p['consultation_prefix'], t, re.I))
    t = re.sub(p['consultation_prefix'], '', t, flags=re.I)
    m = re.match(p['guideline'], t, re.I)
    if not m:
        return None
    return {'rule_id': p['rule_id'].format(key=_key(m.group(1))),
            'stage': 'CONSULTATION' if is_consultation else 'GUIDELINE',
            'relation': 'CONSULTATION_FOR' if is_consultation else 'VERSION_OF',
            'edition_label': None, 'review': is_consultation}


_PROFILES = {'sg_legislation': _sg_legislation, 'pdpc_guideline': _pdpc_guideline}


def link_document(cfg, regulator_id, category_id, item_title, item_reference=None):
    # Returns a dict for one document, or None when no rule link applies.
    mech = mechanism_for(cfg, regulator_id, category_id)
    if not mech.startswith('title_rule:') or not item_title:
        return {'mechanism': mech, 'rule_id': None}
    name = mech.split(':', 1)[1]
    res = _PROFILES[name](cfg['profiles'][name], item_title, item_reference)
    if res is None:
        return {'mechanism': mech, 'rule_id': None, 'reason': 'title did not match profile'}
    res['mechanism'] = mech
    res['confidence'] = cfg['profiles'][name]['confidence']
    res['review_status'] = 'PENDING' if (res.pop('review') or res['confidence'] != 'HIGH') else 'AUTO'
    return res


def mas_notice_from_file_name(cfg, file_name):
    # 643A fix: returns the notice number found in the file name (upper case), or None.
    if not file_name:
        return None
    m = re.search(cfg['mas_file_name_check']['notice_in_file_name'], file_name.lower())
    return m.group(1).upper() if m else None

# COMMAND ----------

# Build the links: latest PARSED version of each document (same rule as the MAS logic), non MAS only
docs = spark.sql(f"""
    WITH latest AS (
        SELECT document_id, version,
               ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY version DESC) AS rn
        FROM {CONTENT_TABLE}
        WHERE parse_status = 'PARSED' AND regulator_id <> 'MAS'
    )
    SELECT l.document_id, l.version, p.regulator_id, p.category_id, p.item_title, p.item_reference,
           p.item_date, p.file_name, p.source_url
    FROM latest l
    JOIN {CATALOG_TABLE} p ON p.document_id = l.document_id
    WHERE l.rn = 1
""").collect()

links = []
for d in docs:
    out = link_document(RULE_CFG, d['regulator_id'], d['category_id'], d['item_title'], d['item_reference'])
    if out.get('rule_id'):
        links.append((out['rule_id'], d['regulator_id'], d['document_id'], int(d['version']),
                      out['stage'], out['relation'], out.get('edition_label'), str(d['item_date'] or ''),
                      d['item_title'], d['file_name'], d['source_url']))

cols = ['rule_id', 'regulator_id', 'document_id', 'version', 'stage', 'link_relation', 'edition_label',
        'item_date', 'item_title', 'file_name', 'source_url']
spark.createDataFrame(links, cols).createOrReplaceTempView('generic_links_raw')

# Map to the rule_versions columns and allowed values
spark.sql("""
    CREATE OR REPLACE TEMP VIEW generic_links AS
    SELECT rule_id, regulator_id, document_id, CAST(version AS INT) AS version,
           CAST(NULL AS INT) AS rule_version,
           CASE WHEN stage = 'BILL' THEN 'DRAFT'
                WHEN link_relation = 'CONSULTATION_FOR' THEN 'CONSULTATION'
                WHEN stage = 'CORRIGENDUM' OR lower(item_title) LIKE '%amendment%' THEN 'AMENDMENT'
                ELSE 'FULL_TEXT' END AS relation,
           FALSE AS is_cancelled,
           to_date(item_date) AS issue_date,
           'LISTING' AS issue_date_source,
           'DAY' AS issue_date_precision,
           'TITLE' AS match_source,
           'LOW' AS match_confidence,
           'NEEDS_REVIEW' AS review_status,
           item_title, file_name, source_url,
           current_timestamp() AS linked_at_sgt
    FROM generic_links_raw
""")
print(f'{len(docs)} parsed documents read, {len(links)} linked to a rule')

# COMMAND ----------

# PREVIEW 1: links per regulator and relation
display(spark.sql("""
    SELECT regulator_id, relation, COUNT(*) AS documents, COUNT(DISTINCT rule_id) AS rules
    FROM generic_links
    GROUP BY regulator_id, relation
    ORDER BY regulator_id, relation"""))

# COMMAND ----------

# PREVIEW 2: Bill and Act pairing (rules that have a PARLIAMENT document)
display(spark.sql("""
    SELECT rule_id, regulator_id, relation, issue_date, item_title
    FROM generic_links
    WHERE rule_id IN (SELECT rule_id FROM generic_links WHERE regulator_id = 'PARLIAMENT')
    ORDER BY rule_id, issue_date"""))

# COMMAND ----------

# PREVIEW 3: what the write would do to rule_versions (insert, update, remove)
display(spark.sql(f"""
    SELECT 'insert' AS action, COUNT(*) AS rows
    FROM generic_links s LEFT ANTI JOIN {RULE_VERSIONS} t
      ON t.rule_id = s.rule_id AND t.document_id = s.document_id AND t.version = s.version
    UNION ALL
    SELECT 'update', COUNT(*)
    FROM generic_links s JOIN {RULE_VERSIONS} t
      ON t.rule_id = s.rule_id AND t.document_id = s.document_id AND t.version = s.version
    UNION ALL
    SELECT 'remove (old non MAS links no longer found)', COUNT(*)
    FROM {RULE_VERSIONS} t LEFT ANTI JOIN generic_links s
      ON t.rule_id = s.rule_id AND t.document_id = s.document_id AND t.version = s.version
    WHERE t.regulator_id <> 'MAS' AND coalesce(t.review_status, '') NOT IN ('CONFIRMED', 'REJECTED')
    UNION ALL
    SELECT 'MAS rows (never touched)', COUNT(*) FROM {RULE_VERSIONS} WHERE regulator_id = 'MAS'"""))

# COMMAND ----------

# WRITE: only when WRITE_TO_GOLD = True
if not WRITE_TO_GOLD:
    print('Preview only. Nothing written. Set WRITE_TO_GOLD = True and run all again to write.')
else:
    spark.sql(f"""
        MERGE INTO {RULE_VERSIONS} t
        USING generic_links s
        ON t.rule_id = s.rule_id AND t.document_id = s.document_id AND t.version = s.version
        WHEN MATCHED THEN UPDATE SET
            relation = s.relation, is_cancelled = s.is_cancelled, issue_date = s.issue_date,
            issue_date_source = s.issue_date_source, issue_date_precision = s.issue_date_precision,
            match_source = s.match_source, match_confidence = s.match_confidence,
            review_status = CASE WHEN t.review_status IN ('CONFIRMED', 'REJECTED') THEN t.review_status
                                 ELSE s.review_status END,
            item_title = s.item_title, file_name = s.file_name, source_url = s.source_url,
            linked_at_sgt = s.linked_at_sgt
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE
             AND t.regulator_id <> 'MAS'
             AND coalesce(t.review_status, '') NOT IN ('CONFIRMED', 'REJECTED') THEN DELETE
    """)
    # Number each rule's documents by issue date: rule_version 1 is the oldest (non MAS rules only)
    spark.sql(f"""
        MERGE INTO {RULE_VERSIONS} t
        USING (
            SELECT rule_id, document_id, version,
                   CASE WHEN review_status = 'REJECTED' THEN NULL
                        ELSE ROW_NUMBER() OVER (PARTITION BY rule_id, review_status = 'REJECTED'
                                                ORDER BY issue_date, document_id) END AS rn
            FROM {RULE_VERSIONS}
            WHERE regulator_id <> 'MAS'
        ) s
        ON t.rule_id = s.rule_id AND t.document_id = s.document_id AND t.version = s.version
        WHEN MATCHED THEN UPDATE SET rule_version = s.rn
    """)
    print('Written to', RULE_VERSIONS)
    # RESULT: rules with more than one document, as the app will see them
    display(spark.sql(f"""
        SELECT rule_id, COUNT(*) AS documents,
               concat_ws(' | ', collect_list(concat_ws(' ', cast(rule_version AS STRING), relation, regulator_id, cast(issue_date AS STRING)))) AS timeline
        FROM {TIMELINE_VIEW}
        WHERE regulator_id <> 'MAS'
        GROUP BY rule_id
        HAVING COUNT(*) > 1
        ORDER BY documents DESC, rule_id"""))
