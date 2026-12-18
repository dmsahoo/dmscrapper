# Rule versioning dry run for all regulators except MAS (standalone scratch notebook)
# READ ONLY: reads the scraping catalog, writes nothing. Standard library plus yaml (already used by the project).
import re
import yaml
from pyspark.sql import functions as F

CATALOG_TABLE = 'ucaiextdev.sng_rcm_ai.scraping_catalog'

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


rows = (spark.table(CATALOG_TABLE)
        .select('document_id', 'regulator_id', 'category_id', 'item_title', 'item_reference', 'item_date')
        .where(F.col('regulator_id') != 'MAS')
        .collect())

results = []
for r in rows:
    out = link_document(RULE_CFG, r['regulator_id'], r['category_id'], r['item_title'], r['item_reference'])
    results.append((r['document_id'], r['regulator_id'], r['category_id'], r['item_title'], str(r['item_date']),
                    out.get('mechanism'), out.get('rule_id'), out.get('stage'), out.get('relation'),
                    out.get('edition_label'), out.get('review_status')))

cols = ['document_id', 'regulator_id', 'category_id', 'item_title', 'item_date', 'mechanism', 'rule_id',
        'stage', 'relation', 'edition_label', 'review_status']
spark.createDataFrame(results, cols).createOrReplaceTempView('rule_links_dry_run')

# Output 1: summary per regulator and mechanism
display(spark.sql("""
    SELECT regulator_id, mechanism,
           COUNT(*) AS documents,
           COUNT(rule_id) AS linked,
           COUNT(DISTINCT rule_id) AS rules
    FROM rule_links_dry_run
    GROUP BY regulator_id, mechanism
    ORDER BY regulator_id, mechanism"""))

# Output 2: rules with more than one document, the real rule versions (including Bill and Act pairs)
display(spark.sql("""
    SELECT rule_id, COUNT(*) AS documents,
           concat_ws(' | ', collect_list(regulator_id || ' ' || stage || ' ' || coalesce(edition_label, '') || ' ' || item_date)) AS editions,
           concat_ws(' | ', collect_list(item_title)) AS titles
    FROM rule_links_dry_run
    WHERE rule_id IS NOT NULL
    GROUP BY rule_id
    HAVING COUNT(*) > 1
    ORDER BY documents DESC, rule_id"""))

# Output 3: title_rule documents that did not match a pattern (used to tune the patterns)
display(spark.sql("""
    SELECT regulator_id, category_id, item_title
    FROM rule_links_dry_run
    WHERE mechanism LIKE 'title_rule%' AND rule_id IS NULL
    ORDER BY regulator_id, category_id, item_title"""))
