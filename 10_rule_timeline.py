# Databricks notebook source
# MAGIC %md
# MAGIC # 10_rule_timeline
# MAGIC
# MAGIC | Item | Detail |
# MAGIC |---|---|
# MAGIC | **Purpose** | Regulators such as MAS publish every new version of a rule as a NEW file at a NEW link, so the scraper saves each one as version 1 of its own document. This notebook groups those documents into rules (for example MAS_NOTICE_643) with regular expressions, orders them by issue date, compares each version with the one before it using Python difflib (exact, code, not AI), and asks the model to explain the differences with cited change numbers. |
# MAGIC | **Job and task** | Daily job, task `rule_timeline`, after `parse_and_chunk` |
# MAGIC | **Parameters** | `env` (dev, uat or prod). `regulator_id` (default MAS). `rule_id` (empty for all rules, or one rule such as MAS_NOTICE_643). `recompute` (no or yes: compare pairs again even if already done). `max_comparisons` (model calls per run, 1 to 50). |
# MAGIC | **Inputs** | `document_content` (Silver, the full text), `scraping_catalog` (external, read only), `prompts/rule_compare.md`, the model service, `config/<env>.yaml` |
# MAGIC | **Outputs** | `rule_versions`, `rule_changes`, `rule_change_summary` (Gold), read by the view `v_rule_timeline` |
# MAGIC | **Compute** | Serverless |
# MAGIC | **Dependencies** | ddl/11_gold_rule_timeline.sql run once; common/rule_linking.py; the same model and table permissions as 03_regulator_agent |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Install the libraries

# COMMAND ----------

%pip install --quiet openai==1.109.1 mlflow==3.16.1
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Load the repository code (no import os)

# COMMAND ----------

# MAGIC %run ./_ws_bootstrap

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Settings and parameters
# MAGIC Every widget value is checked before use, and reaches SQL only as a parameter (:name).

# COMMAND ----------

import difflib
import json
import re
import time
from collections import deque
from datetime import datetime
from zoneinfo import ZoneInfo

from databricks.sdk import WorkspaceClient
from openai import OpenAI, RateLimitError
from pyspark.sql.types import (ArrayType, BooleanType, DateType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from common.config import load_config
from common.widgets import env_widget, int_widget
from common.rule_linking import comparison_pairs, is_cancelled, issue_date_of, relation_of, rule_keys

spark.conf.set('spark.sql.session.timeZone', 'Asia/Singapore')
SGT = ZoneInfo('Asia/Singapore')

CFG = load_config(env_widget(dbutils))
print('Settings from', CFG['_path'])

dbutils.widgets.text('regulator_id', 'MAS')
dbutils.widgets.text('rule_id', '')
dbutils.widgets.dropdown('recompute', 'no', ['no', 'yes'])
REGULATOR_ID = dbutils.widgets.get('regulator_id').strip().upper()
RULE_ID = dbutils.widgets.get('rule_id').strip().upper()
RECOMPUTE = dbutils.widgets.get('recompute') == 'yes'
MAX_COMPARISONS = int_widget(dbutils, 'max_comparisons', 10, 1, 50)
if not re.fullmatch(r'[A-Z][A-Z0-9_]{1,19}', REGULATOR_ID):
    raise ValueError('regulator_id must be a regulator id such as MAS')
if RULE_ID and not re.fullmatch(r'[A-Z0-9_]{3,60}', RULE_ID):
    raise ValueError('rule_id must be empty or a rule id such as MAS_NOTICE_643')

GOLD = f"{CFG['catalog']}.{CFG['schemas']['gold']}"
CONTENT_TABLE = f"{CFG['catalog']}.{CFG['schemas']['silver']}.document_content"
PDF_CATALOG = f"{CFG['external_catalog']}.{CFG['external_schema']}.scraping_catalog"
RULE_VERSIONS, RULE_CHANGES, RULE_SUMMARY = f'{GOLD}.rule_versions', f'{GOLD}.rule_changes', f'{GOLD}.rule_change_summary'

AGENT = CFG['agent']
MODEL = CFG['model_service']
PROMPT_VERSION = 'rule_compare_v0.1'
MAX_DIFF_PASSAGES = AGENT['max_diff_passages']
MAX_DIFF_CHARS = AGENT['max_diff_chars']
MAX_OUTPUT_TOKENS = AGENT['max_output_tokens']
MAX_REWORK = AGENT['max_rework']
TPM_BUDGET = int(AGENT.get('tpm_limit', 10000) * AGENT.get('rate_safety', 0.85))
RPM_BUDGET = int(AGENT.get('rpm_limit', 10))
CHARS_PER_TOKEN = float(AGENT.get('chars_per_token', 2.8))

def now_sgt():
    return datetime.now(SGT).replace(tzinfo=None)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Link documents into rules (regular expressions, code, not AI)
# MAGIC Reads the latest parsed version of every document of the regulator, with its title, file name and date
# MAGIC from scraping_catalog, and finds the rules each one belongs to. A document can belong to more than one rule.

# COMMAND ----------

docs = spark.sql(f'''
    WITH latest AS (
        SELECT document_id, version, substr(content_text, 1, 3000) AS text_head,
               ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY version DESC) AS rn
        FROM {CONTENT_TABLE}
        WHERE regulator_id = :reg AND parse_status = 'PARSED'
    )
    SELECT l.document_id, l.version, l.text_head,
           p.item_title, p.item_date, p.item_reference, p.category_id, p.link_text, p.file_name, p.source_url
    FROM latest l
    JOIN {PDF_CATALOG} p ON p.document_id = l.document_id
    WHERE l.rn = 1
''', args={'reg': REGULATOR_ID}).collect()
print(f'{len(docs)} parsed {REGULATOR_ID} documents')

linked, linked_at = [], now_sgt()
for d in docs:
    keys = rule_keys(REGULATOR_ID, d['item_title'], d['file_name'], d['link_text'], d['item_reference'], d['text_head'])
    if not keys:
        continue
    relation = relation_of(d['file_name'], d['link_text'], d['item_title'], d['category_id'])
    issued, date_source, precision = issue_date_of(d['file_name'], d['link_text'], d['text_head'], d['item_date'], relation)
    for rule_id, match_source, confidence in keys:
        if RULE_ID and rule_id != RULE_ID:
            continue
        linked.append((rule_id, REGULATOR_ID, d['document_id'], d['version'], None,
                       relation,
                       is_cancelled(d['file_name'], d['link_text']), issued, date_source, precision,
                       match_source, confidence, 'AUTO' if confidence == 'HIGH' else 'NEEDS_REVIEW',
                       d['item_title'], d['file_name'], d['source_url'], linked_at))
print(f'{len(linked)} document to rule links found')

LINK_SCHEMA = StructType([StructField(n, t) for n, t in [
    ('rule_id', StringType()), ('regulator_id', StringType()), ('document_id', StringType()),
    ('version', IntegerType()), ('rule_version', IntegerType()), ('relation', StringType()),
    ('is_cancelled', BooleanType()), ('issue_date', DateType()), ('issue_date_source', StringType()),
    ('issue_date_precision', StringType()), ('match_source', StringType()), ('match_confidence', StringType()),
    ('review_status', StringType()), ('item_title', StringType()), ('file_name', StringType()),
    ('source_url', StringType()), ('linked_at_sgt', TimestampType())]])

if linked:
    spark.createDataFrame(linked, LINK_SCHEMA).createOrReplaceTempView('new_links')
    # Update what code decides, but never the review_status an SME has set (CONFIRMED or REJECTED)
    spark.sql(f'''
        MERGE INTO {RULE_VERSIONS} t
        USING new_links s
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
    ''')

# Number each rule's documents by issue date: rule_version 1 is the oldest. REJECTED links get no number
spark.sql(f'''
    MERGE INTO {RULE_VERSIONS} t
    USING (
        SELECT rule_id, document_id, version,
               CASE WHEN review_status = 'REJECTED' THEN NULL
                    ELSE ROW_NUMBER() OVER (PARTITION BY rule_id, review_status = 'REJECTED'
                                            ORDER BY issue_date, document_id) END AS rn
        FROM {RULE_VERSIONS}
        WHERE regulator_id = :reg
    ) s
    ON t.rule_id = s.rule_id AND t.document_id = s.document_id AND t.version = s.version
    WHEN MATCHED THEN UPDATE SET rule_version = s.rn
''', args={'reg': REGULATOR_ID})

display(spark.sql(f'''
    SELECT rule_id, rule_version, relation, is_cancelled, issue_date, issue_date_source, match_confidence,
           review_status, file_name
    FROM {RULE_VERSIONS}
    WHERE regulator_id = :reg AND (:rule = '' OR rule_id = :rule)
    ORDER BY rule_id, rule_version
''', args={'reg': REGULATOR_ID, 'rule': RULE_ID}))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5: Decide which versions to compare
# MAGIC Each full text with the full text issued just before it, and each draft with the first full text issued
# MAGIC on or after it. Only HIGH confidence or SME CONFIRMED links are compared. Pairs already summarised are
# MAGIC skipped unless recompute is yes.

# COMMAND ----------

members = spark.sql(f'''
    SELECT rule_id, document_id, version, relation, issue_date, file_name, item_title, source_url
    FROM {RULE_VERSIONS}
    WHERE regulator_id = :reg AND (:rule = '' OR rule_id = :rule)
      AND review_status IN ('AUTO', 'CONFIRMED') AND instr(rule_id, '_NOTICE_') > 0
''', args={'reg': REGULATOR_ID, 'rule': RULE_ID}).collect()

by_rule = {}
for m in members:
    by_rule.setdefault(m['rule_id'], []).append(m.asDict())

done = set()
if not RECOMPUTE:
    done = {(r['rule_id'], r['from_document_id'], r['from_version'], r['to_document_id'], r['to_version'])
            for r in spark.sql(f'SELECT rule_id, from_document_id, from_version, to_document_id, to_version '
                               f'FROM {RULE_SUMMARY}').collect()}

work = []
for rule_id, rule_members in sorted(by_rule.items()):
    for older, newer, kind in comparison_pairs(rule_members):
        key = (rule_id, older['document_id'], older['version'], newer['document_id'], newer['version'])
        if key not in done:
            work.append((rule_id, older, newer, kind))
print(f'{len(work)} comparisons to do; this run does at most {MAX_COMPARISONS}')
for rule_id, older, newer, kind in work[:MAX_COMPARISONS]:
    print(f'  {rule_id}: {older["issue_date"]} {older["file_name"]}  ->  {newer["issue_date"]} {newer["file_name"]} ({kind})')

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: The exact differences (code, the same method as 03_regulator_agent)

# COMMAND ----------

def read_full_text(document_id, version):
    row = spark.sql(f'''SELECT content_text FROM {CONTENT_TABLE}
                        WHERE document_id = :doc AND version = :ver AND parse_status = 'PARSED' ''',
                    args={'doc': document_id, 'ver': version}).first()
    return row['content_text'] if row else None


PARAGRAPH_MAX_CHARS = 1500                              # a longer block is split into its lines


def paragraphs_of(text):
    """Paragraphs separated by blank lines. Parsed PDFs often have few blank lines, so a very long block
    is split again into its lines; otherwise one small edit would make a whole page look changed."""
    result = []
    for block in re.split(r'\n\s*\n', text or ''):
        pieces = block.split('\n') if len(block) > PARAGRAPH_MAX_CHARS else [block]
        result += [re.sub(r'\s+', ' ', p).strip() for p in pieces if p.strip()]
    return result


def find_differences(old_text, new_text):
    old_paras, new_paras = paragraphs_of(old_text), paragraphs_of(new_text)
    matcher = difflib.SequenceMatcher(a=old_paras, b=new_paras, autojunk=False)
    differences = []
    for kind, a1, a2, b1, b2 in matcher.get_opcodes():
        if kind == 'equal':
            continue
        differences.append({'change_kind': {'insert': 'ADDED', 'delete': 'REMOVED', 'replace': 'CHANGED'}[kind],
                            'old_text': '\n\n'.join(old_paras[a1:a2]) or None,
                            'new_text': '\n\n'.join(new_paras[b1:b2]) or None})
    return differences


PASSAGE_MAX_CHARS = max(800, MAX_DIFF_CHARS // 8)      # one long passage can never fill the whole prompt


def _cut(text):
    text = text or ''
    return text if len(text) <= PASSAGE_MAX_CHARS else text[:PASSAGE_MAX_CHARS] + ' [cut]'


def differences_for_prompt(differences):
    lines, used, shown = [], 0, 0
    for n, d in enumerate(differences[:MAX_DIFF_PASSAGES], start=1):
        piece = (f"Change {n} ({d['change_kind']}):\n"
                 + (f"  OLD: {_cut(d['old_text'])}\n" if d['old_text'] else '')
                 + (f"  NEW: {_cut(d['new_text'])}\n" if d['new_text'] else ''))
        if used + len(piece) > MAX_DIFF_CHARS:
            break
        lines.append(piece)
        used, shown = used + len(piece), n
    if shown < len(differences):
        lines.append(f'... {len(differences) - shown} more changes not shown')
    return '\n'.join(lines), shown

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7: The model call, paced to stay inside the token and request limits

# COMMAND ----------

SYSTEM_PROMPT = ws_read_text('prompts/rule_compare.md')
_calls = deque()                                       # (time, tokens) of the calls in the last minute


def wait_for_budget(tokens):
    while True:
        now = time.time()
        while _calls and now - _calls[0][0] > 60:
            _calls.popleft()
        used = sum(t for _, t in _calls)
        if (used + tokens <= TPM_BUDGET or not _calls) and len(_calls) < RPM_BUDGET:
            _calls.append((now, tokens))
            return
        time.sleep(max(1.0, 61 - (now - _calls[0][0])))


def model_client():
    w = WorkspaceClient()
    token = w.config.authenticate()['Authorization'].split(' ')[1]
    return OpenAI(base_url=f'{w.config.host}/ai-gateway/mlflow/v1', api_key=token)


def ask_model(messages):
    tokens = int(sum(len(m['content']) for m in messages) / CHARS_PER_TOKEN) + MAX_OUTPUT_TOKENS
    for attempt in range(4):
        wait_for_budget(tokens)
        try:
            response = model_client().chat.completions.create(
                model=MODEL, messages=messages, max_tokens=MAX_OUTPUT_TOKENS)
            return response.choices[0].message.content or ''
        except RateLimitError:
            print(f'    429 rate limit, waiting {30 * (attempt + 1)}s')
            time.sleep(30 * (attempt + 1))
    raise RuntimeError('Model still rate limited after 4 attempts')


def parse_json(text):
    start, end = (text or '').find('{'), (text or '').rfind('}')
    if start < 0 or end <= start:
        raise ValueError('No JSON object found in the answer')
    return json.loads(text[start:end + 1])


def check_summary(answer, shown):
    problems = []
    if not str(answer.get('what_changed') or '').strip():
        problems.append('what_changed is empty')
    key_changes = answer.get('key_changes')
    if not isinstance(key_changes, list) or not key_changes:
        problems.append('key_changes must list at least one change')
        return problems
    for k in key_changes[:10]:
        if not isinstance(k, dict) or not isinstance(k.get('change_no'), int) or not 1 <= k['change_no'] <= shown:
            problems.append(f'change_no must be a number from 1 to {shown}: {k}')
        elif not all(str(k.get(f) or '').strip() for f in ('topic', 'before', 'after')):
            problems.append(f'topic, before and after are required: change {k.get("change_no")}')
    return problems


def describe(m):
    return (f"title {m['item_title']!r}, file {m['file_name']!r}, issued {m['issue_date']}, "
            f"source {m['source_url']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 8: Compare, explain and save

# COMMAND ----------

CHANGE_SCHEMA = StructType([StructField(n, t) for n, t in [
    ('rule_id', StringType()), ('from_document_id', StringType()), ('from_version', IntegerType()),
    ('to_document_id', StringType()), ('to_version', IntegerType()), ('change_no', IntegerType()),
    ('change_kind', StringType()), ('old_text', StringType()), ('new_text', StringType()),
    ('created_at_sgt', TimestampType())]])
SUMMARY_SCHEMA = StructType([StructField(n, t) for n, t in [
    ('rule_id', StringType()), ('from_document_id', StringType()), ('from_version', IntegerType()),
    ('from_issue_date', DateType()), ('to_document_id', StringType()), ('to_version', IntegerType()),
    ('to_issue_date', DateType()), ('comparison_type', StringType()), ('change_count', IntegerType()),
    ('changes_shown', IntegerType()), ('what_changed', StringType()), ('key_changes', StringType()),
    ('cited_changes', ArrayType(IntegerType())), ('summary_status', StringType()), ('check_problems', StringType()),
    ('prompt_version', StringType()), ('model_endpoint', StringType()), ('created_at_sgt', TimestampType())]])

PAIR_WHERE = ('rule_id = :rule AND from_document_id = :fd AND from_version = :fv '
              'AND to_document_id = :td AND to_version = :tv')

results = []
for rule_id, older, newer, kind in work[:MAX_COMPARISONS]:
    pair = {'rule': rule_id, 'fd': older['document_id'], 'fv': older['version'],
            'td': newer['document_id'], 'tv': newer['version']}
    print(f'{rule_id}: {older["issue_date"]} -> {newer["issue_date"]}')
    old_text, new_text = read_full_text(older['document_id'], older['version']), read_full_text(newer['document_id'], newer['version'])
    if not old_text or not new_text:
        print('  skipped: full text not parsed yet')
        continue

    differences = find_differences(old_text, new_text)
    ts = now_sgt()
    spark.sql(f'DELETE FROM {RULE_CHANGES} WHERE {PAIR_WHERE}', args=pair)
    if differences:
        spark.createDataFrame([(rule_id, older['document_id'], older['version'], newer['document_id'], newer['version'],
                                n, d['change_kind'], d['old_text'], d['new_text'], ts)
                               for n, d in enumerate(differences, start=1)], CHANGE_SCHEMA) \
             .write.mode('append').saveAsTable(RULE_CHANGES)

    what_changed, key_changes, cited, status, problems = '', '[]', [], 'NO_CHANGES', []
    diff_text, shown = differences_for_prompt(differences)
    if differences and shown == 0:
        status, problems = 'FLAGGED', ['no difference fits in the prompt size limit']
    elif differences:
        messages = [{'role': 'system', 'content': SYSTEM_PROMPT},
                    {'role': 'user', 'content': (f'Rule: {rule_id}\nOLDER document: {describe(older)}\n'
                                                 f'NEWER document: {describe(newer)}\n'
                                                 f'Comparison: {kind}\n\n'
                                                 f'Exact differences ({len(differences)} found, {shown} shown):\n{diff_text}')}]
        answer, problems = {}, ['no answer yet']
        for attempt in range(MAX_REWORK + 1):
            reply = ask_model(messages)
            try:
                answer = parse_json(reply)
                problems = check_summary(answer, shown)
            except (ValueError, json.JSONDecodeError) as error:
                problems = [f'answer is not valid JSON: {error}']
            if not problems:
                break
            messages += [{'role': 'assistant', 'content': reply},
                         {'role': 'user', 'content': 'Fix these problems and return the whole JSON again: ' + '; '.join(problems)}]
        status = 'VALIDATED' if not problems else 'FLAGGED'
        what_changed = str(answer.get('what_changed') or '')
        kept = [k for k in (answer.get('key_changes') or [])[:10] if isinstance(k, dict)]
        key_changes = json.dumps(kept, ensure_ascii=False)
        cited = sorted({k['change_no'] for k in kept if isinstance(k.get('change_no'), int)})
    print(f'  {len(differences)} differences, {shown} shown, summary {status}')

    spark.sql(f'DELETE FROM {RULE_SUMMARY} WHERE {PAIR_WHERE}', args=pair)
    spark.createDataFrame([(rule_id, older['document_id'], older['version'], older['issue_date'],
                            newer['document_id'], newer['version'], newer['issue_date'], kind,
                            len(differences), shown, what_changed, key_changes, cited, status,
                            '; '.join(problems), PROMPT_VERSION, MODEL, now_sgt())], SUMMARY_SCHEMA) \
         .write.mode('append').saveAsTable(RULE_SUMMARY)
    results.append((rule_id, str(older['issue_date']), str(newer['issue_date']), len(differences), status))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 9: Result

# COMMAND ----------

display(spark.sql(f'''
    SELECT rule_id, rule_version, relation, issue_date, file_name, comparison_type, change_count,
           summary_status, what_changed
    FROM {GOLD}.v_rule_timeline
    WHERE regulator_id = :reg AND (:rule = '' OR rule_id = :rule)
    ORDER BY rule_id, rule_version
''', args={'reg': REGULATOR_ID, 'rule': RULE_ID}))
left = max(0, len(work) - MAX_COMPARISONS)
dbutils.notebook.exit(f'{len(linked)} links; {len(results)} comparisons done; {left} left for the next run')
