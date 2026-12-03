# Field level citations: backend changes (part 1 of 2)

Order: Change 1 (DDL), Change 2 (prompt), Change 3 (map notes, only if your agent uses MAP_REDUCE),
Change 4 (checks in 03_regulator_agent), Change 5 (save). The app change (part 2) comes after a test run.

Fields that get their own citations:

| Field | Citation required ? |
|---|---|
| date_introduced | Yes, unless N.A. The date must also appear in a cited chunk |
| effective_date | Yes, unless Not Stated or N.A. The date must also appear in a cited chunk |
| intention_background | Yes |
| summary_key_items | Yes |
| areas_of_impact | Optional (it is the bank side view, not stated in the document) |
| proposed_action_timeline | Optional (a draft suggestion; cite a deadline when the document gives one) |
| compliance_risk_category | Optional |
| importance | Optional |
| relevance_reason | Optional |

The existing citations list stays as it is, so nothing that reads it today breaks.


## Change 1: DDL (new file ddl/12_gold_field_citations.sql)

Run it once with 00_run_ddl, files = 12_gold_field_citations.

```sql
/* =====================================================================
   12_gold_field_citations.sql
   Field level citations: for each AI field, the chunk_id values it is based on.
   JSON text, for example {"effective_date": ["<chunk_id>"], "summary_key_items": ["<chunk_id>", "<chunk_id>"]}
   Records analysed before this change keep NULL here and use the citations column.
   ===================================================================== */
ALTER TABLE ${catalog}.${gold_schema}.document_analysis
ADD COLUMNS (field_citations STRING COMMENT 'JSON: AI field name to the list of chunk_id values it is based on');
```

If 00_run_ddl stops because the column already exists (a second run), that is fine: the column is there.


## Change 2: prompts/base_prompt.md

2a. In the section ## Evidence rules, replace rule 2 with:

```
2. Every statement must be supported by the chunks. List the chunk_id values you used in "citations",
   and for each field also in "field_citations" (see below).
```

2b. In the section ## Fields to return, after the line about citations, add:

```
- field_citations: for each field below, the chunk_id values of the chunks that state it.
  Required: date_introduced (unless N.A.), effective_date (unless Not Stated or N.A.),
  intention_background, summary_key_items.
  Optional, when a chunk supports it: areas_of_impact, proposed_action_timeline,
  compliance_risk_category, importance, relevance_reason.
  A date you give must be written in a chunk you cite for it.
  Use only chunk_id values from the chunks you were given. Every chunk_id in field_citations
  must also be in citations.
```

2c. In the section ## Output, replace the last line of the JSON example

```
 "citations": []}
```

with

```
 "citations": [],
 "field_citations": {"date_introduced": [], "effective_date": [], "intention_background": [],
                     "summary_key_items": [], "areas_of_impact": [], "proposed_action_timeline": []}}
```

2d. Raise the prompt version at the top, for example Version: v0.2, and the same value in PROMPT_VERSION
in 03_regulator_agent (or dev.yaml, wherever you keep it), so you can tell the new records apart.


## Change 3: prompts/regulator_stages.md (MAP_REDUCE only)

In MAP_REDUCE mode the final answer is written from notes, not from the chunks. The notes must keep the
chunk ids, or the final answer cannot cite them. In the MAP stage instructions, add:

```
Start every note with the chunk_id it comes from, in square brackets, for example
[3f2a9c_0007] Effective date 1 July 2025 for all banks.
Keep these chunk_id values unchanged in every later stage (COLLAPSE and REDUCE).
```

In the COLLAPSE stage instructions, add:

```
When you merge notes, keep every chunk_id in square brackets at the start of the merged note.
```

The check in Change 4 accepts any chunk_id of the document, so cited ids from the notes pass, as long as
they are real.


## Change 4: 03_regulator_agent, the checks

4a. In the cell that defines check_record, paste this block ABOVE def check_record (at the very left):

```python
# Field level citations: which fields must cite, and a check that a date really appears in its chunks
CITED_FIELDS = ('date_introduced', 'effective_date', 'intention_background', 'summary_key_items',
                'areas_of_impact', 'proposed_action_timeline', 'compliance_risk_category', 'importance',
                'relevance_reason')
REQUIRED_CITED = ('date_introduced', 'effective_date', 'intention_background', 'summary_key_items')
NO_VALUE = ('N.A.', 'Not Stated', '')
_MONTHS = {m: i for i, m in enumerate(('jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct',
                                       'nov', 'dec'), start=1)}
_DMY = re.compile(r'\b(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]{3,9})\.?,?\s+(\d{4})\b')
_MDY = re.compile(r'\b([A-Za-z]{3,9})\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})\b')
_NUM = re.compile(r'\b(\d{1,2})/(\d{1,2})/(\d{4})\b')


def dates_in(text):
    '''Every date written in the text (12 March 2026, 12 Mar 2026, March 12, 2026, 12/03/2026).'''
    found = set()
    for d, m, y in _DMY.findall(text or ''):
        if m[:3].lower() in _MONTHS:
            found.add((int(y), _MONTHS[m[:3].lower()], int(d)))
    for m, d, y in _MDY.findall(text or ''):
        if m[:3].lower() in _MONTHS:
            found.add((int(y), _MONTHS[m[:3].lower()], int(d)))
    for d, m, y in _NUM.findall(text or ''):
        found.add((int(y), int(m), int(d)))
    return found


def check_field_citations(record, chunk_text_by_id):
    '''Problems with field_citations. chunk_text_by_id: chunk_id to its text, for this document.'''
    problems = []
    cited = record.get('field_citations')
    if not isinstance(cited, dict):
        return ['field_citations must be a JSON object of field name to a list of chunk_id values']
    all_citations = set(str(c) for c in (record.get('citations') or []))
    for field in CITED_FIELDS:
        ids = cited.get(field) or []
        if not isinstance(ids, list):
            problems.append(f'field_citations.{field} must be a list')
            continue
        ids = [str(i) for i in ids]
        unknown = [i for i in ids if i not in chunk_text_by_id]
        if unknown:
            problems.append(f'field_citations.{field} has chunk_id values not in this document: {unknown[:3]}')
        missing = [i for i in ids if i not in all_citations]
        if missing:
            problems.append(f'field_citations.{field} has chunk_id values missing from citations: {missing[:3]}')
        value = str(record.get(field) or '').strip()
        if field in REQUIRED_CITED and value not in NO_VALUE and not ids:
            problems.append(f'field_citations.{field} is empty: cite the chunk that states it')
        if field in ('date_introduced', 'effective_date') and value not in NO_VALUE and ids and not unknown:
            parsed = dates_in(value)
            if parsed and not parsed & set().union(*(dates_in(chunk_text_by_id[i]) for i in ids)):
                problems.append(f'{field} {value} is not written in the chunks cited for it')
    return problems


def field_citations_json(record):
    '''field_citations as JSON text for the table, or None when the answer has none.'''
    cited = record.get('field_citations')
    if not isinstance(cited, dict):
        return None
    return json.dumps({f: [str(i) for i in (cited.get(f) or [])] for f in CITED_FIELDS})
```

4b. Inside def check_record, just before the line return problems, add one line:

```python
    problems += check_field_citations(record, chunk_text_by_id)
```

and add chunk_text_by_id to its parameters, so the first line reads:

```python
def check_record(record, valid_chunk_ids, is_update=False, chunk_text_by_id=None):
```

and the new line becomes, to stay safe when it is not passed:

```python
    if chunk_text_by_id is not None:
        problems += check_field_citations(record, chunk_text_by_id)
```

4c. Where the agent calls check_record (search for: check_record( ), pass the chunk texts of the document.
The chunks are already read there (search for: valid_ids = or read_chunks). Add, next to valid_ids:

```python
    chunk_text_by_id = {c['chunk_id']: c['chunk_text'] for c in chunks}
```

and change each call to:

```python
check_record(record, valid_ids, is_update, chunk_text_by_id=chunk_text_by_id)
```

keeping whatever arguments your call already has, and only adding chunk_text_by_id=chunk_text_by_id.
In MAP_REDUCE mode, build chunk_text_by_id from ALL chunks of the document (not only the batch), so the
ids in the notes can be checked.


## Change 5: 03_regulator_agent, saving the record

In the cell that builds each row (search for: 'citations': [str(c) ), add this line just below it:

```python
        'field_citations': field_citations_json(record),
```

The save uses the table schema (spark.table(ANALYSIS_TABLE).schema), so the new column is written
automatically once Change 1 has run. If Change 1 has not run, the save fails with a missing column, so
run the DDL first.


## Test

1. Run 03_regulator_agent for 2 or 3 small documents (FULL mode), for example with max_documents 3.
   Documents already analysed are skipped, so either pick new ones or delete their rows in DEV first:
   DELETE FROM <catalog>.<gold>.document_analysis WHERE document_id IN ('...', '...');
2. Check:
   SELECT document_id, effective_date, field_citations, analysis_status, check_problems
   FROM <catalog>.<gold>.document_analysis
   WHERE prompt_version = 'v0.2'
   ORDER BY created_at_sgt DESC;
3. Then one large document (MAP_REDUCE) to test Change 3.
4. Then part 2: the app shows small page links after each field.
