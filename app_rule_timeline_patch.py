# =====================================================================
# PART A: paste this block into app.py just ABOVE the line
#     # The Compare versions page. Every value from the link is checked; versions must be stored versions
# (about line 438, right after the function show_difference)
# =====================================================================

# Rule timeline: MAS publishes every new version of a rule (for example Notice 643) as a new file at a new
# link. notebooks/10_rule_timeline links those files into one rule (code, not AI), compares each version
# with the one before it, and the model explains the differences. The app only reads the results.
RULE_SCHEMA = CHUNK_TABLE.rsplit('.', 1)[0]                     # the Gold schema, the same as document_chunks
RULE_RELATION_LABEL = {'FULL_TEXT': 'Full text', 'AMENDMENT': 'Amendment notice', 'DRAFT': 'Draft',
                       'CONSULTATION': 'Consultation', 'RESPONSE': 'Response to feedback'}


@st.cache_data(ttl=300, show_spinner=False)
def load_rule_of(document_id):
    return run_query(f'SELECT rule_id FROM {RULE_SCHEMA}.rule_versions '
                     f'WHERE document_id = :doc AND review_status IN (\'AUTO\', \'CONFIRMED\') ORDER BY rule_id',
                     {'doc': document_id})


@st.cache_data(ttl=300, show_spinner=False)
def load_rule_timeline(rule_id):
    return run_query(f'SELECT rule_version, relation, is_cancelled, issue_date, file_name, source_url, document_id, '
                     f'compared_with_document_id, compared_with_issue_date, change_count, what_changed, '
                     f'key_changes, summary_status FROM {RULE_SCHEMA}.v_rule_timeline '
                     f'WHERE rule_id = :rule ORDER BY rule_version', {'rule': rule_id})


@st.cache_data(ttl=600, show_spinner=False)
def load_rule_changes(rule_id, from_document_id, to_document_id):
    return run_query(f'SELECT change_no, change_kind, old_text, new_text FROM {RULE_SCHEMA}.rule_changes '
                     f'WHERE rule_id = :rule AND from_document_id = :fd AND to_document_id = :td ORDER BY change_no',
                     {'rule': rule_id, 'fd': from_document_id, 'td': to_document_id})


def _clean(value):
    return '' if value is None or (not isinstance(value, str) and pd.isna(value)) else str(value)


# Shows the rule timeline of a document. Returns False when the document belongs to no rule
def show_rule_timeline(doc):
    rules = load_rule_of(doc)
    if rules.empty:
        return False
    rule_id = str(rules.iloc[0]['rule_id'])
    timeline = load_rule_timeline(rule_id)
    if timeline.empty:
        return False
    logger.info('Rule timeline opened: %s', rule_id)

    st.markdown(f'**Rule timeline: {html.escape(rule_id)}**')
    st.caption('The regulator publishes each new version of this rule as a new file. The files are linked by the '
               'notice number and ordered by issue date (code, not AI). Each step compares a full text with the '
               'full text before it.')

    overview = timeline.drop_duplicates('document_id')
    table_rows = [{'Version': int(r['rule_version']), 'Issued': _clean(r['issue_date']),
                   'Type': RULE_RELATION_LABEL.get(r['relation'], _clean(r['relation']))
                           + (' (cancelled)' if r['is_cancelled'] is True else ''),
                   'File': _clean(r['file_name']),
                   'Differences found': '' if pd.isna(r['change_count']) else int(r['change_count'])}
                  for _, r in overview.iterrows()]
    st.dataframe(pd.DataFrame(table_rows).astype(str), hide_index=True, use_container_width=True)

    sources = {r['document_id']: _clean(r['source_url']) for _, r in overview.iterrows()}
    steps = [r for _, r in timeline.iterrows() if _clean(r['what_changed']).strip()]
    for n, s in enumerate(reversed(steps)):                     # newest change first
        older, newer = _clean(s['compared_with_issue_date']), _clean(s['issue_date'])
        label = f'From {older} to {newer}: {int(s["change_count"])} differences, {_clean(s["summary_status"])}'
        with st.expander(label, expanded=(n == 0)):
            summary = text_html(_clean(s['what_changed']))
            st.markdown(f'<div class=rs-changed>{summary}</div>', unsafe_allow_html=True)

            try:
                key_changes = json.loads(_clean(s['key_changes']) or '[]')
            except ValueError:
                key_changes = []
            if key_changes:
                st.markdown('**Key changes**')
                st.dataframe(pd.DataFrame([{'Change no.': k.get('change_no'), 'Topic': k.get('topic'),
                                            'Before': k.get('before'), 'After': k.get('after')}
                                           for k in key_changes if isinstance(k, dict)]).astype(str),
                             hide_index=True, use_container_width=True)

            b1, b2 = st.columns(2)
            old_url, new_url = sources.get(s['compared_with_document_id'], ''), _clean(s['source_url'])
            if old_url.startswith('https://'):
                b1.link_button(f'Open the {older} version (regulator page)', old_url)
            if new_url.startswith('https://'):
                b2.link_button(f'Open the {newer} version (regulator page)', new_url)

            if st.toggle('Show the exact wording changes', key=f'rule_words_{rule_id}_{n}'):
                st.caption('Found by comparing the full text of the two files (code, not AI). '
                           'The change numbers are the ones cited above.')
                changes = load_rule_changes(rule_id, s['compared_with_document_id'], s['document_id'])
                for _, d in changes.iterrows():
                    show_difference({'change_no': int(d['change_no']), 'change_kind': d['change_kind'],
                                     'old_text': d['old_text'], 'new_text': d['new_text'],
                                     'old_paragraphs': [], 'new_paragraphs': []}, False)
    return True


# =====================================================================
# PART B: in show_compare, REPLACE these lines (about line 462 to 466)
#
#     if len(nums) < 2:
#         notice('Only one version is stored', ...
#                ...)
#         centred_footer('Regulatory Scanner · SMBC · Comparison by code, not AI. Not legal advice.')
#         return
#
# with the block below. Keep the notice text exactly as it is in your file.
# =====================================================================

    if len(nums) < 2:
        if show_rule_timeline(doc):                              # the document is one version of a linked rule
            centred_footer('Regulatory Scanner · SMBC · Links and differences by code, summaries by AI. '
                           'Draft information, subject to SME confirmation. Not legal advice.')
            return
        notice('Only one version is stored', f'Version {nums[0]} is the only stored version of this document. '
               'The compare view is available once the scanner collects an updated version.')
        centred_footer('Regulatory Scanner · SMBC · Comparison by code, not AI. Not legal advice.')
        return


# =====================================================================
# PART C: at the top of app.py, with the other imports, add (only if it is not there yet)
# =====================================================================
import json
