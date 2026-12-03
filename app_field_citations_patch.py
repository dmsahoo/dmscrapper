# =====================================================================
# PART A: paste this block into app.py just BELOW the function show_citations
# (search for: def show_citations, go to the end of that function, then paste after it, at the very left)
# It reuses load_citations and _cite_text from the Supporting passages patch.
# =====================================================================

FIELD_LABELS = [('date_introduced', 'Date introduced'), ('effective_date', 'Effective date'),
                ('intention_background', 'Intention / background'), ('summary_key_items', 'Summary of key items'),
                ('areas_of_impact', 'Areas of impact'), ('proposed_action_timeline', 'Proposed action and timeline'),
                ('compliance_risk_category', 'Compliance risk category'), ('importance', 'Importance'),
                ('relevance_reason', 'AI rationale')]


def _field_citations_of(r):
    '''The field_citations JSON of a record as a dict, or {} for records analysed before this feature.'''
    raw = r.get('field_citations') if hasattr(r, 'get') else None
    if raw is None or (not isinstance(raw, str)) or not raw.strip():
        return {}
    try:
        value = json.loads(raw)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


# Sources by field: for every AI field, the page of the stored document it is based on, with the passage
def show_field_citations(r):
    cited = _field_citations_of(r)
    if not any(cited.get(f) for f, _ in FIELD_LABELS):
        return False                                        # older record: Supporting passages is shown instead
    all_ids = tuple(sorted({str(i) for f, _ in FIELD_LABELS for i in (cited.get(f) or [])}))
    chunks = load_citations(r['document_id'], int(r['version']), all_ids)
    by_id = {str(c['chunk_id']): c for _, c in chunks.iterrows()} if not chunks.empty else {}
    with st.expander('Sources by field', expanded=True):
        st.caption('Each AI field with the passages of the stored document it is based on. '
                   'Dates are checked in code against the cited passage. Draft, subject to SME confirmation.')
        for field, label in FIELD_LABELS:
            ids = [str(i) for i in (cited.get(field) or []) if str(i) in by_id]
            if not ids:
                continue
            links = []
            for i in ids:
                c = by_id[i]
                page = None if pd.isna(c['page_number']) else int(c['page_number'])
                href = f"?doc={r['document_id']}&v={int(r['version'])}" + (f'&page={page}' if page else '')
                links.append(f'<a href="{html.escape(href)}" target="_blank">{"p." + str(page) if page else "section"}</a>')
            first = ' '.join(re.sub(r'[#*_`>|]+', ' ', _cite_text(by_id[ids[0]]['chunk_text'])).split())
            first = html.escape(first[:220] + (' ...' if len(first) > 220 else ''))
            st.markdown(f'<b>{html.escape(label)}</b> &nbsp;' + ' · '.join(links)
                        + f'<br><span style="font-size:0.85em;color:#555">{first}</span>',
                        unsafe_allow_html=True)
    return True


# =====================================================================
# PART B: in the detail view, REPLACE the one line
#             show_citations(r)
# with these two lines (same indentation, 12 spaces):
# =====================================================================

            if not show_field_citations(r):
                show_citations(r)
