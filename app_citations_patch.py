# =====================================================================
# PART A: paste this block into app.py just ABOVE the line
#     # Show the stored document of a citation link. Every value from the link is checked first
# (search for: Show the stored document of a citation link)
# Standalone: it needs only st, pd, html, run_query and CHUNK_TABLE, which app.py already has.
# =====================================================================

CITATION_PREVIEW_CHARS = 300                     # how much of each supporting passage is shown


def _cite_text(value):
    return '' if value is None or (not isinstance(value, str) and pd.isna(value)) else str(value)


# The passages (chunks) the Regulator Agent cited for one document version, in page order.
# citations in document_analysis holds chunk_id values; the text comes from document_chunks (Gold).
@st.cache_data(ttl=600, show_spinner=False)
def load_citations(document_id, version, chunk_ids):
    if not chunk_ids:
        return pd.DataFrame()
    chunks = run_query(f'SELECT chunk_id, page_number, section_title, chunk_text FROM {CHUNK_TABLE} '
                       f'WHERE document_id = :doc AND version = :ver', {'doc': document_id, 'ver': int(version)})
    if chunks.empty:
        return chunks
    wanted = set(chunk_ids)
    return chunks[chunks['chunk_id'].isin(wanted)].sort_values(['page_number', 'chunk_id'], na_position='last')


# A list of the cited passages, each with a link that opens our stored copy at that page
def show_citations(r):
    chunk_ids = tuple(str(c) for c in (list(r['citations']) if r['citations'] is not None else []))
    with st.expander(f'Supporting passages ({len(chunk_ids)})'):
        st.caption('The passages of the stored document that the AI assessment is based on. '
                   'Each link opens our stored copy of the document at that page.')
        cites = load_citations(r['document_id'], int(r['version']), chunk_ids)
        if cites.empty:
            st.caption('The passages are not available for this version.')
            return
        for n, (_, c) in enumerate(cites.iterrows(), start=1):
            page = None if pd.isna(c['page_number']) else int(c['page_number'])
            link = f"?doc={r['document_id']}&v={int(r['version'])}" + (f'&page={page}' if page else '')
            where = f'Page {page}' if page else 'Section'
            title = html.escape(_cite_text(c['section_title'])) if 'section_title' in c else ''
            text = _cite_text(c['chunk_text'])
            text = html.escape(text[:CITATION_PREVIEW_CHARS] + (' ...' if len(text) > CITATION_PREVIEW_CHARS else ''))
            st.markdown(f'<b>{n}. <a href="{html.escape(link)}" target="_blank">{where}</a></b>'
                        + (f' · {title}' if title else '')
                        + f'<br><span style="font-size:0.9em">{text}</span>', unsafe_allow_html=True)


# =====================================================================
# PART B: in the Latest changes detail (the with c3: block), add ONE line where the
# Supporting source information expander was. Search for:
#     st.write(r['proposed_action_timeline'])
# and add this line directly BELOW the Previous versions block, at the same indentation
# as  if r['change_type'] == 'UPDATED':  (12 spaces)
# =====================================================================

            show_citations(r)
