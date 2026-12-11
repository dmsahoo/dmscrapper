# =====================================================================
# FB27: Highlight cited source text            app.py changes (4 parts)
# Search text for each part is given with Ctrl + F. Keep the indentation exactly as shown.
# No new library. Every value from a link is checked before it is used, and no link value
# is pasted into SQL text (only parameters).
# =====================================================================


# =====================================================================
# PART A: NEW BLOCK. Paste it directly ABOVE the line   def show_document(params):
# (at the very left, no indentation)
# =====================================================================

# FB27: highlight the cited text. The sentences of a passage that best match an AI field are marked in green
CHUNK_ID_PATTERN = re.compile(r'^[A-Za-z0-9_]{1,200}$')
HIGHLIGHT_FIELDS = {'date_introduced', 'effective_date', 'intention_background', 'summary_key_items',
                    'areas_of_impact', 'proposed_action_timeline', 'compliance_risk_category',
                    'importance', 'relevance_reason'}
_WORD = re.compile(r'[a-z0-9]+')
_STOP = {'the', 'and', 'for', 'with', 'that', 'this', 'from', 'are', 'was', 'will', 'shall', 'have', 'has',
         'which', 'under', 'such', 'into', 'their', 'been', 'not', 'any', 'all', 'its', 'may', 'also', 'other'}
_MARK = '<mark style="background:#c6efce;padding:0 2px">'


def _words(text):
    return {w for w in _WORD.findall(str(text or '').lower()) if len(w) >= 3 and w not in _STOP}


def _best_sentences(sentences, field_value, max_marks):
    '''Positions of the sentences that share the most words with the field value (at least 2 words).'''
    target = _words(field_value)
    scored = [(len(_words(s) & target), i) for i, s in enumerate(sentences) if s.strip()]
    scored = [(n, i) for n, i in scored if n >= 2]
    return {i for _, i in sorted(scored, reverse=True)[:max_marks]}


def highlight_passage(text, field_value, max_marks=2):
    '''The whole passage as safe HTML, with the best matching sentences marked in green.'''
    pieces = re.split(r'((?<=[.;:!?])\s+|\n+)', str(text or ''))
    sentences = pieces[0::2]
    keep = _best_sentences(sentences, field_value, max_marks)
    out = []
    for i, piece in enumerate(pieces):
        safe = html.escape(piece)
        out.append(f'{_MARK}{safe}</mark>' if i % 2 == 0 and i // 2 in keep else safe)
    return '<div style="white-space:pre-wrap;line-height:1.5">' + ''.join(out) + '</div>'


def best_sentence_html(text, field_value, limit=260):
    '''Only the best matching sentence, marked, for the short preview under each field. Empty if none.'''
    sentences = re.split(r'(?<=[.;:!?])\s+|\n+', ' '.join(str(text or '').split('\n')))
    keep = _best_sentences(sentences, field_value, 1)
    if not keep:
        return ''
    s = ' '.join(re.sub(r'[#*_`>|]+', ' ', sentences[keep.pop()]).split())
    s = s[:limit] + (' ...' if len(s) > limit else '')
    return f'{_MARK}{html.escape(s)}</mark>'


# The value of one AI field for a document version, used to find the sentence to highlight
@st.cache_data(ttl=300, show_spinner=False)
def load_field_value(doc, version, field):
    if field not in HIGHLIGHT_FIELDS:
        return ''
    rows = run_query(f'SELECT * FROM {VIEW} WHERE document_id = :doc AND version = :ver',
                     {'doc': doc, 'ver': version})
    if rows.empty or field not in rows.columns:
        return ''
    value = rows.iloc[0][field]
    return '' if pd.isna(value) else str(value)


# =====================================================================
# PART B: in the function load_indexed_pages, add chunk_id to the SELECT.
# Ctrl + F:   SELECT page_number, section_title, chunk_text FROM
# Change that line to:
# =====================================================================

    return run_query(f'SELECT chunk_id, page_number, section_title, chunk_text FROM {CHUNK_TABLE} '


# =====================================================================
# PART C: REPLACE the whole function show_document with this version.
# Ctrl + F:   def show_document(params):
# Select from that line down to the line just above
#   # A citation link opens this app in a new tab with ?doc=...
# and paste this instead.
# =====================================================================

def show_document(params):
    doc = str(params.get('doc', '')).strip().lower()
    version, page = str(params.get('v', '')), str(params.get('page', '1'))
    if not DOC_ID_PATTERN.match(doc) or not version.isdigit() or not page.isdigit():
        st.error('This document link is not valid.')
        return
    # FB27: which passage was cited and for which field (both optional, both checked)
    cited_chunk = str(params.get('chunk', '')).strip()
    cited_chunk = cited_chunk if CHUNK_ID_PATTERN.match(cited_chunk) else ''
    field = str(params.get('field', '')).strip()
    field = field if field in HIGHLIGHT_FIELDS else ''
    rows = run_query(f'SELECT file_name, content_format, internal_file_path, page_count, content_text '
                     f'FROM {DOCS_VIEW} WHERE document_id = :doc AND version = :ver',
                     {'doc': doc, 'ver': int(version)})
    if rows.empty:
        st.error('This document version is not available.')
        return
    r = rows.iloc[0]
    path = str(r['internal_file_path'])
    if not path.startswith(VOLUME_ROOT + '/') or '..' in path:          # only files in our own volume
        logger.warning('Document path outside the volume refused for %s', doc[:12])
        st.error('This document cannot be opened.')
        return
    logger.info('Stored document opened: %s version %s page %s', doc[:12], version, page)
    field_value = load_field_value(doc, int(version), field) if field else ''

    st.title(r['file_name'])
    st.caption(f'Stored copy in the Regulatory Scanner, version {version}. This copy is the source of truth.')
    st.download_button('Download the stored document', load_stored_file(path), file_name=r['file_name'],
                       mime='application/pdf' if r['content_format'] == 'PDF' else 'text/html')

    chunks = load_indexed_pages(doc, int(version))
    cited_rows = chunks[chunks['chunk_id'].astype(str) == cited_chunk] if cited_chunk and not chunks.empty else chunks.iloc[0:0]

    # FB27: the cited passage first, with the supporting sentences highlighted
    if not cited_rows.empty:
        c = cited_rows.iloc[0]
        where = f"page {int(c['page_number'])}" if not pd.isna(c['page_number']) else 'this section'
        st.markdown(f'**Cited passage** ({html.escape(where)})' + (f' for **{html.escape(field.replace("_", " "))}**' if field else ''))
        st.markdown('<div style="border-left:4px solid #2e7d32;background:#eef8f0;padding:10px 14px;'
                    'border-radius:4px;margin-bottom:14px">'
                    + highlight_passage(c['chunk_text'], field_value) + '</div>', unsafe_allow_html=True)
        if not field_value:
            st.caption('The whole cited passage is shown. Individual sentences are highlighted when the link comes from Sources by field.')

    pages = sorted({int(p) for p in chunks['page_number'].dropna()}) if not chunks.empty else []
    if pages:
        cited = int(page) if int(page) in pages else pages[0]
        page_no = st.selectbox('Page', pages, index=pages.index(cited))
        st.subheader(f'Page {page_no}' + ('  (cited page)' if page_no == int(page) else ''))
        for _, c in chunks[chunks['page_number'] == page_no].iterrows():
            if c['section_title']:
                st.markdown(f"**{c['section_title']}**")
            if cited_chunk and str(c['chunk_id']) == cited_chunk:
                st.markdown(highlight_passage(c['chunk_text'], field_value), unsafe_allow_html=True)
            else:
                st.text(c['chunk_text'])
    else:
        # No page numbers (HTML snapshot, or an older version no longer indexed): show the full stored text
        with st.expander('Full stored text', expanded=cited_rows.empty):
            st.text(r['content_text'] or 'No text stored for this document version.')


# =====================================================================
# PART D: in the function show_field_citations (from the earlier field citations patch),
# make each link carry the cited passage and field, and highlight the best sentence in the preview.
#
# D1. Ctrl + F:   href = f"?doc={r['document_id']}&v={int(r['version'])}"
#     Replace that ONE line with these two lines (same indentation, 16 spaces):
# =====================================================================

                href = (f"?doc={r['document_id']}&v={int(r['version'])}" + (f'&page={page}' if page else '')
                        + f'&chunk={i}&field={field}')

# =====================================================================
# D2. A few lines below, Ctrl + F:   first = html.escape(first[:220]
#     Directly BELOW that line, add these two lines (same indentation, 12 spaces):
# =====================================================================

            marked = best_sentence_html(by_id[ids[0]]['chunk_text'], r.get(field))
            first = marked or first
