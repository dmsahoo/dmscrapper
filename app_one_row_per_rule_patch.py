# =====================================================================
# One row per rule in Latest changes
# Editions of the same rule (for example the 2013, 2014 and 2016 Notice 643 files) are shown as ONE row:
# the newest analysed edition (a full text is preferred over an amendment notice on the same date).
# The older editions stay available through Compare versions (the Rule timeline).
# Documents that belong to no rule are not touched.
# =====================================================================

# PART A: paste this block just BELOW the function load_updates (after its line  return df ),
# at the very left. It must be ABOVE the line  df = load_updates()  so it exists when that line runs.

# Which rule each document belongs to (rule_versions), read once and cached for 5 minutes
@st.cache_data(ttl=300, show_spinner=False)
def load_rule_members():
    gold = CHUNK_TABLE.rsplit('.', 1)[0]                     # the Gold schema, the same as document_chunks
    try:
        return run_query(f"SELECT rule_id, document_id, issue_date, relation FROM {gold}.rule_versions "
                         "WHERE review_status IN ('AUTO', 'CONFIRMED')", {})
    except Exception:
        logger.exception('Rule lookup failed, showing every edition')
        return pd.DataFrame(columns=['rule_id', 'document_id', 'issue_date', 'relation'])


# Keep only the newest analysed edition of each rule; documents outside any rule are kept as they are
def one_row_per_rule(updates):
    members = load_rule_members()
    if updates.empty or members.empty:
        return updates
    members = members.drop_duplicates('document_id')         # a file linked to two rules counts once
    merged = updates.merge(members, on='document_id', how='left')
    in_rule = merged['rule_id'].notna()
    newest = (merged[in_rule]
              .assign(_full=(merged.loc[in_rule, 'relation'] == 'FULL_TEXT'))
              .sort_values(['rule_id', 'issue_date', '_full'], ascending=[True, False, False])
              .drop_duplicates('rule_id')
              .drop(columns=['_full']))
    return (pd.concat([merged[~in_rule], newest])
            .drop(columns=['rule_id', 'issue_date', 'relation'])
            .reset_index(drop=True))


# =====================================================================
# PART B: find the line (about line 386)
#     df = load_updates()
# and add this line directly BELOW it, at the same indentation (no spaces):
# =====================================================================

df = one_row_per_rule(df)
