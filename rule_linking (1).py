"""
Rule linking: which documents are versions of the same rule.

Regulators such as MAS publish every new version of a rule as a NEW file at a NEW link (for example
notice-643-transactions-with-related-parties_-1-jul-2021.pdf, then n643_clean-notice-2026.pdf). The scraper
correctly saves each one as version 1 of its own document, because the link differs. This module groups
those documents under one rule (for example MAS_NOTICE_643) with plain regular expressions, decides what
kind of document each one is, and finds the date each version was issued.

Pure functions only (no Spark, no files, no network), so they can be unit tested.
"""
import re
from datetime import date

MONTHS = {'jan': 1, 'feb': 2, 'mar': 3, 'apr': 4, 'may': 5, 'jun': 6,
          'jul': 7, 'aug': 8, 'sep': 9, 'oct': 10, 'nov': 11, 'dec': 12}
_MON = r'(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*'

# Notice numbers in titles, link text and the first page: Notice 643, Notice No. 643A, Notice No: MAS 643
_NOTICE_IN_TEXT = re.compile(r'\bnotice\s*(?:no\.?\s*:?\s*)?(?:mas\s*)?(\d{3,4}[a-z]?)\b', re.I)
# Notice numbers in file names: mas-notice-643a, notice-643, mas-643-revised, n643_clean
_NOTICE_IN_FILE = re.compile(r'(?:^|[^a-z0-9])(?:mas[-_]?notice|notice|mas|n)[-_]?(\d{3,4}[a-z]?)(?=[^a-z0-9]|$)', re.I)
# Consultation numbers: P014-2025, P014 2025, P014/2025
_CONSULTATION_NO = re.compile(r'\bP(\d{3})[\s/_-]?(\d{4})\b', re.I)

# Dates
_DATE_IN_NAME = re.compile(r'(\d{1,2})[-_ ]?' + _MON + r'[-_ ]?(\d{4})', re.I)          # 1-jul-2021, 21nov2016
_MONTH_YEAR_IN_NAME = re.compile(r'(?:^|[^a-z])' + _MON + r'[-_ ]?(\d{4})', re.I)      # sep-2020
_YEAR_IN_NAME = re.compile(r'(?:^|[^0-9])((?:19|20)\d{2})(?=[^0-9]|$)')                # notice-2026
_LAST_REVISED = re.compile(r'last\s+revised\s+(?:on\s+)?(\d{1,2})\s+' + _MON + r'\s+(\d{4})', re.I)
_ISSUE_DATE = re.compile(r'(?:issue\s+date|dated)\s*:?\s*(\d{1,2})\s+' + _MON + r'\s+(\d{4})', re.I)


def _is_year(number):
    return len(number) == 4 and number.isdigit() and 1900 <= int(number) <= 2099


def _notice_numbers(pattern, text):
    found = []
    for n in pattern.findall(text or ''):
        n = n.upper()
        if not _is_year(n) and n not in found:
            found.append(n)
    return found


def rule_keys(regulator_id, title, file_name, link_text, item_reference, text_head):
    '''Rules this document belongs to. Returns a list of (rule_id, match_source, confidence).
    Strong evidence (title, file name, link text, consultation number) gives HIGH confidence.
    The first page of the text is used only when nothing else matched, and gives LOW confidence,
    because a rule often mentions other rules.'''
    reg = regulator_id.upper()
    keys = []

    def add(rule_id, source, confidence):
        if rule_id not in [k[0] for k in keys]:
            keys.append((rule_id, source, confidence))

    for n in _notice_numbers(_NOTICE_IN_TEXT, title):
        add(f'{reg}_NOTICE_{n}', 'TITLE', 'HIGH')
    for n in _notice_numbers(_NOTICE_IN_FILE, file_name):
        add(f'{reg}_NOTICE_{n}', 'FILE_NAME', 'HIGH')
    for n in _notice_numbers(_NOTICE_IN_TEXT, link_text):
        add(f'{reg}_NOTICE_{n}', 'LINK_TEXT', 'HIGH')
    for a, b in _CONSULTATION_NO.findall(item_reference or ''):
        add(f'{reg}_CP_P{a}_{b}', 'REFERENCE', 'HIGH')
    if not [k for k in keys if '_NOTICE_' in k[0]]:
        for n in _notice_numbers(_NOTICE_IN_TEXT, (text_head or '')[:1500]):
            add(f'{reg}_NOTICE_{n}', 'TEXT_HEADER', 'LOW')
    return keys


def relation_of(file_name, link_text, title, category_id):
    '''What kind of document this is within its rule.'''
    words = f'{file_name or ""} {link_text or ""}'.lower().replace('_', '-')
    all_words = f'{words} {(title or "").lower()} {(category_id or "").lower()}'
    if 'response-to-feedback' in words or 'response to feedback' in all_words or 'responses_to_feedback' in all_words:
        return 'RESPONSE'
    if 'draft' in words:
        return 'DRAFT'
    if 'consultation' in all_words:
        return 'CONSULTATION'
    if 'amendment' in words:
        return 'AMENDMENT'
    return 'FULL_TEXT'


def is_cancelled(file_name, link_text):
    return 'cancelled' in f'{file_name or ""} {link_text or ""}'.lower()


def _safe_date(y, m, d):
    try:
        return date(int(y), int(m), int(d))
    except ValueError:
        return None


def issue_date_of(file_name, link_text, text_head, listing_date, relation=None):
    '''The date this version was issued. Returns (date, source, precision).
    Order: Last revised on in the text, a full date in the file name or link text, a month and year in
    the name, the issue date in the text, a year in the name, then the listing date of the website.
    A document cannot be issued after the website listed it: a later date (for example the future
    effective date in mas-notice-643a-effective-4-sep-2027.pdf) is replaced by the listing date.
    For an AMENDMENT the text is not used: its first page names the date of the notice it amends
    (Last revised on ...), not its own date.'''
    found = _issue_date_of(file_name, link_text, '' if relation == 'AMENDMENT' else text_head, listing_date)
    if listing_date and found[0] and found[0] > listing_date:
        return listing_date, 'LISTING', 'DAY'
    return found


def _issue_date_of(file_name, link_text, text_head, listing_date):
    head = text_head or ''
    m = _LAST_REVISED.search(head)
    if m:
        d = _safe_date(m.group(3), MONTHS[m.group(2).lower()[:3]], m.group(1))
        if d:
            return d, 'TEXT_LAST_REVISED', 'DAY'
    name = f'{file_name or ""} {link_text or ""}'
    m = _DATE_IN_NAME.search(name)
    if m:
        d = _safe_date(m.group(3), MONTHS[m.group(2).lower()[:3]], m.group(1))
        if d:
            return d, 'FILE_NAME', 'DAY'
    m = _MONTH_YEAR_IN_NAME.search(name)
    if m:
        d = _safe_date(m.group(2), MONTHS[m.group(1).lower()[:3]], 1)
        if d:
            return d, 'FILE_NAME', 'MONTH'
    m = _ISSUE_DATE.search(head)
    if m:
        d = _safe_date(m.group(3), MONTHS[m.group(2).lower()[:3]], m.group(1))
        if d:
            return d, 'TEXT_ISSUE_DATE', 'DAY'
    m = _YEAR_IN_NAME.search(name)
    if m:
        year = int(m.group(1))
        if listing_date and listing_date.year == year:
            return listing_date, 'LISTING', 'DAY'                # the name only says the listing year
        return date(year, 1, 1), 'FILE_NAME', 'YEAR'
    return listing_date, 'LISTING', 'DAY'


def comparison_pairs(members):
    '''Which versions to compare inside one rule. members: list of dicts with document_id, version,
    relation, issue_date. Returns (older, newer, comparison_type) tuples:
      CONSECUTIVE_FULL_TEXT  each full text with the full text issued just before it
      DRAFT_TO_FINAL         each draft with the first full text issued on or after it'''
    ordered = sorted(members, key=lambda m: (m['issue_date'] or date.min, m['document_id']))
    full = [m for m in ordered if m['relation'] == 'FULL_TEXT']
    pairs = [(a, b, 'CONSECUTIVE_FULL_TEXT') for a, b in zip(full, full[1:])]
    for d in (m for m in ordered if m['relation'] == 'DRAFT'):
        later = [f for f in full if (f['issue_date'] or date.min) >= (d['issue_date'] or date.min)]
        if later:
            pairs.append((d, later[0], 'DRAFT_TO_FINAL'))
    return pairs
