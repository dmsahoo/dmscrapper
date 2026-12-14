# Compare the stored versions of ONE SSO document: does the legal text really differ ?
# Read only. Standard library only (html.parser, re, difflib, unicodedata). Paste into ONE Python cell.

RAW_ROOT = '/Volumes/REPLACE_WITH_RAW_VOLUME'          # Ctrl + F /Volumes/ in the scraper config to find it
DOC_TITLE = 'Securities and Futures (Amendment) Act 2026'

import re, difflib, unicodedata
from html.parser import HTMLParser

SKIP = {'script', 'style', 'noscript', 'nav', 'header', 'footer', 'form', 'button', 'svg', 'iframe', 'template'}

class _Text(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True); self.skip = 0; self.parts = []
    def handle_starttag(self, tag, attrs):
        if tag in SKIP: self.skip += 1
    def handle_endtag(self, tag):
        if tag in SKIP and self.skip: self.skip -= 1
    def handle_data(self, data):
        if not self.skip and data.strip(): self.parts.append(data.strip())

def visible_lines(html_text):
    p = _Text(); p.feed(html_text); p.close()
    return [re.sub(r'\s+', ' ', unicodedata.normalize('NFKC', x)) for x in p.parts]

row = spark.sql('''SELECT document_id, raw_file_path, current_version
                   FROM ucaiextdev.sng_rcm_ai.scraping_catalog
                   WHERE regulator_id = 'SSO' AND item_title = :t''', args={'t': DOC_TITLE}).first()
print('document', row['document_id'], 'current_version', row['current_version'])
print('raw_file_path', row['raw_file_path'])

def walk(path):
    out = []
    for f in dbutils.fs.ls(path):
        out += walk(f.path) if f.isDir() else [f.path]
    return out

doc_folder = RAW_ROOT.rstrip('/') + '/documents/SSO/' + row['document_id']
files = sorted(p for p in walk(doc_folder) if p.lower().endswith(('.html', '.htm')))
print('files found:'); [print('  ', p) for p in files]

texts = []
for p in files:
    with open(p.replace('dbfs:', ''), encoding='utf-8', errors='replace') as fh:
        texts.append(visible_lines(fh.read()))

for i in range(1, len(texts)):
    diff = [d for d in difflib.unified_diff(texts[i - 1], texts[i], lineterm='', n=0)
            if d[:1] in ('+', chr(45))]
    diff = [d for d in diff if not d.startswith(('+++', chr(45) * 3))]
    print(f'\n=== version {i} vs version {i + 1}: {len(diff)} changed lines of visible text ===')
    for d in diff[:40]:
        print(d[:200])
    if not diff:
        print('NO change in the visible text: only page noise (scripts, markup) changed. The law did not change.')
