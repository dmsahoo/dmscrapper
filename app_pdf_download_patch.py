# =====================================================================
# PART A: add this import at the top of app.py, next to the other imports
# =====================================================================
import textwrap


# =====================================================================
# PART B: paste this block just ABOVE the line   def email_text(r):
# (search for: def email_text). No new library is needed.
# =====================================================================

# PDF of one record (the 12 CPDAP CPL fields), written with plain Python: no PDF library is needed.
# Page A4, Helvetica, field names in bold, long values wrapped, as many pages as needed.
_PDF_CHAR_MAP = {'‘': "'", '’': "'", '“': '"', '”': '"', '–': '-', '—': '-',
                 '•': '*', '…': '...', ' ': ' ', '→': '->', '⇄': '<->'}


def _pdf_text(value):
    text = ''.join(_PDF_CHAR_MAP.get(ch, ch) for ch in str(value or ''))
    text = text.encode('latin-1', 'replace').decode('latin-1')        # the built in fonts are Latin 1 only
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)')


def record_pdf(title, fields, footer):
    '''title: str. fields: list of (name, value). footer: str. Returns the PDF as bytes.'''
    width, height, margin = 595, 842, 50                               # A4 in points
    lines = [('B', 13, t) for t in textwrap.wrap(title, 70)] + [('R', 6, '')]
    for name, value in fields:
        lines.append(('B', 10, name))
        for para in str(value or '').replace('\r', '').split('\n') or ['']:
            wrapped = textwrap.wrap(para, 95) or ['']
            lines += [('R', 10, w) for w in wrapped]
        lines.append(('R', 4, ''))

    pages, current, y = [], [], height - margin
    for font, size, text in lines:
        step = size + 4 if text else size
        if y - step < margin + 20:
            pages.append(current)
            current, y = [], height - margin
        y -= step
        if text:
            current.append(f'BT /{"F2" if font == "B" else "F1"} {size} Tf {margin} {y} Td ({_pdf_text(text)}) Tj ET')
    pages.append(current)

    objects = ['<< /Type /Catalog /Pages 2 0 R >>', None,
               '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>',
               '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold /Encoding /WinAnsiEncoding >>']
    page_ids = []
    for n, body in enumerate(pages, start=1):
        foot = f'BT /F1 8 Tf {margin} 30 Td ({_pdf_text(footer)} - page {n} of {len(pages)}) Tj ET'
        stream = '\n'.join(body + [foot])
        objects.append(f'<< /Length {len(stream.encode("latin-1"))} >>\nstream\n{stream}\nendstream')
        objects.append(f'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {width} {height}] '
                       f'/Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> /Contents {len(objects)} 0 R >>')
        page_ids.append(len(objects))
    objects[1] = f'<< /Type /Pages /Kids [{" ".join(f"{i} 0 R" for i in page_ids)}] /Count {len(page_ids)} >>'

    out, offsets = bytearray(b'%PDF-1.4\n'), []
    for i, obj in enumerate(objects, start=1):
        offsets.append(len(out))
        out += f'{i} 0 obj\n{obj}\nendobj\n'.encode('latin-1')
    xref = len(out)
    out += f'xref\n0 {len(objects) + 1}\n0000000000 65535 f \n'.encode('latin-1')
    out += ''.join(f'{o:010d} 00000 n \n' for o in offsets).encode('latin-1')
    out += f'trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n'.encode('latin-1')
    return bytes(out)


def record_pdf_file_name(r):
    name = re.sub(r'[^A-Za-z0-9]+', '_', str(r['law_or_regulation'] or 'regulatory_record')).strip('_')[:60]
    return f"{name}_v{int(r['version'])}.pdf"


# =====================================================================
# PART C: in the detail panel, REPLACE the email copy box. Search for:
#     st.code(email_text(r), language=None)
# and replace that one line with these lines (same indentation as the line you replace)
# =====================================================================

            st.caption('Download the 12 fields as a PDF, then attach it to your email.')
            st.download_button('Download PDF', key=f"pdf_{r['document_id']}_{int(r['version'])}",
                               data=record_pdf(str(r['law_or_regulation'] or 'Regulatory record'),
                                               law_tracker_fields(r),
                                               'Regulatory Scanner, SMBC. Draft information, subject to SME confirmation'),
                               file_name=record_pdf_file_name(r), mime='application/pdf',
                               use_container_width=True)
