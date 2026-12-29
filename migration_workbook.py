"""Read cached XLSX values using the standard library (no Excel dependency)."""
import posixpath
import zipfile
import xml.etree.ElementTree as ET

NS = {'m': 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}

def read_workbook(path, header_rows=None):
    result = {}
    with zipfile.ZipFile(path) as z:
        strings = []
        if 'xl/sharedStrings.xml' in z.namelist():
            strings = [''.join(t.text or '' for t in si.findall('.//m:t', NS))
                       for si in ET.fromstring(z.read('xl/sharedStrings.xml')).findall('m:si', NS)]
        rels = {r.get('Id'): r.get('Target') for r in ET.fromstring(z.read('xl/_rels/workbook.xml.rels'))}
        for sheet in ET.fromstring(z.read('xl/workbook.xml')).find('m:sheets', NS):
            target = rels[sheet.get('{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id')]
            target = target.lstrip('/') if target.startswith('/') else posixpath.normpath('xl/' + target)
            rows = []
            for row in ET.fromstring(z.read(target)).findall('m:sheetData/m:row', NS):
                values = {}
                for c in row:
                    col = ''.join(ch for ch in c.get('r') if ch.isalpha())
                    v = c.find('m:v', NS)
                    value = v.text if v is not None else ''
                    if c.get('t') == 's':
                        value = strings[int(value)]
                    elif c.get('t') == 'inlineStr':
                        value = ''.join(t.text or '' for t in c.findall('.//m:t', NS))
                    if c.find('m:f', NS) is not None and v is None:
                        raise ValueError(f'Missing cached formula: {sheet.get("name")}!{c.get("r")}')
                    values[col] = value or ''
                rows.append(values)
            header_index = (header_rows or {}).get(sheet.get('name'), 1) - 1
            headers = rows[header_index] if len(rows) > header_index else {}
            result[sheet.get('name')] = [{headers[k]: v for k, v in row.items() if headers.get(k)} for row in rows[header_index+1:]]
    return result
