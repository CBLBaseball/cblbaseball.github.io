"""Stable team / numeric H sort for the CBL workbook and cached FILTER results."""
import re
import sys
from collections import defaultdict, deque
from copy import deepcopy
from pathlib import Path
from zipfile import ZipFile
import xml.etree.ElementTree as ET
from posixpath import normpath

NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
X = '{' + NS + '}'
RID = '{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id'
ET.register_namespace('x', NS)


def cells(row):
    return {c.get('r').rstrip('0123456789'): c for c in row.findall(X+'c')}


def sort_book(path):
    path = Path(path)
    changes = {}
    with ZipFile(path) as z:
        rel = {e.get('Id'): normpath('xl/'+e.get('Target')) if not e.get('Target').startswith('/')
               else e.get('Target')[1:] for e in ET.fromstring(z.read('xl/_rels/workbook.xml.rels'))}
        sheets = {s.get('name'): rel[s.get(RID)] for s in
                  ET.fromstring(z.read('xl/workbook.xml')).iter(X+'sheet')}
        strings = [''.join(t.text or '' for t in s.iter(X+'t')) for s in
                   ET.fromstring(z.read('xl/sharedStrings.xml'))] if 'xl/sharedStrings.xml' in z.namelist() else []

        def value(c):
            if c is None:
                return ''
            v = c.findtext(X+'v') or ''
            if c.get('t') == 'inlineStr':
                return ''.join(t.text or '' for t in c.iter(X+'t'))
            return strings[int(v)] if c.get('t') == 's' and v else v

        def read(name):
            root = ET.fromstring(z.read(sheets[name]))
            return root, {int(r.get('r')): r for r in root.find(X+'sheetData')}

        def save(name, root):
            # Leave worksheet extensions and namespace declarations outside sheetData intact.
            original = z.read(sheets[name])
            m = re.search(rb'<(?:\w+:)?sheetData\b.*?</(?:\w+:)?sheetData>', original, re.S)
            changes[sheets[name]] = original[:m.start()] + ET.tostring(root.find(X+'sheetData')) + original[m.end():]

        root, rows = read('Players')
        records = {i: cells(r) for i, r in rows.items() if i > 1 and value(cells(r).get('C'))}
        def team(d):
            return value(d.get('A')).strip().upper()
        def key(i):
            d = records[i]
            return (not team(d), team(d), int(float(value(d['H']))))
        order = sorted(records, key=key)
        groups = defaultdict(list)
        for i in order:
            groups[team(records[i])].append(records[i])

        if order != list(records):
            for dst, src in zip(records, order):
                if dst == src:
                    continue
                new = []
                for col, cell in records[src].items():
                    c = deepcopy(cell)
                    c.set('r', col+str(dst))
                    f = c.find(X+'f')
                    if col in ('H','I') and f is not None:
                        # Shared formula definitions stay at their original coordinates.
                        target = records[dst][col].find(X+'f')
                        if target is None:
                            raise ValueError(f'Missing formula at {col}{dst}')
                        c.remove(f)
                        c.insert(0, deepcopy(target))
                    elif f is not None and col != 'O':
                        raise ValueError(f'Unexpected formula at {col}{src}')
                    new.append(c)
                rows[dst][:] = new
            # Column O mirrors D. Unshare it to keep references local across gaps.
            for i, row in rows.items():
                d = cells(row)
                if i == 1 or 'O' not in d:
                    continue
                f = d['O'].find(X+'f')
                if f is not None:
                    if f.text and not re.fullmatch(r'D[0-9]+', f.text):
                        raise ValueError('Unexpected column O formula')
                    f.clear()
                    f.text = 'D'+str(i)
            save('Players', root)

        # Match existing spill rows by player ID and eligibility, including two-way players.
        def player(d):
            return value(d['B']), value(d.get('E')) or '0'
        for name in sheets:
            if name == 'Players':
                continue
            root, page = read(name)
            changed = False
            for start in (6, 51):
                if start not in page:
                    continue
                anchor = cells(page[start]).get('A')
                if anchor is None:
                    continue
                formula = anchor.findtext(X+'f') or ''
                match = re.search(r'FILTER\(Players!\$A:\$([IL]),Players!\$A:\$A="([^"]+)"', formula, re.I)
                if not match:
                    continue
                last, code = match.groups()
                expected = groups[code.upper()]
                pool = defaultdict(deque)
                end = 50 if start == 6 and last == 'L' else max(page)+1
                for i in range(start, end):
                    if i in page:
                        d = cells(page[i])
                        if value(d.get('B')) and value(d.get('C')):
                            pool[player(d)].append((i,d))
                if sum(map(len,pool.values())) != len(expected):
                    raise ValueError(f'{code}: recalculate roster in Excel before sync')
                for dst, record in enumerate(expected, start):
                    if not pool[player(record)]:
                        raise ValueError(f'{code}: stale player cache {player(record)}')
                    src, d = pool[player(record)].popleft()
                    if dst == src:
                        continue
                    changed = True
                    # Column A holds the FILTER formula. Totals to the right stay fixed.
                    target = cells(page[dst])
                    for col in list(target):
                        if 'B' <= col <= last:
                            del target[col]
                    for col, cell in d.items():
                        if 'B' <= col <= last:
                            c = deepcopy(cell)
                            c.set('r',col+str(dst))
                            target[col] = c
                    page[dst][:] = [target[k] for k in sorted(target,key=lambda k:(len(k),k))]
            if changed:
                save(name, root)
        if not changes:
            return
        tmp = path.with_suffix('.sorted.tmp')
        with ZipFile(tmp,'w') as out:
            for info in z.infolist():
                out.writestr(info, changes.get(info.filename, z.read(info)))
    tmp.replace(path)


if __name__ == '__main__':
    sort_book(sys.argv[1])
