#!/usr/bin/env python3
"""Convert the official CBL workbook's cached values into a public roster JSON.
Run with Python 3: python3 tools/build_rosters.py 'Excel Rosters/2027_CBL_Rosters.xlsx' data/rosters-2027.json
The workbook is read-only. Save/recalculate it in Excel before running.
"""
import argparse, hashlib, json, math, re, zipfile, xml.etree.ElementTree as ET, posixpath
from pathlib import Path
from datetime import datetime, timezone
CODES=set('ATN BAA BOA CHA CHN CIN CLA CON DEA KCA LAA LAN MNA NYA NYN OAA PHN PIN SDN SEA SFN SLN TOA WAN'.split())
NS={'s':'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
REL='{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id'
def num(x):
    try:
        v=float(x);return (int(v) if v.is_integer() else v) if math.isfinite(v) else None
    except (TypeError,ValueError):return None
def build(path):
    teams={}; draft_pool=None
    with zipfile.ZipFile(path) as z:
        wb=ET.fromstring(z.read('xl/workbook.xml'))
        rels={x.get('Id'):x.get('Target') for x in ET.fromstring(z.read('xl/_rels/workbook.xml.rels'))}
        ss=[]
        if 'xl/sharedStrings.xml' in z.namelist():
            ss=[''.join(t.text or '' for t in si.findall('.//s:t',NS)) for si in ET.fromstring(z.read('xl/sharedStrings.xml'))]
        for sh in wb.findall('.//s:sheet',NS):
            code=sh.get('name')
            if code not in CODES and code != "CBL Free Agent Draft Pool":continue
            target=rels[sh.get(REL)]; target=target.lstrip('/') if target.startswith('/') else posixpath.normpath('xl/'+target)
            rows={}
            for row in ET.fromstring(z.read(target)).findall('.//s:row',NS):
                d={}
                for c in row.findall('s:c',NS):
                    col=re.match(r'[A-Z]+',c.get('r')).group(); v=c.find('s:v',NS); val=v.text if v is not None else None
                    if c.get('t')=='s' and val is not None:val=ss[int(val)]
                    elif c.get('t')=='inlineStr':val=''.join(t.text or '' for t in c.findall('.//s:t',NS))
                    d[col]=val
                rows[int(row.get('r'))]=d
            roster=[];claims=[];claim=False
            for i,r in sorted(rows.items()):
                if i<6:continue
                if str(r.get('A','')).strip().lower()=='claimable players':claim=True;continue
                name=r.get('C'); pid=num(r.get('B'))
                if name and r.get('D') and (pid is None or pid<=0 or not isinstance(pid,int)):raise ValueError(f'{code} row {i}: missing/invalid player ID for {name}')
                if not name or pid is None or pid<=0:continue
                pos=str(r.get('E') or '');card=str(r.get('D') or '')
                role='Uncarded' if str(r.get('G')).upper()=='NC' or str(r.get('I')).upper()=='NC' else 'Pitcher' if re.search(r'\b(?:SP|RP|P)\b',pos) else 'Hitter'
                if role=='Uncarded':pos='—' if pos in ('0','') else pos;card='—' if card in ('0','') else card
                rec=dict(id=int(pid),name=name,carded=card,pos=pos,role=role,gs=num(r.get('F')),actual=num(r.get('G')),allow=num(r.get('I')),usedgs=num(r.get('J')),used=num(r.get('K')))
                if role!='Uncarded' and (rec['allow'] is None or rec['gs'] is None):raise ValueError(f'{code} row {i}: missing cached allowance/starts for {name}; recalculate workbook')
                (claims if claim else roster).append(rec)
            if code == "CBL Free Agent Draft Pool":
                draft_pool=roster
                continue
            if not roster:raise ValueError(f'{code}: empty roster')
            if len({(p['id'],p['role']) for p in roster})!=len(roster):print(f'WARNING: {code}: repeated player ID and role; retaining source rows')
            teams[code]={'name':rows[1]['B'],'manager':rows[1].get('G'),'cutdown':num(rows[1].get('L')),'roster':roster,'claims':claims}
    if set(teams)!=CODES:raise ValueError(f'Missing teams: {CODES-set(teams)}')
    if draft_pool is None:raise ValueError("Missing CBL Free Agent Draft Pool worksheet")
    return {'draftPool':draft_pool,'draftPoolSource':"CBL Free Agent Draft Pool",'schemaVersion':1,'season':2027,'generatedAt':datetime.now(timezone.utc).isoformat(timespec='seconds'),'sourceWorkbookSha256':hashlib.sha256(Path(path).read_bytes()).hexdigest(),'teams':teams}
if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('workbook');p.add_argument('output');a=p.parse_args()
    data=build(a.workbook);dest=Path(a.output);dest.parent.mkdir(parents=True,exist_ok=True)
    if dest.exists():
        old=json.loads(dest.read_text(encoding='utf-8'))
        if {k:v for k,v in old.items() if k!='generatedAt'}=={k:v for k,v in data.items() if k!='generatedAt'}:
            print('Roster JSON already current; no changes');raise SystemExit(0)
    tmp=dest.with_suffix('.tmp');tmp.write_text(json.dumps(data,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n',encoding='utf-8');tmp.replace(dest)
    print(f'{len(data["teams"])} teams; {sum(len(t["roster"]) for t in data["teams"].values())} roster entries; {sum(len(t["claims"]) for t in data["teams"].values())} claim entries')
