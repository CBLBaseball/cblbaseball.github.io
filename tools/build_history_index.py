#!/usr/bin/env python3
"""Build historical index from the published CBL encyclopedia; preserve source data."""
import json,re,unicodedata
from pathlib import Path
from collections import defaultdict
from datetime import datetime,timezone
ROOT=Path(__file__).resolve().parents[1]
ENC=ROOT/'encyclopedias'
OUT=ROOT/'data/cbl-history-index.json'
def norm(s):
    s=re.sub(r'\s+\([HP]\)$','',s,flags=re.I)
    return ' '.join(re.findall(r'[a-z0-9]+',''.join(c for c in unicodedata.normalize('NFKD',s.lower()) if not unicodedata.combining(c))))
def source(path):
    m=re.search(r'<script[^>]*\bid=["\x27]source["\x27][^>]*>([\s\S]*?)</script>',path.read_text(encoding='utf-8'),re.I)
    if not m:raise ValueError(f'No source in {path}')
    return json.loads(m.group(1))
players=source(ENC/'CBL_Encyclopedia.html')
groups=defaultdict(list)
for p in players:
    if p.get('role') not in ('bat','pit') or not p.get('seasons'):continue
    groups[norm(p['name'])].append(p)
metrics={'bat':['H','HR','RBI','R','SB','BB','AB'],'pit':['W','K','Sv','IP','GS','CG','Sho']}
def known(r,k):return isinstance(r.get(k),(int,float)) and not isinstance(r.get(k),bool)
def calc(rs,k):
    vs=[r[k] for r in rs if known(r,k)]
    return {'v':sum(vs) if vs else None,'partial':len(vs)!=len(rs)}
records={}
for key,ps in groups.items():
    if not key or len({p['role'] for p in ps})!=len(ps):
        raise ValueError('Ambiguous archive identity: '+key)
    roles={}
    for p in ps:
        rs=p['seasons'];roles[p['role']]={'totals':{k:calc(rs,k) for k in metrics[p['role']]},'highs':{},'ranks':{}}
        for k in metrics[p['role']]:
            years=sorted({s['year'] for s in rs})
            annual=[(y,calc([s for s in rs if s['year']==y],k)) for y in years]
            available=[(y,v) for y,v in annual if v['v'] is not None]
            if available:
                y,v=max(available,key=lambda a:(a[1]['v'],-a[0]))
                roles[p['role']]['highs'][k]={'year':y,**v}
    allrows=[s for p in ps for s in p['seasons']]
    years=sorted({s['year'] for s in allrows})
    teams=sorted({t for s in allrows for t in str(s.get('team') or '').split('/') if t})
    records[key]={'name':ps[0]['name'],'first':years[0],'last':years[-1],'seasons':len(years),'teams':teams,'roles':roles}
# Rankings of recorded values, including partial totals, using competition ties.
for role,keys in metrics.items():
    for k in keys:
        pool=[(key,p['roles'][role]['totals'][k]['v']) for key,p in records.items() if role in p['roles'] and p['roles'][role]['totals'][k]['v'] is not None]
        pool.sort(key=lambda x:-x[1])
        prior=None
        for i,(key,value) in enumerate(pool,1):
            if value!=prior:rank=i;prior=value
            records[key]['roles'][role]['ranks'][k]=rank
# Index is compact; detailed seasons remain in the canonical encyclopedia.
data={'schemaVersion':1,'firstYear':min(p['first'] for p in records.values()),'lastYear':max(p['last'] for p in records.values()),'playerCount':len(records),'roleCount':sum(len(p['roles']) for p in records.values()),'players':records}
OUT.write_text(json.dumps(data,ensure_ascii=False,separators=(',',':'))+'\n',encoding='utf-8')
# Apply non-destructive shared helper to all existing encyclopedia pages,
# including regenerated versions. No source statistics or ranking logic change.
tag='<script src="/data/history-links.js" defer></script>'
for path in ENC.glob('*_Encyclopedia.html'):
    s=path.read_text(encoding='utf-8')
    if tag not in s and re.search(r'<script[^>]*\bid=["\x27]source["\x27]',s,re.I):
        s=s.replace('</body>',tag+'</body>',1)
        path.write_text(s,encoding='utf-8')
print(f"Historical index: {data['playerCount']} distinct normalized names, {data['roleCount']} role records, {data['firstYear']}–{data['lastYear']}")
