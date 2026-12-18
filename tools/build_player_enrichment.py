#!/usr/bin/env python3
"""Build the public, ID-matched player enrichment for CBL's 2027 season.

Sources: Chadwick public Register (CC BY 4.0 per its repository),
MLB Stats API (2026 regular-season hitting/fielding) and ESPN public team
rosters. No guessed player IDs, no copied image files. Incomplete records
remain absent, and source failures never erase previously verified fields.
"""
import csv, io, json, re, sys, unicodedata, urllib.parse, urllib.request, zipfile
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from datetime import datetime, timezone

YEAR=2026
ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'data/player-enrichment-2027.json'
def request(url):
    req=urllib.request.Request(url,headers={'User-Agent':'CBLBaseball/2027 player-data','Accept':'*/*'})
    with urllib.request.urlopen(req,timeout=35) as f: return f.read()
def get(url,**params):
    return json.loads(request(url+('?' + urllib.parse.urlencode(params) if params else '')))
def norm(s):
    s=re.sub(r'\s+\([HP]\)$','',str(s or ''),flags=re.I)
    s=''.join(c for c in unicodedata.normalize('NFKD',s) if not unicodedata.combining(c))
    return ' '.join(re.findall('[a-z0-9]+',s.lower()))
def intv(v):
    try:
        n=int(v)
        return n if n>=0 else None
    except (TypeError,ValueError): return None
def log(s): print(s,flush=True)

db=json.loads((ROOT/'data/rosters-2027.json').read_text())
roster=[p for t in db['teams'].values() for key in ('roster','claims') for p in t[key]]+db.get('draftPool',[])
wanted={str(p['id']) for p in roster}
old=json.loads(OUT.read_text()) if OUT.exists() else {}
out={k:v for k,v in old.get('players',{}).items() if k in wanted} if old.get('season')==YEAR else {}
# A browser-tested ESPN ID for the approved pilot.
out.setdefault('26289',{})['espn']=42507
out['26289']['photoSource']='ESPN (CBL-tested Henderson portrait)'
register=defaultdict(set)
z=zipfile.ZipFile(io.BytesIO(request('https://codeload.github.com/chadwickbureau/register/zip/refs/heads/master')))
for path in z.namelist():
    if re.search(r'/data/people[^/]*\.csv$',path):
        with z.open(path) as f:
            for r in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig')):
                fg=r.get('key_fangraphs','')
                mlb=intv(r.get('key_mlbam'))
                if fg in wanted and mlb:register[fg].add(mlb)
mapping={k:next(iter(v)) for k,v in register.items() if len(v)==1}
reverse=defaultdict(list)
for k,v in mapping.items(): reverse[v].append(k)
mapping={k:v for k,v in mapping.items() if len(reverse[v])==1}
if not mapping: raise RuntimeError('No unique Chadwick ID matches; refusing to publish empty data')
log(f'Chadwick unique FanGraphs-to-MLB ID matches: {len(mapping)} / {len(wanted)}')
mlb_ids=sorted(set(mapping.values()))
def batch(ids):
    return get('https://statsapi.mlb.com/api/v1/people',personIds=','.join(map(str,ids)),hydrate=f'stats(group=[hitting,fielding],type=[season],season={YEAR},sportId=1)').get('people',[])
people={}
batches=[mlb_ids[i:i+35] for i in range(0,len(mlb_ids),35)]
with ThreadPoolExecutor(max_workers=4) as pool:
    for i,part in enumerate(pool.map(batch,batches)):
        for p in part: people[p['id']]=p
log(f'MLB records retrieved: {len(people)}')
def games(split):
    stat=split.get('stat',{})
    return intv(stat.get('gamesPlayed',stat.get('games')))
def count_splits(splits):
    # Prefer an aggregate without a team. Otherwise sum distinct MLB team
    # stints; reject repeated stints without a uniquely identified aggregate.
    if not splits:return None
    totals=[games(s) for s in splits if not s.get('team',{}).get('id')]
    if totals:return totals[0] if len(totals)==1 else None
    keys=[s.get('team',{}).get('id') for s in splits]
    vals=[games(s) for s in splits]
    if None in vals or len(set(keys))!=len(keys):return None
    return sum(vals)
def splits_for(p,group):
    return [s for block in p.get('stats',[]) if block.get('group',{}).get('displayName','').lower()==group and block.get('type',{}).get('displayName','').lower()=='season'
            for s in block.get('splits',[]) if str(s.get('season'))==str(YEAR) and s.get('sport',{}).get('id',1)==1 and s.get('gameType','R')=='R']
mlb_by_name=defaultdict(set)
posset={'C','1B','2B','3B','SS','LF','CF','RF'}
for p in people.values(): mlb_by_name[norm(p.get('fullName'))].add(p['id'])
for fg,mid in mapping.items():
    p=people.get(mid)
    if not p: continue
    rec=out.setdefault(fg,{})
    rec.update(mlbam=mid)
    for key,source in [('bats','batSide'),('throws','pitchHand')]:
        code=p.get(source,{}).get('code')
        if code in ('L','R','S'):rec[key]=code
    h=splits_for(p,'hitting')
    total=count_splits(h)
    fs=defaultdict(list)
    for sp in splits_for(p,'fielding'):
        pos=(sp.get('position') or sp.get('stat',{}).get('position') or {}).get('abbreviation')
        if pos in posset:fs[pos].append(sp)
    counts={pos:count_splits(s) for pos,s in fs.items()}
    # Only publish known per-position counts that are consistent with total
    # games; do not infer zero for missing positions.
    if total and total<=200:
        counts={pos:g for pos,g in counts.items() if g is not None and g<=total}
        if counts:
            rec.update(games=total,positions=counts,source='MLB Stats API · 2026 regular-season hitting and fielding games')
log(f'Fielding records: {sum(bool(v.get("positions")) for v in out.values())}')
# ESPN roster IDs are matched to MLB identity by exact normalized full name
# AND date of birth. If ESPN omits birth date, leave the photo unavailable.
try:
    espnroot='https://site.api.espn.com/apis/site/v2/sports/baseball/mlb'
    teams=get(espnroot+'/teams',limit=100)['sports'][0]['leagues'][0]['teams']
    tids=[x['team']['id'] for x in teams]
    if len(tids)<30:raise RuntimeError('Incomplete ESPN team list')
    def espn_roster(tid):return get(espnroot+'/teams/'+tid+'/roster',season=YEAR)
    def walk(x):
        if isinstance(x,dict):
            if x.get('id') and (x.get('fullName') or x.get('displayName')) and x.get('dateOfBirth'):
                yield x
            for v in x.values():yield from walk(v)
        elif isinstance(x,list):
            for v in x:yield from walk(v)
    candidates=defaultdict(set)
    with ThreadPoolExecutor(max_workers=4) as pool:
        for team in pool.map(espn_roster,tids):
            for a in walk(team):
                eid=intv(a['id']);name=norm(a.get('fullName') or a.get('displayName'));birth=str(a['dateOfBirth'])[:10]
                if eid and name and re.fullmatch(r'\d{4}-\d{2}-\d{2}',birth):candidates[(name,birth)].add(eid)
    for fg,mid in mapping.items():
        p=people.get(mid)
        if not p:continue
        key=(norm(p.get('fullName')),str(p.get('birthDate',''))[:10])
        ids=candidates.get(key,set())
        if len(ids)==1:
            out.setdefault(fg,{})['espn']=next(iter(ids))
            out[fg]['photoSource']='ESPN 2026 roster · full name + date-of-birth identity match'
    log(f'ESPN headshot IDs: {sum(bool(v.get("espn")) for v in out.values())}')
except Exception as exc:log('ESPN roster enrichment unavailable; preserving verified IDs: '+str(exc))
# Avoid publishing a wrong headshot for the confirmed pilot.
if out['26289'].get('espn')!=42507:raise RuntimeError('Henderson ESPN identity check failed')
out={k:v for k,v in out.items() if k in wanted and v}
data={'season':YEAR,'generatedAt':datetime.now(timezone.utc).isoformat(timespec='seconds'),'sources':['https://github.com/chadwickbureau/register','https://statsapi.mlb.com','https://www.espn.com/mlb/'],'players':out}
if {k:v for k,v in data.items() if k!='generatedAt'}=={k:v for k,v in old.items() if k!='generatedAt'}:
    log('Enrichment already current')
else:
    tmp=OUT.with_suffix('.tmp')
    tmp.write_text(json.dumps(data,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n',encoding='utf-8')
    tmp.replace(OUT)
log(f'Enrichment saved: {len(out)} entries, {sum(bool(v.get("positions")) for v in out.values())} position records, {sum(bool(v.get("espn")) for v in out.values())} photos')
