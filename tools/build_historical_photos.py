#!/usr/bin/env python3
"""Historical portrait index: unique Chadwick identity + Wikidata portrait + Commons license.
Preserves verified existing photographs. Does not modify historical statistics."""
import csv, io, json, re, time, unicodedata, urllib.request, urllib.parse, zipfile
from collections import defaultdict
from html import unescape
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'data/historical-player-photos.json'
history=json.loads((ROOT/'data/cbl-history-index.json').read_text(encoding='utf-8'))['players']
old=json.loads(OUT.read_text(encoding='utf-8')) if OUT.exists() else {}
photos={k:v for k,v in old.get('players',{}).items() if k in history}
def norm(s):
    return ' '.join(re.findall(r'[a-z0-9]+',''.join(c for c in unicodedata.normalize('NFKD',s.lower()) if not unicodedata.combining(c))))
def chunks(items,n=40):
    items=list(items)
    for i in range(0,len(items),n):yield items[i:i+n]
def request(url,params=None):
    if params:url+='?'+urllib.parse.urlencode(params)
    req=urllib.request.Request(url,headers={'User-Agent':'CBLHistoricalPhotoIndex/1.0 (https://cblbaseball.net; public baseball archive; contact via league website)','Accept':'application/json,*/*'})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req,timeout=30) as f:return f.read()
        except Exception:
            if attempt==2:raise
            time.sleep(2**(attempt+1))
def api(url,**p):
    return json.loads(request(url,dict(format='json',formatversion=2,**p)))
def number(s):
    try:return int(s)
    except (ValueError,TypeError):return None
def log(s):print(s,flush=True)
def plain(s):return unescape(re.sub(r'<[^>]*>',' ',str(s or ''))).strip()
def claim(entity,prop):
    return [v['mainsnak']['datavalue']['value'] for v in entity.get('claims',{}).get(prop,[]) if v.get('rank')!='deprecated' and v.get('mainsnak',{}).get('datavalue')]
def get_entities(ids):
    result={}
    for group in chunks(sorted(set(ids)),40):
        try:
            d=api('https://www.wikidata.org/w/api.php',action='wbgetentities',ids='|'.join(group),props='claims|labels|sitelinks',languages='en',sitefilter='enwiki')
            result.update(d.get('entities',{}))
        except Exception as exc:log('Wikidata batch unavailable: '+str(exc));break
        time.sleep(.15)
    return result
# Match to actual major-league identity, with CBL career dates compatible
# with MLB years (CBL uses prior MLB season). Never select between namesakes.
wanted={k:v for k,v in history.items() if k not in photos}
register=defaultdict(dict)
archive=zipfile.ZipFile(io.BytesIO(request('https://codeload.github.com/chadwickbureau/register/zip/refs/heads/master')))
for path in archive.namelist():
    if not re.search(r'/data/people[^/]*\.csv$',path):continue
    with archive.open(path) as f:
        for row in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig')):
            first,last=number(row.get('mlb_played_first')),number(row.get('mlb_played_last'))
            if first is None or last is None:continue
            base=' '.join([row.get('name_first',''),row.get('name_last','')]).strip()
            suffix=row.get('name_suffix','').strip()
            keys={norm(base),norm(base+' '+suffix)}
            for k in keys & wanted.keys():
                h=wanted[k]
                if h['first']<first or h['first']>last+2 or h['last']>last+2 or h['last']<first:continue
                uid=row.get('key_uuid') or row.get('key_person')
                if uid:register[k][uid]=row
unique={k:next(iter(rs.values())) for k,rs in register.items() if len(rs)==1}
log(f'Unique MLB identities compatible with archive dates: {len(unique)} / {len(wanted)}')
# Prefer stable Wikidata identifiers from the register. Otherwise get a
# candidate from exact Wikipedia titles (including baseball disambiguation).
qids={k:{r['key_wikidata']} for k,r in unique.items() if re.fullmatch(r'Q\d+',r.get('key_wikidata',''))}
remaining=[k for k in unique if k not in qids and number(unique[k].get('birth_year'))]
for group in chunks(remaining,20):
    titles={}
    for k in group:
        title=history[k]['name']
        for t in (title,title+' (baseball)'):titles[norm(t)]=k
    try:
        data=api('https://en.wikipedia.org/w/api.php',action='query',titles='|'.join([history[k]['name']+s for k in group for s in ('',' (baseball)')]),redirects=1,prop='pageprops',ppprop='wikibase_item|disambiguation')
        query=data.get('query',{})
        aliases=defaultdict(set)
        for t,k in titles.items():aliases[t].add(k)
        for r in query.get('normalized',[])+query.get('redirects',[]):
            aliases[norm(r['to'])].update(aliases.get(norm(r['from']),set()))
        for page in query.get('pages',[]):
            prop=page.get('pageprops',{})
            q=prop.get('wikibase_item','')
            if not re.fullmatch(r'Q\d+',q) or 'disambiguation' in prop:continue
            for k in aliases.get(norm(page.get('title','')),set()):qids.setdefault(k,set()).add(q)
    except Exception as exc:log('Wikipedia lookup unavailable: '+str(exc));break
    time.sleep(.15)
entities=get_entities(q for ids in qids.values() for q in ids)
candidates={}
for k,ids in qids.items():
    row=unique[k]
    matches=[]
    for q in ids:
        entity=entities.get(q,{})
        dates=claim(entity,'P569')
        birth=number(row.get('birth_year'))
        birth_match=False
        for date in dates:
            raw=date.get('time','')
            m=re.match(r'\+(\d{4})-(\d{2})-(\d{2})',raw)
            if not m or not birth or int(m[1])!=birth:continue
            month,day=number(row.get('birth_month')),number(row.get('birth_day'))
            if month and int(m[2]) and month!=int(m[2]):continue
            if day and int(m[3]) and day!=int(m[3]):continue
            birth_match=True
        if not birth_match:continue
        label=entity.get('labels',{}).get('en',{}).get('value','')
        if q!=row.get('key_wikidata'):
            # An exact baseball name plus verified birth year/month/day
            # is required for title-derived candidates.
            if not number(row.get('birth_month')) or not number(row.get('birth_day')):continue
            if norm(re.sub(r'\s*\([^)]*\)$','',label))!=k:continue
        images=[f for f in claim(entity,'P18') if isinstance(f,str) and re.search(r'\.(jpg|jpeg|png|webp)$',f,re.I) and not re.search(r'\b(logo|signature|autograph|tombstone|grave|plaque)\b',f,re.I)]
        if images:matches.append((q,images[0]))
    if len(matches)==1:candidates[k]=matches[0]
log(f'Identity-verified Wikidata portrait candidates: {len(candidates)}')
# Commons image metadata supplies actual image URL and reuse license.
byfile=defaultdict(list)
for k,(q,f) in candidates.items():byfile['File:'+f.replace('_',' ')].append((k,q))
for group in chunks(byfile,30):
    try:
        d=api('https://commons.wikimedia.org/w/api.php',action='query',titles='|'.join(group),prop='imageinfo',iiprop='url|extmetadata|mime',iiurlwidth=320,iiextmetadatafilter='Artist|Credit|LicenseShortName|LicenseUrl|UsageTerms|Restrictions|Attribution')
        for p in d.get('query',{}).get('pages',[]):
            if not p.get('imageinfo'):continue
            info=p['imageinfo'][0];m=info.get('extmetadata',{})
            def val(k):return plain(m.get(k,{}).get('value',''))
            license=val('LicenseShortName')
            if not re.match(r'^(CC BY(?:-SA)? [1-4]\.\d|CC0|Public domain|PDM)',license,re.I):continue
            if val('Restrictions'):continue
            author=val('Attribution') or val('Artist')
            if license.upper().startswith('CC BY') and not author:continue
            license_url=val('LicenseUrl')
            if license.upper().startswith('CC BY') and not license_url.startswith('https://creativecommons.org/'):continue
            if not license_url.startswith('https://'):license_url='https://commons.wikimedia.org/wiki/Commons:Licensing'
            url=info.get('thumburl') or info.get('url','')
            source=info.get('descriptionurl','')
            if urllib.parse.urlparse(url).hostname not in ('upload.wikimedia.org','thumb.wikimedia.org') or not url.startswith('https://'):continue
            if not source.startswith('https://commons.wikimedia.org/'):continue
            file=p.get('title','').replace('_',' ')
            for k,q in byfile.get(file,[]):
                photos[k]={'title':file.removeprefix('File:'),'author':author or 'Wikimedia Commons','license':license,'licenseUrl':license_url,'source':source,'image':url,'method':'Chadwick MLB career match + Wikidata birth identity + Commons license','wikidata':q}
    except Exception as exc:log('Commons metadata batch unavailable: '+str(exc));break
    time.sleep(.15)
data={'schemaVersion':1,'source':'Wikimedia Commons','players':dict(sorted(photos.items()))}
OUT.write_text(json.dumps(data,ensure_ascii=False,separators=(',',':'))+'\n',encoding='utf-8')
log(f'Historical photos indexed: {len(photos)} / {len(history)} (previously {len(old.get("players",{}))})')
