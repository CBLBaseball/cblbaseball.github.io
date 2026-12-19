/* Shared CBL player transaction archive. Read published source files directly. */
(function(){
'use strict';
const tradeYears=Array.from({length:23},(_,i)=>2027-i);
const annualYears=[2002,2003,2004,2005,2006,2007,2008,2010,2011,2012,2013,2014,2015,2016,2017,2018,2019,2020,2021,2022,2023,2024,2025,2026];
const faYears=Array.from({length:14},(_,i)=>2013+i);
const sources=[...tradeYears.map(year=>({year,type:'Trade',path:'/data/trades-'+year+'.json'})),...annualYears.map(year=>({year,type:'Annual draft',path:'/drafts/'+year+'AnnualDraft.html'})),...faYears.map(year=>({year,type:'Free-agent draft',path:'/drafts/'+year+'FreeAgentDraft.html'}))];
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const clean=v=>String(v??'').replace(/\s+/g,' ').trim();
function nameKey(v){
 let s=clean(v).replace(/\s+\([HP]\)$/i,'').replace(/[’']/g,'').replace(/\./g,'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
 return s;
}
function parseName(raw){
 let s=clean(raw).replace(/\*+$/,'').trim();
 // Only a published full name is eligible for automatic matching.
 if(!s||/\d/.test(s)||/^(skip|pass|forfeit|none|n\/a|no pick|vacant|trade|pick|dp)\b/i.test(s)||/[#]/.test(s))return '';
 if(s.includes(',')){
  const parts=s.split(',').map(clean);
  if(parts.length!==2||parts[1].replace(/[^a-z]/gi,'').length<2)return '';
  s=parts[1]+' '+parts[0];
 }
 const k=nameKey(s);
 return k.split(' ').length>=2&&k.split(' ').every(x=>x.length>0)?k:'';
}
function tradeName(raw){
 // Historical trades often append MLB carded-team codes, not necessarily the sending CBL club.
 return parseName(clean(raw).replace(/\s+\((?:[A-Z]{2,3})(?:\/[A-Z]{2,3})*\)$/,''));
}
function tradeRows(records,src){
 if(!Array.isArray(records))throw Error('Invalid trade archive');
 const out=[];
 records.forEach((record,ri)=>{
  const teams=Array.isArray(record.teams)?record.teams:[],named=teams.filter(t=>clean(t?.name));
  const multi=/\b(?:three|four|3|4)[ -]?team\b/i.test(record.phase||'');
  const groups=multi||named.length===3?[{teams:named,date:record.leftDate||record.rightDate,uncertain:!multi}]:[{teams:teams.slice(0,2),date:record.leftDate||'',uncertain:false},{teams:teams.slice(2),date:record.rightDate||'',uncertain:false}];
  groups.forEach((g,gi)=>{
   const clubs=g.teams.filter(t=>clean(t?.name));
   clubs.forEach(t=>(t.items||[]).forEach(item=>{
    const key=tradeName(item);if(!key)return;
    const other=clubs.filter(x=>x!==t).map(x=>clean(x.name));
    out.push({key,year:src.year,type:src.type,date:clean(g.date),team:clean(t.name),detail:other.length?(g.uncertain?'Other clubs listed: ':clubs.length===2?'Trade with: ':'Other clubs in trade: ')+other.join(', '):'',packages:g.uncertain?[]:clubs.map(x=>({team:clean(x.name),items:(x.items||[]).map(clean)})),source:'/trades.html?year='+src.year,sourceLabel:src.year+' trade log',order:ri*2+gi});
   }));
  });
 });
 return out;
}
// A team bubble identifies the franchise making the selection, not the original pick owner.
const draftTeamCodes={BAA:'Baltimore Orioles',BOA:'Boston Red Sox',CHA:'Chicago White Sox',CHN:'Chicago Cubs',CIN:'Cincinnati Reds',CLA:'Cleveland',CON:'Colorado Rockies',DEA:'Detroit Tigers',KCA:'Kansas City Royals',LAA:'Los Angeles Angels',LAN:'Los Angeles Dodgers',MNA:'Minnesota Twins',NYA:'New York Yankees',NYN:'New York Mets',OAA:'Oakland Athletics',PHN:'Philadelphia Phillies',PIN:'Pittsburgh Pirates',SDN:'San Diego Padres',SEA:'Seattle Mariners',SFN:'San Francisco Giants',SLN:'St. Louis Cardinals',TOA:'Toronto Blue Jays',WAN:'Washington Nationals',ATN:'Atlanta Braves',MON:'Montreal Expos',HON:'Houston Astros',FLO:'Florida Marlins',MIA:'Miami Marlins',MLN:'Milwaukee Braves',MLA:'Milwaukee Brewers',ARI:'Arizona Diamondbacks',TBA:'Tampa Bay',TEA:'Texas Rangers'};
function draftTeam(tag){return draftTeamCodes[clean(tag).toUpperCase()]||clean(tag);}
function draftRows(html,src){
 const doc=new DOMParser().parseFromString(html,'text/html'),tables=[...doc.querySelectorAll('table')],out=[];
 let valid=0,unmatched=0;
 for(const table of tables){
  const header=[...table.querySelectorAll('thead tr:last-child th')].map(x=>clean(x.textContent));
  if(!header.some(h=>/^round\s+\d+$/i.test(h)))continue;
  valid++;
  for(const tr of table.querySelectorAll('tbody tr')){
   const cells=[...tr.cells],team=clean(cells[1]?.textContent);
   if(!team)continue;
   for(let col=2;col<cells.length;col++){
    const rm=header[col]?.match(/^round\s+(\d+)$/i);if(!rm)continue;
    let raw=clean(cells[col].textContent);
    if(!raw||/^(skip|pass|forfeit|none|n\/a|—|-+)$/i.test(raw))continue;
    const tag=raw.match(/^\(([^)]+)\)\s*/);if(tag)raw=raw.slice(tag[0].length);
    const key=parseName(raw);if(!key){unmatched++;continue;}
    out.push({key,year:src.year,type:src.type,team:tag?draftTeam(tag[1]):team,round:+rm[1],detail:tag?'Original draft slot: '+team:'',source:src.path,sourceLabel:src.year+' '+src.type.toLowerCase(),order:0});
   }
  }
 }
 if(!valid)throw Error('No recognized draft tables');
 return {rows:out,unmatched};
}
async function loadSource(src){
 const response=await fetch(src.path,{cache:'default'});
 if(!response.ok)throw Error('HTTP '+response.status);
 if(src.type==='Trade')return {src,rows:tradeRows(await response.json(),src),unmatched:0};
 return {src,...draftRows(await response.text(),src)};
}
let archivePromise;
async function archive(){
 if(!archivePromise)archivePromise=(async()=>{
  const loaded=[],failed=[];
  for(let i=0;i<sources.length;i+=8){
   const batch=sources.slice(i,i+8),results=await Promise.allSettled(batch.map(loadSource));
   results.forEach((r,j)=>r.status==='fulfilled'?loaded.push(r.value):failed.push(batch[j]));
  }
  // 2011 and 2012 currently have identical annual draft tables. If corrected later,
  // compare the parsed contents again and automatically restore separate years.
  const a=loaded.find(x=>x.src.type==='Annual draft'&&x.src.year===2011),b=loaded.find(x=>x.src.type==='Annual draft'&&x.src.year===2012);
  const fingerprint=x=>JSON.stringify(x.rows.map(r=>[r.key,r.team,r.round,r.detail]));
  if(a&&b&&a.rows.length&&fingerprint(a)===fingerprint(b)){
   a.rows=a.rows.map(r=>({...r,year:2012,yearLabel:'2011 / 2012',detail:[r.detail,'Identical annual draft tables; year requires verification'].filter(Boolean).join(' · '),sourceLabel:'2011 archive',alternate:b.src.path}));
   b.rows=[];
  }
  return {loaded,failed,rows:loaded.flatMap(x=>x.rows),unmatched:loaded.reduce((n,x)=>n+x.unmatched,0)};
 })();
 return archivePromise;
}
function dateRank(r){
 const m=r.date?.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
 return m?+m[3]*10000+ +m[1]*100+ +m[2]:0;
}
function renderRows(rows){
 return '<div class="scroll"><table class="player-table tx-table" style="min-width:700px"><thead><tr><th>Season</th><th>Transaction</th><th>Date / round</th><th>CBL team receiving player</th><th>Details / source</th></tr></thead><tbody>'+rows.map(r=>{
 const detail=esc(r.detail)+(r.detail?'<br>':'')+'<a href="'+esc(r.source)+'">'+esc(r.sourceLabel)+' ↗</a>'+(r.alternate?' · <a href="'+esc(r.alternate)+'">2012 archive ↗</a>':'');
 const packages=r.packages?.length?'<details style="margin-top:6px"><summary>Full trade</summary>'+r.packages.map(p=>'<p><strong>'+esc(p.team)+' received:</strong> '+esc(p.items.join('; '))+'</p>').join('')+'</details>':'';
 return '<tr><td>'+esc(r.yearLabel||r.year)+'</td><td>'+esc(r.type)+'</td><td>'+esc(r.type==='Trade'?(r.date||'Date not recorded'):'Round '+r.round)+'</td><td>'+esc(r.team)+'</td><td style="white-space:normal;min-width:220px">'+detail+packages+'</td></tr>';
 }).join('')+'</tbody></table></div>';
}
async function show({name,note,list,ambiguous=false}){
 if(!note||!list)return;
 if(ambiguous){note.textContent='Multiple player identities share this name. Historical transactions require review and have not been assigned.';return;}
 note.textContent='Loading published CBL trade and draft archives…';
 try{
  const a=await archive(),key=nameKey(name),seen=new Set();
  const rows=a.rows.filter(r=>r.key===key).filter(r=>{const k=JSON.stringify([r.year,r.type,r.date,r.team,r.round,r.detail,r.packages]);if(seen.has(k))return false;seen.add(k);return true;}).sort((a,b)=>b.year-a.year||dateRank(b)-dateRank(a)||a.order-b.order||(a.round||0)-(b.round||0));
  const summary=rows.length?rows.length+' published transaction'+(rows.length===1?'':'s')+' found · '+rows.filter(r=>r.type==='Trade').length+' trades · '+rows.filter(r=>r.type!=='Trade').length+' draft selections.':'No exact full-name matches found in the loaded transaction archives.';
  note.textContent=summary+' Matched by normalized full name, not a verified historical player ID. Unrecorded transactions, spelling differences and abbreviated names may be missing.';
  list.innerHTML=(rows.length?renderRows(rows):'')+'<p class="muted">Coverage: '+a.loaded.length+' of '+sources.length+' published archive files loaded (trades 2005–2027; annual drafts 2002–2026, no 2009 file; free-agent drafts 2013–2026). '+(a.unmatched?a.unmatched+' draft cells could not be matched as full names. ':'')+(a.failed.length?'Unavailable: '+esc(a.failed.map(x=>x.year+' '+x.type).join(', '))+'. ':'')+'The 2011 and 2012 annual draft archives may contain duplicate data; identical tables are shown once with both source links. This is not a complete lifetime transaction record.</p>';
 }catch(e){note.textContent='Unable to load the transaction archives.';}
}
window.CBLTransactions={show};
})();