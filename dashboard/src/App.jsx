import React, {useMemo, useState} from 'react'
import {races, drawBias, vetReturn, jockeyForm, horseForm, trainerForm, freshness, oddsBins} from './data.js'

const pages=[
 ['overview','總覽','Overview'],['races','賽事','Races'],['horses','馬匹','Horses'],
 ['jockeys','騎師','Jockeys'],['trainers','練馬師','Trainers'],['draw','檔位偏差','Draw Bias'],
 ['odds','賠率校準','Odds Calibration'],['vet','獸醫復出','Vet Return'],
 ['pipeline','數據流程','Pipeline'],['dictionary','數據字典','Data Dictionary'],
]
const uniq=(a)=>[...new Set(a)]
const seasonOf=(d)=>{const y=+d.slice(0,4),m=+d.slice(5,7);return m>=9?`${y}/${String(y+1).slice(2)}`:`${y-1}/${String(y).slice(2)}`}
const raceObjs=races.map(r=>({date:r[0],no:r[1],venue:r[2],name:r[3],cls:r[4],dist:r[5],going:r[6],runners:r[7],horse:r[8],jockey:r[9],trainer:r[10],odds:r[11],season:seasonOf(r[0])}))
const fmt=n=>n.toLocaleString('en-HK')

function Select({label,value,set,options,all='All'}){
 return <label className="filter"><small>{label}</small><select value={value} onChange={e=>set(e.target.value)}>
  <option value="">{all}</option>{options.map(o=><option key={o} value={o}>{o}</option>)}</select></label>
}
function Search({label,value,set,ph}){return <label className="filter grow"><small>{label}</small><input value={value} onChange={e=>set(e.target.value)} placeholder={ph}/></label>}
function Card({title,sub,badge,children}){return <section className="card"><div className="cardhead"><div><h3>{title}</h3>{sub&&<p>{sub}</p>}</div>{badge&&<b>{badge}</b>}</div>{children}</section>}
function Table({head,rows}){return <div className="scroll"><table><thead><tr>{head.map(h=><th key={h}>{h}</th>)}</tr></thead><tbody>
 {rows.map((r,i)=><tr key={i}>{r.map((c,j)=><td key={j} className={j===0?'winner':''}>{c}</td>)}</tr>)}
 {!rows.length&&<tr><td colSpan={head.length}>No rows match the current filters.</td></tr>}</tbody></table></div>}
function Scope({children}){return <p className="scope">{children}</p>}

function useRaceFilters(){
 const [venue,setVenue]=useState(''),[cls,setCls]=useState(''),[dist,setDist]=useState(''),[going,setGoing]=useState(''),[season,setSeason]=useState(''),[q,setQ]=useState('')
 const filtered=useMemo(()=>raceObjs.filter(r=>
  (!venue||r.venue===venue)&&(!cls||r.cls===cls)&&(!dist||String(r.dist)===dist)&&(!going||r.going===going)&&(!season||r.season===season)&&
  (!q||[r.name,r.horse,r.jockey,r.trainer].some(x=>x.includes(q.trim())))),[venue,cls,dist,going,season,q])
 const ui=<div className="filterbar">
  <Select label="Venue" value={venue} set={setVenue} options={uniq(raceObjs.map(r=>r.venue)).sort()}/>
  <Select label="Class" value={cls} set={setCls} options={uniq(raceObjs.map(r=>r.cls))}/>
  <Select label="Distance (m)" value={dist} set={setDist} options={uniq(raceObjs.map(r=>String(r.dist))).sort((a,b)=>a-b)}/>
  <Select label="Going" value={going} set={setGoing} options={uniq(raceObjs.map(r=>r.going))}/>
  <Select label="Season" value={season} set={setSeason} options={uniq(raceObjs.map(r=>r.season)).sort()}/>
  <Search label="Search" value={q} set={setQ} ph="Race / horse / jockey / trainer"/>
  <button className="reset" onClick={()=>{setVenue('');setCls('');setDist('');setGoing('');setSeason('');setQ('')}}>Reset</button>
 </div>
 return {filtered,ui}
}

function Overview({go}){
 const latest=raceObjs.filter(r=>r.date==='2026-12-16').sort((a,b)=>a.no-b.no)
 return <>
  <div className="kpis">
   <article><small>Race results</small><h2>171,905</h2><p>raw.race_result rows</p><span className="pill">Latest 2026-12-16</span></article>
   <article><small>Races modelled</small><h2>13,711</h2><p>mart.race_summary</p><span className="pill">dbt tests 104/104</span></article>
   <article><small>Snapshot races</small><h2>500</h2><p>2026-04-29 to 2026-12-16</p><span className="pill">Fully filterable</span></article>
   <article><small>Pipeline</small><h2 className="healthy"><i/>Healthy</h2><p>Daily 23:30 HKT batch</p><span className="pill">Snapshot only</span></article>
  </div>
  <div className="grid">
   <Card title="Latest race day · 2026-12-16 HV" sub="Click Races for venue, class, distance, going, season and search filters" badge="9 races">
    <Table head={['Race','Race Name','Class','Dist','Winner','Jockey','Trainer','Odds']} rows={latest.map(r=>[r.no,r.name,r.cls,r.dist,r.horse,r.jockey,r.trainer,r.odds])}/>
   </Card>
   <Card title="Explore" sub="Every page is live in this snapshot app" badge="10 pages">
    <div className="explore">{pages.slice(1).map(p=><button key={p[0]} onClick={()=>go(p[0])}>{p[2]}<span>{p[1]}</span></button>)}</div>
   </Card>
  </div>
  <div className="grid">
   <Card title="Trainer form · season to date" badge="As-of"><Table head={['Trainer','Runners','Wins','Win %','Wins 30d']} rows={trainerForm}/></Card>
   <Card title="Data freshness" badge="Verified"><Table head={['Table','Rows','Latest Date']} rows={freshness.map(f=>[f[0],fmt(f[1]),f[2]])}/></Card>
  </div>
 </>
}

function Races(){
 const {filtered,ui}=useRaceFilters(); const [sort,setSort]=useState('date')
 const rows=[...filtered].sort((a,b)=>sort==='odds'?a.odds-b.odds:sort==='oddsDesc'?b.odds-a.odds:b.date.localeCompare(a.date)||a.no-b.no)
 const fav=filtered.filter(r=>r.odds<3).length
 return <><Scope>Snapshot scope: latest 500 completed races, 2026-04-29 to 2026-12-16. Filters below recompute every number on this page.</Scope>{ui}
 <div className="kpis three">
  <article><small>Matching races</small><h2>{filtered.length}</h2><p>of 500 snapshot races</p></article>
  <article><small>Average win odds</small><h2>{filtered.length?(filtered.reduce((s,r)=>s+r.odds,0)/filtered.length).toFixed(1):'-'}</h2><p>winner starting price</p></article>
  <article><small>Short-priced winners</small><h2>{fav}</h2><p>win odds under 3.0</p></article>
 </div>
 <Card title="Race results" sub="Winner, jockey and trainer per race" badge={`${rows.length} rows`}>
  <div className="toolbar"><span>Sort</span><select value={sort} onChange={e=>setSort(e.target.value)}>
   <option value="date">Date, newest first</option><option value="odds">Win odds, shortest first</option><option value="oddsDesc">Win odds, longest first</option></select></div>
  <Table head={['Date','Race','Venue','Race Name','Class','Dist','Going','Runners','Winner','Jockey','Trainer','Odds']}
   rows={rows.slice(0,200).map(r=>[r.date,r.no,r.venue,r.name,r.cls,r.dist,r.going,r.runners,r.horse,r.jockey,r.trainer,r.odds])}/>
  {rows.length>200&&<p className="note">Showing first 200 of {rows.length}. Narrow the filters to see the rest.</p>}
 </Card></>
}

function People({kind}){
 const {filtered,ui}=useRaceFilters(); const [sort,setSort]=useState('wins')
 const key=kind==='horses'?'horse':kind==='jockeys'?'jockey':'trainer'
 const agg=useMemo(()=>{const m=new Map();filtered.forEach(r=>{const a=m.get(r[key])||{name:r[key],wins:0,odds:0,venues:new Set(),last:''};a.wins++;a.odds+=r.odds;a.venues.add(r.venue);if(r.date>a.last)a.last=r.date;m.set(r[key],a)})
  return [...m.values()].map(a=>({...a,avgOdds:a.odds/a.wins,venues:[...a.venues].join(' + ')}))},[filtered,key])
 const rows=[...agg].sort((a,b)=>sort==='name'?a.name.localeCompare(b.name,'zh-Hant'):sort==='odds'?a.avgOdds-b.avgOdds:b.wins-a.wins||a.avgOdds-b.avgOdds)
 const form=kind==='horses'?<Card title="Horse recent form · as of 2026-12-16" sub="Last five finishing positions, strictly as-of" badge="mart.horse_form">
   <Table head={['Horse','Last 5','Runs','Wins']} rows={horseForm}/></Card>
  :kind==='jockeys'?<Card title="Jockey form 30d · as of 2026-12-16" sub="Previous 30 days, current day excluded" badge="mart.jockey_form_30d">
   <Table head={['Jockey','Rides 30d','Wins 30d','Places 30d']} rows={jockeyForm}/></Card>
  :<Card title="Trainer form · season to date" sub="As-of latest race day" badge="mart.trainer_form">
   <Table head={['Trainer','Runners','Wins','Win %','Wins 30d']} rows={trainerForm}/></Card>
 const label=kind==='horses'?'Horse':kind==='jockeys'?'Jockey':'Trainer'
 return <><Scope>Winner counts derived from the latest 500 completed races and recomputed by the filters. Form card is the verified as-of snapshot.</Scope>{ui}
 <div className="grid"><Card title={`${label} winners in snapshot`} badge={`${rows.length} ${label.toLowerCase()}s`}>
  <div className="toolbar"><span>Sort</span><select value={sort} onChange={e=>setSort(e.target.value)}>
   <option value="wins">Wins, most first</option><option value="odds">Avg win odds, shortest first</option><option value="name">Name</option></select></div>
  <Table head={[label,'Wins','Avg Win Odds','Venues','Last Win']} rows={rows.slice(0,60).map(a=>[a.name,a.wins,a.avgOdds.toFixed(1),a.venues,a.last])}/>
 </Card>{form}</div></>
}

function Draw(){
 const [venue,setVenue]=useState('ST'),[dist,setDist]=useState(''),[reliable,setReliable]=useState('reliable')
 const dists=uniq(drawBias.filter(d=>d[0]===venue).map(d=>String(d[1]))).sort((a,b)=>a-b)
 const rows=drawBias.filter(d=>d[0]===venue&&(!dist||String(d[1])===dist)&&(reliable==='all'||!d[8]))
 const byDist=uniq(rows.map(d=>d[1])).sort((a,b)=>a-b)
 const heat=v=>v>=12?'heat4':v>=10?'heat3':v>=8?'heat2':v>=6?'heat1':'heat0'
 return <><Scope>Full mart.draw_bias export: 171 venue × distance × draw cells, recent three seasons, class not split. Cells under 30 runners are flagged unreliable.</Scope>
 <div className="filterbar">
  <Select label="Venue" value={venue} set={v=>{setVenue(v);setDist('')}} options={['ST','HV']}/>
  <Select label="Distance (m)" value={dist} set={setDist} options={dists}/>
  <label className="filter"><small>Sample</small><select value={reliable} onChange={e=>setReliable(e.target.value)}>
   <option value="reliable">Reliable only (30+)</option><option value="all">Show all cells</option></select></label>
 </div>
 <Card title={`Draw bias heatmap · ${venue}`} sub="Cell = win %; hover a cell for runners and place %" badge={`${rows.length} cells`}>
  <div className="scroll"><table className="heatmap"><thead><tr><th>Distance \ Draw</th>{Array.from({length:14},(_,i)=><th key={i}>{i+1}</th>)}</tr></thead>
  <tbody>{byDist.map(d=><tr key={d}><td className="winner">{d}m</td>{Array.from({length:14},(_,i)=>{const c=rows.find(x=>x[1]===d&&x[2]===i+1)
    return <td key={i} className={c?heat(c[6]):'empty'} title={c?`${c[3]} runners · place ${c[7]}%${c[8]?' · unreliable':''}`:''}>{c?c[6].toFixed(1):'·'}</td>})}</tr>)}</tbody></table></div>
  <p className="note">Greener = higher win %. Empty cells have no cell in the export for that venue, distance and draw.</p>
 </Card>
 <Card title="Cell detail" badge="Full export"><Table head={['Venue','Distance','Draw','Runners','Wins','Places','Win %','Place %','Reliable']}
  rows={rows.map(d=>[d[0],d[1],d[2],d[3],d[4],d[5],d[6],d[7],d[8]?'No (<30)':'Yes'])}/></Card></>
}

function Odds(){
 const [minRunners,setMin]=useState('')
 const rows=oddsBins.filter(o=>!minRunners||o[1]>=+minRunners)
 return <><Scope>Win odds calibration from 2024-09-01, the period with complete dividend and odds coverage. Actual win rate sits below implied probability in every bin: that gap is the takeout shape.</Scope>
 <div className="filterbar"><Select label="Minimum runners in bin" value={minRunners} set={setMin} options={['500','2000','5000']}/></div>
 <Card title="Odds calibration" sub={<span><i className="dot actualdot"/>Actual win % <i className="dot implieddot"/>Implied %</span>} badge={`${rows.length} bins`}>
  <div className="odds">{rows.map(o=><div className="oddsrow" key={o[0]}><b>{o[0]}</b>
   <div className="oddtrack"><i className="actual" style={{width:`${Math.min(100,o[2]*1.45)}%`}}/><i className="implied" style={{width:`${Math.min(100,o[3]*1.45)}%`}}/></div>
   <span>{o[2]}% actual</span><span>{o[3]}% implied</span></div>)}</div>
 </Card>
 <Card title="Bin detail" badge="mart.odds_calibration"><Table head={['Odds Bin','Runners','Actual Win %','Implied %','Gap (pp)']}
  rows={rows.map(o=>[o[0],fmt(o[1]),o[2],o[3],(o[2]-o[3]).toFixed(1)])}/></Card></>
}

function Vet(){
 const [source,setSource]=useState(''),[cat,setCat]=useState('')
 const rows=vetReturn.filter(v=>(!source||v[0]===source)&&(!cat||v[1]===cat))
 const starts=rows.reduce((s,v)=>s+v[2],0),wins=rows.reduce((s,v)=>s+v[3],0)
 return <><Scope>First start after a veterinary incident. Two sources stay separate: race-day records (forward-only, clean definition) and the official vet database (larger sample, survivorship bias). No control group yet, so this page makes no control comparison.</Scope>
 <div className="filterbar">
  <Select label="Source" value={source} set={setSource} options={uniq(vetReturn.map(v=>v[0]))}/>
  <Select label="Category" value={cat} set={setCat} options={uniq(vetReturn.map(v=>v[1]))}/>
 </div>
 <div className="kpis three">
  <article><small>Return starts</small><h2>{fmt(starts)}</h2><p>matching filters</p></article>
  <article><small>Wins</small><h2>{wins}</h2><p>first start back</p></article>
  <article><small>Win rate</small><h2>{starts?(wins/starts*100).toFixed(1)+'%':'-'}</h2><p>weighted by starts</p></article>
 </div>
 <Card title="Vet return by source and category" badge={`${rows.length} groups`}>
  <Table head={['Source','Category','Return Starts','Wins','Places','Win %','Place %','Avg Finish']}
   rows={rows.map(v=>[v[0],v[1],v[2],v[3],v[4],v[5],v[6],v[7]])}/></Card></>
}

function Pipeline(){
 return <><Scope>Production-like daily batch platform. This React app is a snapshot showcase only; it never connects to the production database.</Scope>
 <div className="grid">
  <Card title="End-to-end flow" badge="23:30 HKT"><div className="flow">
   {['HKJC public pages','Python crawler · raw HTML retained','PostgreSQL raw tables','dbt staging → mart','Airflow DAG + Discord','Metabase + this snapshot'].map((s,i)=>
    <div key={s}><b>{i+1}</b><span>{s}</span></div>)}</div></Card>
  <Card title="Reliability evidence" badge="Verified"><div className="ops">
   <div>dbt data tests<b>104/104 PASS</b></div><div>Incremental mart load<b>Idempotent re-run</b></div>
   <div>Nightly pg_dump + checksum<b>14-day local</b></div><div>GCS offsite copy<b>Create-only identity</b></div>
   <div>Restore drill<b>7 counts matched</b></div><div>Remote access<b>Tailscale + SSH key only</b></div></div></Card>
 </div>
 <Card title="Data freshness" badge="Snapshot"><Table head={['Table','Rows','Latest Date']} rows={freshness.map(f=>[f[0],fmt(f[1]),f[2]])}/></Card></>
}

function Dictionary(){
 const [q,setQ]=useState('')
 const terms=[
  ['mart.race_summary','One row per race','Latest race day and race filters'],
  ['mart.fact_race_result','One row per horse per race','Central fact table'],
  ['mart.jockey_form_30d','One row per jockey per race date','Previous 30 days, strictly as-of'],
  ['mart.horse_form','One row per horse per race date','Last five positions, strictly as-of'],
  ['mart.trainer_form','One row per trainer per race date','Season to date, strictly as-of'],
  ['mart.draw_bias','Venue × distance × draw','Recent three seasons; under 30 runners unreliable'],
  ['mart.odds_calibration','One row per odds bin','From 2024-09-01 complete coverage'],
  ['mart.vet_return','Source × incident category','First start after incident; sources separate'],
  ['raw.vet_record','Race-day veterinary records','Forward-only capture'],
  ['raw.vet_database','Official vet database snapshots','Survivorship bias; never merged with vet_record'],
  ['As-of','State before the race day','Current day excluded to prevent leakage'],
  ['Snapshot','Frozen exported data in this app','No live database connection'],
 ].filter(t=>!q||t.join(' ').toLowerCase().includes(q.toLowerCase()))
 return <><div className="filterbar"><Search label="Search dictionary" value={q} set={setQ} ph="Table or concept"/></div>
 <Card title="Data dictionary" badge={`${terms.length} entries`}><Table head={['Name','Grain / Meaning','Notes']} rows={terms}/></Card></>
}

export default function App(){
 const [page,setPage]=useState(()=>new URLSearchParams(location.search).get('page')||'overview')
 const title=pages.find(p=>p[0]===page)
 return <div className="shell">
  <aside>
   <div className="brand"><div className="mark">H</div><div><strong>HKJC</strong><small>RACING DATA</small></div></div>
   <nav>{pages.map(p=><button key={p[0]} className={page===p[0]?'active':''} onClick={()=>setPage(p[0])}>{p[1]}<span>{p[2]}</span></button>)}</nav>
   <div className="env"><i/>Production snapshot<p>Latest race day 2026-12-16</p><small>Snapshot only · no live DB</small></div>
  </aside>
  <main>
   <header><div><h1>{title[2]} <span className="zh">{title[1]}</span></h1><p>Hong Kong racing data platform · dbt mart snapshot</p></div>
   <div className="status"><i/>104/104 dbt tests</div></header>
   {page==='overview'&&<Overview go={setPage}/>}
   {page==='races'&&<Races/>}
   {page==='horses'&&<People kind="horses"/>}
   {page==='jockeys'&&<People kind="jockeys"/>}
   {page==='trainers'&&<People kind="trainers"/>}
   {page==='draw'&&<Draw/>}
   {page==='odds'&&<Odds/>}
   {page==='vet'&&<Vet/>}
   {page==='pipeline'&&<Pipeline/>}
   {page==='dictionary'&&<Dictionary/>}
   <footer>Snapshot showcase for portfolio screenshots. Races-derived pages cover the latest 500 completed races; draw and vet pages use full mart exports. Not a live service.</footer>
  </main>
 </div>
}
