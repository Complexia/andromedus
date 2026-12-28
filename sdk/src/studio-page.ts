// Static shell served with a per-request CSP nonce. All project and record data
// is inserted through textContent, never interpolated into HTML or JS.
export function studioPage(nonce: string) {
  return String.raw`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Andromedus Studio</title>
<style nonce="${nonce}">
:root{color-scheme:dark;--line:#2b2c32;--muted:#a2a3af;--hot:#ff986a;--mint:#73dfba;--panel:#17181e;--mono:ui-monospace,SFMono-Regular,Consolas,monospace}
*{box-sizing:border-box}
body{margin:0;background:#101116;color:#f4f4f6;font:14px/1.5 system-ui,sans-serif}
header,.row,button,.metric{display:flex;align-items:center;gap:10px}
header{height:68px;border-bottom:1px solid var(--line);padding:0 28px;background:#14151a}
header strong{font-size:17px;letter-spacing:-.6px}
header strong span,small,.subtle{color:var(--muted);font-weight:450}
header code{margin-left:auto;max-width:40vw;text-overflow:ellipsis;overflow:hidden}
.shell{display:grid;grid-template-columns:215px minmax(0,1fr);min-height:calc(100vh - 68px)}
nav{padding:34px 15px;border-right:1px solid var(--line);background:#14151a}
nav .label{margin:0 12px 14px}
.label{color:var(--muted);font:11px var(--mono);letter-spacing:1.4px;text-transform:uppercase}
button{font:inherit;white-space:nowrap;color:#d1d1db;background:transparent;cursor:pointer;border:1px solid transparent;border-radius:7px;padding:8px 12px}
button:hover{background:#ffffff0d;color:#fff}
button:disabled{opacity:.4;cursor:default}
button:focus-visible{outline:2px solid var(--hot)}
nav button{width:100%;gap:12px;margin:4px 0}
nav [aria-current=page]{background:#312520;color:#ffb394}
svg{flex-shrink:0}
main{min-width:0;width:100%;max-width:1370px;padding:38px clamp(20px,4vw,68px);margin:auto;margin-top:0}
.row{justify-content:space-between;flex-wrap:wrap}
h1{font-size:28px;font-weight:570;line-height:1.2;letter-spacing:-1px;margin:0}
h2{font-size:15px;letter-spacing:-.2px;margin:27px 0 12px;font-weight:600}
p{margin:8px 0;color:var(--muted)}
#status{font-size:12px}
.actions{display:flex;gap:6px}
.actions button,.outline{border-color:#343640;background:#202129;font-size:13px}
.actions button:hover,.outline:hover{border-color:#686a78}
#view{margin-top:27px}
.metrics{display:grid;grid-template-columns:repeat(4,1fr);border:1px solid var(--line);border-radius:11px;background:var(--panel);overflow:hidden}
.metric{align-items:flex-start;flex-direction:column;border-right:1px solid var(--line);padding:19px 21px;gap:5px}
.metric:last-child{border-right:0}
.metric strong{font:500 28px var(--mono);letter-spacing:-1px}
section,.empty{background:var(--panel);border:1px solid var(--line);border-radius:10px;overflow:auto}
.empty{padding:36px 20px;text-align:center;color:var(--muted)}
table{width:100%;border-collapse:collapse;text-align:left;white-space:nowrap;font-size:13px;font-variant-numeric:tabular-nums}
th,td{padding:13px 17px}
th{font-weight:530;color:#b1b3c1;background:#1e1f26;font-size:12px}
td{border-top:1px solid var(--line)}
td:first-child{font:13px var(--mono);color:#dedfe9}
tr:hover td{background:#ffffff04}
td button{color:var(--hot);padding:0}
.badge{font-size:12px;color:var(--mint)}
.badge:before{content:"";display:inline-block;width:6px;height:6px;border-radius:50%;background:currentColor;margin-right:7px;vertical-align:2px}
.bad,.bad strong{color:#ff907f}
code{font:13px var(--mono);color:#cecfd9}
.bar{display:flex;align-items:end;gap:3px;height:92px;padding:12px 20px 0}
.bar div{background:#9f93ed;width:100%;max-width:24px;min-height:5px;border-radius:3px 3px 0 0}
.bar div.bad{background:#ff907f}
.caption{font:11px var(--mono);padding:10px 20px 14px;color:var(--muted)}
.pager{display:flex;gap:6px;margin:15px 0;justify-content:flex-end}
#notice{color:#ffc59e;white-space:normal}
@media(max-width:950px){.metric{padding:14px}.metrics{grid-template-columns:1fr 1fr}.metric:nth-child(2){border:0}.metric:nth-child(-n+2){border-bottom:1px solid var(--line)}}
@media(max-width:760px){header{padding:0 16px;height:56px}.shell{display:block}nav{display:flex;overflow:auto;padding:6px;border-right:0;border-bottom:1px solid var(--line)}nav .label,header .badge{display:none}nav button{width:auto;margin:0}main{padding:22px 16px}.metric strong{font-size:24px}h1{font-size:24px}.actions button{padding:6px 10px}}
</style></head>
<body><header>
<svg width="27" height="27" viewBox="0 0 28 28" fill="none" aria-hidden="true"><circle cx="14" cy="14" r="8.5" fill="#ff986a"/><ellipse cx="14" cy="14" rx="15" ry="4.2" transform="rotate(-36 14 14)" stroke="#ffb393" stroke-width="1.7"/></svg>
<strong>Andromedus <span>Studio</span></strong><code id="project"></code><span class="badge">Local &middot; Read only</span></header>
<div class="shell"><nav aria-label="Studio"><div class="label">Workspace</div></nav>
<main><div class="row"><h1>Overview</h1>
<div class="actions"><button id="live">Pause</button><button id="refresh">Refresh</button></div></div>
<p id="status">Connecting to your local backend…</p><p id="notice" role="alert"></p>
<div id="view"></div></main></div>
<script nonce="${nonce}">
const $ = selector => document.querySelector(selector)
const el = (tag,text,cls) => {
  const node = document.createElement(tag)
  if(text != null) node.textContent = String(text)
  if(cls) node.className=cls
  return node
}
const add = (...children)=>$('#view').append(...children)
const button=(text,click,cls)=>{
  const b=el('button',text,cls)
  b.onclick=click
  return b
}
const token=location.hash.slice(1) || sessionStorage.getItem('studio')
if(location.hash){
  history.replaceState(null,'','/')
  sessionStorage.setItem('studio',token)
}
const icons={
  Overview:'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  Database:'M3 4h18v16H3z M3 10h18 M3 15h18 M10 4v16',
  Functions:'M7 7l-5 5 5 5 M17 7l5 5-5 5 M14 4l-4 16',
  Activity:'M2 12h5l3-9 4 18 3-9h5',
  Realtime:'M5 5a10 10 0 0 0 0 14 M19 5a10 10 0 0 1 0 14 M8 8a6 6 0 0 0 0 8 M16 8a6 6 0 0 1 0 8 M11 12h2',
  Jobs:'M3 12a9 9 0 1 0 18 0 9 9 0 1 0-18 0 M12 6v6l4 2',
  Storage:'M3 5h7l3 3h8v12H3z M3 11h18'
}
let presenceKey=''
let page='Overview', selected='', cursors=[null], errorsOnly=false, paused=false, generation=0
const time=ts=>new Date(ts).toLocaleTimeString()
const date=ts=>new Date(ts).toLocaleString()
const badge=status=>el('span',status,'badge'+(status==='error'?' bad':''))
function navigate(name,table=''){
  presenceKey=''
  selected=table
  cursors=[null]
  page=name
  $('h1').textContent=selected || name
  for(const item of document.querySelectorAll('nav button')) item.setAttribute('aria-current',item.textContent===name?'page':'false')
  $('#view').replaceChildren()
  refresh()
}
for(const [name,path] of Object.entries(icons)){
  const b=button(name,()=>navigate(name))
  const ns='http://www.w3.org/2000/svg'
  const svg=document.createElementNS(ns,'svg'), d=document.createElementNS(ns,'path')
  for(const [k,v] of Object.entries({viewBox:'0 0 24 24',width:'17',height:'17',fill:'none',stroke:'currentColor','stroke-width':'1.7','stroke-linejoin':'round','aria-hidden':'true'}))svg.setAttribute(k,v)
  d.setAttribute('d',path)
  svg.append(d)
  b.prepend(svg)
  $('nav').append(b)
}
function grid(headers,rows,empty){
  if(!rows.length) return add(el('div',empty,'empty'))
  const box=el('section'), table=el('table'), head=table.createTHead().insertRow(),body=table.createTBody()
  for(const key of headers) head.append(el('th',key))
  for(const row of rows){
    const tr=body.insertRow()
    for(const value of row){
      const cell=tr.insertCell()
      if(value instanceof Node) cell.append(value)
      else cell.textContent=value ?? '—'
    }
  }
  box.append(table)
  add(box)
}
function metrics(values){
  const box=el('div',null,'metrics')
  for(const [key,value] of Object.entries(values)){
    const item=el('div',null,'metric')
    item.append(el('span',key,'subtle'),el('strong',value))
    box.append(item)
  }
  add(box)
}
function activity(calls){
  grid(['Function','Kind','Status','Duration','Time','Execution ID','Next step'],
    calls.map(c=>[c.path,c.kind,badge(c.status),c.durationMs+' ms',time(c.ts),c.id,c.suggestedFix]),
    errorsOnly && page==='Activity'?'No failures in the latest calls.':'Run a query or mutation in your app to see it here.')
}
function listTables(d){
  grid(['Table','Records','Columns','Indexes'],d.schema.tables.map(t=>[
    button(t.name,()=>navigate('Database',t.name)),t.rowCount,t.columns.length,t.indexes.length
  ]),'Define a table in your schema to start inspecting data.')
}
function show(d,records,presence){
  const failures=d.calls.filter(c=>c.status==='error')
  const heading=t=>add(el('h2',t))
  if(d.loadErrors) add(el('p',d.loadErrors+' module load errors. Check the development terminal.','bad'))
  switch(page){
    case 'Overview': {
      metrics({'Tables':d.schema.tables.length,'Records':d.schema.tables.reduce((n,t)=>n+t.rowCount,0),'Connections':d.connections,'Recent failures':failures.length})
      if(d.calls.length){
        heading('Execution time')
        const chart=el('section'), bars=el('div',null,'bar')
        const peak=Math.max(1,...d.calls.map(c=>c.durationMs))
        for(const c of [...d.calls].reverse()){
          const bar=el('div',null,c.status==='error'?'bad':'')
          bar.animate([{height:Math.max(5,Math.round(80*c.durationMs/peak))+'px'}],{duration:0,fill:'forwards'})
          bar.title=c.path+' · '+c.durationMs+' ms · '+time(c.ts)
          bars.append(bar)
        }
        chart.append(bars,el('div',d.calls.length+' recent calls · peak '+Math.max(...d.calls.map(c=>c.durationMs))+' ms · latest on right','caption'))
        add(chart)
      }
      heading('Recent activity')
      activity(d.calls.slice(0,6))
      heading('Tables')
      listTables(d)
      break
    }
    case 'Database': {
      if(!selected){
        listTables(d)
        heading('Schema history')
        grid(['Version','Applied','Compatibility','Statements','Warnings'],d.history.map(x=>[x.version,date(x.appliedAt),x.level,x.statements,x.warnings]),'No schema history yet.')
        break
      }
      const table=d.schema.tables.find(t=>t.name===selected)
      add(button('← All tables',()=>navigate('Database'),'outline'))
      if(!table) return add(el('p','This table no longer exists.'))
      heading('Records · '+table.rowCount)
      const keys=Array.from(new Set(records.rows.flatMap(row=>Object.keys(row))))
      grid(keys,records.rows.map(row=>keys.map(k=>Object.hasOwn(row,k)?row[k]:null)),'No records in this table.')
      const controls=el('div',null,'pager')
      const back=button('Previous',()=>{cursors.pop();refresh()},'outline')
      const next=button('Next',()=>{cursors.push(records.nextCursor);refresh()},'outline')
      back.disabled=cursors.length<2
      next.disabled=!records.nextCursor
      controls.append(back,next)
      add(controls)
      heading('Columns')
      grid(['Column','Type','Optional','Nullable'],table.columns.map(c=>[c.name,c.kind,c.optional?'Yes':'No',c.nullable?'Yes':'No']),'No declared columns.')
      heading('Indexes')
      grid(['Name','Fields','Unique'],table.indexes.map(i=>[i.name,i.fields.join(', '),i.unique?'Yes':'No']),'No secondary indexes.')
      break
    }
    case 'Activity':
      add(button(errorsOnly?'Show all calls':'Show failures only',()=>{errorsOnly=!errorsOnly;refresh()},'outline'))
      heading('Latest calls · up to 100')
      activity(errorsOnly?failures:d.calls)
      break
    case 'Functions':
      grid(['Function','Kind','Visibility','Arguments'],d.functions.map(f=>[f.path,f.kind,f.visibility,f.args.join(', ')||'—']),'No functions loaded.')
      heading('Registered workers')
      grid(['Name','Kind'],['workflows','crons','queues'].flatMap(k=>d[k].map(n=>[n,k.slice(0,-1)])),'No background handlers registered.')
      break
    case 'Realtime':
      metrics({'Connections':d.connections,'Topics':d.subscribedTopics,'Subscriptions':d.subscriptions,'State entries':d.stateEntries})
      heading('Subscribed topics · up to 100')
      grid(['Topic','Connections'],d.topics.map(t=>[button(t.topic,()=>{presenceKey=t.key;refresh()}),t.connections]),'No active subscriptions. Open your app in another tab.')
      if(presence){
        const topic=d.topics.find(t=>t.key===presenceKey)
        heading('Presence sessions · '+(topic?.topic || 'Topic closed'))
        grid(['Connection alias','Identity','Last update'],presence.sessions.map(s=>[s.connection,s.signedIn?'Identified':'Anonymous',date(s.updatedAt)]),'No presence updates for this topic.')
      }
      break
    case 'Jobs':
      metrics({'Pending jobs':d.pendingJobs,'Queued':d.pendingQueueMessages,'Dead letters':d.deadLetterMessages,'Workflows':d.activeWorkflows})
      heading('Scheduled jobs · up to 50')
      grid(['Name','Status','Run at','Attempts'],d.jobs.map(j=>[j.name,j.status,date(j.runAt),j.attempts]),'No jobs in the local scheduler.')
      break
    case 'Storage':
      grid(['Storage ID','Type','Size','Access','Created'],d.files.map(f=>[f.storageId,f.contentType,f.sizeBytes+' B',f.access,date(f.createdAt)]),'No files in local storage.')
  }
}
async function read(path){
  const res=await fetch(path,{headers:{Authorization:'Bearer '+token},redirect:'error'})
  if(!res.ok) throw Error()
  return res.json()
}
async function refresh(){
  const id=++generation
  try{
    const d=await read('/api/overview')
    const records=selected && d.schema.tables.some(t=>t.name===selected)?await read('/api/rows?'+new URLSearchParams({table:selected,cursor:cursors.at(-1)||''})):null
    const presence=presenceKey?await read('/api/presence?key='+presenceKey):null
    if(id!==generation)return
    $('#project').textContent=d.project
    $('#notice').textContent=''
    $('#status').textContent=(paused?'Paused · ':'')+'Updated '+time(Date.now())
    const scroll=[...document.querySelectorAll('section')].map(s=>s.scrollLeft)
    $('#view').replaceChildren()
    show(d,records,presence)
    document.querySelectorAll('section').forEach((s,i)=>{s.scrollLeft=scroll[i]||0})
  }catch{
    if(id!==generation)return
    $('#status').textContent='Disconnected'
    $('#notice').textContent='Check the backend and reopen the private Studio link from your terminal.'
  }
}
$('#refresh').onclick=refresh
$('#live').onclick=()=>{paused=!paused;$('#live').textContent=paused?'Resume':'Pause';refresh()}
navigate(page)
setInterval(()=>{if(!paused && !document.hidden && !getSelection()?.toString()) refresh()},5000)
</script></body></html>`;
}
