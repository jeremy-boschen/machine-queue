'use strict';
document.getElementById('copy-agent-prompt').onclick = async () => {
 const prompt = document.getElementById('agent-prompt');
 const status = document.getElementById('agent-copy-status');
 try {
  await navigator.clipboard.writeText(prompt.value);
  status.textContent = 'Copied. Paste this prompt into your agent.';
 } catch {
  prompt.focus();
  prompt.select();
  status.textContent = 'Copy unavailable. Prompt selected; press Ctrl+C (Command+C on Mac) to copy.';
 }
};
let token = sessionStorage.getItem('mq-token') || '', person = null, state = null, filter = 'active', detailId = null;
const $ = id => document.getElementById(id);
const terminal = new Set(['succeeded','failed','cancelled']);
let outputId = null, outputTimer = null, outputVersion = 0;
function el(tag, text, cls) { const e=document.createElement(tag); if(text!==undefined)e.textContent=text; if(cls)e.className=cls; return e; }
function toast(text, error=false){$('message').textContent=text;$('message').className=error?'error':'';$('message').hidden=false;setTimeout(()=>$('message').hidden=true,7000);}
async function api(path, method='GET', body){const r=await fetch('/api'+path,{method,headers:{...(token?{Authorization:'Bearer '+token}:{}),'Content-Type':'application/json'},...(body===undefined?{}:{body:JSON.stringify(body)})});if(!r.ok){const text=await r.text();let d;try{d=JSON.parse(text);}catch{throw Error(r.status===401?'Unlock Machine Queue with a device token, or open it with your person certificate.':'Request failed ('+r.status+').');}throw Error(typeof d.detail==='string'?d.detail:JSON.stringify(d.detail));}return r.json();}
function button(text,fn,cls){const b=el('button',text,cls);b.onclick=async()=>{b.disabled=true;try{await fn();await refresh();}catch(e){toast(e.message,true);}finally{b.disabled=false;}};return b;}
async function control(id,action,priority){await api('/jobs/'+id+'/control','POST',{action,priority});}
function poolRow(p,local=true){let r=el('div',undefined,'resources');r.append(el('span',p.id+' '));for(const[k,v]of Object.entries(p.limits)){let s=el('span',k.toUpperCase()+' ');s.append(el('b',k==='budget'?'$'+((p.used[k]||0)/100).toFixed(2)+' / $'+(v/100).toFixed(2)+' this month':(p.used[k]||0)+' / '+v+' reserved'));r.append(s);}if(local)r.append(button(p.paused?'Resume pool':'Pause pool',()=>api('/pause','POST',{paused:!p.paused,pool:p.id}),'quiet'));return r;}
function render(){
 $('login').hidden=true;$('content').hidden=false;$('connection').textContent=state.paused?'Dispatch paused':'Connected';
 $('running').textContent=state.jobs.filter(j=>['running','cancelling'].includes(j.state)).length;
 $('waiting').textContent=state.jobs.filter(j=>['queued','held'].includes(j.state)).length;
 $('completed').textContent=state.jobs.filter(j=>j.state==='succeeded').length;
 $('fleet').textContent=state.machines.filter(m=>m.online).length+' / '+state.machines.length;
 $('pause').textContent=state.paused?'Resume dispatch':'Pause dispatch';
 $('machines').replaceChildren();
 for(const m of state.machines){let card=el('article',undefined,'machine'),top=el('div',undefined,'machine-top');top.append(el('h3',m.id.toUpperCase()),button(!m.online?'Offline':m.paused?'Resume machine':'Pause machine',()=>api('/pause','POST',{paused:!m.paused,machine:m.id})));card.append(top);
 const obs=m.report.observations||{};const gpu=obs.gpu?.split(',');const hardware=gpu?`${gpu[0]} · ${Math.round(Number(gpu[1])/1024)} GB · ${gpu[3].trim()}% utilization`:(m.report.hostname||'Awaiting first heartbeat');card.append(el('div',hardware,'hardware'));
 for(const p of (state.pools||[]).filter(p=>p.machine===m.id))card.append(poolRow(p));
 for(const blocker of m.report.gpu_blockers||[])card.append(el('div','↳ '+blocker,'blockers'));for(const c of m.report.gpu_contexts||[])card.append(el('div','↳ GPU context present: '+c.name+' (PID '+c.pid+')'+(c.engine?' — held warm by '+c.engine:''),'blockers'));
 if(!m.online)card.append(el('div','Worker offline. Existing reservations remain held.','blockers'));
 let d=el('details');d.append(el('summary','Machine activity & ComfyUI history'),el('pre',JSON.stringify({processes:m.report.processes,observations:obs},null,2)));card.append(d);$('machines').append(card);}
 renderSharedPools();
 $('engines').replaceChildren();if(!(state.engines||[]).length)$('engines').append(el('div','No engines enrolled. Enroll one on WORKER-GPU with machine-queue enroll-engine.','empty'));
 for(const e of state.engines||[]){let card=el('article',undefined,'machine'),top=el('div',undefined,'machine-top');top.append(el('h3',e.id.toUpperCase()),el('span',e.online?'Online':'Offline','badge '+(e.online?'succeeded':'lost')));card.append(top);
 card.append(el('div',(e.pool?'Pool '+e.pool:'Remote')+(e.version?' · v'+e.version:'')+' · '+e.active+' / '+(e.concurrency||0)+' running','hardware'));for(const t of e.tasks)card.append(el('div','↳ '+t.task+' · '+t.resources,'resources'));if(!e.tasks.length)card.append(el('div','Enrolled; not registered yet.','blockers'));$('engines').append(card);}
 const jobs=state.jobs.filter(j=>filter==='all'||(filter==='attention'?['failed','uncertain','lost','cancelling'].includes(j.state):!terminal.has(j.state))).sort((a,b)=>b.priority-a.priority||a.created-b.created);
 $('queue-count').textContent=jobs.length;$('jobs').replaceChildren();
 if(!jobs.length){let empty=el('div',undefined,'empty');empty.append(el('strong','Room for your next idea.'),el('span','Submit a job here or ask an agent connected to Machine Queue.'));$('jobs').append(empty);}
 for(const j of jobs){let row=el('div',undefined,'job'),name=el('div'),link=button(j.spec.name,()=>showDetail(j.id),'quiet job-name');name.append(link,el('div',(j.task?j.task+(j.engine?' · '+j.engine:''):j.spec.profile)+' · '+(j.progress?.message||new Date(j.created*1000).toLocaleString()),'job-meta'));if(j.waiting)name.append(el('div',j.waiting,'job-meta'));row.append(name,el('span',j.pool||'any engine','job-target'),el('span',j.state,'badge '+j.state),el('span','Priority '+j.priority,'job-priority'));let actions=el('div',undefined,'job-actions');
 actions.append(button('View live output',()=>showOutput(j.id,j.spec.name)));
 if(['queued','held'].includes(j.state)){actions.append(button(j.state==='held'?'Resume':'Hold',()=>control(j.id,j.state==='held'?'resume':'hold')),button('↑',()=>control(j.id,'priority',Math.min(1000,Math.max(...state.jobs.filter(x=>['queued','held'].includes(x.state)).map(x=>x.priority))+1))),button('↓',()=>control(j.id,'priority',Math.max(-1000,Math.min(...state.jobs.filter(x=>['queued','held'].includes(x.state)).map(x=>x.priority))-1))));}
 if(!terminal.has(j.state))actions.append(button('Cancel',async()=>{if(confirm('Cancel '+j.spec.name+'? Running work will be stopped.'))await control(j.id,'cancel');},'danger'));row.append(actions);$('jobs').append(row);}
 $('events').replaceChildren();for(const e of state.events.slice(0,12)){let row=el('div',undefined,'event');row.append(el('time',new Date(e.at*1000).toLocaleTimeString()),el('span',e.action+(e.job?' · '+(state.jobs.find(j=>j.id===e.job)?.spec.name||e.job.slice(0,8)):'')),el('small',e.actor));$('events').append(row);}
 if(!state.events.length)$('events').append(el('div','Activity will appear as work is submitted.','empty'));
}
let sharedPools=null,sharedPoolsError='',sharedPoolsLoading=false;
function renderSharedPools(){
 const container=$('shared-pools');container.replaceChildren();
 const pools=sharedPools?sharedPools.pools:(state.pools||[]).filter(p=>!p.machine);
 for(const p of pools){
  const local=!sharedPools||p.host===sharedPools.host;
  const engines=(sharedPools?sharedPools.engines:state.engines||[]).filter(e=>e.pool===p.id&&(!sharedPools||e.host===p.host));
  const online=engines.some(e=>e.online),card=el('article',undefined,'machine'),top=el('div',undefined,'machine-top');
  top.append(el('h3',p.id.toUpperCase()),el('span',p.paused?'Paused':online?'Online':'Offline','badge '+(online&&!p.paused?'succeeded':'lost')));
  card.append(top,el('div','Shared cloud pool'+(p.host?' · Managed by '+p.host:''),'hardware'),poolRow(p,local));
  for(const e of engines)for(const t of e.tasks||[])card.append(el('div',t.task+' · '+e.active+' / '+e.concurrency+' running','resources'));
  if(p.limits.budget!==undefined)card.append(el('div','Budget accounting includes retained reservations; this is not provider billing.','hardware'));
  if(!local&&/^[a-z0-9-]+$/i.test(p.host)){const link=el('a','Manage on '+p.host);link.href='https://machine-queue.'+p.host+'.internal/#shared-resources';card.append(link);}
  container.append(card);
 }
 if(!pools.length)container.append(el('div',sharedPools?'No shared cloud pools registered.':'Discovering shared cloud pools…','empty'));
 if(sharedPoolsError)container.append(el('div',sharedPoolsError,'blockers'));
 if(sharedPools?.unreachable.length)container.append(el('div','Unavailable hosts: '+sharedPools.unreachable.join(', '),'blockers'));
}
async function refreshSharedPools(){
 if((!token&&!person)||sharedPoolsLoading)return;
 sharedPoolsLoading=true;
 try{sharedPools=await api('/shared-pools');sharedPoolsError='';}
 catch(e){sharedPools=null;sharedPoolsError='Shared pool discovery unavailable. Showing local pools only.';}
 finally{sharedPoolsLoading=false;if(state)renderSharedPools();}
}
async function refresh(){if(!token&&!person)return;try{state=await api('/state');render();if($('details').open){const j=await api('/jobs/'+detailId);$('detail-body').textContent=detailText(j);showArtifacts(j);$('reconcile-area').hidden=!['lost','uncertain','cancelling'].includes(j.state);}}catch(e){$('connection').textContent='Disconnected';toast(e.message,true);}}
function showArtifacts(j){const a=j.result&&j.result.artifacts;$('artifacts').hidden=!j.task;if(!j.task)return;$('artifact-list').replaceChildren();
 $('retention').textContent=j.pruned?'Outputs pruned.':j.acked?'Acknowledged; outputs may be deleted.':j.expires?'Kept until '+new Date(j.expires*1000).toLocaleString()+' unless acknowledged.':'';
 for(const x of a||[]){let row=el('div',x.role+' · '+x.mime+(x.bytes!==undefined?' · '+(x.bytes<1024?x.bytes+' bytes':x.bytes<1048576?Math.round(x.bytes/1024)+' KB':(x.bytes/1048576).toFixed(1)+' MB'):'')+(x.available?'':' · unavailable'),'job-meta');if(x.available)row.append(button('Download',async()=>{const r=await fetch('/api/blobs/'+x.blob,{headers:token?{Authorization:'Bearer '+token}:{}});if(!r.ok)throw Error('Download failed ('+r.status+')');const url=URL.createObjectURL(await r.blob());const link=el('a');link.href=url;link.download=x.role+'-'+x.blob.slice(7,19);link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);},'quiet'));$('artifact-list').append(row);}
 $('ack').hidden=!(terminal.has(j.state)&&!j.acked&&!j.pruned);}
function detailText(j){const c=JSON.parse(JSON.stringify(j));for(const x of (c.result&&c.result.artifacts)||[])if(x.inline_base64)x.inline_base64='('+x.inline_base64.length+' base64 characters)';return JSON.stringify(c,null,2);}
async function showDetail(id){detailId=id;const j=await api('/jobs/'+id);$('detail-title').textContent=j.spec.name;$('detail-body').textContent=detailText(j);showArtifacts(j);$('reconcile-area').hidden=!['lost','uncertain','cancelling'].includes(j.state);$('details').showModal();}
const ansiPalette=['#3b4652','#ff7b72','#b4ed86','#eec77b','#6cb6ff','#d2a8ff','#56d4dd','#c9d1d9','#6e7b88','#ffa198','#d0f5b0','#f8e3a1','#91cbff','#e2c5ff','#87e8ee','#ffffff'];
function ansiColor(n){if(n<16)return ansiPalette[n];if(n>=232){const v=8+(n-232)*10;return `rgb(${v},${v},${v})`;}n-=16;const c=x=>x?55+x*40:0;return `rgb(${c(Math.floor(n/36))},${c(Math.floor(n/6)%6)},${c(n%6)})`;}
function ansiExtended(codes,i){if(codes[i+1]===5)return [ansiColor(codes[i+2]&255),i+2];if(codes[i+1]===2)return [`rgb(${codes[i+2]&255},${codes[i+3]&255},${codes[i+4]&255})`,i+4];return [null,i];}
function renderAnsi(target,text){
 // SGR colours and styles become spans; other escape sequences (cursor moves, titles) are dropped.
 const frag=document.createDocumentFragment(),re=/\x1b\[([0-9;]*)([@-~])|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[@-Z\\-_]?/g;
 let st={},last=0,m;
 const emit=t=>{if(!t)return;if(!st.fg&&!st.bg&&!st.bold&&!st.dim&&!st.italic&&!st.underline&&!st.inverse){frag.append(t);return;}
  const span=el('span',t),fg=st.inverse?(st.bg||'var(--bg)'):st.fg,bg=st.inverse?(st.fg||'var(--text)'):st.bg;
  if(fg)span.style.color=fg;if(bg)span.style.background=bg;if(st.bold)span.style.fontWeight='700';if(st.dim)span.style.opacity='.65';if(st.italic)span.style.fontStyle='italic';if(st.underline)span.style.textDecoration='underline';frag.append(span);};
 while((m=re.exec(text))){emit(text.slice(last,m.index));last=re.lastIndex;if(m[2]!=='m')continue;
  const codes=(m[1]||'0').split(';').map(x=>+x||0);
  for(let i=0;i<codes.length;i++){const c=codes[i];
   if(c===0)st={};else if(c===1)st.bold=true;else if(c===2)st.dim=true;else if(c===3)st.italic=true;else if(c===4)st.underline=true;else if(c===7)st.inverse=true;
   else if(c===22)st.bold=st.dim=false;else if(c===23)st.italic=false;else if(c===24)st.underline=false;else if(c===27)st.inverse=false;
   else if(c>=30&&c<=37)st.fg=ansiPalette[c-30];else if(c>=90&&c<=97)st.fg=ansiPalette[c-82];else if(c===39)st.fg=null;
   else if(c>=40&&c<=47)st.bg=ansiPalette[c-40];else if(c>=100&&c<=107)st.bg=ansiPalette[c-92];else if(c===49)st.bg=null;
   else if(c===38||c===48){const [v,j]=ansiExtended(codes,i);i=j;if(v)st[c===38?'fg':'bg']=v;}}}
 emit(text.slice(last));target.replaceChildren(frag);
}
let outputText=null;
function closeOutput(){clearTimeout(outputTimer);outputTimer=null;outputId=null;outputText=null;outputVersion++;$('output-body').textContent='';}
function showOutput(id,name){
 closeOutput();outputId=id;$('output-title').textContent=name;$('output-status').textContent='Loading output...';$('output-body').textContent='';$('output-follow').checked=true;
 $('output-dialog').showModal();void refreshOutput(outputVersion);
}
async function refreshOutput(version){
 if((!token&&!person)||!$('output-dialog').open||version!==outputVersion)return;
 let finished=false;
 try{
  const j=await api('/jobs/'+outputId);
  if(version!==outputVersion||!$('output-dialog').open||(!token&&!person))return;
  finished=terminal.has(j.state);
  $('output-status').textContent=j.state+(finished?' - Final output':' - Updates every 2 seconds');
  const body=$('output-body'),text=j.log||j.waiting||(finished?'This job produced no output.':'Waiting for output...');
  if(outputText!==text){outputText=text;renderAnsi(body,text);if($('output-follow').checked)body.scrollTop=body.scrollHeight;}
 }catch(e){if(version===outputVersion&&$('output-dialog').open)$('output-status').textContent='Unable to refresh: '+e.message;}
 if(!finished&&version===outputVersion&&$('output-dialog').open&&(token||person))outputTimer=setTimeout(()=>refreshOutput(version),2000);
}
$('output-dialog').addEventListener('close',closeOutput);
$('output-follow').onchange=()=>{if($('output-follow').checked)$('output-body').scrollTop=$('output-body').scrollHeight;};
$('login-form').onsubmit=async e=>{e.preventDefault();token=$('token').value.trim();try{state=await api('/state');sessionStorage.setItem('mq-token',token);$('token').value='';render();void refreshSharedPools();}catch(err){toast(err.message,true);}};
$('logout').onclick=()=>{token='';closeOutput();$('output-dialog').close();sessionStorage.removeItem('mq-token');$('content').hidden=true;$('login').hidden=false;$('connection').textContent='Locked';};
$('pause').onclick=async()=>{try{await api('/pause','POST',{paused:!state.paused});await refresh();}catch(e){toast(e.message,true);}};
document.querySelectorAll('[data-filter]').forEach(b=>b.onclick=()=>{filter=b.dataset.filter;document.querySelectorAll('[data-filter]').forEach(x=>x.classList.toggle('selected',x===b));render();});
document.querySelectorAll('[data-close]').forEach(b=>b.onclick=()=>$(b.dataset.close).close());
$('new-job').onclick=()=>{$('pool-select').replaceChildren(el('option','Default for the profile'),...(state.pools||[]).filter(p=>p.machine).map(p=>{let o=el('option',p.id);o.value=p.id;return o;}));$('pool-select').options[0].value='';$('submit-dialog').showModal();};
$('submit-form').onsubmit=async e=>{e.preventDefault();const f=new FormData(e.target);try{const payload=JSON.parse(f.get('payload'));let spec={version:1,purpose:f.get('purpose'),name:f.get('name'),pool:f.get('pool')||null,profile:f.get('profile'),kind:f.get('kind'),priority:Number(f.get('priority')),timeout_seconds:Number(f.get('timeout_seconds')),cwd:f.get('cwd')||null,held:f.has('held'),idempotency_key:crypto.randomUUID()};if(spec.kind==='command')spec.argv=payload;else spec.workflow=payload;await api('/jobs','POST',spec);$('submit-dialog').close();e.target.reset();toast('Job added to queue');await refresh();}catch(err){toast(err.message,true);}};
$('ack').onclick=async()=>{try{await api('/jobs/'+detailId+'/ack','POST');await refresh();}catch(e){toast(e.message,true);}};
$('reconcile').onclick=async()=>{try{await api('/jobs/'+detailId+'/reconcile','POST',{note:$('reconcile-note').value});$('details').close();await refresh();}catch(e){toast(e.message,true);}};
async function pairing(){const code=new URLSearchParams(location.hash.slice(1)).get('pair');if(!code)return;history.replaceState(null,'',location.pathname);try{const r=await fetch('/pair',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({code})});const data=await r.json();if(!r.ok)throw Error(data.detail);token=data.token;localStorage.setItem('mq-device-token',token);sessionStorage.setItem('mq-token',token);toast('Device paired. You can revoke it from WORKER-GPU at any time.');}catch(e){toast(e.message,true);}}
token=token||localStorage.getItem('mq-device-token')||'';
$('logout').addEventListener('click',()=>localStorage.removeItem('mq-device-token'));
// A person reached through this machine's Caddy (person certificate) is named by it:
// no token or pairing. Elsewhere the endpoint answers 401 and the token flow below applies.
async function whoami(){if(token)return;try{const r=await fetch('/api/whoami');if(!r.ok)return;person=await r.json();$('logout').hidden=true;$('connection').title=person.name.replace(/^person:/,'')+' · '+person.role;}catch{}}
whoami().then(pairing).then(refresh).then(refreshSharedPools);setInterval(refresh,3000);setInterval(refreshSharedPools,15000);
