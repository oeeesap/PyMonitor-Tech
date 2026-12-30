// PyMonitor Workers 版（单文件）
// 绑定: KV 命名空间 MONITORS；环境变量: ADMIN_PASSWORD（必填）, TG_TOKEN/TG_CHAT（可选）
// Cron: 每分钟触发 scheduled 检查全部监控（wrangler.toml 里配 crons = ["* * * * *"]）
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
async function storeGet(env,k){try{if(env.DB){await env.DB.prepare("CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY,v TEXT)").run();const r=await env.DB.prepare("SELECT v FROM kv WHERE k=?").bind(k).first();if(r&&r.v!=null)return r.v;}}catch(e){} try{return await env.MONITORS.get(k)}catch(e){return null}}
let lastSaveError='';
async function storePut(env,k,v){const errs=[];try{if(env.DB){await env.DB.prepare("CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY,v TEXT)").run();await env.DB.prepare("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v").bind(k,v).run();lastSaveError='';return true;}}catch(e){errs.push(String(e&&e.message||e))} try{await env.MONITORS.put(k,v);lastSaveError='';return true}catch(e){errs.push(String(e&&e.message||e));lastSaveError=/limit|quota|exceeded|too many/i.test(errs.join(' '))?'Cloudflare 免费额度可能已用完（D1/KV 每日写入限额），北京时间早上 8 点重置后再试。':'存储写入失败，请稍后再试或检查 D1 绑定 DB。';return false}}
function saveFail(action){return new Response(action+'失败：'+(lastSaveError||'存储写入失败，请稍后再试。'),{status:500,headers:{'Content-Type':'text/plain;charset=utf-8'}})}
async function load(env){try{const a=JSON.parse(await storeGet(env,'monitors')||'[]');return Array.isArray(a)?a.filter(m=>m&&typeof m==='object'&&m.url).map(m=>({name:String(m.name||'监控'),url:String(m.url),type:m.type||'https',group:m.group||'默认分组',codes:m.codes||'200-399',up:!!m.up,code:m.code||0,msg:m.msg||'',latency:m.latency||0,checked:m.checked||0,history:Array.isArray(m.history)?m.history:[],alerted:!!m.alerted})):[]}catch{return[]}}
async function save(env,m,allowShrink=false){if(!allowShrink){try{const old=JSON.parse(await storeGet(env,'monitors')||'[]');if(Array.isArray(old)&&old.length>=5&&m.length<old.length*0.5){lastSaveError='检测到监控数量异常骤减（'+old.length+' → '+m.length+'），已拒绝覆盖以保护数据。';return false;}}catch(e){}}return storePut(env,'monitors',JSON.stringify(m))}
async function dbInit(env){if(!env.DB)return;await env.DB.prepare("ALTER TABLE events ADD COLUMN code INTEGER").run().catch(()=>{});await env.DB.prepare("ALTER TABLE events ADD COLUMN msg TEXT").run().catch(()=>{});await env.DB.batch([env.DB.prepare("CREATE TABLE IF NOT EXISTS checks(id INTEGER PRIMARY KEY AUTOINCREMENT,url TEXT,up INTEGER,latency INTEGER,msg TEXT,ts INTEGER)"),env.DB.prepare("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT,url TEXT,name TEXT,kind TEXT,ts INTEGER,code INTEGER,msg TEXT)")]);}
async function dbLog(env,list,prev){if(!env.DB)return;try{await dbInit(env);const stmts=[];for(const m of list){stmts.push(env.DB.prepare("INSERT INTO checks(url,up,latency,msg,ts) VALUES(?,?,?,?,?)").bind(m.url,m.up?1:0,m.latency||0,m.msg||'',Date.now()));const o=(prev||[]).find(x=>x.url===m.url);const faultStart=o&&!m.up&&(o.up||!o.checked);const recovered=o&&m.up&&!o.up&&o.checked;if(faultStart||recovered)stmts.push(env.DB.prepare("INSERT INTO events(url,name,kind,ts,code,msg) VALUES(?,?,?,?,?,?)").bind(m.url,m.name,m.up?'恢复':'故障',Date.now(),m.code||0,m.msg||''));}if(stmts.length)await env.DB.batch(stmts);}catch(e){}}
function codeExpected(code,rule){for(const part of String(rule).split(/[,，;；\s]+/).filter(Boolean)){const p=part.toLowerCase();if(/^\dxx$/.test(p)&&Math.floor(code/100)===+p[0])return true;const m=p.match(/^(\d+)-(\d+)$/);if(m&&code>=+m[1]&&code<=+m[2])return true;if(/^\d+$/.test(p)&&code===+p)return true;}return false;}
// TCP/MySQL 类地址清洗：整串 mysql://账号:密码@主机:3306 粘进来也只留 主机:端口，账号密码绝不保存、不显示
function cleanHostPort(raw){let s=String(raw||'').trim();s=s.replace(/^[a-z][a-z0-9+.-]*:\/\//i,'');if(s.includes('@'))s=s.slice(s.lastIndexOf('@')+1);return s.split(/[/?#]/)[0];}
async function checkOne(m){
  const t=Date.now(); let up=false,code=0,msg='';
  try{
    const type=(m.type||'https').toLowerCase();
    if(['tcp','mysql','mariadb','ping'].includes(type)){
      let host=cleanHostPort(m.url); let port=type==='ping'?80:(type==='tcp'?80:3306);
      const hp=host.match(/^(.+):(\d+)$/); if(hp){host=hp[1];port=+hp[2];}
      const {connect}=await import('cloudflare:sockets');
      const sock=connect({hostname:host,port}); await Promise.race([sock.opened,new Promise((_,rej)=>setTimeout(()=>rej(new Error('连接超时')),10000))]); up=true; code=200; msg=type.toUpperCase()+' 已连通'; try{await sock.close()}catch(e){}
    }else{
      const r=await fetch(m.url,{redirect:'manual',signal:AbortSignal.timeout(12000),headers:{'User-Agent':'PyMonitor-Workers/1.0'}});
      code=r.status; up=codeExpected(code,m.codes||'200-399'); msg=up?'HTTP 200':'HTTP '+code; await r.body?.cancel();
    }
  }catch(e){msg=String(e.message||e).slice(0,120);if(msg.includes('proxy request failed'))msg='Workers 无法直连该地址（可能在 Cloudflare IP 后面），建议放原版监控';}
  const history=[...(m.history||[]),up?'up':'down'].slice(-36);return {...m,up,code,msg,latency:Date.now()-t,checked:Date.now(),history};
}
async function runChecks(env){
  const list=await load(env); if(!list.length)return;
  const out=await Promise.all(list.map(checkOne));
  // 状态变化发 Telegram
  let tgToken=env.TG_TOKEN,tgChat=env.TG_CHAT;try{const c=JSON.parse(await storeGet(env,'tg')||'{}');tgToken=c.token||tgToken;tgChat=c.chat||tgChat;}catch(e){} if(tgToken&&tgChat){
    for(let i=0;i<out.length;i++){
      // 用 alerted 标记避免重复推；新加监控首次就离线、或部署前已离线未推过的，都补推一次
      const needFault=!out[i].up&&!list[i].alerted;
      const needRecover=out[i].up&&list[i].alerted;
      if(needFault||needRecover){
        const text=`${out[i].up?'✅ 恢复':'🔴 故障'} ${out[i].name}\n${out[i].url}\n${out[i].msg}`;
        const r=await fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({chat_id:tgChat,text})}).catch(()=>null);
        if(r&&r.ok)out[i].alerted=needFault;
      }
    }
  }
  const anyChange=out.some((m,i)=>m.up!==list[i].up||m.alerted!==list[i].alerted||(!m.up&&!list[i].checked)); if(anyChange||new Date().getMinutes()%10===0)await dbLog(env,out,list);
  const cur=await load(env);const byUrl=new Map(out.map(m=>[m.url,m]));const merged=cur.map(m=>byUrl.get(m.url)||m);
  if(anyChange||new Date().getMinutes()%5===0)await save(env,merged);
  if(new Date().getHours()===0&&new Date().getMinutes()===0){await storePut(env,'backup-'+new Date().toISOString().slice(0,10),JSON.stringify(out));}
}
function authed(req,env){
  const c=req.headers.get('Cookie')||'';
  return env.ADMIN_PASSWORD&&c.includes('pm_auth='+env.ADMIN_PASSWORD);
}
function publicPage(list){
  const up=list.filter(m=>m.up).length,rate=list.length?Math.round(up*100/list.length):0;
  const mask=n=>{let s=String(n||'监控').trim()||'监控';s=s.replace(/https?:\/\/\S+/gi,'').replace(/\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b/g,'').trim();if(s.includes('@'))s=s.split('@')[0].trim();return s||'监控';};
  const cards=list.map(m=>{const name=mask(m.name),hist=(Array.isArray(m.history)?m.history:[]).slice(-36).map(h=>h==='up'?'up':'down'),lat=Number.isFinite(+m.latency)?Math.round(+m.latency):'-';return `<article class="mcard ${m.up?'up':'down'}"><div class="mtop"><div class="sym">${esc(name[0].toUpperCase())}<i></i></div><div class="mtitle"><h3>${esc(name)}</h3><span class="pill">${m.up?'● 在线':'● 离线'}</span></div><div class="lat">${lat} ms</div></div><div class="hist">${hist.map(h=>`<i class="${h}"></i>`).join('')}${'<i class="empty"></i>'.repeat(Math.max(0,36-hist.length))}</div></article>`;}).join('');
  return `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>公开状态页 · PyMonitor</title><style>*{box-sizing:border-box}body{margin:0;font-family:system-ui;background:radial-gradient(900px 500px at 80% -10%,#1d4ed866,transparent),linear-gradient(160deg,#0a1f3d,#061226);color:#eaf6ff;min-height:100vh;padding:22px}.wrap{max-width:900px;margin:0 auto}h1{margin:0;font-size:30px}.sub{color:#9fc7e8;margin:6px 0 16px}.stats{display:grid;grid-template-columns:1fr 1fr;gap:14px}.stat{border-radius:18px;padding:18px;background:rgba(14,42,80,.85);border:1px solid rgba(56,189,248,.4)}.stat b{font-size:32px;display:block}.grid{display:grid;gap:14px;margin-top:16px}.mcard{background:rgba(10,28,56,.9);border:1px solid rgba(52,211,153,.45);border-radius:18px;padding:16px}.mcard.down{border-color:rgba(251,113,133,.55)}.mtop{display:flex;gap:12px;align-items:center}.sym{position:relative;width:52px;height:52px;flex:none;border-radius:50%;display:grid;place-items:center;font-size:22px;font-weight:800;background:radial-gradient(circle at 35% 30%,#2dd4bf,#0f766e)}.sym i{position:absolute;right:1px;bottom:3px;width:11px;height:11px;border-radius:50%;background:#22e584;border:2px solid #081a36}.down .sym i{background:#ff4d6d}.mtitle{flex:1}.mtitle h3{margin:0}.pill{display:inline-block;margin-top:5px;padding:3px 9px;border-radius:999px;background:rgba(34,229,132,.15);color:#34d399;font-size:12px}.down .pill{background:rgba(255,77,109,.15);color:#fb7185}.lat{font-size:20px;font-weight:800;color:#7dd3fc}.hist{display:flex;gap:2px;margin-top:12px}.hist i{flex:1;height:18px;border-radius:3px;background:#22e584}.hist i.down{background:#ff4d6d}.hist i.empty{background:rgba(255,255,255,.12)}</style></head><body><div class="wrap"><h1>公开状态页<span style="color:#38bdf8">.</span></h1><div class="sub">服务运行状态 · 每分钟自动检测</div><div class="stats"><div class="stat"><small>在线率</small><b>${rate}%</b><small>${up} / ${list.length} 个服务在线</small></div><div class="stat"><small>监控项目</small><b>${list.length}</b><small>已配置项目</small></div></div><div class="grid">${cards||'<p style="color:#9fc7e8">暂无监控</p>'}</div></div></body></html>`;
}

// 故障事件：只列故障段（开始时间+状态码+恢复时间+持续）；恢复不单独成行；无故障显示暂无，不触发
function faultSection(events){
  const fmt=t=>new Date(t).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});
  const eps=[];const openEps=new Map();
  for(const e of [...events].reverse()){
    if(e.kind==='故障'){if(!openEps.has(e.url)){const ep={name:e.name,url:e.url,start:e.ts,code:e.code||0,msg:e.msg||'',end:0,endCode:0};openEps.set(e.url,ep);eps.push(ep);}}
    else if(e.kind==='恢复'){const ep=openEps.get(e.url);if(ep){ep.end=e.ts;ep.endCode=e.code||200;openEps.delete(e.url);}}
  }
  const rows=eps.slice(-50).reverse().map(ep=>`<div style="display:grid;grid-template-columns:1fr 90px 1fr;gap:6px;padding:8px 0;border-top:1px solid rgba(125,211,252,.15);align-items:start"><span><b>${esc(ep.name||'')}</b><br><span style="color:#9fc7e8;font-size:12px;word-break:break-all">${esc(ep.url||'')}</span><br><span style="color:#fb7185;font-size:12px">🔴 故障开始 ${fmt(ep.start)}</span></span><span style="color:#fb7185;font-weight:800">${ep.code?'HTTP '+ep.code:esc(ep.msg||'连接失败')}</span><span style="font-size:12px">${ep.end?`<span style="color:#34d399;font-weight:700">✅ 恢复 HTTP ${ep.endCode||200} · ${fmt(ep.end)}</span><br><span style="color:#9fc7e8">持续 ${Math.max(1,Math.round((ep.end-ep.start)/60000))} 分钟</span>`:'<span style="color:#fb7185">未恢复</span>'}</span></div>`).join('');
  return `<div class="srv" style="grid-column:1/-1"><b>⚠️ 故障事件</b><div style="display:grid;grid-template-columns:1fr 90px 1fr;gap:6px;margin-top:10px;color:#7dd3fc;font-size:12px"><span>项目 / 故障开始</span><span>状态码</span><span>恢复时间</span></div>${rows||'<div style="color:#9fc7e8;margin-top:8px">暂无故障事件</div>'}</div>`;
}
function page(list,admin,cf={},view='',groups=[],events=[]){
  if(view==='offline')list=list.filter(m=>!m.up); const up=list.filter(m=>m.up).length, down=list.length-up;
  const avg=list.length?Math.round(list.reduce((a,m)=>a+(m.latency||0),0)/list.length):0;
  const rate=list.length?Math.round(up*100/list.length):0;
  const sorted=view==='groups'?[...list].sort((a,b)=>(a.group||'').localeCompare(b.group||'')):list; let lastG=''; const cards=sorted.map(m=>{const gh=(view==='groups'&&(m.group||'默认分组')!==lastG)?`<h2 class="ghead" onclick="toggleGroup(this)" style="grid-column:1/-1;margin:8px 0 0;cursor:pointer"><i class="ico c4" style="display:inline-grid;vertical-align:middle;margin-right:8px">🧩</i>${esc(m.group||'默认分组')} <span style="font-size:14px;color:#7dd3fc">▼ 收起/展开</span></h2>`:''; lastG=m.group||'默认分组'; return gh+`<article class="mcard ${m.up?'up':'down'}"><div class="mtop"><div class="sym">${esc((m.name||'?')[0].toUpperCase())}<i></i></div><div class="mtitle"><h3>${esc(m.name)}</h3><a href="${esc(m.url)}" target="_blank">${esc(m.url)}</a><span class="pill">${m.up?'● 在线':'● 离线'}</span></div><div class="lat">${m.latency??'-'} ms</div></div><div class="metrics"><div><span>响应时间</span><b>${m.latency??'-'} ms</b></div><div><span>状态</span><b>${esc(m.msg||'未检测')}</b></div><div><span>最近检测</span><b>${m.checked?new Date(m.checked).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}):'-'}</b></div></div><div class="hist">${(m.history||[]).map(h=>`<i class="${h}"></i>`).join('')}${'<i class="empty"></i>'.repeat(Math.max(0,36-(m.history||[]).length))}</div>${admin?`<form class="delform" method="post" action="/delete" onsubmit="return confirm('确定删除这个监控吗？')"><input type="hidden" name="url" value="${esc(m.url)}"><button class="del">删除</button></form>`:''}</article>`;}).join('');
  return `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>PyMonitor Workers</title>
<style>
*{box-sizing:border-box}body{margin:0;font-family:system-ui;background:radial-gradient(900px 500px at 80% -10%,#1d4ed866,transparent),radial-gradient(700px 500px at 0 110%,#0ea5e955,transparent),linear-gradient(160deg,#0a1f3d,#061226);color:#eaf6ff;min-height:100vh}
.layout{display:flex}.side{width:190px;flex:none;min-height:100vh;padding:18px 12px;background:linear-gradient(180deg,rgba(10,22,48,.96),rgba(6,14,34,.96));border-right:1px solid rgba(96,165,250,.25);position:sticky;top:0;height:100vh}
.brand{display:flex;gap:9px;align-items:center;font-weight:800;padding:4px 8px 14px}.shield{width:30px;height:30px;display:grid;place-items:center;border-radius:9px;background:linear-gradient(135deg,#42e695,#16a66a);animation:bob 3s ease-in-out infinite}
.label{padding:2px 10px 6px;letter-spacing:.18em;font-size:10px;opacity:.65}
.nav a{display:flex;align-items:center;gap:10px;padding:8px 10px;border-radius:12px;color:#eaf6ff;text-decoration:none;font-size:14px}
.nav a.active{background:rgba(37,99,235,.35)}
.ico{position:relative;width:30px;height:30px;flex:none;display:grid;place-items:center;font-style:normal;font-size:16px;border-radius:50%;isolation:isolate;animation:bob 2.8s ease-in-out infinite}
.ico::before{content:"";position:absolute;inset:0;border-radius:50%;z-index:-1;animation:spin 5s linear infinite}
.ico::after{content:"";position:absolute;inset:2px;border-radius:50%;background:rgba(6,18,38,.85);z-index:-1}
.c1::before{background:conic-gradient(#38bdf8,#2563eb,#38bdf8)}.c2::before{background:conic-gradient(#34d399,#059669,#34d399)}.c3::before{background:conic-gradient(#22d3ee,#0891b2,#22d3ee)}.c4::before{background:conic-gradient(#c084fc,#7c3aed,#c084fc)}.c5::before{background:conic-gradient(#fb7185,#e11d48,#fb7185)}.c6::before{background:conic-gradient(#fbbf24,#d97706,#fbbf24)}
@keyframes spin{to{transform:rotate(360deg)}}@keyframes bob{0%,100%{transform:translateY(0) rotate(-4deg)}50%{transform:translateY(-2px) rotate(4deg)}}
.main{flex:1;padding:22px;min-width:0}h1{margin:0;font-size:30px}.sub{color:#9fc7e8;margin:6px 0 16px}
.stats{display:grid;grid-template-columns:1fr 1fr;gap:14px}
.stat{border-radius:18px;padding:18px;display:flex;gap:14px;align-items:center;border:1px solid rgba(125,211,252,.35)}
.s-total{background:linear-gradient(135deg,#123a7a,#0b2450)}.s-online{background:linear-gradient(135deg,#065f46,#052e22)}.s-offline{background:linear-gradient(135deg,#7f1d3a,#3b0a1c)}.s-lat{background:linear-gradient(135deg,#5b21b6,#2e1065)}
.sico{width:64px;height:64px;flex:none;border-radius:50%;display:grid;place-items:center;font-size:32px;background:radial-gradient(circle at 35% 30%,#7dd3fc,#2563eb);box-shadow:0 0 20px rgba(56,189,248,.7)}
.sico{font-size:36px;text-shadow:0 2px 10px rgba(0,0,0,.45)}
.g1{background:radial-gradient(circle at 32% 28%,#bae6fd,#0284c7 55%,#0c2a52);box-shadow:0 0 26px rgba(56,189,248,.9),inset 0 -8px 16px rgba(0,0,0,.35)}
.g2{background:radial-gradient(circle at 32% 28%,#bbf7d0,#059669 55%,#052e22);box-shadow:0 0 26px rgba(52,211,153,.9),inset 0 -8px 16px rgba(0,0,0,.35)}
.g3{background:radial-gradient(circle at 32% 28%,#fecaca,#dc2626 55%,#450a0a);box-shadow:0 0 26px rgba(248,113,113,.9),inset 0 -8px 16px rgba(0,0,0,.35)}
.g4{background:radial-gradient(circle at 32% 28%,#fde68a,#d97706 55%,#451a03);box-shadow:0 0 26px rgba(251,191,36,.9),inset 0 -8px 16px rgba(0,0,0,.35)}
.sico{position:relative}.sico::after{content:"";position:absolute;inset:-6px;border-radius:50%;border:2px dashed rgba(125,211,252,.8);animation:spin 6s linear infinite}@keyframes spin{to{transform:rotate(360deg)}}.sico{animation:bob 2.2s ease-in-out infinite,glow 2.8s ease-in-out infinite}@keyframes glow{0%,100%{filter:drop-shadow(0 0 4px #38bdf8)}50%{filter:drop-shadow(0 0 14px #f0abfc)}}.stat small{color:#bcd9f5}.stat b{font-size:32px;display:block;line-height:1.1}
.rate{margin-top:14px;border-radius:18px;padding:18px;background:rgba(14,42,80,.85);border:1px solid rgba(56,189,248,.4);display:flex;gap:18px;align-items:center}
.ring{width:96px;height:96px;flex:none;border-radius:50%;display:grid;place-items:center;background:conic-gradient(#38bdf8 ${rate}%,rgba(255,255,255,.12) 0);box-shadow:0 0 24px rgba(56,189,248,.5)}
.ring div{width:74px;height:74px;border-radius:50%;background:#081a36;display:grid;place-items:center;text-align:center}.ring b{font-size:22px}.ring span{font-size:11px;color:#9fc7e8}
.srv,.proxy{margin-top:14px;border-radius:18px;padding:18px;border:1px solid rgba(56,189,248,.45);background:radial-gradient(rgba(96,165,250,.3) 1.2px,transparent 1.3px),linear-gradient(135deg,rgba(14,42,80,.94),rgba(8,25,52,.96));background-size:22px 22px,100% 100%}
.globe{font-size:30px;width:52px;height:52px;display:grid;place-items:center;border-radius:50%;background:radial-gradient(circle at 35% 30%,#38bdf8,#1d4ed8);animation:spin 6s linear infinite;flex:none}
form{display:flex;gap:10px;flex-wrap:wrap;margin-top:12px}input{padding:12px 14px;border-radius:12px;border:1px solid rgba(125,211,252,.5);background:rgba(2,12,28,.75);color:#eaf6ff;flex:1;min-width:140px}
button{padding:12px 16px;border-radius:12px;border:0;background:#2563eb;color:#fff;cursor:pointer;font-weight:700}.del{background:transparent;color:#fb7185;padding:6px}
.grid{display:grid;gap:14px;margin-top:16px}.mcard{background:rgba(10,28,56,.9);border:1px solid rgba(52,211,153,.45);border-radius:18px;padding:16px;box-shadow:0 0 18px rgba(16,185,129,.18)}
.mcard.down{border-color:rgba(251,113,133,.55);box-shadow:0 0 18px rgba(225,29,72,.2)}
.mtop{display:flex;gap:12px;align-items:center}.sym{position:relative;width:52px;height:52px;flex:none;border-radius:50%;display:grid;place-items:center;font-size:22px;font-weight:800;background:radial-gradient(circle at 35% 30%,#2dd4bf,#0f766e)}
.sym i{position:absolute;right:1px;bottom:3px;width:11px;height:11px;border-radius:50%;background:#22e584;border:2px solid #081a36}.down .sym i{background:#ff4d6d}
.mtitle{flex:1;min-width:0}.mtitle h3{margin:0}.mtitle a{color:#7dd3fc;font-size:12px;word-break:break-all}.pill{display:inline-block;margin-top:5px;padding:3px 9px;border-radius:999px;background:rgba(34,229,132,.15);color:#34d399;font-size:12px}.down .pill{background:rgba(255,77,109,.15);color:#fb7185}
.lat{font-size:20px;font-weight:800;color:#7dd3fc}.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-top:14px}.metrics span{display:block;color:#9fc7e8;font-size:12px}.metrics b{font-size:13px}.hist{display:flex;gap:2px;margin-top:12px}.hist i{flex:1;height:18px;border-radius:3px;background:#22e584}.hist i.down{background:#ff4d6d}.hist i.empty{background:rgba(255,255,255,.12)}
@media(max-width:700px){.side{width:84px;padding:14px 6px}.brand span,.label{display:none}.nav a{flex-direction:column;gap:4px;padding:10px 2px;font-size:11px;text-align:center}.main{padding:14px}.stats{grid-template-columns:1fr 1fr}.stat b{font-size:24px}.sico{width:52px;height:52px;font-size:26px}}
${view==='public'?'#setpanel,#setbtn,form,.proxy,#q,#clock{display:none!important}':''}.delform{opacity:.25;transition:opacity .3s;pointer-events:none}.mcard:hover .delform,.mcard:focus-within .delform{opacity:1;pointer-events:auto}@media(hover:none){.mcard:active .delform{opacity:1;pointer-events:auto}}</style></head><body><div class="layout">
<aside class="side"><div class="brand"><div class="shield">🛡️</div><span>PyMonitor</span></div><div class="label">MONITORING</div>
<nav class="nav">
<a class="active" href="/"><i class="ico c1">🧭</i><span>总览仪表盘</span></a>
<a href="/public"><i class="ico c2">🌐</i><span>公开状态页</span></a>
<a href="/"><i class="ico c3">📡</i><span>监控项目</span></a>
<a href="/?view=groups"><i class="ico c4">🗂️</i><span>监控分组</span></a>
<a href="/?view=offline"><i class="ico c5">⚠️</i><span>故障事件</span></a>
<a href="https://jd.xccde.nyc.mn" target="_blank"><i class="ico c6">💬</i><span>反馈问题</span></a>
</nav></aside>
<main class="main"><div style="display:flex;gap:10px;flex-wrap:wrap;margin-bottom:14px"><input id="q" placeholder="🔍 搜索监控项目…" style="flex:1"><span id="clock" style="align-self:center;color:#9fc7e8"></span></div><h1>${view==='public'?'公开状态页':view==='groups'?'监控分组':view==='offline'?'故障事件':'运行总览'}<span style="color:#38bdf8">.</span></h1><div class="sub">实时掌握所有服务的运行状态 · Workers 边缘节点 · 每分钟自动检测</div>
${admin?`<form method="post" action="/add"><input name="name" placeholder="名称" required><input name="url" placeholder="https://example.com 或 MySQL 只填 host:3306（不要带账号密码）" required><select name="type" style="padding:12px;border-radius:12px;background:rgba(2,12,28,.85);color:#eaf6ff;border:1px solid rgba(125,211,252,.5)"><option value="http">HTTP</option><option value="https" selected>HTTPS</option><option value="tcp">TCP</option><option value="mysql">MYSQL</option><option value="mariadb">MARIADB</option><option value="ping">PING</option></select><select name="group" style="padding:12px;border-radius:12px;background:rgba(2,12,28,.85);color:#eaf6ff;border:1px solid rgba(125,211,252,.5)"><option value="默认分组">默认分组</option>${[...new Set([...groups,...list.map(m=>m.group||'默认分组')])].filter(g=>g!=='默认分组').map(g=>`<option value="${esc(g)}">${esc(g)}</option>`).join('')}</select><input name="codes" placeholder="有效状态码 200-399" value="200-399" style="max-width:170px"><button>＋ 添加监控</button></form><form method="post" action="/check"><button>立即检测</button></form>`
:``}
<div id="setbtn" style="position:fixed;left:14px;bottom:14px;z-index:50"><button type="button" style="border-radius:999px;box-shadow:0 0 18px rgba(56,189,248,.6)" onclick="const e=document.getElementById('setpanel');e.style.display=e.style.display==='none'?'block':'none'">⚙️ 设置</button></div>
<div class="srv" id="setpanel" style="display:none;position:fixed;left:14px;bottom:66px;z-index:49;width:min(340px,calc(100vw - 28px));max-height:70vh;overflow:auto;line-height:1.6"><style>#setpanel button{padding:6px 10px;font-size:13px;margin:2px}#setpanel .row{margin:8px 0}#setpanel .lab{color:#9fc7e8;font-size:12px;display:block;margin-bottom:4px}</style><b>⚙️ 设置</b><div class="row"><span class="lab">字体大小 <span id="fontval"></span></span><input type="range" min="0.7" max="1.6" step="0.05" id="fontslider" style="width:100%" oninput="setFont(this.value)"><div style="display:flex;justify-content:space-between;font-size:11px;color:#9fc7e8"><span>超小</span><span>中</span><span>超大</span></div></div><div class="row"><span class="lab">皮肤颜色 <span id="skinval">军蓝</span></span><input type="range" min="0" max="5" step="1" id="skinslider" style="width:100%" oninput="setSkinIdx(this.value)"><div style="display:flex;justify-content:space-between;font-size:11px;color:#9fc7e8"><span>军蓝</span><span>夜间</span><span>星云紫</span><span>翡翠绿</span><span>胭脂红</span><span>琥珀金</span></div></div><div style="margin-top:10px"><b>✈️ 电报故障推送</b><form method="post" action="/tg"><input name="token" placeholder="Bot Token" style="width:100%;margin:6px 0"><input name="chat" placeholder="Chat ID" style="width:100%;margin:6px 0"><button>保存电报推送</button></form><form method="post" action="/tgtest"><button>发送测试消息</button></form><div style="color:#9fc7e8;font-size:12px">故障/恢复时推送到电报，留空保存可关闭。</div></div>
<div style="margin-top:10px"><b>💾 数据备份</b> <a href="/backup" style="color:#7dd3fc">导出备份 JSON</a>
<div style="margin:6px 0"><input type="file" id="impfile" accept=".json,application/json" style="width:100%"><button type="button" onclick="importFile()">📂 从本地文件恢复</button></div>
<script>async function importFile(){const f=document.getElementById('impfile').files[0];if(!f){alert('先选备份文件');return}const t=await f.text();const fd=new FormData();fd.append('data',t);const r=await fetch('/restore',{method:'POST',body:fd});alert(r.ok?'恢复成功':'恢复失败');location.reload()}</script>
<form method="post" action="/restore" style="display:flex;gap:8px;margin-top:8px"><input name="data" placeholder="粘贴备份 JSON 恢复"><button>恢复</button></form>
<div style="color:#9fc7e8;font-size:12px;margin-top:6px">Workers 不能直连 MySQL，备份以 JSON 导出/恢复，Cron 每天自动在 KV 存一份快照。</div></div></div>
<script>
function setFont(z){document.body.style.zoom=z;localStorage.pmfont=z}
function setSkin(f){document.body.style.filter=f;localStorage.pmskin=f}const SKINS=[['军蓝',''],['夜间','brightness(.75)'],['星云紫','hue-rotate(45deg)'],['翡翠绿','hue-rotate(90deg)'],['胭脂红','hue-rotate(140deg)'],['琥珀金','hue-rotate(190deg)']];function setSkinIdx(i){setSkin(SKINS[i][1]);document.getElementById('skinval').textContent=SKINS[i][0]}
if(localStorage.pmfont)document.body.style.zoom=localStorage.pmfont;
if(localStorage.pmskin)document.body.style.filter=localStorage.pmskin;
setInterval(()=>{const c=document.getElementById('clock');if(c)c.textContent=new Date().toLocaleString('zh-CN',{hour12:false})},1000);
document.getElementById('q').addEventListener('input',e=>{const v=e.target.value.toLowerCase();document.querySelectorAll('.mcard').forEach(c=>c.style.display=c.textContent.toLowerCase().includes(v)?'':'none')});
</script>
<div class="stats">
<div class="stat s-total"><div class="sico g1">🛡️</div><div><small>监控项目</small><b>${list.length}</b><small>已配置项目</small></div></div>
<div class="stat s-online"><div class="sico g2">💓</div><div><small>在线服务</small><b>${up}</b><small>最近一次检测正常</small></div></div>
<div class="stat s-offline"><div class="sico g3">🔥</div><div><small>离线服务</small><b>${down}</b><small>需要关注</small></div></div>
<div class="stat s-lat"><div class="sico g4">🚀</div><div><small>平均响应</small><b>${avg} ms</b><small>在线项目平均值</small></div></div>
</div>
<section class="rate"><div class="ring"><div><div><b>${rate}%</b><br><span>在线率</span></div></div></div><div><h2 style="margin:0">整体在线率</h2><p style="color:#9fc7e8">${up} / ${list.length} 个服务在线</p></div><div id="weather" style="margin-left:auto;text-align:center"><div style="font-size:52px;animation:bob 2.2s ease-in-out infinite">🌤️</div><div style="color:#9fc7e8;font-size:12px">${esc(cf.country||'')} ${esc(cf.city||'')} Weather</div></div></section>
<script>fetch('https://api.open-meteo.com/v1/forecast?latitude=${cf.latitude||-33.86}&longitude=${cf.longitude||151.2}&current=temperature_2m,weather_code').then(r=>r.json()).then(d=>{const c=d.current||{};const icons={0:'☀️',1:'🌤️',2:'⛅',3:'☁️',45:'🌫️',51:'🌦️',61:'🌧️',71:'🌨️',80:'🌦️',95:'⛈️'};document.getElementById('weather').innerHTML='<div style="font-size:54px;animation:bob 2.2s ease-in-out infinite">'+(icons[c.weather_code]||'🌤️')+'</div><b>'+(c.temperature_2m??'-')+'°C</b><div style="color:#9fc7e8;font-size:12px">${esc(cf.country||'')} ${esc(cf.city||'')}</div>';}).catch(()=>{});</script>
<section class="srv"><div style="display:flex;gap:14px;align-items:center"><div class="globe">☁️</div><div><small style="color:#34d399">● NODE ONLINE · 当前服务器</small><h2 style="margin:4px 0">Cloudflare</h2><div style="color:#9fc7e8">${esc(cf.country||'边缘节点')} ${esc(cf.city||'')} ${esc(cf.colo||'')}</div></div></div></section>
<section class="proxy"><div style="display:flex;gap:14px;align-items:center"><div class="globe">☁️</div><div><h2 style="margin:0">支持 Web 网络功能</h2><div style="color:#9fc7e8">通过 Cloudflare 边缘节点访问网页 · 登录后可用</div></div></div>
<form id="pf" method="get" action="/webproxy"><input id="pu" name="url" placeholder="输入网址，如 example.com"><button>浏览 →</button></form>

</section>

${view==='groups'&&admin?`<form method="post" action="/addgroup" style="margin-top:14px"><input name="group" placeholder="新分组名称，如 alwaysdata" required><button>＋ 创建分组</button></form><p style="color:#9fc7e8">创建后，添加监控时分组填这个名字即可归到该组。</p>`:''}
<div class="grid">${cards}${view==='offline'?faultSection(events):''}'}${view==='groups'?groups.filter(g=>!list.some(m=>(m.group||'默认分组')===g)).map(g=>`<h2 style="grid-column:1/-1">🗂️ ${esc(g)}</h2><p style="color:#9fc7e8">暂无监控</p>`).join(''):''}${!cards?'<p style="color:#9fc7e8">暂无监控，登录后添加。</p>':''}</div>
</main></div><script>function toggleGroup(h){let n=h.nextElementSibling;while(n&&!n.classList.contains('ghead')){n.style.display=n.style.display==='none'?'':'none';n=n.nextElementSibling;}}</script></body></html>`;
}
export default{
  async scheduled(event,env,ctx){ctx.waitUntil(runChecks(env))},
  async fetch(req,env){try{
    const u=new URL(req.url);
    if(u.pathname==='/public'||u.pathname==='/status'||(u.pathname==='/'&&u.searchParams.get('view')==='public'))return new Response(publicPage(await load(env)),{headers:{'Content-Type':'text/html;charset=utf-8'}});
    if(u.pathname==='/login'&&req.method==='GET'){
      return new Response(`<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>登录 · PyMonitor</title><style>body{margin:0;min-height:100vh;display:grid;place-items:center;font-family:system-ui;background:radial-gradient(800px 500px at 80% -10%,#1d4ed866,transparent),linear-gradient(160deg,#0a1f3d,#061226);color:#eaf6ff}.card{width:min(360px,calc(100vw - 32px));padding:28px;border-radius:20px;background:rgba(14,42,80,.85);border:1px solid rgba(56,189,248,.45);box-shadow:0 0 30px rgba(56,189,248,.25);text-align:center}.logo{width:64px;height:64px;margin:0 auto 12px;border-radius:50%;display:grid;place-items:center;font-size:30px;background:radial-gradient(circle at 35% 30%,#7dd3fc,#2563eb);box-shadow:0 0 24px rgba(56,189,248,.7)}input{width:100%;box-sizing:border-box;padding:13px;border-radius:12px;border:1px solid rgba(125,211,252,.5);background:rgba(2,12,28,.75);color:#eaf6ff;margin:14px 0}button{width:100%;padding:13px;border-radius:12px;border:0;background:linear-gradient(135deg,#38bdf8,#2563eb);color:#fff;font-weight:800;cursor:pointer}.pill{display:inline-block;padding:4px 12px;border-radius:999px;background:rgba(34,229,132,.15);color:#34d399;font-size:12px}</style></head><body><div class="card"><div class="logo">🛡️</div><h1 style="margin:0">PyMonitor</h1><p class="pill">● 监控服务运行中</p><form method="post" action="/login"><input type="password" name="password" placeholder="管理员密码" autofocus><button>登录</button></form><p><a href="/public" style="color:#7dd3fc">← 返回公开状态页</a></p></div><script>function toggleGroup(h){let n=h.nextElementSibling;while(n&&!n.classList.contains('ghead')){n.style.display=n.style.display==='none'?'':'none';n=n.nextElementSibling;}}</script></body></html>`,{headers:{'Content-Type':'text/html;charset=utf-8'}});
    }
    if(u.pathname==='/login'&&req.method==='POST'){
      const f=await req.formData();
      if(f.get('password')===env.ADMIN_PASSWORD)
        return new Response(null,{status:302,headers:{Location:'/', 'Set-Cookie':`pm_auth=${env.ADMIN_PASSWORD}; Path=/; HttpOnly; Secure; Max-Age=2592000`}});
      return new Response('密码错误',{status:401});
    }
    if(u.pathname==='/backup'){if(!authed(req,env))return new Response('请先登录',{status:401});return new Response(JSON.stringify(await load(env),null,2),{headers:{'Content-Type':'application/json','Content-Disposition':'attachment; filename="pymonitor-backup.json"'}});}
    if(u.pathname==='/webproxy'){if(!authed(req,env))return new Response('请先登录后再用代理',{status:401});let t=u.searchParams.get('url')||'';if(t&&!/^https?:\/\//.test(t))t='https://'+t;try{const x=new URL(t);return Response.redirect(new URL('/p/'+x.protocol.slice(0,-1)+'/'+x.host+x.pathname+x.search,req.url),302);}catch(e){return new Response('网址不对',{status:400});}}
    if(u.pathname.startsWith('/p/')){ // Web 网络功能 /p/https/host/path
      if(!authed(req,env))return new Response('请先登录',{status:401});
      const m=u.pathname.match(/^\/p\/(https?)\/(.+)$/); if(!m)return new Response('bad',{status:400});
      const target=`${m[1]}://${m[2]}${u.search}`;
      const r=await fetch(target,{headers:{'User-Agent':req.headers.get('User-Agent')||'Mozilla/5.0','Accept-Language':'zh-CN,zh;q=0.9'}});
      const ct=r.headers.get('Content-Type')||'text/html';
      if(ct.includes('text/html')){
        let html=await r.text(); const base=new URL(target);
        const px=v=>{try{const x=new URL(v,base);return '/p/'+x.protocol.slice(0,-1)+'/'+x.host+x.pathname+x.search;}catch(e){return v;}};
        html=html.replace(/<base[^>]*>/gi,'');
        html=html.replace(/(href|src|action)=(["'])([^"']+)\2/gi,(a,at,q,v)=>/^(#|data:|javascript:|mailto:)/i.test(v)?a:`${at}=${q}${px(v)}${q}`);
        html=html.replace(/url\((["']?)([^)"']+)\1\)/gi,(a,q,v)=>/^data:/i.test(v)?a:`url(${q}${px(v)}${q})`);
        return new Response(html,{status:r.status,headers:{'Content-Type':ct}});
      }
      return new Response(r.body,{status:r.status,headers:{'Content-Type':ct}});
    }
    if(req.method==='POST'){
      if(!authed(req,env))return new Response('请先登录',{status:401});
      const f=await req.formData(); let list=await load(env);
      if(u.pathname==='/add'){let url=String(f.get('url')).trim();const type=String(f.get('type')||'https');if((type==='http'||type==='https')&&!/^https?:\/\//.test(url))url=type+'://'+url;if(['tcp','mysql','mariadb','ping'].includes(type))url=cleanHostPort(url);
        const item={name:String(f.get('name')),url,type,group:String(f.get('group')||'默认分组'),codes:String(f.get('codes')||'200-399')}; const ix=list.findIndex(m=>m.url===url); if(ix>=0)list[ix]={...list[ix],...item}; else list.push(item); if(!await save(env,list))return saveFail('添加');}
      if(u.pathname==='/tg'){if(!await storePut(env,'tg',JSON.stringify({token:String(f.get('token')||'').trim(),chat:String(f.get('chat')||'').trim()})))return saveFail('保存电报推送');}
      if(u.pathname==='/tgtest'){let tk=env.TG_TOKEN,ch=env.TG_CHAT;try{const c=JSON.parse(await storeGet(env,'tg')||'{}');tk=c.token||tk;ch=c.chat||ch;}catch(e){}
        let msg;
        if(!tk||!ch)msg='❌ 还没保存 Bot Token / Chat ID，先在设置里填好点“保存电报推送”，再点测试。';
        else{try{const r=await fetch(`https://api.telegram.org/bot${tk}/sendMessage`,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({chat_id:ch,text:'✅ PyMonitor Workers 电报推送测试成功'})});const j=await r.json().catch(()=>({}));msg=j.ok?'✅ 测试消息已发出，去电报看看收到没。':`❌ 电报拒绝了：${j.description||('HTTP '+r.status)}。常见原因：Token 不对、Chat ID 不对、或还没给机器人发过 /start。`;}catch(e){msg='❌ 连不上电报接口：'+String(e.message||e).slice(0,120);}}
        return new Response(`<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><body style="font-family:system-ui;background:#081a36;color:#eaf6ff;padding:24px;line-height:1.7"><p>${esc(msg)}</p><p><a href="/" style="color:#7dd3fc">← 返回 PyMonitor</a></p><script>function toggleGroup(h){let n=h.nextElementSibling;while(n&&!n.classList.contains('ghead')){n.style.display=n.style.display==='none'?'':'none';n=n.nextElementSibling;}}</script></body>`,{headers:{'Content-Type':'text/html;charset=utf-8'}});}
      if(u.pathname==='/restore'){try{let data=JSON.parse(String(f.get('data')||'[]'));if(!Array.isArray(data))data=data.monitors||data.items||data.data||[];data=data.map(m=>({name:m.name||m.title||'监控',url:m.url||m.target||'',group:m.group||m.group_name||'默认分组',codes:m.codes||m.expected_status_codes||'200-399'})).filter(m=>m.url);if(data.length&&!await save(env,data,true))return saveFail('恢复');}catch(e){}}
      if(u.pathname==='/addgroup'){const g=String(f.get('group')||'').trim();if(g){let gs=[];try{gs=JSON.parse(await storeGet(env,'groups')||'[]')}catch(e){}if(!gs.includes(g))gs.push(g);if(!await storePut(env,'groups',JSON.stringify(gs)))return saveFail('添加分组');}}
      if(u.pathname==='/codes'){list=list.map(m=>m.url===String(f.get('url'))?{...m,codes:String(f.get('codes')||'200-399'),alerted:false}:m);if(!await save(env,list))return saveFail('保存状态码');await runChecks(env);}
      if(u.pathname==='/delete'){list=list.filter(m=>m.url!==String(f.get('url'))); if(!await save(env,list,true))return saveFail('删除');}
      if(u.pathname==='/check'){await runChecks(env);}
      return Response.redirect(u.origin+(u.pathname==='/addgroup'?'/?view=groups':'/'),302);
    }
    if(u.pathname==='/'&&!u.searchParams.get('view')&&!authed(req,env))return Response.redirect(new URL('/login',req.url),302);
    let ev=[];const groupsRaw=await storeGet(env,'groups');try{if(env.DB){await dbInit(env);const r=await env.DB.prepare("SELECT name,url,kind,ts,code,msg FROM events ORDER BY id DESC LIMIT 200").all();ev=r.results||[];}}catch(e){}
    return new Response(page(await load(env),authed(req,env),req.cf||{},u.searchParams.get('view')||'',(()=>{try{return JSON.parse(groupsRaw||'[]')}catch{return[]}})(),ev),{headers:{'Content-Type':'text/html;charset=utf-8'}});
  }catch(e){return new Response('出错了：'+String(e&&e.stack||e).slice(0,500),{status:500,headers:{'Content-Type':'text/plain;charset=utf-8'}})}}
};
