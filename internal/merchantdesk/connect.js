// Only embedded in the same-origin gateway page. No storage, cookies or redirects.
$('mode').hidden=true;
const allowed=location.pathname==='/merchant/assistant' &&
  (location.protocol==='https:' || location.protocol==='http:' && ['localhost','127.0.0.1','[::1]'].includes(location.hostname));
function notice(text){
  $('notice').hidden=false;
  $('notice').textContent=text;
}
if(!allowed){
  $('open').disabled=true;
  notice('连接门店需要通过 HTTPS 或本机网关打开工作台。');
}
$('open').onclick=()=>{
  $('end').value=new Date(Date.now()-16*3600000).toISOString().slice(0,10);
  $('login').showModal();
};
$('close').onclick=()=>$('login').close();
$('login').onclose=()=>$('auth').reset();
function clearShop(){
  session?.controller.abort();
  session=null;
  $('costs').reset();
  calculate();
  $("query").value="";
  historyData=rows=null;
  resetChat();
  days=[];
  exportText='';
  $('dashboard').hidden=true;
  $('download').disabled=true;
  $('analyze').disabled=false;
  $('disconnect').hidden=true;
  $('open').textContent='连接门店';
  for(const id of ['shop','snapshot','demo','day','warning','cards','period','hover','chart','gaps','fdate','funnel','source','analysis','answer'])$(id).replaceChildren();
}
$('disconnect').onclick=()=>{clearShop();showDemo()};
window.addEventListener('pagehide',()=>{
  $('auth').reset();
  clearShop();
  showDemo();
});
async function request(s,date,analysis){
  const path='/merchant/shops/'+s.id+'/analysis';
  const headers={Authorization:'Bearer '+s.token};
  const opt={headers,mode:'same-origin',redirect:'error',cache:'no-store',credentials:'omit',signal:s.controller.signal};
  if(analysis){
    opt.method='POST';
    headers['Content-Type']='application/json';
    opt.body=JSON.stringify({date});
  }
  const res=await fetch(analysis?path:path+'/history?date='+date,opt);
  if(!res.ok)throw res.status;
  const {success,data}=await res.json();
  if(!success || data.shopId!==s.id || data.date!==date || data.simulated!==true || !Number.isFinite(Date.parse(data.cutoff)))throw 502;
  return data;
}
function fail(s,err){
  if(session!==s)return;
  clearShop();
  $('disconnect').hidden=false;
  $('disconnect').textContent='返回演示';
  const reason={400:'请检查门店和日期',401:'访问令牌无效或已过期',403:'仅当前店主有权查看',404:'未找到门店或分析接口',422:'数据超出试点范围',429:'请求过于频繁',502:'快照校验失败',503:'看板暂不可用'};
  notice((reason[err]||'无法读取门店数据，请检查网络和输入')+'。已清除本次连接，请重新连接。');
}
$('auth').onsubmit=async e=>{
  e.preventDefault();
  if(!allowed)return;
  const date=$('end').value;
  const s={id:Number($('shopid').value),token:$('token').value.trim().replace(/^Bearer\s+/i,''),controller:new AbortController()};
  $('auth').reset();
  $('login').close();
  clearShop();
  session=s;
  $('disconnect').hidden=false;
  $('disconnect').textContent='断开连接';
  $('open').textContent='切换门店';
  notice('正在读取单店看板…');
  try{
    if(!Number.isSafeInteger(s.id) || s.id<1 || !/^\d{4}-\d\d-\d\d$/.test(date) || !/^[!-~]+$/.test(s.token))throw 400;
    const h=await request(s,date,false);
    if(session!==s)return;
    if(!Array.isArray(h.days) || h.days.length!==8 || h.days.some((day,i)=>
      day.date!==new Date(Date.parse(date)-(7-i)*86400000).toISOString().slice(0,10) ||
      typeof day.fallback!=='string' || !Array.isArray(day.facts) || (day.fallback && day.facts.length)))throw 502;
    openHistory(h);
  }catch(err){fail(s,err)}
};
$('analyze').onclick=async ()=>{
  const s=session;
  if(!s)return;
  const date=active().date,revision=selectionRevision;
  $('analyze').disabled=true;
  $('analysis').textContent='正在读取独立分析快照…';
  try{
    const report=await request(s,date,true);
    if(session!==s || selectionRevision!==revision)return;
    if(!['local','deepseek'].includes(report.source) || typeof report.summary!=='string' ||
      !Array.isArray(report.suggestions) || report.suggestions.some(q=>!keys.includes(q.key) || typeof q.question!=='string'))throw 502;
    showAnalysis(report);
  }catch(err){
    // Revocation applies even if the user changed the selected day.
    if(selectionRevision===revision || err===401 || err===403)fail(s,err);
  }finally{
    if(session===s && selectionRevision===revision)$('analyze').disabled=false;
  }
};
function credentials(){
  return allowed && session && days.length?{token:session.token,path:'/merchant/shops/'+session.id+'/analysis/question'}:null;
}
function lostAccess(){
  fail(session,403);
}
