const $ = id=>document.getElementById(id);
const labels={net_cents:'净收款',refunds:'成功退款',net_redemptions:'净核销',claimed_users:'领取人数',paid_users:'付款人数',redeemed_users:'核销人数',pay_bps:'付款率',redeem_bps:'核销率'};
const keys=Object.keys(labels);
const reasons={missing:"无记录",disabled:'未启用模型',unsealed:'尚未封账',differences:'需先核账',financial_reversal:'存在冲正',small_sample:'样本不足',incomplete:'数据不完整',inconsistent:'口径不一致',busy:'服务繁忙',canceled:'请求已取消',rate_limited:'分析过于频繁',timeout:'分析超时',unavailable:'分析服务不可用',rejected:'模型回答未通过检查',unsupported_scope:'不支持此范围'};
const pad=n=>String(n).padStart(2,'0');
const short=d=>d.slice(5).replace('-','/');
const clock=value=>new Date(value).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});
const format=(k,v,currency="¥")=>{
  if(v==null)return '—';
  const cents=String(Math.abs(v)%100).padStart(2,'0');
  const major=Math.trunc(Math.abs(v)/100).toLocaleString('zh-CN');
  const fixed=(v<0?'−':'')+major+'.'+cents;
  return k==='net_cents'?currency+fixed:k.endsWith('_bps')?fixed+'%':v.toLocaleString('zh-CN')+(k.endsWith('_users')?' 人':' 笔');
};
const synthetic=[
 [132000,5,25,96,54,20],[144800,3,30,102,65,26],[118000,6,21,88,46,19],
 [167600,4,32,111,68,29],[154000,6,28,100,64,22],[192000,4,39,133,83,34],
 [162500,5,31,112,68,25]
].map(([cash,refunds,net,n,p,r],i)=>({date:'2026-06-'+pad(8+i),fallback:'',facts:
 [cash,refunds,net,n,p,r,Math.floor(p*10000/n),Math.floor(r*10000/n)].map((value,i)=>({key:keys[i],value,label:labels[keys[i]]}))}));
synthetic.push({date:'2026-06-15',fallback:'',facts:initial.facts.map(f=>({...f,label:labels[f.key]}))});

let historyData,days=[],index=7,lag=1,rows,exportText,session=null;
const active=()=>days[index];
const compare=(k,row)=>{
  const delta=row.deltaAbs[k],relative=row.deltaRels[k];
  if(delta===null)return '无可比数据';
  if(!delta)return '持平';
  const sign=delta>0?'↑ ':'↓ ';
  if(k.endsWith('_bps'))return sign+format(k,Math.abs(delta)).replace('%',' 个百分点');
  return sign+(relative!==null && row.values[k]>=0?(Math.abs(relative)*100).toFixed(1)+'%':format(k,Math.abs(delta)));
};
function showDemo(){
  session=null;
  openHistory({days:synthetic,cutoff:'2026-06-16T08:00:00+08:00'});
}
function openHistory(h){
  const csv=h.days.some(d=>!d.fallback)?MerchantTools.csv(h.days):'';
  historyData=h;
  days=h.days.map(day=>({date:day.date,fallback:day.fallback,...Object.fromEntries(day.facts.map(f=>[f.key,f.value]))}));
  index=7;
  $('shop').textContent=session?'门店 '+session.id:'青禾咖啡 · 西湖店';
  $('demo').textContent=session?'试点模拟数据':'合成数据演示';
  $('snapshot').textContent='历史快照截至 '+clock(h.cutoff)+' · 上海时间';
  $('day').replaceChildren(...days.map(d=>new Option(d.date,d.date)));
  $('period').textContent=short(days[0].date)+' – '+short(days[7].date)+' · 8 天';
  exportText=csv;
  $('download').disabled=!exportText;
  $('notice').hidden=true;
  $('dashboard').hidden=false;
  selectDay(index);
}
$('download').onclick=()=>{
  if(!exportText)return;
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob([exportText],{type:'text/csv;charset=utf-8'}));
  a.download=(session?'pilot':'demo')+'-sqlbot-'+days[7].date+'.csv';
  a.click();
  setTimeout(()=>URL.revokeObjectURL(a.href),1000);
};
$('day').onchange=e=>selectDay(e.target.selectedIndex);
$('metric').replaceChildren(...keys.map(k=>new Option(labels[k],k)));
$('metric').onchange=()=>render();
$('comparison').onclick=e=>{
  if(e.target.dataset.lag){
    lag=Number(e.target.dataset.lag);
    render();
  }
};
let selectionRevision=0;
function selectDay(i){
  selectionRevision++;
  $('analyze').disabled=false;
  resetChat();
  index=i;
  $('day').selectedIndex=i;
  $('answer').textContent='';
  $('query').value='';
  render();
  showAnalysis(!session && index===7?{...initial,cutoff:historyData.cutoff,date:active().date}:null);
}
function axisTick(key,v){
  const unit=key.endsWith('_bps')?'%':'';
  return Number((v/(unit||key==='net_cents'?100:1)).toPrecision(4)).toLocaleString('zh-CN')+unit;
}
function render(){
  rows=days.map((d,i)=>cleanUpComparisonValue(d,days[i-lag],keys,i));
  for(const b of $('comparison').children)b.setAttribute('aria-pressed',Number(b.dataset.lag)===lag);
  const d=active(),row=rows[index];
  $('warning').hidden=!d.fallback;
  $('warning').textContent=(reasons[d.fallback]||'当天数据不可用')+'，该日不参与比较和导出。';
  $('cards').replaceChildren();
  for(const k of ['net_cents','net_redemptions','pay_bps','redeem_bps']){
    const b=document.createElement('button');
    b.setAttribute('aria-pressed',$('metric').value===k);
    line(b,'span',labels[k]);
    line(b,'strong',format(k,d[k]));
    line(b,'small',compare(k,row));
    line(b,'div','');
    b.onclick=()=>{$('metric').value=k;render()};
    $('cards').append(b);
    graph(b.lastChild,k,true);
  }
  graph($('chart'),$('metric').value,false);
  $('gaps').textContent=days.filter(d=>!d.fallback).length+' / 8 天可用';
  $('fdate').textContent=short(d.date);
  $('funnel').replaceChildren();
  if(d.fallback){$('funnel').textContent='当日暂无可用指标';return}
  for(const [k,rate] of [['claimed_users',10000],['paid_users',d.pay_bps],['redeemed_users',d.redeem_bps]]){
    const item=document.createElement('div');
    const info=line(item,'div','','row');
    line(info,'span',labels[k]);
    line(info,'b',format(k,d[k]));
    line(info,'span',format('pay_bps',rate));
    line(line(item,'div','','track'),'div','').style.width=rate/100+'%';
    $('funnel').append(item);
  }
  const note=document.createElement('div');
  note.className='note';
  note.textContent='领取至付款相差 '+(d.claimed_users-d.paid_users)+' 人，付款至核销相差 '+(d.paid_users-d.redeemed_users)+' 人。';
  $('funnel').append(note);
}
const actions={
 net_cents:'对照收款和退款流水，查看退款对应的原支付日期。',
 refunds:'按原订单日期、券种对照退款记录，检查退款原因。',
 net_redemptions:'分别查看核销与核销撤销流水，核对发生时间。',
 claimed_users:'按券种查看领取人数和可领取时段。',
 paid_users:'对照同批订单的支付状态和付款截止时间。',
 redeemed_users:'查看已付款券的有效期及可用时段。'
};
actions.pay_bps=actions.paid_users;
actions.redeem_bps=actions.redeemed_users;
function line(root,tag,text,cls=''){
  const el=document.createElement(tag);
  el.textContent=text;
  el.className=cls;
  root.append(el);
  return el;
}
function showAnalysis(report){
  const box=$('analysis');
  box.replaceChildren();
  $('analyze').hidden=!session;
  $('source').textContent=report?.source==='deepseek'?'DeepSeek Flash · 排查问题':report?'本地规则':'单日分析';
  if(!report && !session){
    if(active().fallback){line(box,'p','当日没有可用数据，请切换日期。');return}
    const d=active(),pay=d.claimed_users-d.paid_users,redeem=d.paid_users-d.redeemed_users;
    const key=pay>=redeem?'pay_bps':'redeem_bps';
    $('source').textContent='本地规则';
    line(box,'p',d.date+' · 同批去重人数');
    line(box,'div','领取至付款相差 '+pay+' 人，付款至核销相差 '+redeem+' 人。差距原因待核查，不能据此认定流失。','summary');
    line(box,'p',actions[key]);
    return;
  }
  if(!report){
    line(box,'p','点击生成将重新读取所选日的快照。启用模型时可能向 DeepSeek 发送合格的匿名汇总指标。');
    return;
  }
  const reason=report.fallback && report.fallback!=='disabled'?' · '+(reasons[report.fallback]||'本地分析'):'';
  line(box,'p',report.date+' · 独立分析截至 '+clock(report.cutoff)+reason,'fine');
  line(box,'div',report.summary,'summary');
  for(const s of report.suggestions){
    const block=line(box,'details','');
    line(block,'summary',s.question);
    line(block,'p',actions[s.key]);
  }
}
function calculate(){
  const box=$('results');
  box.replaceChildren();
  try {
    if(!$('costs').checkValidity())throw Error();
    const [priceCents,costCents,feeBps,fixedCents,targetBps]=Array.from($('costs').elements,input=>Math.round(input.valueAsNumber*100));
    const r=MerchantTools.estimate({priceCents,costCents,feeBps,fixedCents,targetBps});
    for(const [label,value] of [['单券净贡献',r.unitProfitCents],['单券保本价',r.breakEvenPriceCents],['收回固定成本需售',r.breakEvenUnits],['目标售价',r.targetPriceCents]]){
      line(line(box,'div',label),'strong',value===null?'不可达':label==='收回固定成本需售'?value+' 张':format('net_cents',value,'¥'));
    }
  }catch{
    line(box,'p','请检查金额与费率。售价须为正，比例在零至百分之百之间，最多两位小数。');
  }
}
$('costs').oninput=calculate;
$('costs').onsubmit=e=>e.preventDefault();
window.addEventListener('resize',()=>{if(days.length)render()});
calculate();
