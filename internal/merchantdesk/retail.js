// Offline FreshRetailNet dashboard. Indicators are daily SKU aggregates,
// independent of the voucher funnel and its currency/identity conventions.
const $=id=>document.getElementById(id);
const days=initial.days;
const labels={salesMilli:'销量指数',stockoutHours:'缺货商品小时',stockoutSkus:'缺货商品数',discountBps:'平均折扣率',discountedSkus:'折扣商品数'};
const keys=Object.keys(labels);
const short=date=>date.slice(5).replace('-','/');
const scale=k=>k==='salesMilli'?1000:k==='discountBps'?100:1;
const unit=k=>k==='salesMilli'?'':k==='discountBps'?'%':k==='stockoutHours'?' 商品小时':' 种';
const format=(k,v)=>(v/scale(k)).toFixed(k==='salesMilli'?3:k==='discountBps'||!Number.isInteger(v)?2:0)+unit(k);
const axisTick=(k,v)=>Number((v/scale(k)).toPrecision(4))+(k==='discountBps'?'%':'');
const rows=days.map((d,i)=>cleanUpComparisonValue(d,days[i-1],keys,i));
let index=7;
function line(root,tag,text,cls=''){
  const el=document.createElement(tag);
  el.className=cls;
  el.textContent=text;
  root.append(el);
  return el;
}
function clearChat(){
  $('query').value='';
  chat.reset();
}
function selectDay(i){
  index=i;
  $('day').selectedIndex=i;
  clearChat();
  render();
}
function render(){
  const day=days[index];
  $('cards').replaceChildren();
  for(const k of keys.slice(0,4)){
    const button=line($('cards'),'button','');
    button.setAttribute('aria-pressed',$('metric').value===k);
    line(button,'span',labels[k]);
    line(button,'strong',k==='stockoutHours'?String(day[k]):format(k,day[k]));
    const delta=rows[index].deltaAbs[k];
    const change=delta===null?'无前日样本':delta===0?'持平':(delta>0?'↑ ':'↓ ')+
      (k==='discountBps'?(Math.abs(delta)/100).toFixed(2)+' 个百分点':format(k,Math.abs(delta)));
    line(button,'small',change);
    button.onclick=()=>selectMetric(k);
    graph(line(button,'div',''),k,true);
  }
  graph($('chart'),$('metric').value,false);
  $('fdate').textContent=short(day.date);
  $('funnel').replaceChildren();
  for(const key of ['stockoutSkus','discountedSkus']){
    const item=line($('funnel'),'div','');
    const heading=line(item,'div','','row');
    line(heading,'span',labels[key]);
    line(heading,'b',day[key]+' / '+day.skus);
    const pct=day[key]/day.skus*100;
    line(heading,'span',pct.toFixed(1)+'%');
    line(line(item,'div','','track'),'div','').style.width=pct+'%';
  }
}
function selectMetric(k){$('metric').value=k;render()}

function reply(q,previous){
  const help={text:'本页只有销量指数、缺货、折扣和商品数。不能查询净收款、件数、核销率或真实门店，也不能推断原因。'};
  if(/收入|收款|金额|件数|多少件|几件|多少钱|多少元|营收|销售额|营业额|核销|用户|退款|领券|支付|付款|利润|预测|原因|为什么|门店名|营业收入/.test(q))return help;
  if(/天前|[二两三四五六七八九十0-9]周|今天.*昨天|昨天.*今天|月|年|同比|环比|前天|前日|上周|本周|这周|周[一二三四五六日天]|星期|上个|上次|去年|明天|后天|[0-9零一二两三四五六七八九十](日|号)|昨日|上旬|下旬|季度|上季度|比昨天|比前|[0-9]点/.test(q)){
    return {text:'请用日期选择器切换经营日。当前支持所选日、昨天和截至所选日的近三天、近七天或八天，暂不支持指定日期及同比或环比。'};
  }
  const explicit=/缺货|断货/.test(q)?(/几种|多少种|商品数|品种|款数/.test(q)?'stockoutSkus':'stockoutHours'):
    /折扣|打折/.test(q)?(/几种|多少种|商品数|品种/.test(q)?'discountedSkus':'discountBps'):
    /销量|卖得|卖了|销售/.test(q)?'salesMilli':null;
  const follow=/最高|最多|最大|最好|最低|最少|最小|最差|最严重|平均|趋势|走势|昨天|近.{1,2}天|一周|合计|累计|总共|一共|日均|怎么算|定义|口径/.test(q);
  if(!explicit&&!follow)return help;
  const k=explicit||previous?.metric;
  if(!k || /上月|去年|下周|明天|预测/.test(q))return help;
  if(/怎么算|定义|口径/.test(q))return {text:{
    salesMilli:'销量指数是同一天各样本商品归一化销量之和，不含单价或金额。',
    stockoutHours:'对每种商品统计当天 06:00–22:00 的缺货小时，再对商品求和。',
    stockoutSkus:'当天出现过缺货的商品种数。',
    discountBps:'同一天各商品折扣系数的算术平均值，100% 表示原价。',
    discountedSkus:'当天折扣系数小于一的商品种数。'
  }[k]};
  const period=q.replaceAll('哪一天','哪天').match(/([零一二两三四五六七八九十0-9]+)天/);
  const inherit=previous&&(!explicit||/那|换成|呢/.test(q));
  const single=/昨天|今天|当天|所选日/.test(q);
  const reuse=inherit&&!single&&!period&&!/一周/.test(q);
  const op=/最高|最多|最严重|最大|最好/.test(q)?'max':/最低|最少|最小|最差/.test(q)?'min':
    /累计|一共|合计|总共/.test(q)?'sum':/平均|日均/.test(q)?'avg':
    /走势|趋势|怎么样/.test(q)||period||/一周/.test(q)?'trend':
    reuse?previous.op:'lookup';
  let n=8,end=index+1;
  if(period)n=({'三':3,'七':7,'八':8,'3':3,'7':7,'8':8})[period[1]];
  else if(/一周/.test(q))n=7;
  else if(single)n=1;
  else if(reuse&&(previous.period>1||op===previous.op)){
    n=previous.period;
    end=previous.end;
  }else if(op==='lookup')n=1;
  if(/昨天/.test(q))end=index;
  const range=end>=n?days.slice(end-n,end):[];
  if(!range.length)return {text:'所选范围超出样本。请选择有足够历史的日期，支持近三天、近七天和八天。'};
  const intent={metric:k,period:n,end,op};
  const name=labels[k],first=range[0],last=range.at(-1);
  const cite=(op==='lookup'||n===1?last.date:first.date+' 至 '+last.date)+' · '+name;
  const total=range.reduce((sum,d)=>sum+d[k],0);
  let text;
  if(op==='max'||op==='min'){
    const best=(op==='max'?Math.max:Math.min)(...range.map(d=>d[k]));
    const dates=range.filter(d=>d[k]===best).map(d=>short(d.date));
    text=name+(op==='max'?'最高':'最低')+'为 '+format(k,best)+'，日期为 '+dates.join('、')+'。';
  }else if(op==='sum'){
    if(k!=='salesMilli'&&k!=='stockoutHours')return {text:'跨日只累计销量指数和缺货商品小时，不能将商品种数或折扣率直接相加。'};
    text='近 '+n+' 天累计'+name+'为 '+format(k,total)+'。';
  }else if(op==='avg'){
    text='近 '+n+' 天'+(k==='discountBps'?'':'日均')+name+'为 '+format(k,total/n)+'。';
  }else if(op==='trend'){
    text=name+' · '+range.map(d=>short(d.date)+' '+format(k,d[k])).join('，')+'。';
  }else text=short(last.date)+' '+name+'为 '+format(k,last[k])+'。';
  selectMetric(k);
  return {intent,cite,text};
}

const chat=new Conversation((blocks,busy,error)=>{
  const root=$('conversation');
  root.replaceChildren();
  for(const block of blocks){
    if(block.type!=='turn')continue;
    const group=line(root,'article','');
    for(const m of block.messages){
      if(m.role==='user')line(group,'div',m.text,'prompt');
      else{
        const item=line(group,'div','','reply');
        line(item,'div',m.text,'response');
        line(item,'p',m.cite||'本地说明','fine');
      }
    }
  }
  $('chatStatus').textContent=error;
  $('send').disabled=busy;
  root.scrollTop=root.scrollHeight;
});
$('ask').onsubmit=e=>{
  e.preventDefault();
  const q=$('query').value;
  $('query').value='';
  chat.sendMessage(q,reply);
};
for(const q of ['近三天销量怎么样？','哪天最高？','哪天缺货最严重？','平均折扣是多少？']){
  line($('examples'),'button',q).onclick=()=>chat.sendMessage(q,reply);
}
$('clear').onclick=clearChat;
window.addEventListener('pagehide',clearChat);
$('sample').textContent=days[0].date+' 至 '+days[7].date+' · 每日 '+days[0].skus+' 种样本商品';
$('range').textContent=short(days[0].date)+' – '+short(days[7].date);
$('metric').replaceChildren(...keys.map(k=>new Option(labels[k],k)));
$('metric').onchange=render;
$('day').replaceChildren(...days.map(d=>new Option(d.date,d.date)));
$('day').onchange=e=>selectDay(e.target.selectedIndex);
$('download').onclick=()=>{
  const rows=['date,sample_skus,sales_index,stockout_skus,stockout_sku_hours,discounted_skus,discount_pct'];
  for(const d of days)rows.push([d.date,d.skus,(d.salesMilli/1000).toFixed(3),d.stockoutSkus,d.stockoutHours,d.discountedSkus,(d.discountBps/100).toFixed(2)].join(','));
  const link=document.createElement('a');
  link.href=URL.createObjectURL(new Blob([rows.join('\r\n')+'\r\n'],{type:'text/csv;charset=utf-8'}));
  link.download='freshretail-'+days[7].date+'.csv';
  link.click();
  setTimeout(()=>URL.revokeObjectURL(link.href),1000);
};
window.addEventListener('resize',render);
selectDay(7);
