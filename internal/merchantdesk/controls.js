// Shared by the voucher dashboard and the offline retail sample.
function setupControls(){
  const header=document.querySelector('header');
  const links=[...header.querySelectorAll('nav a')];
  const sections=links.map(link=>document.querySelector(link.hash));
  const mark=active=>{
    for(const link of links){
      if(link===active)link.setAttribute('aria-current','location');
      else link.removeAttribute('aria-current');
    }
  };
  function trackSection(){
    const top=header.offsetHeight+20;
    const bottom=window.scrollY+window.innerHeight>=document.documentElement.scrollHeight-1;
    // Several short sections can share the same final scroll position.
    const target=links.findIndex(link=>link.hash===location.hash);
    if(bottom && target>=0 && sections[target].getBoundingClientRect().top>=top-4){
      mark(links[target]);
    }else{
      const current=sections.findLastIndex(s=>s.getBoundingClientRect().top<=top);
      mark(bottom?links.at(-1):links[Math.max(0,current)]);
    }
  }
  window.addEventListener('scroll',trackSection,{passive:true});
  window.addEventListener('hashchange',trackSection);
  new ResizeObserver(()=>{
    document.documentElement.style.scrollPaddingTop=(header.offsetHeight+18)+'px';
    trackSection();
  }).observe(header);

  const picker=$('day');
  picker.onchange=()=>selectDay(picker.selectedIndex);
  for(const step of [-1,1]){
    const button=document.createElement('button');
    button.id=step<0?'prevDay':'nextDay';
    button.type='button';
    button.setAttribute('aria-label',step<0?'前一天':'后一天');
    const icon=svg('svg',{class:'icon',viewBox:'0 0 24 24','aria-hidden':true},button);
    svg('path',{d:step<0?'M15 5L8 12L15 19':'M9 5L16 12L9 19'},icon);
    button.onclick=()=>{
      selectDay(index+step);
      if(button.disabled)picker.focus({preventScroll:true});
    };
    picker.insertAdjacentElement(step<0?'beforebegin':'afterend',button);
  }
  $('metric').replaceChildren(...keys.map(k=>new Option(labels[k],k)));
  $('metric').onchange=drawTrend;
  const chart=$('chart');
  new ResizeObserver(()=>{
    if(days.length && chart.clientWidth && chart.clientWidth!==Number(chart.dataset.width))drawTrend();
  }).observe(chart);
}
function updateDay(i){
  index=i;
  $('day').selectedIndex=i;
  $('prevDay').disabled=i===0;
  $('nextDay').disabled=i===days.length-1;
}
function drawTrend(){
  const key=$('metric').value;
  let tone='var(--green)';
  for(const button of $('cards').children){
    const selected=button.dataset.metric===key;
    button.setAttribute('aria-pressed',selected);
    if(selected)tone=getComputedStyle(button).getPropertyValue('--tone');
  }
  $('trend').style.setProperty('--chart-tone',tone);
  graph($('chart'),key,false);
}
function selectMetric(key){
  $('metric').value=key;
  drawTrend();
}
function showCard(key,value,change,warn=false){
  const button=line($('cards'),'button','');
  button.dataset.metric=key;
  button.onclick=()=>selectMetric(key);
  line(button,'span',labels[key]);
  line(button,'strong',value,value.length>12?'long':'');
  line(button,'small',change,warn?'warn':'');
  if(value.length<=9 && change.length<=10)graph(line(button,'div',''),key,true);
}
