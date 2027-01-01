const svg=(tag,attrs,parent)=>{
  const el=document.createElementNS('http://www.w3.org/2000/svg',tag);
  for(const [key,value] of Object.entries(attrs))el.setAttribute(key,value);
  parent.append(el);
  return el;
};
function graph(root,key,mini){
  const focused=root.contains(document.activeElement)?document.activeElement.dataset.point:null;
  root.replaceChildren();
  const max=getLeaderboardMaxValues(rows,[key])[key];
  const values=rows.map(r=>r.values[key]);
  const w=mini?88:root.clientWidth||320,h=mini?35:218;
  if(!mini)root.dataset.width=String(w);
  const high=max||1,low=values.some(v=>v<0)?-high:0;
  const ticks=Array.from({length:5},(_,i)=>{
    const label=axisTick(key,high-(high-low)*i/4);
    const value=Number(label.replaceAll(',',''));
    return Math.abs(value)>=1e5?value.toLocaleString('zh-CN',{notation:'compact',maximumSignificantDigits:3}):label;
  });
  const left=mini?3:Math.max(44,15+8*Math.max(...ticks.map(t=>t.length))),right=mini?3:21;
  const x=i=>left+i*(w-left-right)/7;
  const y=v=>(mini?4:12)+(high-v)/(high-low)*(h-(mini?8:44));
  const canvas=svg('svg',{viewBox:'0 0 '+w+' '+h,width:'100%',height:h,'aria-hidden':mini},root);
  if(mini)canvas.setAttribute('preserveAspectRatio','none');
  if(!mini)for(let j=0;j<5;j++){
    const v=high-(high-low)*j/4;
    svg('line',{x1:left,y1:y(v),x2:w-right,y2:y(v),stroke:'#dce5e5','stroke-dasharray':'4 4'},canvas);
    svg('text',{x:left-10,y:y(v)+4,'text-anchor':'end'},canvas).textContent=ticks[j];
  }
  const id='fill-'+key+(mini?'-mini':'');
  const grad=svg('linearGradient',{id,x1:0,y1:0,x2:0,y2:1},svg('defs',{},canvas));
  for(const offset of [0,1])svg('stop',{offset,'stop-color':'currentColor','stop-opacity':offset?0.01:0.21},grad);
  for(let i=0;i<8;i++){
    if(values[i]===null)continue;
    const start=i;
    let path='M'+x(i)+' '+y(values[i]);
    while(i<7 && values[i+1]!==null){
      i++;
      path+=' L'+x(i)+' '+y(values[i]);
    }
    svg('path',{d:path+' L'+x(i)+' '+y(0)+' L'+x(start)+' '+y(0)+'Z',fill:'url(#'+id+')'},canvas);
    svg('path',{d:path,fill:'none',stroke:'currentColor','stroke-width':mini?1.8:2.7,'stroke-linejoin':'round'},canvas);
  }
  if(mini)return;
  const cursor=svg('line',{y1:9,y2:h-32,stroke:'currentColor','stroke-dasharray':'4 4',opacity:0.7},canvas);
  const points=[],targets=[];
  function inspect(i){
    $('hover').textContent=short(days[i].date)+'  '+format(key,values[i]);
    cursor.setAttribute('x1',x(i));
    cursor.setAttribute('x2',x(i));
    points.forEach((point,n)=>{
      point.setAttribute('r',n===i?5.5:3.5);
      point.setAttribute('fill',n===i?'currentColor':'white');
    });
  }
  const step=x(1)-x(0);
  values.forEach((v,i)=>{
    if(v!==null)points[i]=svg('circle',{cx:x(i),cy:y(v),fill:'white',stroke:'currentColor','stroke-width':2},canvas);
    if(w>410 || i%2===1)svg('text',{x:x(i),y:h-7,'text-anchor':'middle'},canvas).textContent=short(days[i].date);
    const target=svg('rect',{x:x(i)-step/2,y:0,width:step,height:h,fill:'transparent',role:'button',tabindex:0,
      'data-point':i,'aria-pressed':i===index,'aria-label':days[i].date+' '+format(key,v)},canvas);
    targets.push(target);
    target.onmouseenter=target.onfocus=()=>inspect(i);
    target.onblur=()=>inspect(index);
    target.onclick=()=>selectDay(i);
    target.onkeydown=e=>{
      if(['Enter',' '].includes(e.key)){
        e.preventDefault();
        selectDay(i);
      }else if(['ArrowLeft','ArrowRight'].includes(e.key)){
        e.preventDefault();
        targets[i+(e.key==='ArrowLeft'?-1:1)]?.focus();
      }
    };
  });
  canvas.onmouseleave=()=>inspect(Number(document.activeElement.dataset?.point??index));
  inspect(index);
  if(focused!=null)targets[focused].focus({preventScroll:true});
}
