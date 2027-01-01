const svg=(tag,attrs,parent)=>{
  const el=document.createElementNS('http://www.w3.org/2000/svg',tag);
  for(const [key,value] of Object.entries(attrs))el.setAttribute(key,value);
  parent.append(el);
  return el;
};
function graph(root,key,mini){
  root.replaceChildren();
  const max=getLeaderboardMaxValues(rows,[key])[key];
  const values=rows.map(r=>r.values[key]);
  const w=root.clientWidth||320,h=mini?40:218;
  const high=max||1,low=values.some(v=>v<0)?-high:0;
  const ticks=Array.from({length:5},(_,i)=>axisTick(key,high-(high-low)*i/4));
  const left=mini?3:Math.max(62,14+8*Math.max(...ticks.map(t=>t.length))),right=mini?3:22;
  const x=i=>left+i*(w-left-right)/7;
  const y=v=>(mini?4:12)+(high-v)/(high-low)*(h-(mini?8:44));
  const canvas=svg('svg',{viewBox:'0 0 '+w+' '+h,width:'100%',height:h,'aria-hidden':mini},root);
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
  const inspect=i=>$('hover').textContent=short(days[i].date)+'  '+format(key,values[i]);
  inspect(index);
  canvas.onmouseleave=()=>inspect(index);
  svg('line',{x1:x(index),x2:x(index),y1:10,y2:h-32,stroke:'currentColor','stroke-dasharray':'4 4',opacity:0.5},canvas);
  values.forEach((v,i)=>{
    if(v!==null)svg('circle',{cx:x(i),cy:y(v),r:i===index?5:3.5,fill:i===index?'currentColor':'white',stroke:'currentColor','stroke-width':2},canvas);
    if(w>410 || i%2===1)svg('text',{x:x(i),y:h-7,'text-anchor':'middle'},canvas).textContent=short(days[i].date);
    const step=(x(1)-x(0));
    const target=svg('rect',{x:x(i)-step/2,y:0,width:step,height:h,fill:'transparent',role:'button',tabindex:0,'aria-label':days[i].date+' '+format(key,v)},canvas);
    target.onmouseenter=target.onfocus=()=>inspect(i);
    target.onclick=()=>selectDay(i);
    target.onkeydown=e=>{if(['Enter',' '].includes(e.key)){e.preventDefault();selectDay(i)}};
  });
}
