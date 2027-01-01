let authorizeChat=()=>null,interpret,onLostAccess;
const chat=new Conversation(paintChat);
function privacy(){
  const remote=$('ai').checked;
  $('chatSource').textContent=remote?'AI 理解 · 本地计算':'本地解答';
  $('privacy').textContent=remote?'仅发送当前短问题和上一轮查询条件至 DeepSeek。数据在本页计算，请勿填写个人、交易或成本信息。':
    '问题留在本页。可连续追问，切换日期会清空对话。'+(authorizeChat()?' 如启用 AI，仅发送短问题和上一轮查询条件至 DeepSeek。':'');
}
function resetChat(){
  $('ai').checked=false;
  $('aiOption').hidden=!authorizeChat();
  $('query').value='';
  privacy();
  chat.reset();
}
function paintChat(blocks,busy,error){
  const root=$('conversation');
  root.replaceChildren();
  for(const block of blocks){
    if(block.type==='working'){
      line(root,'p','正在理解问题…','working');
      continue;
    }
    const group=line(root,'article','');
    for(const msg of block.messages){
      if(msg.role==='user')line(group,'div',msg.text,'prompt');
      else{
        const reply=line(group,'div','','reply');
        line(reply,'div',msg.text,'response');
        line(reply,'p',[msg.source,msg.cite].filter(Boolean).join(' · '),'fine');
      }
    }
  }
  const replies=root.querySelectorAll('.response');
  (replies.length?replies[replies.length-1]:line(root,'span','')).id='answer';
  root.scrollTop=root.scrollHeight;
  $('chatStatus').textContent=error;
  $('query').readOnly=busy;
  $('ai').disabled=busy;
  $('cancel').hidden=!busy;
  $('send').hidden=busy;
  $('examples').replaceChildren();
  const previous=chat.previous;
  const prompts=!previous?['最近三天净收款怎么样？','昨天付款率是多少？','领券后哪个环节差距更大？','你可以做什么？']:
    ['funnel','overview'].includes(previous.metric)?['建议查什么？','昨天呢？','核销率怎么算？']:
    ['哪天最高？','那退款呢？','跟上周比呢？','核销率怎么算？'];
  for(const q of prompts)line($('examples'),'button',q).disabled=busy;
}
async function reply(question,previous,signal){
  const text=MerchantQuestions.guide(question,previous,index);
  if(text)return {text,source:'本地说明'};
  let intent,source='本地解答';
  if($('ai').checked && authorizeChat()){
    try{
      intent=await interpret(question,previous,signal);
      source='DeepSeek 理解 · 本地计算';
    }catch(error){
      if(signal.aborted||error===400)throw error;
      if(error===401||error===403){onLostAccess();throw error}
      source=(error===429?'AI 请求过于频繁':'AI 暂不可用')+' · 已用本地规则';
    }
  }
  if(signal.aborted)throw 0;
  intent??=MerchantQuestions.parse(question,previous);
  const result=MerchantQuestions.calculate(intent,{
    days,index,format,labels,actions,
    compare:(k,d,p)=>compare(k,cleanUpComparisonValue(d,p,[k],index))
  });
  if(result.cite&&intent.operation==='trend'){
    selectMetric(intent.metric);
  }
  return {...result,source,intent};
}
$('ai').onchange=privacy;
$('clear').onclick=resetChat;
$('cancel').onclick=()=>{chat.cancelStream();$('query').focus()};
$('ask').onsubmit=e=>{
  e.preventDefault();
  if(chat.stream)return;
  const draft=$('query').value;
  $('query').value='';
  $('query').focus({preventScroll:true});
  chat.sendMessage(draft,reply);
};
$('examples').onclick=e=>{
  if(e.target.tagName==='BUTTON'&&!chat.stream){
    $('query').value=e.target.textContent;
    $('ask').requestSubmit();
  }
};
window.addEventListener('pagehide',resetChat);
showDemo();
