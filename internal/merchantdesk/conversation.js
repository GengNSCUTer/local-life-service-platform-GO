// Adapted from Rill (Apache 2.0, see licences/rill.txt), commit
// 8e8751bd73d945f36e0aae5d77a39f7359706eac, web-common/src/features/chat/core/
// conversation.ts and messages/block-transform.ts.
// JS port: replace Svelte/TanStack caches with a bounded in-memory list, keep
// optimistic insert/rollback and block grouping, use one cancellable request
// instead of streamed tool events. A stale request cannot complete a new turn.
function transformToBlocks(messages,isStreaming){
  const blocks=[];
  const uniqueMessages=new Map(messages.map(m=>[m.id,m]));
  let turn=[];
  function flush(){
    if(turn.length)blocks.push({type:'turn',messages:turn});
    turn=[];
  }
  for(const msg of uniqueMessages.values()){
    if(msg.role==='user')flush();
    turn.push(msg);
  }
  flush();
  if(isStreaming)blocks.push({type:'working',id:'working-indicator'});
  return blocks;
}
class Conversation {
  constructor(render){
    this.render=render;
    this.messages=[];
    this.sequence=0;
  }
  draw(error=''){
    this.render(transformToBlocks(this.messages,!!this.stream),!!this.stream,error);
  }
  addOptimisticUserMessage(prompt){
    const message={id:++this.sequence,role:'user',text:prompt};
    this.messages.push(message);
    return message;
  }
  removeMessageFromCache(id){
    this.messages=this.messages.filter(m=>m.id!==id);
  }
  cancelStream(){
    if(!this.stream)return;
    this.stream.controller.abort();
    this.removeMessageFromCache(this.stream.message.id);
    this.stream=null;
    this.draw('已取消本次提问。');
  }
  reset(){
    this.cancelStream();
    this.messages=[];
    this.previous=undefined;
    this.draw();
  }
  async sendMessage(draft,reply){
    if(this.stream)return;
    const prompt=draft.trim();
    if(!MerchantQuestions.safe(prompt)){
      this.draw('请用简短中文询问汇总指标，勿输入个人信息、交易明细、成本或操作指令。未记录本次问题。');
      return;
    }
    const message=this.addOptimisticUserMessage(prompt);
    const stream={message,controller:new AbortController()};
    this.stream=stream;
    this.draw();
    try{
      const answer=await reply(prompt,this.previous,stream.controller.signal);
      if(this.stream!==stream)return;
      if(answer.intent && answer.cite)this.previous=answer.intent;
      this.messages.push({...answer,id:++this.sequence,role:'assistant'});
      this.messages=this.messages.slice(-40);
      this.stream=null;
      this.draw();
    }catch(error){
      if(this.stream!==stream)return;
      this.removeMessageFromCache(message.id);
      this.stream=null;
      this.draw(error===400?'问题未通过安全检查，未加入记录。':'本次提问失败，请重试。');
    }
  }
}
