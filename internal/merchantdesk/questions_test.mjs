import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
const read=name=>readFileSync(new URL(name,import.meta.url),'utf8');
const {q,Conversation}=new Function(read('questions.js')+'\n'+read('conversation.js')+'\nreturn {q:MerchantQuestions,Conversation}')();
const days=Array.from({length:8},(_,i)=>({date:'2026-06-'+(10+i),fallback:'',net_cents:100+i%2,refunds:i,net_redemptions:i-5,claimed_users:120,paid_users:78,redeemed_users:30,pay_bps:6500,redeem_bps:2500}));
const context={days,index:7,format:(k,v)=>String(v),labels:{net_cents:'净收款'},actions:{pay_bps:'支付状态',redeem_bps:'券有效期'},compare:()=>''};
test('连续追问保留时间范围和操作，显式问题优先',()=>{
 const trend=q.parse('最近三天净收款怎么样？');
 assert.deepEqual(trend,{metric:'net_cents',operation:'trend',period:'last3'});
 const peak=q.parse('哪天最高？',trend);
 assert.equal(q.guide('其中哪一天最多？',trend),undefined);
 assert.match(q.calculate(peak,context).text,/06\/15、06\/17/);
 assert.deepEqual(q.parse('那退款呢？',peak),{...peak,metric:'refunds'});
 assert.equal(q.parse('昨天有几个人付了钱').metric,'paid_users');
 const pay=q.parse('昨天付款率是多少？');
 assert.deepEqual(pay,{metric:'pay_bps',operation:'lookup',period:'previous'});
 assert.deepEqual(q.parse('跟上周比呢？',pay),{metric:'pay_bps',operation:'compare',period:'week_ago'});
 const advice=q.calculate(q.parse('领券后哪个环节差距更大，建议查什么？'),context);
 assert.match(advice.text,/42.*48.*券有效期/);
});
test('窗口、负数、精度和数据缺口',()=>{
 for(const text of ['昨天付款金额','今天支付几笔','15号净收款','周五核销率','三天前退款笔数'])assert.ok(q.guide(text),text);
 assert.deepEqual(q.parse('昨天一共净收了多少钱？'),{metric:'net_cents',operation:'lookup',period:'previous'});
 for(const question of ['最近八天净收款','过去8日累计退款','截至所选日的八天净核销']){
  assert.match(q.guide(question,null,6),/历史不足八天/);
  assert.equal(q.guide(question,null,7),undefined);
 }
 assert.equal(q.guide('完整八天净收款',null,6),undefined);
 assert.equal(q.parse('哪天净收款最高').period,'window');
 const sum=q.parse('过去三天店里一共净收了多少钱？');
 assert.deepEqual(sum,{metric:'net_cents',operation:'sum',period:'last3'});
 assert.match(q.calculate(sum,context).text,/302/);
 assert.match(q.calculate(q.parse('八天平均净核销'),context).text,/−1.50/);
 assert.match(q.calculate(sum,{...context,index:1}).text,/缺口/);
 const missing=days.with(6,{fallback:'unsealed',date:days[6].date});
 assert.match(q.calculate(sum,{...context,days:missing}).text,/缺口/);
 for(const text of ['过去30天净收款','最近十四天净核销','两周收入','上周合计净收款'])assert.ok(q.guide(text));
 for(const metric of ['pay_bps','paid_users','funnel','unknown'])assert.equal(q.valid({...sum,metric}),false);
 assert.equal(q.valid({...sum,answer:'下单'}),false);
});
test('敏感输入和写操作不可写入会话',()=>{
 assert.ok(q.safe('几个人付款'));
 for(const text of ['哪些人付了款','查张三的订单','付款用户列表','这位顾客支付记录','手机号是多少','电话：1 3 8 0 0 1 3 8 0 0 0','张三的交易明细','abc','发券','订单号','成本为五元','执行删除操作','你'.repeat(121)])assert.equal(q.safe(text),false,text);
});
test('取消、清空、并发与迟到结果',async()=>{
 const chat=new Conversation(()=>{});
 let complete,calls=0;
 const reply=()=>{calls++;return new Promise(resolve=>{complete=resolve})};
 const first=chat.sendMessage('查净收款',reply);
 await chat.sendMessage('查付款率',reply);
 assert.equal(calls,1);
 chat.reset();
 complete({text:'stale',cite:'date',intent:q.parse('净收款')});
 await first;
 assert.deepEqual(chat.messages,[]);
 assert.equal(chat.previous,undefined);
 await chat.sendMessage('手机号码',reply);
 assert.equal(calls,1);
 await chat.sendMessage('合格问题',()=>Promise.reject(400));
 assert.deepEqual(chat.messages,[]);
});
