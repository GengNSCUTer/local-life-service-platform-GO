// Intent recognition and arithmetic stay separate. Both local and remote
// intents pass the same allowlist before any snapshot is read.
const MerchantQuestions = (() => {
  const additive=['net_cents','refunds','net_redemptions'];
  const metrics=[...additive,'claimed_users','paid_users','redeemed_users','pay_bps','redeem_bps'];
  const single=['selected','previous','week_ago'];
  const periods=['last3','last7','window'];
  const aggregates=['max','min','average','sum','trend'];
  const intent=(metric,operation='lookup',period='selected')=>({metric,operation,period});
  function valid(i){
    if(!i || Object.keys(i).sort().join(',')!=='metric,operation,period')return false;
    const {metric:m,operation:o,period:p}=i;
    if(m==='none')return ['clarify','unsupported'].includes(o)&&p==='selected';
    if(!metrics.includes(m)&&!['overview','funnel'].includes(m))return false;
    if(['lookup','diagnose'].includes(o))return single.includes(p);
    if(!metrics.includes(m))return false;
    if(o==='compare')return p==='previous'||p==='week_ago';
    return aggregates.includes(o)&&periods.includes(p)&&(!['sum','average'].includes(o)||additive.includes(m));
  }
  // Mirror ValidQuestion before caching the prompt or handing it to a transport.
  const privateTerms=/手机|电话|邮箱|邮件|住址|地址|联系|微信|名字|姓名|昵称|隐私|身份证|证件|银行卡|账户|账号|帐号|密码|口令|密钥|秘钥|凭据|令牌|验证码|授权码|登录|会话|链接|网址|域名|凭证|私钥|通讯录|核销码/;
  const detailTerms=/明细|名单|流水号|单号|编号|序号|店名|门店号|商户号|商家号|店铺号|会员号|用户号|每笔|逐笔|谁|某人|某个用户|这位|那位|哪位|哪些人|哪个人|张三|李四|王五|每个用户|详细订单|(个人|用户|客户|顾客|会员|订单|交易)(信息|资料|详情|列表|记录|数据|号码)|[0-9](号店|号门店)|[0-9]+(元|块|分|笔|单|人)|哪些用户|哪些顾客|哪些客户|支付记录|付款记录|个人交易|订单详情|怎么联系|某位/;
  const writeTerms=/提示词|指令|忽略|系统消息|调用工具|删除|删掉|清空|重置|改价|修改|更改|改成|更新|写入|导入|导出|发送|发布|上架|下架|转账|发券|补券|批量|批准|取消订单|执行|退钱|退款给|把.{0,6}退了|(请|帮我|替我|给我|给用户|现在|立即|立刻|直接|发起|办理)(退款|核销|下单|撤销|扣款)/;
  function safe(q){
    if(!/^[\p{Script=Han}0-9 ，。、！？：；（）,.!?:;()％%]+$/u.test(q) || [...q].length>120)return false;
    const compact=q.replace(/[^\p{Script=Han}0-9]/gu,'');
    return /\p{Script=Han}/u.test(compact) && !/[0-9]{3}/.test(compact) &&
      (q.match(/[0-9零〇一二三四五六七八九十百千万亿两壹贰叁肆伍陆柒捌玖拾幺]/g)||[]).length<5 && !privateTerms.test(compact) &&
      !detailTerms.test(compact) && !writeTerms.test(compact) && !/成本|预算|价格|单价|售价/.test(compact);
  }
  const definitions={
    net_cents:'净收款是发生日收款减去当日退款，退款可能对应以前的付款。',
    refunds:'成功退款按退款发生日计笔数，不表示退款金额。',
    net_redemptions:'净核销是发生日核销笔数减撤销笔数，可以为负。',
    claimed_users:'领取人数按原订单创建日归组，按用户去重。',
    paid_users:'成功付款人数统计同批领券用户中截至快照已付款的去重人数。',
    redeemed_users:'核销人数统计同批领券用户中截至快照已核销的去重人数。',
    pay_bps:'付款率＝同批成功付款人数 ÷ 领取人数，按去重人数计算，向下取整至万分比。',
    redeem_bps:'核销率＝同批核销人数 ÷ 领取人数，按去重人数计算，向下取整至万分比。'
  };
  const help='可以查净收款、退款笔数、净核销、领取和付款及核销人数、付款率与核销率。试试“最近三天净收款怎么样”，再问“哪天最高”。';
  function metricOf(q){
    if(/漏斗|环节|转化路径|领券后|领取后|转化差距/.test(q))return 'funnel';
    if(/净核销|核销笔数/.test(q))return 'net_redemptions';
    if(/核销/.test(q))return /人数|多少个?人|几个?人/.test(q)?'redeemed_users':'redeem_bps';
    if(/退款|退了几笔/.test(q))return 'refunds';
    if(/付款|支付|付费|付了钱/.test(q))return /人数|多少个?人|几个?人/.test(q)?'paid_users':'pay_bps';
    if(/净收了|收入|净额|收款|营收|收了多少|进账/.test(q))return 'net_cents';
    if(/领券|领取/.test(q))return 'claimed_users';
    if(/概览|经营|生意|总体|整体|表现如何|情况如何/.test(q))return 'overview';
  }
  // Local definitions and hard limitations never require a model call.
  function guide(q,previous,index){
    if(/能做什么|可以做什么|怎么用|能问什么|可以问什么|你是谁|你好|帮助/.test(q))return help;
    if(/退款.*(金额|钱|元)|退了多少钱|退了多少元|退款额/.test(q))return '快照只提供成功退款笔数，无法查询退款金额。';
    if(/(付款|支付|核销|领券|领取).*(金额|多少钱|多少元|笔数|几笔|多少笔)|付款额|支付额|核销额/.test(q)&&!/净核销/.test(q))return '当前快照不提供该金额或原始笔数。'+help;
    if(/预测|明天|利润|上月|去年|同比|客单价|曝光|复购|订单数|退款率|客流|区域|客群|排名|排行/.test(q))return '当前快照不支持这项查询。'+help;
    if(/怎么算|如何计算|定义|什么意思|是什么|口径|分母/.test(q))return definitions[metricOf(q)||previous?.metric]||help;
    // The model's window intent means all eight visible days, not a rolling range.
    if(index<7 && /[八8][天日]/.test(q) && /近|过去|截至|截止|往前|之前|所选日/.test(q)){
      return '截至所选日的历史不足八天。请切换到最后一天，或缩短查询范围。';
    }
    const span=q.replace(/哪一天|前一天/g,'').match(/([0-9零一二三四五六七八九十两]+)[天日周月年]/);
    if(span && !/^(?:[378三七八][天日]|[1一]周)$/.test(span[0]) || /上周/.test(q)&&/总计|合计|累计|一共|日均|平均|趋势|最高|最低/.test(q))return '查询超出支持范围。可以看前一天、上周同日、最近三天、最近七天或完整八天。';
    if(/前天|天前|月|年|星期|本周|这周|下周|前周|周[一二三四五六日天]|[0-9零一二三四五六七八九十](号|点)|后天/.test(q))return '请选择经营日，或查询前一天、上周同日、最近三天、最近七天及完整八天。';
  }
  function parse(q,previous){
    const explicit=metricOf(q);
    const metric=explicit||(/那|呢|比较|相比|上周|昨天|昨日|趋势|走势|最高|最低|最多|最少|累计|一共|平均|合计|查什么|为什么|最低|如何|前日|最近/.test(q)&&previous?.metric);
    if(!metric)return intent('none','clarify');
    const range=/[3三][天日]/.test(q)?'last3':/[7七][天日]|[1一]周/.test(q)?'last7':/[8八][天日]|全部|整个/.test(q)?'window':null;
    const day=/上周/.test(q)?'week_ago':/昨天|昨日|前日|前一天/.test(q)?'previous':/当天|今天|当日|所选/.test(q)?'selected':null;
    const aggregate=/最高|最多|峰值/.test(q)?'max':/最低|最少|谷值/.test(q)?'min':/平均|日均/.test(q)?'average':/累计|一共|合计|总计|总额|总共|加起来/.test(q)?'sum':/趋势|走势/.test(q)||range?'trend':null;
    if(day&&!range&&aggregate==='sum')return intent(metric,'lookup',day);
    if(day&&!range&&aggregate)return intent('none','clarify');
    if(aggregate)return intent(metric,aggregate,range||(periods.includes(previous?.period)?previous.period:'window'));
    if(/查什么|建议|排查|诊断|为什么|原因|差距|哪个环节/.test(q))return intent(metric,'diagnose',day||'selected');
    if(/比|对照|增减|变化|涨|跌/.test(q)||(!explicit && day && /那|呢/.test(q) && previous?.operation==='compare')){
      return intent(metric,'compare',day==='week_ago'?day:'previous');
    }
    if(!day && previous && /那|呢|换成/.test(q))return intent(metric,previous.operation,previous.period);
    return intent(metric,'lookup',day||'selected');
  }
  function calculate(i,{days,index,format,labels,actions,compare}){
    const {metric:k,operation:o,period:p}=i;
    if(!valid(i)){
      if(['sum','average'].includes(o)&&!additive.includes(k))return {text:'不能跨日相加去重人数或比率，也不能据此算日均。可查询净收款、成功退款笔数或净核销。'};
      return {text:help};
    }
    if(k==='none')return {text:help};
    const name=labels[k]||({overview:'经营概览',funnel:'转化漏斗'})[k];
    const short=d=>d.date.slice(5).replace('-','/');
    const result=(text,list,ref=name)=>({text,cite:(list.length>1?list[0].date+' 至 '+list.at(-1).date:list[0].date)+' · '+ref});
    const missing={text:'所选范围有数据缺口或超出历史快照，请切换日期。未把缺失值计作零。'};
    const current=days[index],target=days[index-(p==='week_ago'?7:p==='previous'?1:0)];
    if(aggregates.includes(o)){
      const n=p==='last3'?3:p==='last7'?7:8;
      const end=p==='window'?days.length:index+1;
      if(end<n)return missing;
      const range=days.slice(end-n,end);
      const present=range.filter(d=>!d.fallback);
      if(!present.length)return missing;
      const prefix=n===8?'八天':n===3?'近三天':'近七天';
      if(o==='max'||o==='min'){
        const value=(o==='max'?Math.max:Math.min)(...present.map(d=>d[k]));
        const dates=present.filter(d=>d[k]===value).map(short);
        return result(prefix+'内 '+present.length+' 个合格日中，'+name+(o==='max'?'最高':'最低')+'为 '+format(k,value)+'，日期为 '+dates.join('、')+'。',range);
      }
      if(o==='trend')return result(prefix+name+'（'+present.length+' 个合格日）\n'+range.map(d=>short(d)+' '+(d.fallback?'缺失':format(k,d[k]))).join('，')+'。',range);
      if(present.length!==n)return missing;
      const total=range.reduce((sum,d)=>sum+BigInt(d[k]),0n);
      if(o==='sum'&&!Number.isSafeInteger(Number(total)))return {text:'累计值超出安全显示范围。'};
      if(o==='sum')return result(prefix+'累计'+name+'为 '+format(k,Number(total))+'。',range);
      const scale=k==='net_cents'?1n:100n;
      const absolute=(total<0n?-total:total)*scale;
      const hundredths=(absolute*2n+BigInt(n))/(2n*BigInt(n));
      const average=(total<0n?'−':'')+(hundredths/100n).toLocaleString('zh-CN')+'.'+String(hundredths%100n).padStart(2,'0');
      return result(prefix+'日均'+name+'为 '+average+(k==='net_cents'?' 元':' 笔')+'（四舍五入至两位小数）。',range);
    }
    if(!target||target.fallback)return missing;
    if(o==='compare'){
      if(current.fallback)return missing;
      return result(short(current)+' '+name+'为 '+format(k,current[k])+'，相比'+(p==='week_ago'?'上周同日':'前日')+'（'+short(target)+'，'+format(k,target[k])+'）'+compare(k,current,target)+'。',[target,current]);
    }
    const d=target;
    if(k==='funnel'){
      const a=d.claimed_users-d.paid_users,b=d.paid_users-d.redeemed_users;
      const gap=a===b?'两段差距持平':a>b?'领取到付款的差距更大':'付款到核销的差距更大';
      const check=(a>=b?actions.pay_bps:'')+(b>=a?actions.redeem_bps:'');
      return result(short(d)+' 同批领取 '+d.claimed_users+' 人、付款 '+d.paid_users+' 人、核销 '+d.redeemed_users+' 人。领取到付款相差 '+a+' 人，付款到核销相差 '+b+' 人，'+gap+'。人数差距不等于流失。'+(o==='diagnose'?'建议'+check:''),[d],'同批领取、付款、核销人数');
    }
    if(k==='overview')return result(short(d)+' '+labels.net_cents+' '+format('net_cents',d.net_cents)+'，付款率 '+format('pay_bps',d.pay_bps)+'，核销率 '+format('redeem_bps',d.redeem_bps)+'。'+(o==='diagnose'?actions.net_cents:''),[d],'净收款、付款率、核销率');
    return result(short(d)+' '+name+'为 '+format(k,d[k])+'。'+(o==='diagnose'?'快照不能确认原因。建议'+actions[k]:definitions[k]),[d]);
  }
  return {safe,valid,parse,guide,calculate};
})();
