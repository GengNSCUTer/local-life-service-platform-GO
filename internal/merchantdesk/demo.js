// Consume the one-time URL fragment in memory; it is never sent in the URL.
let demoKey=location.hash.match(/^#session=([A-Za-z0-9_-]{43})$/)?.[1];
history.replaceState(null,'',location.pathname);
if(!['localhost','127.0.0.1','[::1]'].includes(location.hostname))demoKey=undefined;
$('mode').textContent='本机演示';
function credentials(){
  return demoKey?{token:demoKey,path:'/question'}:null;
}
function lostAccess(){
  demoKey=undefined;
  resetChat();
  $('chatStatus').textContent='本机会话已失效。可以继续本地问答，或使用终端的新链接。';
}
window.addEventListener('pagehide',()=>{demoKey=undefined;resetChat()});
