// Online pages only. Never send the history, shop snapshot or cost inputs.
authorizeChat=credentials;
interpret=async function(question,previous,signal){
  const auth=credentials();
  if(!auth)throw 401;
  const response=await fetch(auth.path,{
    method:'POST',signal:AbortSignal.any([signal,AbortSignal.timeout(10000)]),
    credentials:'omit',redirect:'error',mode:'same-origin',cache:'no-store',
    headers:{Authorization:'Bearer '+auth.token,'Content-Type':'application/json'},
    body:JSON.stringify({question,previous})
  });
  if(!response.ok)throw response.status;
  const {success,data}=await response.json();
  if(success!==true || !MerchantQuestions.valid(data))throw 502;
  return data;
};
onLostAccess=lostAccess;
resetChat();
