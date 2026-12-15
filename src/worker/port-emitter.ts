export type Outgoing={event:string;data?:any};
/** Ordered postMessage batching. First text and completion bypass the delay; stop/reset are barriers. */
export function createPortEmitter(post:(packet:Outgoing)=>void,delayMs=8,max=96){
  let queue:Outgoing[]=[];
  let timer:ReturnType<typeof setTimeout>|undefined;
  let first=true;
  const flush=()=>{
    clearTimeout(timer);timer=undefined;
    if(queue.length){const send=queue;queue=[];post({event:"batch",data:send});}
  };
  return (event:string,data?:any)=>{
    const payload={event,data};
    if(event==="stream_started"){flush();first=true;post(payload);return;}
    if(event==="field_delta"&&!data?.reset&&!data?.complete){
      if(first){first=false;flush();post(payload);return;}
      queue.push(payload);
      if(queue.length>=max)flush();else timer??=setTimeout(flush,delayMs);
      return;
    }
    flush();post(payload);
  };
}
