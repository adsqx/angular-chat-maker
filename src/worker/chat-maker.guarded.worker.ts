import {ChatMakerWorker} from "./chat-maker-worker-core";
import {createPortEmitter} from "./port-emitter";
// Reusable postMessage entry; keeps Angular's existing inbound envelope and adds ordered outbound batches.
const engine=new ChatMakerWorker();
engine.setEmitter(createPortEmitter(packet=>self.postMessage(packet)));
self.onmessage=(ev:MessageEvent)=>{
  const packet=ev.data;
  if(packet&&typeof packet.type==="string")engine.onEvent(packet.type,packet.payload);
};
