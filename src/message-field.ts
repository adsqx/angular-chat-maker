import {isWorkerRow} from './worker-rows';
import {Directive,ElementRef,effect,input,inject,untracked,type OnDestroy} from '@angular/core';
import {FieldRenderer,SafeDomOps,ownValue,pickPath,messageFieldTag} from '@adsq/chat-maker-core/runtime';
import {ChatWorkerService} from './chat-worker.service';

let registration=0;

@Directive({selector:'[messageField]',standalone:true})
export class MessageFieldDirective implements OnDestroy {
  readonly messageField=input.required<unknown>();
  readonly path=input.required<string>();
  readonly complete=input<boolean>();
  private readonly host=inject(ElementRef<HTMLElement>).nativeElement;
  private readonly service=inject(ChatWorkerService,{optional:true});
  private current?:{id:unknown;path:string;role?:string;value?:unknown;done?:boolean};
  private renderer?:FieldRenderer;
  private detach?:()=>void;

  constructor(){
    effect(()=>{
      const msg=this.messageField(),id=ownValue(msg,'id'),path=this.path();
      const override=this.complete(),done=override??!!ownValue(msg,'complete');
      const rawRole=ownValue(msg,'role');
      const role=typeof rawRole==='string'?rawRole:undefined;
      const worker=override===undefined&&isWorkerRow(msg)&&this.service?.isActive()&&typeof id==='string'&&id?this.service:null;
      untracked(()=>{
        if(!this.current||this.current.id!==id||this.current.path!==path||this.current.role!==role){
          this.clear();
          this.current={id,path,role};
        }
        if(!worker){
          if(this.detach){this.clear();this.current={id,path,role};}
          const value=pickPath(msg,path);
          if(this.renderer&&this.current.done===done&&Object.is(this.current.value,value))return;
          this.renderer??=new FieldRenderer(this.host);
          this.renderer.projectValue(value,path,done);
          this.current.done=done;
          this.current.value=value;
          return;
        }
        if(this.detach)return;
        this.renderer?.reset();this.renderer=undefined;
        if(this.host.namespaceURI!=='http://www.w3.org/1999/xhtml'||messageFieldTag(this.host.localName)!==this.host.localName){
          throw new TypeError('MessageField requires a safe HTML container');
        }
        const sink=new SafeDomOps(this.host);
        const key=String(id),slot=String(++registration);
        this.detach=()=>worker.unregisterField(key,path,role,slot);
        worker.registerField(key,path,'markdown',role,slot,patch=>sink.applyPatch(patch));
      });
    });
  }
  private clear(){
    this.detach?.();this.detach=undefined;
    this.current=undefined;this.renderer=undefined;
    if(this.host.firstChild)this.host.replaceChildren();
  }
  ngOnDestroy(){this.detach?.();this.detach=undefined;}
}
