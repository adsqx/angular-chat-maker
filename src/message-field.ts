import {isWorkerRow} from './worker-rows';
import {Directive,ElementRef,effect,input,inject,untracked,type OnDestroy} from '@angular/core';
import {FieldRenderer,SafeDomOps} from '@adsq/chat-maker-core/runtime';
import {ChatWorkerService} from './chat-worker.service';

let registration=0;

@Directive({selector:'[messageField]',standalone:true})
export class MessageFieldDirective implements OnDestroy {
  readonly messageField=input.required<Record<string,unknown>>();
  readonly path=input.required<string>();
  readonly complete=input<boolean>();
  private readonly host=inject(ElementRef<HTMLElement>).nativeElement;
  private readonly service=inject(ChatWorkerService,{optional:true});
  private current?:{id:unknown;path:string;role?:string};
  private renderer?:FieldRenderer;
  private detach?:()=>void;

  constructor(){
    effect(()=>{
      const msg=this.messageField(),id=msg?.id,path=this.path(),done=this.complete()??!!msg?.complete;
      const role=typeof msg?.role==='string'?msg.role:undefined;
      const worker=this.service?.isActive()&&isWorkerRow(msg)&&typeof id==='string'&&id?this.service:null;
      untracked(()=>{
        if(!this.current||this.current.id!==id||this.current.path!==path||this.current.role!==role){
          this.clear();
          this.current={id,path,role};
        }
        if(!worker){
          if(this.detach){this.clear();this.current={id,path,role};}
          this.renderer??=new FieldRenderer(this.host);
          this.renderer.project(msg,path,done);
          return;
        }
        if(this.detach)return;
        this.renderer?.reset();this.renderer=undefined;
        const sink=new SafeDomOps(this.host);
        const key=String(id),slot=String(++registration);
        const sub=worker.fieldDeltas$.subscribe(evt=>{
          if(evt.id!==id||evt.path!==path||evt.slot!==slot||evt.role!==role)return;
          sink.applyPatch(evt);
        });
        this.detach=()=>{sub.unsubscribe();worker.unregisterField(key,path,role,slot);};
        worker.registerField(key,path,'markdown',role,slot);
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
