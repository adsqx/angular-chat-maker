import {Directive,ElementRef,effect,input,inject,untracked,type OnDestroy} from '@angular/core';
import {FieldRenderer,pickPath,SafeDomOps} from '@adsq/chat-maker-core/runtime';
import {ChatWorkerService} from './chat-worker.service';

/** Retain the original projected-template inputs. Never evaluate provider HTML. */
@Directive({selector:'[messageField]',standalone:true})
export class MessageFieldDirective implements OnDestroy {
  readonly messageField=input.required<Record<string,unknown>>();
  readonly path=input.required<string>();
  readonly complete=input(false);
  private readonly host=inject(ElementRef<HTMLElement>).nativeElement;
  private readonly service=inject(ChatWorkerService,{optional:true});
  private current?:{id:unknown;path:string};
  private renderer?:FieldRenderer;
  private detach?:()=>void;

  constructor(){
    effect(()=>{
      const msg=this.messageField(),id=msg?.id,path=this.path(),done=this.complete();
      const worker=this.service?.isActive()&&typeof id==='string'&&id?this.service:null;
      untracked(()=>{
        if(!this.current||this.current.id!==id||this.current.path!==path){
          this.clear();
          this.current={id,path};
        }
        if(!worker||(!this.detach&&done)){
          if(this.detach)this.clear();
          this.renderer??=new FieldRenderer(this.host);
          this.renderer.update(pickPath(msg,path),done);
          return;
        }
        if(this.detach)return;
        this.renderer?.reset();this.renderer=undefined;
        const sink=new SafeDomOps(this.host);
        const key=String(id);
        const sub=worker.fieldDeltas$.subscribe(evt=>{
          if(evt.id!==id||evt.path!==path)return;
          if(evt.reset)sink.reset();
          if(evt.ops?.length)sink.applyOps(evt.ops);
          if(evt.complete)sink.finish();
        });
        this.detach=()=>{sub.unsubscribe();worker.unregisterField(key,path);};
        worker.registerField(key,path);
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
