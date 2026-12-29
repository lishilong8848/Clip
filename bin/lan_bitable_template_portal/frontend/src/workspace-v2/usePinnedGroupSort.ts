import { onBeforeUnmount, watch, type Ref } from 'vue';

// Keep the DOM and the saved order unchanged until drop. A short swipe remains a native scroll.
export function usePinnedGroupSort(pinned:Ref<string[]>,filter:Ref<string>,busy:Ref<boolean>,
                                    save:(order:string[])=>void) {
  let cancel:(()=>void)|undefined;
  onBeforeUnmount(()=>cancel?.());
  watch([pinned,filter,busy],()=>cancel?.(),{flush:'sync'});

  function positions(row:HTMLElement){
    const list=row.parentElement!;
    const rows=Array.from(list.querySelectorAll<HTMLElement>('[data-pin-id]'));
    return {list,rows,from:rows.indexOf(row)};
  }
  function commit(rows:HTMLElement[],from:number,to:number){
    if(from===to||from<0||to<0||to>=rows.length||busy.value)return;
    const ids=rows.map(row=>row.dataset.pinId!);
    const visible=new Set(ids);
    ids.splice(to,0,ids.splice(from,1)[0]);
    let i=0;
    save(pinned.value.map(id=>visible.has(id)?ids[i++]:id));
  }
  function step(event:KeyboardEvent,delta:number){
    const {rows,from}=positions((event.currentTarget as HTMLElement).parentElement!);
    commit(rows,from,from+delta);
  }
  function start(event:PointerEvent|TouchEvent){
    const row=event.currentTarget as HTMLElement;
    const touch='touches' in event;
    if (!row.dataset.pinId||busy.value||(event.target as Element).closest('.pin-group'))return;
    if(touch ? event.touches.length!==1 : event.pointerType==='touch'||event.button!==0||!event.isPrimary)return;
    cancel?.();
    const {list,rows,from}=positions(row);
    if(from<0||rows.length<2)return;
    const point=touch?event.touches[0]:event;
    const origin=point.clientY,scroll=list.scrollTop;
    let y=origin,x=point.clientX,to=from,active=false,frame=0,timer=0;
    const events=new AbortController();
    const options={signal:events.signal};
    const centers=rows.map(item=>{
      const rect=item.getBoundingClientRect();
      return rect.top+rect.height/2;
    });
    const spacing=centers[1]-centers[0];
    function paint(){
      frame=0;
      const rect=list.getBoundingClientRect();
      const edge=Math.min(44,rect.height/4);
      const dy=y<rect.top+edge?-7:y>rect.bottom-edge?7:0;
      const before=list.scrollTop;
      if(dy && x>=rect.left && x<=rect.right){
        const bottom=centers[centers.length-1]+scroll+spacing/2-rect.bottom;
        list.scrollTop=Math.max(0,Math.min(Math.max(0,bottom),before+dy));
      }
      const shift=Math.max(-from*spacing,Math.min((rows.length-1-from)*spacing,y-origin+list.scrollTop-scroll));
      const next=from+Math.round(shift/spacing);
      if(next!==to){
        to=next;
        rows.forEach((item,i)=>{
          if(item===row)return;
          const offset=i>=to&&i<from?spacing:i>from&&i<=to?-spacing:0;
          item.style.transform=offset?'translateY('+offset+'px)':'';
        });
      }
      row.style.transform='translateY('+shift+'px)';
      if(before!==list.scrollTop)frame=requestAnimationFrame(paint);
    }
    function activate(){
      active=true;
      list.classList.add('sorting');
      row.classList.add('dragging');
      paint();
    }
    function stop(){
      events.abort();
      clearTimeout(timer);
      cancelAnimationFrame(frame);
      cancel=undefined;
      if(!active)return;
      list.classList.remove('sorting');
      row.classList.remove('dragging');
      rows.forEach(item=>item.style.removeProperty('transform'));
    }
    function move(e:PointerEvent|TouchEvent){
      if('touches' in e && e.touches.length!==1){stop();return}
      const p='touches' in e?e.touches[0]:e;
      x=p.clientX;y=p.clientY;
      if(!active){
        if(Math.hypot(x-point.clientX,y-origin)<(touch?8:4))return;
        if(touch){stop();return}
        activate();
      }
      if(e.cancelable)e.preventDefault();
      if(!frame)frame=requestAnimationFrame(paint);
    }
    function drop(e:PointerEvent|TouchEvent){
      if(!active){stop();return}
      if(e.cancelable)e.preventDefault();
      const p='changedTouches' in e?e.changedTouches[0]:e;
      x=p.clientX;y=p.clientY;
      cancelAnimationFrame(frame);
      paint();
      const {top,bottom,left,right}=list.getBoundingClientRect();
      stop();
      // Mouse release on the original row must not open its conversation.
      const block=(click:MouseEvent)=>{click.preventDefault();click.stopPropagation()};
      list.addEventListener('click',block,true);
      setTimeout(()=>list.removeEventListener('click',block,true),0);
      if(x>=left&&x<=right&&y>=top&&y<=bottom)commit(rows,from,to);
    }
    cancel=stop;
    window.addEventListener('blur',stop,options);
    window.addEventListener('keydown',e=>{if(e.key==='Escape')stop()},options);
    document.addEventListener('visibilitychange',stop,options);
    if(touch){
      timer=window.setTimeout(activate,350);
      window.addEventListener('touchstart',e=>{if(e.touches.length>1)stop()},options);
      window.addEventListener('touchmove',move,{...options,passive:false});
      window.addEventListener('touchend',drop,{...options,passive:false});
      window.addEventListener('touchcancel',stop,options);
    }else{
      window.addEventListener('pointermove',e=>{if(e.pointerId===event.pointerId)move(e)},options);
      window.addEventListener('pointerup',e=>{if(e.pointerId===event.pointerId)drop(e)},options);
      window.addEventListener('pointercancel',stop,options);
    }
  }
  return {start,step};
}
