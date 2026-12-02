import type { SourceId } from '../workspace-v2/workbench/sources';

type Row = Record<string,any>;
type ReviewChange = {sources:SourceId[];scopes:string[];key?:string};
function toolSources(kind:string):SourceId[] {
  if(kind==='self')return ['tool_management'];
  if(kind==='external')return ['tool_external'];
  return ['tool_management','tool_external'];
}

export function reviewReceipt(path:string, method:string, data:Row, body:Row):ReviewChange|undefined {
  if(method!=='POST')return;
  if(path==='/api/signatures/management/submit' && data.status==='completed' && data.saved_at
    && data.request_id && data.request_id===body.request_id){
    return {sources:['signatures'],scopes:[],key:'signature-request:'+data.request_id};
  }
  if((path==='/api/signatures/save' || path==='/api/signatures/external/save') && data.has_signature===true
    && data.record_id && data.record_id===body.record_id && data.signature_version){
    return {sources:['signatures'],scopes:[],key:'signature:'+data.record_id+':'+data.signature_version};
  }
  const account=/^\/api\/auth\/permission-requests\/(?:(bulk)-(approve|reject)|([^/]+)\/(approve|reject))$/.exec(path);
  if(account){
    const status=(account[2]||account[4])==='approve'?'approved':'rejected';
    const rows:Row[]=account[1] && Array.isArray(data.items)?data.items:[data.request];
    const changed=rows.filter(row=>row?.status===status && typeof row.request_id==='string' &&
      (account[1]?Array.isArray(body.request_ids)&&body.request_ids.includes(row.request_id):encodeURIComponent(row.request_id)===account[3]));
    if(!changed.length)return;
    return {sources:['accounts'],scopes:[...new Set<string>(changed.flatMap(r=>r.requested_scopes||[]))],
      key:'permission:'+status+':'+JSON.stringify(changed.map(r=>[r.request_id,r.reviewed_at]))};
  }

  const workspace=/^\/api\/tool-self-check\/workspace\/([^/]+)\/(review|manage)$/.exec(path);
  if(workspace && encodeURIComponent(data.id)===workspace[1] && Array.isArray(data.items)){
    const review=workspace[2]==='review';
    const targets:Row[]=review && Array.isArray(body.items)?body.items:[body];
    const expected=review ? ({approve:'approved',reject:'rejected'} as Row)[body.action]
      : ({withdraw:'withdrawn',release:'cancelled'} as Row)[body.action];
    if(typeof expected!=='string')return;
    const changed=data.items.filter((row:Row)=>row && targets.some(target=>target?.asset_id===row.id &&
      Number.isInteger(target.revision) && row.order_revision>target.revision) &&
      (expected==='cancelled'?row.order_status===expected:row.review_status===expected));
    if(!changed.length)return;
    return {sources:toolSources(data.kind),scopes:changed.map((row:Row)=>row.asset?.scope||row.scope).filter(Boolean),
      key:'tool-session:'+data.id+':'+JSON.stringify(changed.map((r:Row)=>[r.id,r.order_revision]))};
  }
  const order=/^\/api\/tool-self-check\/orders\/([^/]+)\/(review-approve|review-reject|approve|reject)$/.exec(path);
  if(!order || !data.id || encodeURIComponent(data.id)!==order[1])return;
  if(order[2].startsWith('review-')){
    if(!Number.isInteger(body.revision) || !(data.revision>body.revision))return;
    if(order[2]==='review-reject' ? data.status!=='pending' || !data.review_note || data.review_note!==body.reason?.trim()
      : data.status!=='submitted')return;
    return {sources:toolSources(data.kind),scopes:[data.scope],key:'tool-review:'+data.id+':'+data.revision};
  }
  const votes=Array.isArray(data.scrap_approvals)?data.scrap_approvals:[];
  if(!votes.some((v:Row)=>v?.decision===order[2] && v.at))return;
  return {sources:toolSources(data.kind),scopes:[data.scope],
    key:'tool-vote:'+data.id+':'+JSON.stringify(votes.map((v:Row)=>[v.decision,v.at]))};
}
