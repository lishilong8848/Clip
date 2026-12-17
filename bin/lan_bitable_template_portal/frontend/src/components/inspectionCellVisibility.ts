// A template/catalogue placeholder is not itself an enabled point configuration.
type Point = {id:string;point_id?:string;configured_point_id?:string;enabled?:boolean|null;template?:string;sheet?:string;round_cells?:Record<string,string>;mapping_issue?:string;shared_plate_cell?:string};
type Parameter = {id:string;point?:string;section?:number;read_only?:boolean;configured_target?:{template:string;sheet:string;round_cells:Record<string,string>}};
type Device = {id:string;points?:Point[];sections?:{location?:string;form?:string}[];parameters?:Parameter[]};
type Reading = {template:string;sheet:string;cell:string;device?:string;kind?:string;point_id?:string;parameter?:string;location?:string;form?:string;members?:Reading[]};
export type InspectionVisibilityActive = {duty:{shift:string};round:number;sheet_positions?:[string,string,string[],string[]][];batch?:{devices?:Device[];form_devices?:Device[]};reviews?:Record<string,{values?:Record<string,string>;inherited_states?:Record<string,unknown>}>;manual_sheet_cells?:{template:string;sheet:string;cell:string}[]|null;manual_sheet_cells_legacy?:boolean};

export const inspectionPosition=(template:string,sheet:string,cell:string)=>JSON.stringify([template,sheet.trim(),cell]);

export function configuredInspectionPositions(active:InspectionVisibilityActive|undefined):Set<string>{
  const result=new Set<string>();if(!active)return result;
  const slot=active.duty.shift+active.round;
  for(const [template,sheet,cells] of active.sheet_positions||[]){
    for(const cell of cells)result.add(inspectionPosition(template,sheet,cell));
  }
  // Form placeholders are visible as configured only after an explicit point binding.
  const collected=active.batch?.devices||[];
  const forms=active.batch?.form_devices||[];
  for(const [device,formOnly] of [...collected.map(d=>[d,false] as const),...forms.map(d=>[d,true] as const)]){
    const parameters=device.parameters||[];
    for(const parameter of parameters){
      const target=parameter.configured_target;
      const address=target?.round_cells[slot];
      if(target&&address&&!parameter.read_only)result.add(inspectionPosition(target.template,target.sheet,address));
    }
    for(const point of device.points||[]){
      if(formOnly&&!point.configured_point_id)continue;
      const address=point.round_cells?.[slot];
      if(point.enabled!==true||point.mapping_issue||!point.template||!point.sheet||!address)continue;
      if(!parameters.some(parameter=>parameter.point===point.id&&!parameter.read_only))continue;
      result.add(inspectionPosition(point.template,point.sheet,address));
      if(point.shared_plate_cell)result.add(inspectionPosition(point.template,point.sheet,point.shared_plate_cell));
    }
  }
  return result;
}

export function manuallyFilledInspectionPositions(active:InspectionVisibilityActive|undefined,readings:Reading[]):Set<string>{
  const result=new Set<string>();if(!active)return result;
  for(const [template,sheet,,cells] of active.sheet_positions||[]){
    for(const cell of cells)result.add(inspectionPosition(template,sheet,cell));
  }
  for(const cell of active.manual_sheet_cells||[])result.add(inspectionPosition(cell.template,cell.sheet,cell.cell));
  const legacy=!Array.isArray(active.manual_sheet_cells)||active.manual_sheet_cells_legacy;
  const devices=new Map([...(active.batch?.devices||[]),...(active.batch?.form_devices||[])].map(device=>[device.id,device]));
  for(const reading of readings){
    const members=reading.kind==='paired'?reading.members||[]:[reading];
    for(const member of members){
      const device=devices.get(member.device||''),review=active.reviews?.[member.device||''];
      const values=legacy?review?.values:review?.inherited_states;
      if(!device||!values)continue;
      let ids:string[]=[];
      if(member.kind==='point'){
        const points=(device.points||[]).filter(point=>point.point_id===member.point_id);
        if(points.length===1)ids=(device.parameters||[]).filter(parameter=>parameter.point===points[0].id).map(parameter=>parameter.id);
      }else if(member.kind==='section'){
        const sections=(device.sections||[]).map((section,index)=>({section,index})).filter(({section})=>section.location===member.location&&section.form===member.form);
        if(sections.length===1)ids=(device.parameters||[]).filter(parameter=>parameter.section===sections[0].index&&parameter.id===`s:${sections[0].index}:${member.parameter}`).map(parameter=>parameter.id);
      }
      if(ids.some(id=>Object.prototype.hasOwnProperty.call(values,id))){result.add(inspectionPosition(reading.template,reading.sheet,reading.cell));break;}
    }
  }
  return result;
}
