import type { Dict } from "./api/client";

const MOP_BUILDINGS = ['A', 'B', 'C', 'D', 'E', 'H', '110'];

export const isMopBuilding = (scope: string) => MOP_BUILDINGS.includes(scope);
export function mopBuildingOptions(options:{value:string;label:string}[]){
  const all=options.some(option=>option.value==='ALL');
  return MOP_BUILDINGS.flatMap(value=>{
    const option=options.find(item=>item.value===value);
    return option?[option]:all?[{value,label:value==='110'?'110站':value+'楼'}]:[];
  });
}

export function mopMonthOptions(now = new Date()): Array<{ value: string; label: string }> {
  const parts = new Intl.DateTimeFormat('en-US', { timeZone: 'Asia/Shanghai', year: 'numeric', month: 'numeric' }).formatToParts(now);
  const year = Number(parts.find(part => part.type === 'year')?.value);
  const month = Number(parts.find(part => part.type === 'month')?.value);
  return [0, 1].map(offset => {
    const date = new Date(Date.UTC(year, month - 1 - offset, 1));
    const value = `${date.getUTCFullYear()}-${String(date.getUTCMonth() + 1).padStart(2, '0')}`;
    return { value, label: `${offset ? '上月' : '本月'} · ${value}` };
  });
}

export function normalizeMopMonth(value: unknown): string {
  const options = mopMonthOptions();
  return options.find(option => option.value === value)?.value || options[0].value;
}

export function normalizeMopScope(value: string | null | undefined, fallback = "ALL"): string {
  const text = String(value || "").trim().toUpperCase();
  if (!text) return fallback;
  if (["ALL", "CAMPUS", "110"].includes(text)) return text;
  const match = text.match(/[ABCDEH]/);
  return match ? match[0] : fallback;
}

export function compactSearchText(value: unknown): string {
  return String(value || "").replace(/\s+/g, "").toLowerCase();
}

function fieldValueText(value: unknown): string {
  if (Array.isArray(value)) return value.map((item) => fieldValueText(item)).filter(Boolean).join(" ");
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    for (const key of ["text", "name", "value", "display_value", "field_value"]) {
      const text = fieldValueText(record[key]);
      if (text) return text;
    }
    return Object.values(record).map((item) => fieldValueText(item)).filter(Boolean).join(" ");
  }
  return String(value || "").trim();
}

export function normalizeMopSpecialtyText(value: unknown): string {
  const text = compactSearchText(fieldValueText(value))
    .replace(/专业|类别|所属/g, "");
  for (const name of ["电气", "暖通", "消防", "弱电"]) {
    if (text.includes(name)) return name;
  }
  return text;
}

export function mopSpecialtyText(item: Dict | null | undefined): string {
  const fields = item?.fields && typeof item.fields === "object" ? item.fields as Dict : {};
  return fieldValueText(
    item?.specialty
    || item?.专业
    || item?.专业类别
    || item?.所属专业
    || fields["专业"]
    || fields["专业类别"]
    || fields["所属专业"]
    || fields["机楼/专业"]
    || "",
  );
}

export function mopCandidateMatchesSpecialty(mop: Dict, specialty: unknown): boolean {
  const target = normalizeMopSpecialtyText(specialty);
  if (!target) return true;
  const direct = normalizeMopSpecialtyText(mopSpecialtyText(mop));
  if (direct) return direct === target || direct.includes(target) || target.includes(direct);
  const fields = mop?.fields && typeof mop.fields === "object" ? Object.values(mop.fields as Dict) : [];
  const haystack = normalizeMopSpecialtyText([
    mop?.title,
    mop?.file_no,
    mop?.maintenance_type,
    ...fields.map((value) => fieldValueText(value)),
  ].join(" "));
  return Boolean(haystack && haystack.includes(target));
}

export function mopAttachmentKey(attachment: Dict): string {
  return String(attachment?.file_token || attachment?.url || attachment?.name || "").trim();
}

export function noticeMopUploaded(notice: Dict): boolean {
  return Boolean(notice?.mop_uploaded || Number(notice?.mop_attachment_count || 0) > 0);
}

export function mopNoticeNeedsAction(notice: Dict): boolean {
  return !notice?.mop_binding || !noticeMopUploaded(notice);
}

export function noticeIsEnded(notice: Dict): boolean {
  const status = String(notice?.status || "").trim();
  if (!status || /未(结束|完成|闭环)/.test(status)) return false;
  return /(已结束|正常结束|延迟结束|延期结束|维修完成|已完成|闭环)/.test(status);
}

export function sortRecommendedMopFirst(items: Dict[], recommendedId: string): Dict[] {
  if (!recommendedId || items.length < 2) return items;
  return [...items].sort((left, right) => {
    const leftRecommended = String(left?.record_id || "") === recommendedId;
    const rightRecommended = String(right?.record_id || "") === recommendedId;
    if (leftRecommended === rightRecommended) return 0;
    return leftRecommended ? -1 : 1;
  });
}

export function sortMopNoticesForAction(
  items: Dict[],
  options: {
    needsAction: (notice: Dict) => boolean;
    isEnded: (notice: Dict) => boolean;
  },
): Dict[] {
  const score = (notice: Dict): number => {
    let value = 0;
    if (options.needsAction(notice)) value += 80;
    if (options.isEnded(notice)) value += 30;
    if (!notice?.mop_binding) value += 20;
    if (!notice?.mop_uploaded && Number(notice?.mop_attachment_count || 0) <= 0) value += 20;
    return value;
  };
  return [...items].sort((left, right) => {
    const scoreDiff = score(right) - score(left);
    if (scoreDiff) return scoreDiff;
    const leftTime = String(left?.end_time || left?.start_time || left?.updated_at || "").trim();
    const rightTime = String(right?.end_time || right?.start_time || right?.updated_at || "").trim();
    if (leftTime !== rightTime) return rightTime.localeCompare(leftTime);
    return String(left?.title || "").localeCompare(String(right?.title || ""), "zh-Hans-CN");
  });
}
