import { BookOpen, Grid2X2, House, Radio, Server, Settings, ShieldCheck } from 'lucide-vue-next';
import type { Component } from 'vue';
import { personaFor, type Persona } from './persona';
import { workbenchRole, type ScopeOption } from './workbench/recipes';
import type { Dict } from './client';

type Entry = { key: string; label: string; icon?: Component; disabled?: boolean };
type Branch = { key: string; label: string; entries: string[] };
type Section = { label: string; icon: Component; branches: Branch[]; directoryOnly?: boolean };
type SidebarRole = Persona | 'manager' | 'administrator';
export type SidebarGroup = Entry & {
  direct?: Entry;
  branches?: { key: string; label: string; entries: Entry[] }[];
  directoryOnly?: boolean;
};

const sections = {
  operations: { label: '运行值守', icon: Radio, branches: [
    { key: 'shift', label: '当班任务', entries: ['daily_inspection'] },
    { key: 'readings', label: '运行台账', entries: ['cold_source', 'water', 'drills'] },
    { key: 'handover', label: '交接管理', entries: ['handover', 'work_handover', 'settings:handover'] },
    { key: 'notice', label: '通告中心', entries: ['notices', 'notice_timeline'] },
  ] },
  safety: { label: '应急保障', icon: ShieldCheck, branches: [
    { key: 'events', label: '事件处置', entries: ['event', 'repair_management'] },
    { key: 'risk', label: '风险与重保', entries: ['risk_inspection', 'critical_guard'] },
  ] },
  resources: { label: '资产管理', icon: Server, branches: [
    { key: 'resources', label: '', entries: ['cabinet', 'tool_management'] },
    { key: 'stocktake', label: '库存管理', entries: ['inventory_stocktake'] },
  ] },
  learning: { label: '知识中心', icon: BookOpen, branches: [
    { key: 'study', label: '学习成长', entries: ['learning', 'life_guide'] },
    { key: 'library', label: '资料查询', entries: ['knowledge', 'documents', 'links'] },
    { key: 'orders', label: '作业规程', entries: ['engineer_mop', 'sops', 'eop_scenarios'] },
  ] },
  administration: { label: '平台运维', icon: Settings, branches: [
    { key: 'permissions', label: '人员与权限', entries: ['settings:permissions', 'signatures'] },
    { key: 'configuration', label: '业务配置', entries: ['settings:mop'] },
    { key: 'channels', label: '消息推送', entries: ['settings:feishu', 'settings:dingtalk', 'dingtalk_messages', 'settings:alarm-scan', 'settings:alarm-auto', 'dingtalk_sync'] },
    { key: 'system', label: '数据与系统', entries: ['usage_statistics', 'zhihang_data', 'notice_history', 'settings:development'] },
    { key: 'retiring', label: '待下架功能', entries: ['plan_convergence', 'daily'] },
  ] },
  otherApplications: { label: '其他应用', icon: Grid2X2, directoryOnly: true, branches: [
    { key: 'other', label: '', entries: ['settings:status', 'settings:pressure'] },
  ] },
} satisfies Record<string, Section>;

type SectionKey = keyof typeof sections;
// Append the remaining sections in their standard order after the role's priorities.
const priorities: Record<SidebarRole, SectionKey[]> = {
  global: [],
  duty: ['operations', 'safety'],
  engineer: ['safety', 'learning'],
  supervisor: ['safety', 'operations', 'resources'],
  manager: ['safety'],
  administrator: ['resources', 'administration'],
  personal: ['operations', 'learning'],
};

export function sidebarRole(user: Dict, scopes: ScopeOption[]): SidebarRole {
  const persona = personaFor(user);
  if (persona === 'global' && !['manager', 'administrator'].includes(user.category)) return 'global';
  const role = workbenchRole(user, scopes, true);
  if (role === 'specialist') return 'engineer';
  return role === 'personal' ? persona : role;
}

export function sidebarGroups(entries: Entry[], role: SidebarRole): SidebarGroup[] {
  const available = new Map(entries.map(entry => [entry.key, entry]));
  const keys = new Set([...priorities[role], ...(Object.keys(sections) as SectionKey[])]);
  const groups: SidebarGroup[] = [{ key: 'home', label: '个人工作台', icon: House }];
  for (const key of keys) {
    const section: Section = sections[key];
    const { label, icon, branches, directoryOnly } = section;
    const visible = branches.map(branch => ({
      ...branch,
      entries: branch.entries.flatMap(id => available.has(id) ? [available.get(id)!] : []),
    })).filter(branch => branch.entries.length);
    if (!visible.length) continue;
    if (visible.length === 1 && visible[0].entries.length === 1 && !['retiring','stocktake'].includes(visible[0].key)) {
      const entry = visible[0].entries[0];
      groups.push({ key, label, icon, directoryOnly, direct: entry });
    } else {
      groups.push({ key, label, icon, directoryOnly, branches: visible });
    }
  }
  return groups.sort((a, b) => Number(groupHasEnabled(b)) - Number(groupHasEnabled(a)));
}

function groupHasEnabled(group: SidebarGroup): boolean {
  if (group.direct) return !group.direct.disabled;
  return !group.branches || group.branches.some(branch => branch.entries.some(entry => !entry.disabled));
}
