import { readonly, reactive } from "vue";
import { settingsPermissions } from "../adminToolsUtils";

/**
 * Reusable, reactive module-permission helper used across the portal.
 *
 * The portal's App.vue synchronises the current user's `auth.user.modules`
 * into this module via `setModulePermissions`. Components such as
 * LighthouseAssistant can call `canUseModule('knowledge')` inside a computed
 * and the result will stay reactive as permissions change.
 */

export type ModuleId = string;

// A business action alone must never confer read access to a ledger.
export function missingReadGrants(grants: readonly string[] = []): string[] {
  const missing: string[] = [];
  if (!canReadStocktake(grants) && grants.some(g => /^inventory_stocktake_(export|create|update|confirm|delete)$/.test(g))) {
    missing.push('库存盘点需另授「仅查看」「查看及导出」或「全部办理」之一，单项操作权限不会开放盘点入口。');
  }
  if (grants.includes('notice_time_edit') && !grants.includes('notice_timeline')) {
    missing.push('通告时间更正需同时授予「通告时间台账」，否则无法打开台账。');
  }
  return missing;
}

export function hasModuleGrant(grants: readonly string[], id: string): boolean {
  if (!id) return true;
  return id === 'inventory_stocktake' ? canReadStocktake(grants) : grants.includes(id);
}

type SettingsUser = {role?: string; level?: string; modules?: string[]; impersonation?: unknown; can_manage_accounts?: boolean};

export function allowedSettingsFor(user: SettingsUser, diagnostics = true): string[] {
  const modules = user.modules;
  if (user.impersonation || !Array.isArray(modules)) return [];
  return Object.keys(settingsPermissions).filter(key => {
    if (!modules.includes(settingsPermissions[key])) return false;
    if (key === 'permissions') return user.can_manage_accounts !== false && user.level !== 'L4';
    return user.role === 'admin' && (diagnostics || !['status','pressure'].includes(key));
  });
}

export const ACCOUNT_GRANTS_CHANGED = 'lighthouse:account-grants-changed';

export function notifyAccountGrantsChanged(): void {
  window.dispatchEvent(new Event('auth-account-changed'));
  try { localStorage.setItem(ACCOUNT_GRANTS_CHANGED, String(Date.now())); } catch { /* Other tabs recheck on focus. */ }
}

export function canReadStocktake(grants: readonly string[]): boolean {
  return grants.includes('inventory_stocktake') || grants.includes('inventory_stocktake_read') || grants.includes('inventory_stocktake_manage');
}

export interface ModulePermissionState {
  modules: ModuleId[];
}

const state = reactive<ModulePermissionState>({ modules: [] });

/** Set (or clear) the authorised module id list for the current user. */
export function setModulePermissions(modules: ModuleId[] = []): void {
  state.modules = Array.isArray(modules) ? [...modules] : [];
}

/**
 * Whether the current user is allowed to use a given module.
 * Returns `true` for an empty module id (nothing to check).
 */
export function canUseModule(moduleId: ModuleId): boolean {
  return hasModuleGrant(state.modules, moduleId);
}

/** Read-only snapshot of the current module permission state. */
export const modulePermissionsState = readonly(state);
