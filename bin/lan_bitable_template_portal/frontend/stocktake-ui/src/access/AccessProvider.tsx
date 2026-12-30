import {createContext,useContext} from 'react';
import type {AccessPrincipal} from '@shared/access-control.interface';
export type StocktakePrincipal = AccessPrincipal & { principalFingerprint?: string | null; stocktakeReadOnly?: boolean; stocktakeImpersonating?: boolean; lighthouseStocktakeBalance?: boolean };
export const PrincipalContext = createContext<StocktakePrincipal | null>(null);
export function useAccess() {
  const actor = useContext(PrincipalContext);
  if (!actor) throw new Error('未取得灯塔盘点身份');
  return actor;
}
