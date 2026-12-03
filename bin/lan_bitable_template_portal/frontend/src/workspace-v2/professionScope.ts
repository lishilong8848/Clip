import type { Dict } from './client';

export const isProfessionEngineer = (user?: Dict) => !!user && user.role!=='admin' && !['L0','L1'].includes(user.level)
  && (user.category==='engineer'||!user.category&&user.level==='L2');
export const defaultProfessionView = (user?: Dict) => isProfessionEngineer(user)?'own':'';
