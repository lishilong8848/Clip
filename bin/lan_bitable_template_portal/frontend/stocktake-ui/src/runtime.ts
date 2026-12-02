import axios from 'axios';

// Every read, upload and mutation uses the authenticated Lighthouse origin.
export const stocktakeHttp = axios.create({ baseURL: '/', withCredentials: true, timeout: 20_000 });
stocktakeHttp.interceptors.request.use(config => {
  const target = new URL(config.url ?? '', window.location.origin);
  if (target.origin !== window.location.origin || !target.pathname.startsWith('/api/inventory-management/stocktake/'))
    throw new Error('盘点接口地址无效');
  return config;
});
stocktakeHttp.interceptors.response.use(response => response, error => {
  if (error?.response?.status === 401 || (error?.response?.status === 403 && error?.config?.method === 'get')) {
    if (!String(error?.config?.url).endsWith('/session'))
      window.dispatchEvent(new CustomEvent('lighthouse-stocktake-access',{detail:error.response.status}));
  }
  return Promise.reject(error);
});

export function stocktakeMutationId(): string {
  if (typeof crypto.randomUUID === 'function') return crypto.randomUUID();
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  const hex = Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
  return [hex.slice(0,8),hex.slice(8,12),hex.slice(12,16),hex.slice(16,20),hex.slice(20)].join('-');
}
