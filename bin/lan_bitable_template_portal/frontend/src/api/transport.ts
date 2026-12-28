// Keep this transport independent of Vue. Startup prefetch and page-exit receipts
// run outside the mounted app and must not start its request/cache lifecycle.
export function portalFetch(path: string, options: RequestInit): Promise<Response> {
  return fetch(path, { credentials: 'same-origin', ...options });
}
