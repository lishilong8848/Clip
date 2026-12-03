import { hasEditedInputs, navigateAfterConfirmation, reloadWithFreshAssets } from './pageResources';

export type NavigateOptions = {
  replace?: boolean;
  hard?: boolean;
  bypassGuard?: boolean;
};

let navigationGuard: ((target: string, proceed: () => void) => boolean) | null = null;
let stableUrl = typeof window === 'undefined' ? '' : window.location.href;

// A superseded native page transition rejects ready even though navigation
// succeeds. Consume that animation-only outcome without masking page errors.
if (typeof window !== 'undefined') {
  for (const type of ['pageswap', 'pagereveal']) window.addEventListener(type, (event) => {
    const transition = (event as Event & { viewTransition?: Partial<Record<'ready'|'finished'|'updateCallbackDone', Promise<void>>> }).viewTransition;
    for (const state of ['ready', 'finished', 'updateCallbackDone'] as const) void transition?.[state]?.catch(() => undefined);
  });
}
export function registerNavigationGuard(guard: (target: string, proceed: () => void) => boolean): () => void {
  navigationGuard = guard; stableUrl = window.location.href;
  return () => { if (navigationGuard === guard) navigationGuard = null; };
}

// Register before App's route listener, which can unmount the active editor.
if (typeof window !== 'undefined') window.addEventListener('popstate', (event) => {
  const guard = navigationGuard, target = window.location.href;
  if (!guard || target === stableUrl) return;
  if (guard(target, () => navigate(target, { replace: true, bypassGuard: true }))) { stableUrl = target; return; }
  event.stopImmediatePropagation(); window.history.pushState(window.history.state, '', stableUrl);
}, true);

export function toAbsoluteUrl(target: string | URL): string {
  const url = new URL(target, window.location.origin);
  if (new URLSearchParams(window.location.search).get('frontend') === 'legacy'
      && url.origin === window.location.origin && !url.pathname.startsWith('/api/')
      && !url.pathname.startsWith('/assets/') && !url.searchParams.has('frontend')) {
    url.searchParams.set('frontend', 'legacy');
  }
  return url.toString();
}

export function navigate(target: string | URL, options: NavigateOptions = {}): void {
  const url = toAbsoluteUrl(target);
  const proceed = () => {
    const go = () => navigate(target, { ...options, bypassGuard: true });
    if (options.hard || new URL(url).origin !== window.location.origin) navigateAfterConfirmation(go);
    else go();
  };
  if (!options.bypassGuard && navigationGuard && !navigationGuard(url, proceed)) return;
  if (options.hard) {
    window.location.assign(url);
    return;
  }
  const next = new URL(url);
  if (next.origin !== window.location.origin) {
    window.location.assign(url);
    return;
  }
  const nextPath = `${next.pathname}${next.search}${next.hash}`;
  const currentPath = `${window.location.pathname}${window.location.search}${window.location.hash}`;
  if (nextPath === currentPath) return;
  if (options.replace) {
    window.history.replaceState({}, "", nextPath);
  } else {
    window.history.pushState({}, "", nextPath);
  }
  stableUrl = window.location.href;
  window.dispatchEvent(new Event("popstate"));
}

export function navigateHard(target: string | URL): void {
  navigate(target, { hard: true });
}

export function requestPageReload(confirm: (proceed: () => void) => void, resourceFailure = false): void {
  const reload = resourceFailure ? reloadWithFreshAssets : () => window.location.reload();
  const approved = () => navigateAfterConfirmation(reload);
  if (!navigationGuard) confirm(approved);
  else if (navigationGuard(window.location.href, approved)) {
    if (hasEditedInputs()) confirm(approved);
    else reload();
  }
}

export function canReloadPage(): boolean {
  return !navigationGuard;
}

export function replaceRoute(target: string | URL): void {
  navigate(target, { replace: true });
}

export function navigateBack(fallback = "/", hardFallback = false): void {
  navigate(fallback, { replace: !hardFallback, hard: hardFallback });
}
