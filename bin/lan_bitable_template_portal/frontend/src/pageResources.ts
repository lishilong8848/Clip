let activity = 0;
const editedInputs = new WeakSet<Element>();
const inputSelector = 'input,textarea,select,[contenteditable]:not([contenteditable="false"])';
if (typeof window !== 'undefined') {
  for (const event of ['pointerdown', 'keydown', 'input', 'change', 'click']) {
    window.addEventListener(event, () => { activity++; }, { capture:true });
  }
  for (const type of ['input', 'change']) window.addEventListener(type, event => {
    if (event.target instanceof Element) {
      const input = event.target.closest(inputSelector);
      if (input) editedInputs.add(input);
    }
  }, { capture:true });
  window.addEventListener('pagehide', () => { activity++; });
}

export function hasEditedInputs() {
  return Array.from(document.querySelectorAll(inputSelector)).some(input => editedInputs.has(input));
}

export function warnBeforeUnload(event: BeforeUnloadEvent): void {
  // A parent workspace may have confirmed reloading its embedded editor.
  // Cross-origin ancestors cannot give this page approval.
  let owner: Window = window;
  try {
    for (;;) {
      if (owner.document.documentElement.dataset.clipflowApprovedUnload === '1') return;
      if (owner.parent === owner) break;
      owner = owner.parent;
    }
  } catch { /* Keep the browser safeguard for a cross-origin frame. */ }
  event.preventDefault();
  event.returnValue = '';
}

// A page-level confirmation already handled the decision. Keep unload
// listeners active so draft snapshots and other cleanup still run.
export function navigateAfterConfirmation(navigate: () => void): void {
  const root = document.documentElement;
  root.dataset.clipflowApprovedUnload = '1';
  window.setTimeout(() => { delete root.dataset.clipflowApprovedUnload; }, 1200);
  navigate();
}

export function freshResourceUrl(target = window.location.href, attempt = 0) {
  const url = new URL(target, window.location.href);
  url.searchParams.set('__reload', `${attempt}-${Date.now()}`);
  return url.href;
}

export function reloadWithFreshAssets(attempt = 2) {
  cancelOnlineRecovery?.();
  window.location.replace(freshResourceUrl(window.location.href, attempt));
}

const wait = (ms: number) => new Promise<void>(resolve => window.setTimeout(resolve, ms));
let reloading: Promise<void> | undefined;
let cancelOnlineRecovery: (() => void) | undefined;
let attemptedUrl = '';
function recoverDocument(attempts: number, canReload: () => boolean): Promise<void> {
  if (!canReload() || attemptedUrl === window.location.href) return Promise.resolve();
  if (!navigator.onLine) {
    if (cancelOnlineRecovery) return Promise.resolve();
    const url = window.location.href;
    const cleanup = () => {
      window.removeEventListener('online', online);
      window.removeEventListener('pagehide', cleanup);
      window.removeEventListener('popstate', moved);
      window.removeEventListener('hashchange', moved);
      cancelOnlineRecovery = undefined;
    };
    const moved = () => { if (window.location.href !== url) cleanup(); };
    const online = () => { cleanup(); void recoverDocument(attempts, canReload); };
    cancelOnlineRecovery = cleanup;
    window.addEventListener('online', online, { once:true });
    window.addEventListener('pagehide', cleanup, { once:true });
    window.addEventListener('popstate', moved);
    window.addEventListener('hashchange', moved);
    return Promise.resolve();
  }
  if (reloading) return reloading;
  reloading = wait(attempts === 0 ? 150 : 400).then(async () => {
    if (!canReload() || !navigator.onLine) return;
    attemptedUrl = window.location.href;
    reloadWithFreshAssets(attempts + 1);
    // A blocked or 204 navigation leaves this document in place.
    await wait(1800);
  }).finally(() => {
    reloading = undefined;
    if (!navigator.onLine) void recoverDocument(attempts, canReload);
  });
  return reloading;
}

export async function loadResource<T>(load: () => Promise<T>, canLeave = () => false): Promise<T> {
  const target = window.location.href;
  const activityAtStart = activity;
  const attempts = history.state?.workspaceResourceRetries ?? 0;
  let timer = 0;
  const timeout = new Error('Page resource timed out');
  try {
    return await Promise.race([load(), new Promise<never>((_, reject) => {
      timer = window.setTimeout(() => reject(timeout), location.protocol === 'https:' ? 12000 : 6000);
    })]);
  } catch (error) {
    const recoverable = error === timeout || (error instanceof Error &&
      /failed to (?:fetch dynamically imported module|load module script)|importing a module script failed|error loading dynamically imported module|unable to preload css|^(?:load failed|failed to fetch)\.?$/i.test(error.message));
    const canReload = () => canLeave() && activity === activityAtStart && window.location.href === target && !hasEditedInputs();
    if (recoverable && attempts < 2) await recoverDocument(attempts, canReload);
    throw error;
  } finally {
    window.clearTimeout(timer);
  }
}
