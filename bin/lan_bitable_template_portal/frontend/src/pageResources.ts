let activity = 0;
if (typeof window !== 'undefined') {
  for (const event of ['pointerdown', 'keydown', 'input', 'click']) {
    window.addEventListener(event, () => { activity++; }, { capture:true });
  }
}

export function reloadWithFreshAssets(attempt = 0) {
  const url = new URL(window.location.href);
  url.searchParams.set('__reload', `${attempt}-${Date.now()}`);
  window.location.replace(url.href);
}

let reloading = false;
export async function loadResource<T>(load: () => Promise<T>, canLeave: () => boolean): Promise<T> {
  const target = window.location.href;
  const activityAtStart = activity;
  const attempts = history.state?.workspaceResourceRetries ?? 0;
  let timer = 0;
  const timeout = new Error('Page resource timed out');
  try {
    return await Promise.race([load(), new Promise<never>((_, reject) => {
      timer = window.setTimeout(() => reject(timeout), 30000);
    })]);
  } catch (error) {
    const recoverable = error === timeout || (error instanceof Error &&
      /failed to (?:fetch dynamically imported module|load module script)|importing a module script failed|error loading dynamically imported module|unable to preload css|^(?:load failed|failed to fetch)\.?$/i.test(error.message));
    const canReload = () => canLeave() && activity === activityAtStart && window.location.href === target;
    if (!recoverable || attempts >= 2 || !canReload()) throw error;

    // A failed import can stay cached until the browser opens a new document.
    await new Promise(resolve => window.setTimeout(resolve, attempts === 0 ? 400 : 1200));
    if (!navigator.onLine) await new Promise<void>(resolve => {
      const finish = () => { window.removeEventListener('online', finish); window.clearTimeout(offlineTimer); resolve(); };
      const offlineTimer = window.setTimeout(finish, 4000);
      window.addEventListener('online', finish, { once:true });
    });
    if (!navigator.onLine || !canReload()) throw error;
    if (!reloading) {
      reloading = true;
      try {
        reloadWithFreshAssets(attempts + 1);
        // Navigation can stall without replacing this document.
        await new Promise(resolve => window.setTimeout(resolve, 8000));
      } finally {
        reloading = false;
      }
    } else {
      await new Promise(resolve => window.setTimeout(resolve, 8000));
    }
    throw error;
  } finally {
    window.clearTimeout(timer);
  }
}
