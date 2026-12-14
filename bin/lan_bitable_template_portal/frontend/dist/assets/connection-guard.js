/* Browser connection feedback. The deployment host owns public health monitoring. */
(() => {
  if (window.ClipFlowConnectionGuard) return;
  try {
    if (window.parent !== window && new URLSearchParams(location.search).get('_assistant_frame') === '1' && window.parent.ClipFlowConnectionGuard) {
      window.ClipFlowConnectionGuard = window.parent.ClipFlowConnectionGuard;
      window.addEventListener('clipflow-api-reachable', window.ClipFlowConnectionGuard.reachable);
      return;
    }
  } catch { /* A cross-origin parent cannot own this page's connection feedback. */ }

  let instance = '', blocked = false;
  // Keep the actions usable even if the shared stylesheet is unavailable.
  const style = document.createElement('style');
  style.textContent = `
    html.clipflow-connection-lost body>*:not(#clipflow-connection-guard){display:none!important}
    #clipflow-connection-guard { position:fixed; inset:0; z-index:2147483647 }
    :where(#clipflow-connection-guard) { display:grid; place-items:center; background:#f4f7fc; color:#14243c; font:15px/1.6 system-ui,sans-serif }
    :where(#clipflow-connection-guard section) { max-width:100%; margin:16px; padding:20px; background:white; border-radius:16px }
    :where(#clipflow-connection-guard button) { min-height:44px; cursor:pointer }
    #clipflow-connection-guard [hidden]{display:none!important}
    #clipflow-connection-warning { position:fixed; bottom:max(18px,env(safe-area-inset-bottom)); left:18px; right:18px; max-width:440px; z-index:2147483646 }
    :where(#clipflow-connection-warning) { background:#fff8e8; color:#764711; padding:12px }
    :where(#clipflow-connection-warning svg,#clipflow-connection-guard svg) { width:18px; height:18px }
    @media(max-width:760px){#clipflow-connection-warning{top:calc(12px + env(safe-area-inset-top,0px));bottom:auto;left:12px;right:12px;margin-inline:auto}}`;
  document.head.append(style);

  function removeWarning() {
    document.getElementById('clipflow-connection-warning')?.remove();
  }
  function showRestart() {
    blocked = true;
    removeWarning();
    document.documentElement.classList.add('clipflow-connection-lost');
    const panel = document.createElement('div');
    panel.id = 'clipflow-connection-guard';
    panel.setAttribute('role', 'alertdialog');
    panel.setAttribute('aria-modal', 'true');
    panel.setAttribute('aria-labelledby', 'clipflow-connection-title');
    panel.setAttribute('aria-describedby', 'clipflow-connection-description');
    panel.innerHTML = `<section data-view="main">
      <h1 id="clipflow-connection-title">灯塔已重启</h1>
      <p id="clipflow-connection-description">刷新页面后即可继续办理。刚提交过的事项，请先核对结果，避免重复提交。</p>
      <button type="button" class="portal-refresh-button" data-reload>刷新页面</button>
    </section>
    <section data-view="confirm" hidden>
      <h1 id="clipflow-connection-confirm-title">刷新页面？</h1>
      <p id="clipflow-connection-confirm-description"><span>尚未保存的内容可能丢失。</span>如需保留当前页面，可在新标签页继续办理。</p>
      <a target="_blank" rel="noopener">在新标签页打开<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M14 4h6v6m0-6L10 14M9 5H5v14h14v-5"/></svg></a>
      <footer><button type="button" data-cancel>取消</button><button type="button" data-confirm>确认刷新</button></footer>
    </section>
    <div id="clipflow-connection-progress" class="portal-refresh-progress" role="status" tabindex="-1" hidden>正在刷新页面…</div>`;
    document.body.append(panel);
    const newTab = panel.querySelector('a');
    const mainView = panel.querySelector('[data-view="main"]');
    const confirmView = panel.querySelector('[data-view="confirm"]');
    const progress = panel.querySelector('#clipflow-connection-progress');
    const reload = panel.querySelector('[data-reload]');
    const confirmButton = panel.querySelector('[data-confirm]');
    let confirming = false;

    const freshUrl = () => {
      const url = new URL(location.href);
      url.searchParams.set('__reload', `2-${Date.now()}-restart`);
      return url.href;
    };
    const cancelButton = panel.querySelector('[data-cancel]');
    const showConfirm = () => {
      newTab.href = freshUrl();
      mainView.hidden = true;
      confirmView.hidden = false;
      panel.setAttribute('aria-labelledby', 'clipflow-connection-confirm-title');
      panel.setAttribute('aria-describedby', 'clipflow-connection-confirm-description');
      cancelButton.focus({ preventScroll: true });
    };
    const cancel = () => {
      if (confirming) return;
      confirmView.hidden = true;
      mainView.hidden = false;
      panel.setAttribute('aria-labelledby', 'clipflow-connection-title');
      panel.setAttribute('aria-describedby', 'clipflow-connection-description');
      reload.focus({ preventScroll: true });
    };
    reload.onclick = showConfirm;
    cancelButton.onclick = cancel;
    const approve = () => {
      if (confirming) return;
      confirming = true;
      confirmView.hidden = true;
      progress.hidden = false;
      panel.setAttribute('aria-busy', 'true');
      panel.setAttribute('aria-labelledby', progress.id);
      panel.removeAttribute('aria-describedby');
      progress.focus({ preventScroll: true });
      document.documentElement.dataset.clipflowApprovedUnload = '1';
      const restore = () => {
        clearTimeout(watchdog);
        window.removeEventListener('pageshow', restored);
        delete document.documentElement.dataset.clipflowApprovedUnload;
        progress.hidden = true;
        panel.removeAttribute('aria-busy');
        confirming = false;
        panel.querySelector('#clipflow-connection-title').textContent = '刷新未完成';
        panel.querySelector('#clipflow-connection-description').textContent = '原页面仍在。请检查网络后重试，已提交的事项请先核对结果。';
        cancel();
      };
      const restored = e => { if (e.persisted) restore(); };
      const watchdog = setTimeout(restore, 12000);
      window.addEventListener('pageshow', restored);
      try { location.replace(freshUrl()); } catch { restore(); }
    };
    confirmButton.onclick = approve;
    panel.addEventListener('keydown', event => {
      if (event.key === 'Escape' && !confirmView.hidden) {
        event.preventDefault();
        event.stopPropagation();
        cancel();
      }
      if (event.key !== 'Tab' || confirming) return;
      const [first, last] = confirmView.hidden ? [reload, reload] : [newTab, confirmButton];
      if (document.activeElement === (event.shiftKey ? first : last)) {
        event.preventDefault();
        (event.shiftKey ? last : first).focus();
      }
    });
    reload.focus({ preventScroll: true });
  }
  function reachable(evidence) {
    if (navigator.onLine) removeWarning();
    if (blocked) return;
    const confirmed = typeof evidence === 'string' ? evidence : evidence?.detail?.instance;
    if (!confirmed) return;
    if (instance && confirmed !== instance) showRestart();
    instance = confirmed;
  }
  function networkChanged() {
    if (navigator.onLine) {
      removeWarning();
      return;
    }
    if (blocked || !document.body || document.getElementById('clipflow-connection-warning')) return;
    const warning = document.createElement('div');
    warning.id = 'clipflow-connection-warning';
    warning.setAttribute('role', 'status');
    warning.innerHTML = '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M3 3l18 18M2 8q2-2 4-2.6M10 4q7-1 12 4M5 12q2-2 5-2m5 0q2 0 4 2M8.5 15.5q3.5-3 7 0M12 19v.1"/></svg><span>当前设备已断网，填写已保留。已提交的事项请在联网后核对。</span>';
    document.body.append(warning);
  }
  // Retain just the tab's appearance across the replacement document, never user details.
  window.addEventListener('pagehide', () => {
    if (window.top !== window || document.querySelector('.portal-entry')) return;
    try {
      const theme = document.documentElement.dataset.v2Theme;
      if (theme) sessionStorage.setItem('clipflow:entry-theme', theme);
      else sessionStorage.removeItem('clipflow:entry-theme');
    } catch { /* Storage is optional in embedded browsers. */ }
  });
  window.ClipFlowConnectionGuard = { reachable };
  window.addEventListener('offline', networkChanged);
  window.addEventListener('online', networkChanged);
  window.addEventListener('pageshow', networkChanged);
  window.addEventListener('clipflow-api-reachable', reachable);
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', networkChanged, { once: true });
  else networkChanged();
})();
