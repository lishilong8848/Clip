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
  const style = document.createElement('style');
  style.textContent = `html.clipflow-connection-lost body>*:not(#clipflow-connection-guard){display:none!important}
    #clipflow-connection-guard{position:fixed;inset:0;z-index:2147483647;display:grid;place-items:center;background:linear-gradient(145deg,#edf4ff,#fff);color:#213b5d;font:15px 'Microsoft YaHei',Arial,sans-serif}
    #clipflow-connection-guard section{max-width:580px;margin:24px;padding:40px;border:1px solid #d9e5f4;border-radius:20px;background:#fff;box-shadow:0 18px 60px #0b438514;line-height:1.8}
    #clipflow-connection-guard h1{font-size:25px;margin:10px 0;color:#a92d42}#clipflow-connection-guard p{color:#637b98}
    #clipflow-connection-guard button{min-height:44px;margin:12px 10px 0 0;padding:0 16px;border-radius:8px;border:1px solid #2458bf;color:white;background:#2458bf;font:600 14px system-ui,sans-serif;cursor:pointer}
    #clipflow-connection-guard button:focus-visible{outline:3px solid #8ab7fa;outline-offset:3px}
    #clipflow-connection-guard button[data-cancel]{border-color:#b6c8de;color:#213b5d;background:#fff}
    #clipflow-connection-guard button[data-confirm]{border-color:#a92d42;background:#a92d42}
    #clipflow-connection-guard button[disabled]{opacity:.65;cursor:default}
    #clipflow-connection-guard [hidden]{display:none!important}
    #clipflow-connection-guard a{display:inline-block;padding:8px 0;color:#174ea6}
    #clipflow-connection-warning{position:fixed;bottom:16px;left:16px;z-index:2147483646;max-width:480px;padding:12px 16px;border:1px solid #e5c587;border-radius:8px;background:#fff8e8;color:#76531d;font:13px/1.6 'Microsoft YaHei',Arial,sans-serif;box-shadow:0 4px 20px #213b5d18}
    @media(max-width:760px){#clipflow-connection-warning{bottom:calc(70px + env(safe-area-inset-bottom, 0px));left:12px;right:12px}
      #clipflow-connection-guard section{margin:12px;padding:26px 20px;border-radius:16px;max-width:none}
      #clipflow-connection-guard h1{font-size:21px}
      #clipflow-connection-guard button{display:block;width:100%;margin:12px 0 0}}`;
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
    panel.innerHTML = '<section data-view="main"><h1 id="clipflow-connection-title">灯塔已重启</h1><p id="clipflow-connection-description">刷新后可继续办理。已提交的事项请先核对办理结果。</p><button type="button" class="portal-refresh-button" data-reload>刷新页面</button></section>'
      + '<section data-view="confirm" hidden><h1 id="clipflow-connection-confirm-title">刷新页面？</h1><p id="clipflow-connection-confirm-description">尚未保存的内容可能丢失。</p><a target="_blank" rel="noopener">在新标签页打开</a><button type="button" data-cancel>取消</button><button type="button" data-confirm>确认刷新</button></section>'
      + '<div id="clipflow-connection-progress" class="portal-refresh-progress" tabindex="-1" hidden>正在刷新页面…</div>';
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
      setTimeout(() => {
        delete document.documentElement.dataset.clipflowApprovedUnload;
        progress.hidden = true;
        panel.removeAttribute('aria-busy');
        confirming = false;
        cancel();
      }, 12000);
      location.replace(freshUrl());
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
    warning.textContent = '当前设备已断网，填写已保留。已提交的事项请在联网后核对。';
    document.body.append(warning);
  }
  window.ClipFlowConnectionGuard = { reachable };
  window.addEventListener('offline', networkChanged);
  window.addEventListener('online', networkChanged);
  window.addEventListener('pageshow', networkChanged);
  window.addEventListener('clipflow-api-reachable', reachable);
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', networkChanged, { once: true });
  else networkChanged();
})();
