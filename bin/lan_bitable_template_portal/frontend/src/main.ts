import { createApp } from "vue";
import LoadingIndicator from "./components/LoadingIndicator.vue";
import UiTransition from "./components/UiTransition.vue";
import "./global.css";
import "./workbenchTheme.css";
import { workspaceUrl } from "./workspace-v2/version";

function resetLocalRuntimeStateIfRequested(): void {
  if (typeof window === "undefined") return;
  const url = new URL(window.location.href);
  if (url.searchParams.get("reset_local") !== "1") return;
  try {
    const keys: string[] = [];
    for (let index = 0; index < window.localStorage.length; index += 1) {
      const key = window.localStorage.key(index);
      if (key && (key.startsWith("clipflow-") || key.startsWith("clipflow:"))) keys.push(key);
    }
    keys.forEach((key) => window.localStorage.removeItem(key));
  } catch {
    // 清理失败时继续加载页面，后端数据仍是唯一业务状态源。
  }
  url.searchParams.delete("reset_local");
  window.history.replaceState(window.history.state, "", url);
}

resetLocalRuntimeStateIfRequested();

document.addEventListener("click", (event) => {
  const input = event.target instanceof HTMLInputElement ? event.target : null;
  if (!input || !["date", "time", "month", "datetime-local"].includes(input.type) || input.disabled || input.readOnly) return;
  try {
    input.showPicker?.();
  } catch {
    // Unsupported browsers keep their normal focus, typing and native control behavior.
  }
});

if (new URLSearchParams(window.location.search).get("frontend") === "legacy") {
  void import("./App.vue").then(({ default: App }) => {
    createApp(App).component("LoadingIndicator", LoadingIndicator).component("UiTransition", UiTransition).mount("#app");
  }).catch(error => {
    console.error('Legacy entry did not mount', error);
    window.dispatchEvent(new Event('clipflow-legacy-entry-failed'));
  });
} else {
  window.location.replace(workspaceUrl(window.location.href));
}
