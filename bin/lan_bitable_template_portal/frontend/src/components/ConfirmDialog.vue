<template>
  <Teleport :to="target || 'body'" :disabled="!target">
  <UiTransition name="ui-overlay" appear>
  <div v-if="open" class="confirm-backdrop" @click.self="emit('resolve', false)">
    <section
      ref="dialog"
      tabindex="-1"
      class="confirm-modal"
      :class="`tone-${tone}`"
      role="dialog"
      aria-modal="true"
      :aria-labelledby="titleId"
      :aria-describedby="titleId + '-message'"
    >
      <div class="confirm-icon" aria-hidden="true"></div>
      <div class="confirm-content">
        <header>
          <div>
            <span>{{ kicker || "操作确认" }}</span>
            <strong :id="titleId">{{ title }}</strong>
          </div>
          <button type="button" class="confirm-close" aria-label="关闭确认弹窗" @click="emit('resolve', false)">×</button>
        </header>
        <p :id="titleId + '-message'">{{ message }}</p>
        <ul v-if="details.length">
          <li v-for="(item, index) in details" :key="index">{{ item }}</li>
        </ul>
        <footer>
          <button v-if="!hideCancel" type="button" class="btn ghost" @click="emit('resolve', false)">
            {{ cancelLabel || "取消" }}
          </button>
          <button type="button" class="btn" :class="confirmClass || defaultConfirmClass" @click="emit('resolve', true)">
            {{ confirmLabel || "确认" }}
          </button>
        </footer>
      </div>
    </section>
  </div>
  </UiTransition>
  </Teleport>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, watch } from "vue";
import { acquireModal } from "../modalState";

const props = withDefaults(defineProps<{
  open: boolean;
  tone?: "danger" | "warning" | "primary";
  kicker?: string;
  title: string;
  message: string;
  details?: string[];
  confirmLabel?: string;
  cancelLabel?: string;
  confirmClass?: string;
  hideCancel?: boolean;
  target?: string | HTMLElement;
}>(), {
  tone: "primary",
  kicker: "操作确认",
  details: () => [],
  confirmLabel: "确认",
  cancelLabel: "取消",
  confirmClass: "",
  hideCancel: false,
});

const emit = defineEmits<{
  resolve: [confirmed: boolean];
}>();

const dialog = ref<HTMLElement | null>(null);
const titleId = `confirm-${Math.random().toString(36).slice(2)}`;
let modal: ReturnType<typeof acquireModal> | undefined;
let returnFocus: HTMLElement | null = null;
function keydown(event: KeyboardEvent): void {
  if (!modal?.isTop(event, dialog.value) || !dialog.value) return;
  if (event.key === "Escape") {
    event.preventDefault();
    event.stopImmediatePropagation();
    emit("resolve", false);
  } else if (event.key === "Tab") {
    const nodes = Array.from(dialog.value.querySelectorAll<HTMLElement>('button:not(:disabled),a[href],input:not(:disabled),[tabindex="0"]')).filter(node => node.getClientRects().length);
    const first = nodes[0], last = nodes[nodes.length - 1];
    if (!dialog.value.contains(document.activeElement) || (event.shiftKey ? document.activeElement === first : document.activeElement === last)) {
      event.preventDefault();
      (event.shiftKey ? last : first)?.focus();
    }
  }
}
function release(): void {
  modal?.release();
  modal = undefined;
  window.removeEventListener("keydown", keydown, true);
}
watch(() => props.open, async open => {
  if (open) {
    returnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    modal = acquireModal();
    window.addEventListener("keydown", keydown, true);
    await nextTick();
    if (props.open) dialog.value?.querySelector<HTMLElement>("button")?.focus();
  } else {
    release();
    const target = returnFocus;
    returnFocus = null;
    await nextTick();
    if (target?.isConnected && target.getClientRects().length) target.focus();
  }
}, { immediate: true });
onBeforeUnmount(release);

const defaultConfirmClass = computed(() => (
  props.tone === "danger" ? "danger" : props.tone === "warning" ? "green" : "blue"
));
</script>

<style scoped>
.confirm-backdrop {
  position: fixed;
  inset: 0;
  z-index: var(--cf-z-confirm, 900);
  display: grid;
  place-items: center;
  padding: 24px;
  background: rgba(9, 32, 74, 0.42);
  backdrop-filter: blur(8px);
  pointer-events: auto;
}

.confirm-modal {
  display: grid;
  grid-template-columns: 48px minmax(0, 1fr);
  gap: 16px;
  width: min(540px, calc(100vw - 40px));
  max-height: calc(100vh - 48px);
  max-height: calc(100dvh - 48px);
  overflow: auto;
  border: 1px solid #d8e5f7;
  border-radius: 24px;
  background:
    linear-gradient(135deg, rgba(248, 251, 255, 0.98), rgba(255, 255, 255, 0.98)),
    #fff;
  padding: 20px;
  box-shadow: 0 28px 80px rgba(0, 47, 135, 0.24);
}

.confirm-icon {
  position: relative;
  display: grid;
  width: 48px;
  height: 48px;
  place-items: center;
  border-radius: 18px;
  background: linear-gradient(135deg, #1e63ff, #1554df);
  color: #ffffff;
  box-shadow: 0 12px 26px rgba(30, 99, 255, 0.22);
}

.confirm-icon::before,
.confirm-icon::after {
  content: "";
  position: absolute;
  border-radius: 999px;
  background: currentColor;
}

.confirm-icon::before {
  width: 5px;
  height: 18px;
  top: 12px;
}

.confirm-icon::after {
  width: 5px;
  height: 5px;
  bottom: 11px;
}

.tone-primary .confirm-icon::before {
  width: 18px;
  height: 5px;
  top: 21px;
}

.tone-primary .confirm-icon::after {
  width: 5px;
  height: 18px;
  bottom: auto;
  top: 14px;
}

.tone-danger .confirm-icon {
  background: linear-gradient(135deg, #ef4444, #be123c);
  box-shadow: 0 12px 26px rgba(225, 29, 72, 0.22);
}

.tone-warning .confirm-icon {
  background: linear-gradient(135deg, #f59e0b, #d97706);
  box-shadow: 0 12px 26px rgba(217, 119, 6, 0.2);
}

.confirm-content {
  min-width: 0;
}

.confirm-content header {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
}

.confirm-content span {
  display: block;
  color: #155dfc;
  font-size: 12px;
  font-weight: 900;
}

.tone-danger .confirm-content span {
  color: #e11d48;
}

.tone-warning .confirm-content span {
  color: #b45309;
}

.confirm-content strong {
  display: block;
  margin-top: 5px;
  color: #09204a;
  font-size: 19px;
  line-height: 1.35;
}

.confirm-content p {
  margin: 12px 0 0;
  color: #334155;
  line-height: 1.65;
  overflow-wrap: anywhere;
}

.confirm-content ul {
  display: grid;
  gap: 8px;
  margin: 12px 0 0;
  padding-left: 18px;
  color: #64748b;
  font-size: 14px;
  line-height: 1.55;
  overflow-wrap: anywhere;
}

.confirm-close {
  display: inline-grid;
  width: 34px;
  height: 34px;
  flex: 0 0 auto;
  place-items: center;
  border: 1px solid #d8e5f7;
  border-radius: 999px;
  background: #ffffff;
  color: #64748b;
  font: inherit;
  font-size: 20px;
  line-height: 1;
  cursor: pointer;
}

.confirm-content footer {
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 10px;
  margin-top: 18px;
  padding-top: 14px;
  border-top: 1px solid #e5edf8;
}

.btn {
  min-height: 40px;
  border: 1px solid #d8e5f7;
  border-radius: 15px;
  padding: 0 16px;
  color: #1d4ed8;
  background: #ffffff;
  font: inherit;
  font-weight: 900;
  cursor: pointer;
  transition:
    transform 0.16s ease,
    box-shadow 0.16s ease,
    border-color 0.16s ease,
    background 0.16s ease;
}

.btn:hover {
  transform: translateY(-1px);
  box-shadow: 0 10px 20px rgba(15, 86, 228, 0.1);
}

.btn.blue {
  border-color: transparent;
  background: linear-gradient(135deg, #1e63ff, #1554df);
  color: #fff;
}

.btn.green {
  border-color: transparent;
  background: #059669;
  color: #fff;
}

.btn.danger {
  border-color: transparent;
  background: #e11d48;
  color: #fff;
}

.btn.ghost {
  background: #f8fbff;
  color: #33526f;
}

@media (max-width: 560px) {
  .confirm-modal {
    grid-template-columns: 1fr;
  }

  .confirm-icon {
    width: 42px;
    height: 42px;
    border-radius: 15px;
  }
}
</style>
