import { onScopeDispose, shallowRef } from 'vue';

type ConfirmationOptions = {
  title: string;
  message: string;
  details?: string[];
  tone?: 'primary' | 'warning' | 'danger';
  confirmLabel?: string;
  cancelLabel?: string;
};

export function usePageConfirmation() {
  const confirmation = shallowRef<ConfirmationOptions & { open: boolean }>({ open: false, title: '', message: '' });
  let settle: ((approved: boolean) => void) | undefined;
  let disposed = false;

  function requestConfirmation(options: ConfirmationOptions): Promise<boolean> {
    if (disposed || settle) return Promise.resolve(false);
    return new Promise(resolve => {
      settle = resolve;
      confirmation.value = { ...options, open: true };
    });
  }

  function resolveConfirmation(approved: boolean) {
    const resolve = settle;
    if (!resolve) return;
    settle = undefined;
    confirmation.value = { ...confirmation.value, open: false };
    resolve(approved);
  }

  onScopeDispose(() => {
    disposed = true;
    resolveConfirmation(false);
  });

  return { confirmation, requestConfirmation, resolveConfirmation };
}
