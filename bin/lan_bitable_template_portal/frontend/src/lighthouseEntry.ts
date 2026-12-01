import { defineAsyncComponent } from 'vue';
import LighthouseLauncherFallback from './components/LighthouseLauncherFallback.vue';
import { canReloadPage } from './navigation';
import { loadResource } from './pageResources';

export const LighthouseAssistant = defineAsyncComponent({
  loader: () => loadResource(() => import('./components/LighthouseAssistant.vue'),
    () => new URLSearchParams(location.search).get('view') === 'assistant' && canReloadPage()),
  loadingComponent: LighthouseLauncherFallback,
  errorComponent: LighthouseLauncherFallback,
  delay: 0,
});
