import { defineAsyncComponent, h, type AsyncComponentLoader, type Component } from 'vue';
import AsyncPageState from './components/AsyncPageState.vue';
import { loadResource } from './pageResources';

const ComponentLoadError = (props: { error: Error }) => h(AsyncPageState, { error: props.error, inline: true });

export function asyncResourceComponent(loader: AsyncComponentLoader, loading: Component = AsyncPageState, delay = 100) {
  return defineAsyncComponent({
    loader: () => loadResource(loader),
    loadingComponent: loading,
    errorComponent: ComponentLoadError,
    delay,
  });
}
