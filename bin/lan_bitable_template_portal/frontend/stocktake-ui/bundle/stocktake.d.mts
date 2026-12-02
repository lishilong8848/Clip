export declare function mountStocktake(host: HTMLElement, options: {
  readUrl: () => string;
  navigate: (url: string, replace?: boolean) => void;
  onBack: () => void;
}): () => void;
