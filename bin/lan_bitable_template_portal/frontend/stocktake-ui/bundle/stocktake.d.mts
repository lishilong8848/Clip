export declare function mountStocktake(host: HTMLElement, options: {
  impersonationId?: string;
  readUrl: () => string;
  navigate: (url: string, replace?: boolean) => void;
  onBack: () => void;
}): () => void;
