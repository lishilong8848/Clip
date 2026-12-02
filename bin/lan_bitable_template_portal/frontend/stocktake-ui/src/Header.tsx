import type {ReactNode} from 'react';
import {ClipboardCheck} from 'lucide-react';
export function StocktakeHeader({title,updatedAt,actions}:{title:string; updatedAt:string; actions:ReactNode}) {
  return <header className="flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6">
    <div className="flex items-center gap-3"><ClipboardCheck aria-hidden="true" className="size-7" />
    <div><h1 className="text-xl font-semibold">{title}</h1><p className="text-xs text-blue-100">数据更新时间：{updatedAt}</p></div></div>
    {actions}
  </header>;
}
