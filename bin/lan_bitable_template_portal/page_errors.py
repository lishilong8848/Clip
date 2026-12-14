"""UTF-8 error pages for direct browser navigation, including Feishu's web view."""
from html import escape

from starlette.responses import HTMLResponse


def page_error(status, message):
    temporary = status in {429, 500, 502, 503, 504}
    title = "请稍后重试" if temporary else "暂时无法打开页面"
    retry = '<a href="">重试</a>' if temporary else ""
    return HTMLResponse(
        f"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
        <meta name="viewport" content="width=device-width,initial-scale=1">
        <title>{title}</title><style>
        *{{box-sizing:border-box}}
        body{{margin:0;padding:20px;min-height:100vh;min-height:100dvh;display:flex;
        background:#f3f7fd;color:#172b4b;font:15px/1.6 system-ui,"Microsoft YaHei",sans-serif}}
        main{{max-width:416px;width:100%;min-width:0;margin:auto;padding:clamp(18px,5vw,26px);
        border:1px solid #dae5f5;border-radius:18px;background:#fff;box-shadow:0 14px 42px #21467712}}
        h1{{display:flex;gap:12px;align-items:center;margin:0;font-size:19px;line-height:1.4}}
        i{{flex:none;width:36px;border-radius:12px;background:#fff2d9;color:#9c5200;
        text-align:center;font:700 22px/36px system-ui}}
        p{{margin:14px 0 22px;color:#536582;overflow-wrap:anywhere}}
        nav{{display:flex;flex-wrap:wrap;gap:10px;flex-direction:row-reverse}}
        a{{display:inline-grid;min-height:44px;place-items:center;padding:0 16px;
        border-radius:10px;color:inherit;background:#edf3fb;text-decoration:none;font-weight:600}}
        a:first-child{{background:#1456cf;color:#fff}}
        a:focus-visible{{outline:3px solid #44a3ff;outline-offset:2px}}
        @media(prefers-color-scheme:dark){{
        body{{background:#101829;color:#eff5ff}}main{{background:#19283f;border-color:#354968}}
        p{{color:#c2d0e6}}a{{background:#2a3d5b}}i{{background:#463621;color:#ffd28f}}
        }}
        </style></head><body><main><h1><i aria-hidden="true">!</i>{title}</h1><p>{escape(message)}</p>
        <nav>{retry}<a href="/">返回灯塔</a></nav></main></body></html>""",
        status_code=status, headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
    )
