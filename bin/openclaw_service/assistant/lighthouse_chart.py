# -*- coding: utf-8 -*-
"""中文运维数据助手图表：render_chart(chart) -> PNG bytes（Pillow，纯内存，不落盘）。"""
from io import BytesIO
from math import isfinite
from PIL import Image, ImageDraw, ImageFont

PALETTE = ["#2F6BFF", "#FF7A45", "#18A058"]
BG, INK, SUB, GRID, AXIS, COLOR = "#FFFFFF", "#1F2329", "#646A73", "#E5E6EB", "#C9CDD4", "#4E5969"
W, PAD = 900, 32
_ND = ["/usr/share/fonts/opentype/noto/", "/usr/share/fonts/noto-cjk/", "/usr/share/fonts/google-noto-cjk/", "/usr/share/fonts/truetype/noto/"]
_FP = {  # Windows 中文优先 msyh/msyhbd，Linux 回退 Noto CJK / 文泉驿
    False: ["msyh.ttc", "NotoSansCJK-Regular.ttc", "NotoSansCJKsc-Regular.otf", "NotoSansSC-Regular.otf", "SimHei.ttf", "Deng.ttf"]
    + [d + "NotoSansCJK-Regular.ttc" for d in _ND] + ["/usr/share/fonts/truetype/wqy/wqy-microhei.ttc"],
    True: ["msyhbd.ttc", "NotoSansCJK-Bold.ttc", "NotoSansCJKsc-Bold.otf", "NotoSansSC-Bold.otf", "SimHei.ttf", "Dengb.ttf"]
    + [d + "NotoSansCJK-Bold.ttc" for d in _ND],
}
_FC = {}


def _font(size, bold=False):
    if (size, bold) not in _FC:
        f = None
        for p in dict.fromkeys(_FP[bold] + _FP[False]):
            try:
                f = ImageFont.truetype(p, size)
                break
            except Exception:
                continue
        _FC[(size, bold)] = f or ImageFont.load_default(size)
    return _FC[(size, bold)]


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and isfinite(v)


def _fmt(v):
    return ("%.2f" % v).rstrip("0").rstrip(".") if abs(v) < 1e12 else "%.3g" % v


def _el(text, font, maxw):
    """长标签按像素宽度省略并加 …。"""
    text = str(text)
    if font.getlength(text) <= maxw:
        return text
    lo, hi = 0, len(text)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if font.getlength(text[:mid] + "…") <= maxw:
            lo = mid
        else:
            hi = mid - 1
    return text[:lo].rstrip() + "…"


_hit = lambda a, b: a[0] < b[2] and b[0] < a[2] and a[1] < b[3] and b[1] < a[3]


def _nice(maxv, minv, n=5):
    raw = (maxv - minv if maxv > minv else abs(maxv) or 1.0) / n
    mag = 10.0 ** int(f"{raw:e}".split("e")[1])
    step = next(m * mag for m in (1, 2, 2.5, 5, 10) if raw <= m * mag)
    hi = step * int(maxv / step + (0 if maxv <= 0 else 0.9999999))
    lo = step * int(minv / step - (0 if minv >= 0 else 0.9999999))
    return (lo, lo + step, step) if hi - lo < step else (lo, hi, step)


def _head(draw, ch):
    y, unit, title, sub = PAD, str(ch.get("unit") or ""), str(ch.get("title") or ""), str(ch.get("subtitle") or "")
    head = f"{title}（{unit}）" if title and unit else (title or unit)
    for txt, font, fill, adv in ((head, _font(26, True), INK, 38), (sub, _font(15), SUB, 24)):
        if txt:
            draw.text((PAD, y), _el(txt, font, W - 2 * PAD), font=font, fill=fill)
            y += adv
    return max(y, PAD + 4) + 8


def _legend(draw, series, y):
    if not series:
        return y
    f, x = _font(15), PAD
    for i, s in enumerate(series):
        name = _el(s["name"], f, 220)
        draw.rounded_rectangle((x, y + 5, x + 12, y + 17), 3, fill=PALETTE[i])
        draw.text((x + 17, y), name, font=f, fill=COLOR)
        x += 17 + int(f.getlength(name)) + 24
    return y + 32


def _trend(draw, ch, y, H):
    labels, series, unit = ch["labels"], ch["series"], str(ch.get("unit") or "")
    n, tf, lf, nf = len(labels), _font(13), _font(15, True), _font(14)
    vals = [v for s in series for v in s["values"] if _num(v)]
    ymin, ymax = min(vals, default=0.0), max(vals, default=0.0)
    lo, hi, step = _nice(ymax, 0.0 if ymin >= 0 else ymin)
    lx = PAD + max(tf.getlength(_fmt(lo)), tf.getlength(_fmt(hi))) + 16
    rx, ty, by = W - PAD - 16, y + 26, H - PAD - 40
    sc = lambda v: ty + (hi - v) / (hi - lo) * (by - ty)
    dx = (rx - lx) / max(n - 1, 1)
    placed = []
    for i in range(int(round((hi - lo) / step)) + 1):
        gy, tick = sc(lo + i * step), _fmt(lo + i * step)
        draw.line((lx, gy, rx, gy), fill=GRID, width=1)
        draw.text((lx - 10, gy), tick, font=tf, fill=SUB, anchor="rm")
        placed.append(draw.textbbox((lx - 10, gy), tick, font=tf, anchor="rm"))  # 刻度也算已占位
    todo = []
    for i, s in enumerate(series):
        pts = [(lx + j * dx, sc(v)) for j, v in enumerate(s["values"]) if _num(v)]
        for a, b in zip(pts, pts[1:]):  # 仅连接相邻标签点，None 处断开
            if abs(b[0] - a[0] - dx) < 1e-6:
                draw.line((a, b), fill=PALETTE[i], width=3)
        for j, v in enumerate(s["values"]):
            if _num(v):
                x, yy = lx + j * dx, sc(v)
                draw.ellipse((x - 5, yy - 5, x + 5, yy + 5), fill=BG, outline=PALETTE[i], width=3)
                todo.append((x, yy, _fmt(v) + unit, i))
    for j, name in enumerate(labels):
        draw.line((lx + j * dx, by, lx + j * dx, by + 5), fill=GRID, width=1)
        draw.text((lx + j * dx, by + 24), _el(name, nf, max(52, dx - 8)), font=nf, fill=SUB, anchor="mm")
    f = _font(15, True)
    for x, yy, txt, i in todo:
        txt = _el(txt, f, 130)
        tw = f.getlength(txt)
        x0 = min(max(x - tw / 2, lx), rx - tw)  # 首尾点标签内收，避免越出绘图区
        cands = [(x0, yy + dy, x0 + tw, yy + dy + 15) for dy in (-33, 14, -52, 33, -71, 52)]
        ok = [b for b in cands if b[1] >= y + 4 and b[3] <= by + 4]
        box = next((b for b in ok if not any(_hit(b, o) for o in placed)), None)
        if box is None:  # 兜底：取与已占位重叠面积最小的候选框
            box = min(ok or cands, key=lambda b: sum(max(0, min(b[2], o[2]) - max(b[0], o[0])) * max(0, min(b[3], o[3]) - max(b[1], o[1])) for o in placed))
        placed.append(box)
        draw.text((x0, box[1] - 2), txt, font=f, fill=PALETTE[i], anchor="la")


def _rank(draw, ch, y, H):
    labels, series, unit = ch["labels"], ch["series"], str(ch.get("unit") or "")
    n, nf, tf, lf = len(labels), _font(15, True), _font(12), _font(15, True)
    vals = [v for s in series for v in s["values"] if _num(v)]
    lo, hi, _ = _nice(max(max(vals, default=0.0), 0.0), min(min(vals, default=0.0), 0.0), 4)
    lw = int(max(90, max(nf.getlength(_el(x, nf, 212)) for x in labels) + 14))
    tw = int(max([lf.getlength(_el(_fmt(v) + unit, lf, 150)) for v in vals] or [0]) + 14)
    lx, rx, top, bot = PAD, W - PAD, y + 10, H - PAD - 24
    zw = max(1e-9, (rx - lx - lw - tw) / max(hi - lo, 1e-9))
    zx, row = lx + lw - lo * zw, (bot - top) / n
    bh = max(10.0, min(24.0, (row - 14) / (1.3 * len(series))))
    for k in range(5):  # 网格、刻度与零轴
        gv, gx = lo + k * (hi - lo) / 4, zx + (lo + k * (hi - lo) / 4) * zw
        draw.line((gx, top, gx, bot), fill=AXIS if abs(gv) < 1e-9 and lo < 0 < hi else GRID, width=1)
        draw.text((gx, bot + 4), _fmt(gv), font=tf, fill=SUB, anchor="ma")
    for j, name in enumerate(labels):
        cy = top + row * (j + 0.5)
        draw.text((lx + lw - 10, cy), _el(name, nf, lw - 10), font=nf, fill=INK, anchor="rm")
        for k, s in enumerate(series):
            v, y0 = s["values"][j], cy + (k - (len(series) - 1) / 2) * bh * 1.3 - bh / 2
            if not _num(v):
                ty = cy if len(series) < 2 else y0 + bh / 2  # 多系列时与其它系列同位错开
                draw.text((zx + 6, ty), "未核实", font=tf, fill=SUB, anchor="lm")
                continue
            x0, x1 = sorted((zx, zx + v * zw))
            if x1 - x0 >= 1:
                draw.rounded_rectangle((x0, y0, max(x1, x0 + 2), y0 + bh), min(4, bh / 2), fill=PALETTE[k])
            txt = _el(_fmt(v) + unit, lf, 150)
            tx, anchor = (x1 + 6, "lm") if v >= 0 else (x0 - 6, "rm")
            if anchor == "rm" and tx - lf.getlength(txt) < lx + lw:  # 负数标签会压到行标签：改画在柱内
                tx, anchor = x0 + 4, "lm"
            draw.text((tx, y0 + bh / 2), txt, font=lf, fill=COLOR, anchor=anchor)


def render_chart(chart):
    """chart={"title","subtitle","kind":"trend"|"rank","labels":[str,...],"series":[{"name","values":[num|None]}],"unit"}"""
    if not isinstance(chart, dict):
        raise ValueError("chart 必须是字典")
    kind = "rank" if str(chart.get("kind", "trend")).lower() == "rank" else "trend"
    labels = [str(x) for x in (chart.get("labels") or [])][:12] or [""]
    n, series = len(labels), []
    for i, s in enumerate((chart.get("series") or [])[:3]):
        s = s if isinstance(s, dict) else {}
        vs = [v if _num(v) else None for v in list(s.get("values") or [])[:n]]
        series.append({"name": str(s.get("name") or f"系列{i + 1}"), "values": vs + [None] * (n - len(vs))})
    if not series:
        series = [{"name": "系列1", "values": [None] * n}]
    ch = dict(chart, labels=labels, series=series)
    head_h = _head(ImageDraw.Draw(Image.new("RGB", (W, 10))), ch)
    H = (max(300, head_h + 104 + n * (56 + 20 * (len(series)-1))) if kind=='rank'
         else max(445, head_h + 160 + n*28))
    img = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(img)
    _head(draw, ch)
    (_rank if kind == "rank" else _trend)(draw, ch, _legend(draw, series, head_h), H)
    out = BytesIO()
    img.save(out, "PNG", optimize=True)
    return out.getvalue()
