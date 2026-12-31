"""Lighthouse 纯函数统计分析：趋势 / 同比 / 环比 / 排名 / 重复项 / 时长。

analyze(rows, op, *, metric="", group="", date="", end="", period="", top=10) -> list[str]
- rows: 列表，元素为「原始字段名 -> 纯字符串」的字典。
- op: trend | yoy | mom | rank | repeat | duration。
- metric 为空按条数计数；非空时按安全 Decimal 求和，空值/非数值不计为 0。
- 缺失对比期、零分母不做百分比计算，返回中文提示行，不抛异常、不写文件。

数据约束（不依赖外部配置，输入在入口统一清洗）：
- Decimal 只接受 `[+-]?\\d+(\\.\\d+)?` 形式的纯十进制串（不接受科学计数法、NaN、Infinity），
  整数部分最多 20 位、小数部分最多 6 位，并且绝对值上限为 10**20（即 10 的 20 次方）。
  因此 `1e9999999999`、`1e` 等一律按「空值/非数值」处理，不会触发 Decimal 的指数爆炸。
- duration 中结束时间早于开始时间的「负时长」属于逻辑倒置数据：不计入有效条数、合计、平均、
  最长、最短中的任何统计，只在「负时长（结束早于开始）被排除」一项中报告条数；如果全部
  记录都是负时长，同样明确说明，不会把 -0.00 这类残留值混进统计。
"""

import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

OPS = {"trend", "yoy", "mom", "rank", "repeat", "duration"}
NEED_GROUP = {"rank", "repeat"}
NEED_PERIOD = {"yoy", "mom"}
FMT = "%Y-%m-%d %H:%M:%S"

# 数字输入边界：纯十进制、有界大小、有界小数位。
_NUM_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$")
_MAX_INT_DIGITS = 21  # 10**20 -> 1 后跟 20 个 0，共 21 位
_MAX_FRAC_DIGITS = 6
_MAX_ABS_VALUE = Decimal("1E+20")


def analyze(rows, op, *, metric="", group="", date="", end="", period="", top=10):
    """纯函数统计入口，返回中文行列表；不写文件、不抛异常。"""
    if op not in OPS:
        return [f"错误：不支持的 op：{op}，可选值：{'、'.join(sorted(OPS))}。"]
    if top is not None and (isinstance(top, bool) or not isinstance(top, int) or top < 1):
        return [f"错误：top 必须为正整数，当前为：{top}。"]

    # top=None 表示不截断（显示全部），不是错误；其余非法值已经被上面的分支拦下。
    # group 允许调用方传 None/数字等，统一转成字符串再校验，避免 strip 时抛异常。
    group = (" " if group is None else str(group)).strip()
    metric = (" " if metric is None else str(metric)).strip()
    date = (" " if date is None else str(date)).strip()
    end = (" " if end is None else str(end)).strip()

    per = None
    if period:
        per = _period_key(period)
        if per is None:
            return [f"错误：period 格式应为 YYYY-MM，当前为：{period}。"]
    elif op in NEED_PERIOD:
        return [f"错误：{op} 必须指定 period（YYYY-MM）。"]

    records = [r for r in rows if isinstance(r, dict)]
    if not records:
        return ["数据不足：没有可供分析的记录。"]

    if op in NEED_GROUP and not group:
        return [f"错误：{op} 必须指定 group 分组列。"]
    if op in NEED_GROUP and not any(group in r for r in records):
        return [f"错误：数据中不存在分组列「{group}」。"]
    if metric and not any(metric in r for r in records):
        return [f"错误：数据中不存在指标列「{metric}」。"]
    if op in {"trend", "yoy", "mom", "duration"}:
        if not date:
            return [f"错误：{op} 必须指定 date 日期列。"]
        if not any(date in r for r in records):
            return [f"错误：数据中不存在日期列「{date}」。"]
    if op == "duration":
        if not end:
            return ["错误：duration 必须指定 end 结束列。"]
        if not any(end in r for r in records):
            return [f"错误：数据中不存在结束列「{end}」。"]

    values = [_value(r, metric) for r in records]  # None 表示空值/非数值
    if op == "trend":
        return _trend(records, date, metric, values)
    if op in {"yoy", "mom"}:
        return _compare(records, date, metric, values, per, op)
    if op == "rank":
        return _rank(records, group, metric, values, top)
    if op == "repeat":
        return _repeat(records, group, top)
    return _duration(records, date, end, group)


# ---------- 取值与格式化 ----------


def _value(row, metric):
    """未指定 metric 时返回 None（不参与求和/空值统计）。

    指定 metric 时返回：
    - None：空值、非数值、超出安全边界（均视为「空值/非数值」，不计为 0）；
    - DecimalValue(value, is_empty)：value 为 Decimal，is_empty=False。
    为了保持与旧的 zip(records, values) 调用协议兼容，这里对空值返回 None。
    """
    if not metric:
        return None
    raw = row.get(metric)
    if raw is None:
        return None
    text = str(raw).strip()
    if text == "":
        return None
    d = _safe_decimal(text)
    if d is None:
        return None
    return d


def _safe_decimal(text):
    """严格解析纯十进制数字符串；超出大小/精度/格式边界返回 None。

    边界同时覆盖「整数位数」「小数位数」和「绝对值」三方面，且先于 Decimal
    构造完成检查，保证 `1e9999999999`、超长整数等不会触发 Decimal 的指数爆炸。
    """
    if not isinstance(text, str):
        return None
    s = text.strip()
    if not s or not _NUM_RE.match(s):
        return None
    sign = "-" if s.startswith("-") else ""
    body = s.lstrip("+-")
    if "." in body:
        int_part, frac_part = body.split(".", 1)
    else:
        int_part, frac_part = body, ""
    int_part = int_part.lstrip("0")
    if len(int_part) > _MAX_INT_DIGITS:
        return None
    if len(frac_part) > _MAX_FRAC_DIGITS:
        return None
    if not int_part and not frac_part.strip("0"):
        return Decimal(0)
    # 去掉小数部分末尾的 0（输入边界校验已保证原始小数位不超过上限）
    frac_part = frac_part.rstrip("0")
    if len(int_part) == _MAX_INT_DIGITS:
        # 10**20 是上限：21 位整数时只能恰好是 1 后跟 20 个 0，且不能带小数位。
        if int_part != "1" + "0" * (_MAX_INT_DIGITS - 1):
            return None
        if frac_part.strip("0"):
            return None
    canonical = sign + (int_part or "0") + ("." + frac_part if frac_part else "")
    try:
        d = Decimal(canonical)
    except (InvalidOperation, ValueError):
        return None
    if not d.is_finite():
        return None
    if abs(d) > _MAX_ABS_VALUE:
        return None
    return d


def _parse_dt(text):
    if not isinstance(text, str):
        return None
    text = text.strip().replace('T',' ')
    for fmt in (FMT, "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def _period_key(period):
    if not isinstance(period, str):
        return None
    parts = period.strip().split("-")
    if len(parts) != 2 or len(parts[0]) != 4 or len(parts[1]) != 2:
        return None
    if not (parts[0].isdigit() and parts[1].isdigit()):
        return None
    y, m = int(parts[0]), int(parts[1])
    if not 1 <= m <= 12:
        return None
    return (y, m)


def _shift(y, m, delta):
    for _ in range(delta):
        y, m = (y - 1, 12) if m == 1 else (y, m - 1)
    return (y, m)


def _fmt(d):
    """格式化 Decimal：整数显示为整数，非整数保留有效小数位，去掉无意义的尾随 0。"""
    if d == 0:
        return "0"
    if d == d.to_integral():
        return format(d.to_integral(), "f")
    s = format(d.normalize(), "f")
    if s == "-0":
        return "0"
    return s


def _label(row, g):
    v = row.get(g)
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def _head(metric):
    return f"{metric}（求和）" if metric else "条数"


# ---------- 各操作 ----------


def _trend(records, date_col, metric, values):
    """按月一次遍历聚合。"""
    buckets = {}  # (y, m) -> [total, count, empty, has_value]
    for r, v in zip(records, values):
        dt = _parse_dt(r.get(date_col))
        if dt is None:
            continue
        key = (dt.year, dt.month)
        bucket = buckets.get(key)
        if bucket is None:
            bucket = [Decimal(0), 0, 0, False]
            buckets[key] = bucket
        bucket[1] += 1
        if metric:
            if v is None:
                bucket[2] += 1
            else:
                bucket[0] += v
                bucket[3] = True
    if not buckets:
        return ["数据不足：没有可解析的有效日期数据，无法生成趋势。"]
    lines = []
    for y, m in sorted(buckets):
        total, n, empty, has_value = buckets[(y, m)]
        if metric:
            if has_value:
                lines.append(
                    f"{y}-{m:02d}，{metric}（求和）：{_fmt(total)}，"
                    f"条数：{n}，空值：{empty}。"
                )
            else:
                # 该月有有效日期但指标全空/全非法：不能把总量说成 0。
                lines.append(
                    f"{y}-{m:02d}，{metric}（求和）：无有效指标，"
                    f"条数：{n}，空值：{empty}。"
                )
        else:
            lines.append(f"{y}-{m:02d}，条数：{n}。")
    return lines


def _month_agg(records, date_col, metric, values, key):
    """返回 (值, 条数, 空值数, 是否有有效指标)。"""
    total, n, empty = Decimal(0), 0, 0
    has_value = False
    for r, v in zip(records, values):
        dt = _parse_dt(r.get(date_col))
        if dt is None or (dt.year, dt.month) != key:
            continue
        n += 1
        if metric:
            if v is None:
                empty += 1
            else:
                total += v
                has_value = True
    if not metric:
        return Decimal(n), n, 0, True
    return total, n, empty, has_value


def _compare(records, date_col, metric, values, period, op):
    y, m = period
    name = "同比" if op == "yoy" else "环比"
    cur_val, cur_n, cur_empty, cur_has = _month_agg(records, date_col, metric, values, period)
    if cur_n == 0:
        return [f"数据不足：缺少当前期 {y}-{m:02d} 的有效数据。"]
    if metric and not cur_has:
        return [
            f"数据不足：当前期 {y}-{m:02d} 的「{metric}」全为空值或非数值"
            f"（条数 {cur_n}，空值 {cur_empty}），无法计算{name}。"
        ]
    by, bm = _shift(y, m, 12 if op == "yoy" else 1)
    base_val, base_n, base_empty, base_has = _month_agg(records, date_col, metric, values, (by, bm))
    if base_n == 0:
        return [f"数据不足：缺少对比期 {by}-{bm:02d} 的有效数据，无法计算{name}。"]
    if metric and not base_has:
        return [
            f"数据不足：对比期 {by}-{bm:02d} 的「{metric}」全为空值或非数值"
            f"（条数 {base_n}，空值 {base_empty}），无法计算{name}。"
        ]
    head = _head(metric)
    tail = f"空值 {cur_empty} / {base_empty}。" if metric else ""
    if base_val == 0:
        return [
            f"{name}：{y}-{m:02d} {head} {_fmt(cur_val)}，对比期 {by}-{bm:02d} {head} 为 0，"
            f"分母为零无法计算百分比。{tail}".rstrip()
        ]
    pct = ((cur_val - base_val) / base_val) * Decimal(100)
    detail = f"条数 {cur_n} / {base_n}，{tail}" if metric else ""
    return [
        f"{name}：{y}-{m:02d} {head} {_fmt(cur_val)}，对比期 {by}-{bm:02d} {head} {_fmt(base_val)}，"
        f"变化：{pct:.2f}%。{detail}".rstrip()
    ]


def _rank(records, g, metric, values, top):
    """按分组聚合排名。

    - 无 metric：按组内条数排名。
    - 有 metric：各组按有效指标求和；指标全空/全非法的组不参与数值排名，也不显示为 0。
    """
    totals = {}
    counts = {}
    empty_total = 0
    has_value = {}
    for r, v in zip(records, values):
        label = _label(r, g)
        if label is None:
            empty_total += 1
            continue
        totals.setdefault(label, Decimal(0))
        counts[label] = counts.get(label, 0) + 1
        if v is not None:
            totals[label] += v
            has_value[label] = True

    if not totals:
        return [f"数据不足：列「{g}」没有有效的分组值。"]

    if metric:
        valid_groups = sorted(
            ((label, totals[label]) for label in totals if has_value.get(label)),
            key=lambda kv: (-kv[1], kv[0]),
        )
        invalid_groups = [label for label in totals if not has_value.get(label)]
        if not valid_groups:
            return [
                f"数据不足：列「{g}」的所有分组都没有有效的「{metric}」数值，无法排名"
                f"（共 {len(totals)} 组，空分组 {empty_total} 条）。"
            ]
        total_groups = len(valid_groups)
        limit = total_groups if top is None else min(top, total_groups)
        head = _head(metric)
        extra = ""
        if invalid_groups:
            extra = f"，另有 {len(invalid_groups)} 组指标全空/非数值未参与排名"
        lines = [
            f"排名（分组列：{g}，按 {head} 降序，共 {total_groups} 组，"
            f"显示前 {limit} 组{extra}，空分组 {empty_total} 条）："
        ]
        lines += [
            f"第{i}名：{label}，{head}：{_fmt(total)}。"
            for i, (label, total) in enumerate(valid_groups[:limit], 1)
        ]
        return lines

    # 无 metric：按条数降序
    ordered = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    limit = len(ordered) if top is None else min(top, len(ordered))
    lines = [
        f"排名（分组列：{g}，按 条数 降序，共 {len(ordered)} 组，"
        f"显示前 {limit} 组，空分组 {empty_total} 条）："
    ]
    lines += [f"第{i}名：{label}，条数：{c}。" for i, (label, c) in enumerate(ordered[:limit], 1)]
    return lines


def _repeat(records, g, top):
    counts = {}
    empty = 0
    for r in records:
        label = _label(r, g)
        if label is None:
            empty += 1
            continue
        counts[label] = counts.get(label, 0) + 1
    dups = [(k, c) for k, c in counts.items() if c > 1]
    if not dups:
        return [f"无重复项：列「{g}」中各值出现次数均不超过 1（空值 {empty} 条）。"]
    dups.sort(key=lambda kv: (-kv[1], kv[0]))
    limit = len(dups) if top is None else min(top, len(dups))
    lines = [
        f"重复项（分组列：{g}，共 {len(dups)} 个值出现次数大于 1，"
        f"显示前 {limit} 个，空值 {empty} 条）："
    ]
    lines += [f"{label}：出现 {c} 次。" for label, c in dups[:limit]]
    return lines


def _duration(records, date_col, end_col, group=""):
    """计算时长统计；按 group 分组执行。

    负时长（结束早于开始）被排除在所有统计之外，只统计其条数；全部倒置时明确说明。
    """
    # 按分组收集
    groups = {}
    for r in records:
        label = _label(r, group) if group else None
        bucket = groups.get(label)
        if bucket is None:
            bucket = {"hours": [], "invalid": 0, "reverted": 0}
            groups[label] = bucket
        s = _parse_dt(r.get(date_col))
        e = _parse_dt(r.get(end_col))
        if s is None or e is None:
            bucket["invalid"] += 1
            continue
        if e < s:
            bucket["reverted"] += 1
            continue
        h = Decimal(int((e - s).total_seconds())) / Decimal(3600)
        bucket["hours"].append(h)

    if not group:
        return _duration_lines(groups.get(None, {"hours": [], "invalid": 0, "reverted": 0}), None)

    lines = []
    for label in sorted(groups, key=lambda k: (k is None, str(k) if k is not None else "")):
        bucket = groups[label]
        title = f"分组：{label}" if label is not None else "空分组"
        lines.append(f"【{title}】")
        lines.extend(_duration_lines(bucket, label))
    return lines


def _duration_lines(bucket, label):
    hours = bucket["hours"]
    invalid = bucket["invalid"]
    reverted = bucket["reverted"]
    prefix = f"分组「{label}」" if label is not None else ""
    if not hours:
        if reverted:
            total = invalid + reverted
            return [
                f"{prefix}数据不足：不存在有效时长记录（共 {total} 条，其中 "
                f"{reverted} 条为负时长/结束早于开始已被排除，无效日期 {invalid} 条），"
                f"无法计算平均时长。"
            ]
        return [f"{prefix}数据不足：没有可计算的起止时间（日期需为 YYYY-MM-DD 或 YYYY-MM-DD HH:MM:SS）。"]
    total = sum(hours, Decimal(0))
    avg = total / Decimal(len(hours))
    return [
        f"{prefix}时长：有效 {len(hours)} 条，平均 {avg:.2f} 小时，合计 {total:.2f} 小时，"
        f"最长 {max(hours):.2f} 小时，最短 {min(hours):.2f} 小时，"
        f"无效日期 {invalid} 条，负时长（结束早于开始）被排除 {reverted} 条。"
    ]
