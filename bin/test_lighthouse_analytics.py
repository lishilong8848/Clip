"""lighthouse_analytics.analyze 的单元测试。"""

import time
import unittest

import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
from openclaw_service.assistant.lighthouse_analytics import analyze

ROWS = [
    {"日期": "2024-12-01", "地区": "北京", "金额": "100", "结束": "2024-12-01 10:30:00"},
    {"日期": "2024-12-15 08:00:00", "地区": "北京", "金额": "50", "结束": "2024-12-01 10:30:00"},
    {"日期": "2024-12-20", "地区": "上海", "金额": "", "结束": "2024-12-20 12:00:00"},
    {"日期": "2024-13-01", "地区": "上海", "金额": "30", "结束": "2024-12-20 12:00:00"},
    {"日期": "2025-01-03", "地区": "上海", "金额": "80", "结束": "2025-01-03 03:00:00"},
    {"日期": "2025-01-04", "地区": "北京", "金额": "20", "结束": ""},
    {"日期": "bad-date", "地区": "北京", "金额": "10", "结束": "2025-01-04 00:00:00"},
    {"日期": "2025-01-05", "地区": "北京", "金额": "10", "结束": "2025-01-04 23:00:00"},
]


class TestAnalyze(unittest.TestCase):
    # ---------- trend ----------

    def test_trend_monthly_counts_and_sum(self):
        lines = analyze(ROWS, "trend", metric="金额", date="日期")
        self.assertEqual(len(lines), 2)
        self.assertIn("2024-12，金额（求和）：150", lines[0])
        self.assertIn("条数：3，空值：1", lines[0])  # 12-01 / 12-15 / 12-20 均计入条数
        self.assertIn("2025-01，金额（求和）：110", lines[1])
        self.assertIn("条数：3，空值：0", lines[1])

    def test_trend_without_metric_counts_rows(self):
        lines = analyze(ROWS, "trend", date="日期")
        self.assertIn("2024-12，条数：3", lines[0])  # 12-01 / 12-15 / 12-20（2024-13-01 无效）
        self.assertIn("2025-01，条数：3", lines[1])  # bad-date 被忽略

    def test_trend_month_all_empty_metric_is_not_reported_as_zero(self):
        rows = [
            {"日期": "2025-02-01", "金额": ""},
            {"日期": "2025-02-02", "金额": "abc"},
            {"日期": "2025-02-03", "金额": "1e9999999999"},
            {"日期": "2025-03-01", "金额": "5"},
        ]
        lines = analyze(rows, "trend", metric="金额", date="日期")
        self.assertEqual(len(lines), 2)
        # 全部指标为空/非法时不要说总量为 0
        self.assertNotIn("：0", lines[0].split("，条数")[0])
        self.assertIn("无有效指标", lines[0])
        self.assertIn("条数：3，空值：3", lines[0])
        # 有有效指标的月份仍正常显示求和
        self.assertIn("2025-03，金额（求和）：5", lines[1])

    def test_trend_is_linear_once_per_month(self):
        rows = [
            {"日期": f"2025-{m:02d}-01", "金额": "1"}
            for m in range(1, 13)
            for _ in range(200)
        ]  # 2400 行，覆盖 12 个月
        start = time.perf_counter()
        lines = analyze(rows, "trend", metric="金额", date="日期")
        elapsed = time.perf_counter() - start
        self.assertEqual(len(lines), 12)
        self.assertIn("金额（求和）：200", lines[0])
        self.assertLess(elapsed, 2.0, f"trend 似乎为平方级耗时：{elapsed:.2f}s")

    # ---------- yoy / mom ----------

    def test_yoy_cross_year(self):
        rows = [
            {"日期": "2024-12-10", "金额": "100"},
            {"日期": "2024-12-11", "金额": "100"},
            {"日期": "2025-12-01", "金额": "250"},
        ]
        lines = analyze(rows, "yoy", metric="金额", date="日期", period="2025-12")
        self.assertEqual(len(lines), 1)
        self.assertIn("同比：2025-12 金额（求和） 250，对比期 2024-12 金额（求和） 200", lines[0])
        self.assertIn("变化：25.00%", lines[0])

    def test_mom_cross_year(self):
        rows = [
            {"日期": "2024-12-01", "金额": "200"},
            {"日期": "2025-01-01", "金额": "100"},
        ]
        lines = analyze(rows, "mom", metric="金额", date="日期", period="2025-01")
        self.assertIn("对比期 2024-12", lines[0])
        self.assertIn("变化：-50.00%", lines[0])

    def test_zero_denominator_no_percentage(self):
        rows = [
            {"日期": "2024-12-01", "金额": "0"},
            {"日期": "2025-12-01", "金额": "50"},
        ]
        lines = analyze(rows, "yoy", metric="金额", date="日期", period="2025-12")
        self.assertIn("分母为零无法计算百分比", lines[0])
        self.assertNotIn("变化：", lines[0])

    def test_missing_base_period_is_not_zero(self):
        rows = [
            {"日期": "2025-12-01", "金额": "50"},
            {"日期": "2025-11-01", "金额": "10"},
        ]
        lines = analyze(rows, "yoy", metric="金额", date="日期", period="2025-12")
        self.assertIn("数据不足", lines[0])
        self.assertIn("2024-12", lines[0])

    def test_compare_base_all_empty_is_not_zero_denominator(self):
        rows = [
            {"日期": "2024-12-01", "金额": ""},
            {"日期": "2025-12-01", "金额": "50"},
        ]
        lines = analyze(rows, "yoy", metric="金额", date="日期", period="2025-12")
        self.assertIn("数据不足", lines[0])
        self.assertNotIn("分母为零", lines[0])

    def test_compare_current_all_empty_is_insufficient(self):
        rows = [
            {"日期": "2024-12-01", "金额": "50"},
            {"日期": "2025-12-01", "金额": "abc"},
        ]
        lines = analyze(rows, "yoy", metric="金额", date="日期", period="2025-12")
        self.assertIn("数据不足", lines[0])

    def test_invalid_dates_are_ignored_even_if_earlier_month(self):
        lines = analyze(ROWS, "trend", metric="金额", date="日期")
        joined = "\n".join(lines)
        self.assertNotIn("2024-13", joined)

    # ---------- duration ----------

    def test_duration_hours_excludes_reverted(self):
        rows = [
            {"日期": "2025-01-01 00:00:00", "结束": "2025-01-01 10:30:00"},  # 10.5
            {"日期": "2025-01-02", "结束": "2025-01-02 01:30:00"},  # 1.5
            {"日期": "2025-01-05 00:00:00", "结束": "2025-01-04 23:00:00"},  # -1.0，倒置
            {"日期": "not-a-date", "结束": "2025-01-04 00:00:00"},  # 无效
        ]
        lines = analyze(rows, "duration", date="日期", end="结束")
        self.assertEqual(len(lines), 1)
        text = lines[0]
        # 负时长不得参与任何统计（条数/合计/平均/最长/最短）
        self.assertIn("有效 2 条", text)
        self.assertIn("平均 6.00 小时", text)
        self.assertIn("合计 12.00 小时", text)
        self.assertIn("最长 10.50 小时", text)
        self.assertIn("最短 1.50 小时", text)
        self.assertNotIn("-1.00", text)
        self.assertIn("无效日期 1 条", text)
        self.assertIn("负时长（结束早于开始）被排除 1 条", text)

    def test_duration_zero_is_valid(self):
        rows = [{"日期": "2025-01-01 00:00:00", "结束": "2025-01-01 00:00:00"}]
        lines = analyze(rows, "duration", date="日期", end="结束")
        self.assertIn("有效 1 条", lines[0])
        self.assertIn("平均 0.00 小时", lines[0])
        self.assertIn("被排除 0 条", lines[0])

    def test_duration_all_reverted_explains(self):
        rows = [
            {"日期": "2025-01-02", "结束": "2025-01-01"},
            {"日期": "2025-01-05 00:00:00", "结束": "2025-01-04 23:00:00"},
        ]
        lines = analyze(rows, "duration", date="日期", end="结束")
        text = lines[0]
        self.assertIn("数据不足", text)
        self.assertIn("2 条为负时长/结束早于开始已被排除", text)
        # 全部倒置时不应产出任何平均/合计/最长/最短统计值
        self.assertNotIn("平均 ", text)
        self.assertNotIn("合计", text)
        self.assertNotIn("最长", text)
        self.assertNotIn("最短", text)
        for bad in ("-1.00", "-0.00", "-24.00"):
            self.assertNotIn(bad, text)

    def test_duration_requires_columns(self):
        lines = analyze(ROWS, "duration", date="日期")
        self.assertIn("错误", lines[0])

    def test_duration_missing_end_date_not_default(self):
        rows = [{"日期": "2025-01-01", "结束": ""}, {"日期": "2025-01-02", "结束": None}]
        lines = analyze(rows, "duration", date="日期", end="结束")
        self.assertIn("数据不足", lines[0])

    def test_duration_grouped(self):
        rows = [
            {"日期": "2025-01-01 00:00:00", "结束": "2025-01-01 10:00:00", "部门": "A"},  # 10
            {"日期": "2025-01-01 00:00:00", "结束": "2025-01-01 12:00:00", "部门": "A"},  # 12
            {"日期": "2025-01-01 00:00:00", "结束": "2025-01-01 02:00:00", "部门": "B"},  # 2
            {"日期": "2025-01-02 00:00:00", "结束": "2025-01-01 00:00:00", "部门": "B"},  # -24，倒置
            {"日期": "bad", "结束": "2025-01-01 00:00:00", "部门": "A"},  # 无效
        ]
        lines = analyze(rows, "duration", group="部门", date="日期", end="结束")
        text = "\n".join(lines)
        # A 组：10 与 12，平均 11，合计 22，无效 1，倒置 0
        self.assertIn("【分组：A】", text)
        self.assertIn("分组「A」时长：有效 2 条，平均 11.00 小时，合计 22.00 小时", text)
        self.assertIn("分组「A」时长：有效 2 条，平均 11.00 小时，合计 22.00 小时，最长 12.00 小时，最短 10.00 小时，无效日期 1 条，负时长（结束早于开始）被排除 0 条。", text)
        # B 组：仅 2，-24 被排除且不拉低平均
        self.assertIn("【分组：B】", text)
        self.assertIn("分组「B」时长：有效 1 条，平均 2.00 小时，合计 2.00 小时，最长 2.00 小时，最短 2.00 小时，无效日期 0 条，负时长（结束早于开始）被排除 1 条。", text)
        self.assertNotIn("-24", text)

    def test_duration_group_with_all_reverted_member(self):
        rows = [
            {"日期": "2025-01-01", "结束": "2025-01-02", "部门": "A"},
            {"日期": "2025-01-02", "结束": "2025-01-01", "部门": "B"},
        ]
        lines = analyze(rows, "duration", group="部门", date="日期", end="结束")
        text = "\n".join(lines)
        self.assertIn("分组「B」数据不足", text)
        self.assertIn("1 条为负时长/结束早于开始已被排除", text)
        self.assertIn("分组「A」时长：有效 1 条", text)

    # ---------- rank ----------

    def test_rank_without_metric_counts_rows(self):
        rows = [
            {"地区": "北京"},
            {"地区": "北京"},
            {"地区": "北京"},
            {"地区": "上海"},
            {"地区": "上海"},
            {"地区": "广州"},
            {"地区": ""},
        ]
        lines = analyze(rows, "rank", group="地区", top=2)
        self.assertIn("按 条数 降序", lines[0])
        self.assertIn("共 3 组，显示前 2 组，空分组 1 条", lines[0])
        self.assertEqual(len(lines), 3)
        self.assertEqual(lines[1], "第1名：北京，条数：3。")
        self.assertEqual(lines[2], "第2名：上海，条数：2。")

    def test_all_empty_metric_group_is_not_ranked_as_zero(self):
        rows = [
            {"地区": "北京", "金额": ""},
            {"地区": "北京", "金额": "abc"},
            {"地区": "上海", "金额": "30"},
        ]
        lines = analyze(rows, "rank", metric="金额", group="地区", date="日期")
        text = "\n".join(lines)
        self.assertIn("第1名：上海，金额（求和）：30", text)
        self.assertNotIn("第1名：北京", text)
        self.assertNotIn("第2名：北京", text)
        self.assertIn("共 1 组", lines[0])
        self.assertIn("1 组指标全空/非数值未参与排名", lines[0])

    def test_all_groups_all_empty_metric(self):
        rows = [
            {"地区": "北京", "金额": ""},
            {"地区": "上海", "金额": "abc"},
        ]
        lines = analyze(rows, "rank", metric="金额", group="地区")
        self.assertIn("数据不足", lines[0])
        self.assertIn("没有有效的「金额」数值", lines[0])

    def test_rank_descending_with_tie_and_top(self):
        rows = [
            {"地区": "北京", "金额": "20"},
            {"地区": "上海", "金额": "50"},
            {"地区": "广州", "金额": "50"},
            {"地区": "深圳", "金额": "5"},
            {"地区": "", "金额": "999"},
        ]
        lines = analyze(rows, "rank", metric="金额", group="地区", top=2)
        self.assertIn("共 4 组，显示前 2 组，空分组 1 条", lines[0])
        self.assertEqual(len(lines), 3)
        self.assertIn("第1名：上海", lines[1])
        self.assertIn("第2名：广州", lines[2])

    def test_rank_without_group_rejected(self):
        lines = analyze(ROWS, "rank", metric="金额")
        self.assertIn("必须指定 group", lines[0])

    def test_top_none_is_no_error_and_no_truncation(self):
        rows = [
            {"地区": "北京", "金额": "10"},
            {"地区": "上海", "金额": "20"},
            {"地区": "广州", "金额": "30"},
        ]
        for metric in ("金额", ""):
            lines = analyze(rows, "rank", metric=metric, group="地区", top=None)
            self.assertEqual(lines[0], lines[0])  # 无异常
            self.assertNotIn("错误", lines[0])
            self.assertIn("显示前 3 组", lines[0])
            self.assertEqual(len(lines), 4)
        # repeat 同样支持 top=None
        dup_rows = [{"编号": "a"}, {"编号": "a"}, {"编号": "b"}, {"编号": "b"}, {"编号": "c"}, {"编号": "c"}]
        lines = analyze(dup_rows, "repeat", group="编号", top=None)
        self.assertIn("显示前 3 个", lines[0])
        self.assertEqual(len(lines), 4)

    def test_top_invalid_values(self):
        for top in (0, -1, True, 2.5, "3"):
            lines = analyze(ROWS, "rank", group="地区", top=top)
            self.assertIn("top 必须为正整数", lines[0])

    # ---------- repeat ----------

    def test_repeat_only_counts_greater_than_one(self):
        rows = [
            {"编号": "a"}, {"编号": "a"}, {"编号": "a"},
            {"编号": "b"}, {"编号": "c"}, {"编号": "c"},
            {"编号": ""},
        ]
        lines = analyze(rows, "repeat", group="编号")
        self.assertIn("共 2 个值出现次数大于 1", lines[0])
        self.assertIn("a：出现 3 次", lines[1])
        self.assertIn("c：出现 2 次", lines[2])
        self.assertIn("空值 1 条", lines[0])

    def test_repeat_no_duplicates(self):
        lines = analyze([{"编号": "a"}, {"编号": "b"}], "repeat", group="编号")
        self.assertIn("无重复项", lines[0])

    # ---------- period / op / 基础校验 ----------

    def test_period_required_and_validated(self):
        self.assertIn("必须指定 period", analyze(ROWS, "yoy", date="日期")[0])
        self.assertIn("YYYY-MM", analyze(ROWS, "mom", date="日期", period="2025-13")[0])

    def test_empty_rows_and_bad_op(self):
        self.assertIn("数据不足", analyze([], "trend", date="日期")[0])
        self.assertIn("不支持的 op", analyze(ROWS, "unknown")[0])

    # ---------- Decimal 安全 ----------

    def test_decimal_precision(self):
        rows = [
            {"日期": "2025-01-01", "金额": "0.1"},
            {"日期": "2025-01-01", "金额": "0.2"},
        ]
        lines = analyze(rows, "trend", metric="金额", date="日期")
        self.assertIn("金额（求和）：0.3", lines[0])

    def test_huge_exponent_rejected_fast(self):
        rows = [
            {"日期": "2025-01-01", "金额": "1e9999999999"},
            {"日期": "2025-01-01", "金额": "1"},
        ]
        start = time.perf_counter()
        lines = analyze(rows, "trend", metric="金额", date="日期")
        elapsed = time.perf_counter() - start
        self.assertIn("金额（求和）：1，", lines[0])
        self.assertIn("空值：1", lines[0])
        self.assertLess(elapsed, 1.0, f"拒绝 1e9999999999 过慢：{elapsed:.2f}s")

    def test_scientific_and_non_plain_forms_rejected(self):
        bad_inputs = [
            "1e3", "1E3", "1e9999999999", "inf", "-Infinity", "NaN", "sNaN",
            "0x10", "1_000", "1.2.3", ".", "+", "", "1,000", "  ",
        ]
        for text in bad_inputs:
            rows = [
                {"日期": "2025-01-01", "金额": text},
                {"日期": "2025-01-01", "金额": "5"},
            ]
            lines = analyze(rows, "trend", metric="金额", date="日期")
            self.assertIn("金额（求和）：5，", lines[0], f"{text!r} 应被当作空值/非数值")
            self.assertIn("空值：1", lines[0], f"{text!r} 应被当作空值/非数值")

    def test_decimal_plain_chars_only_and_accepts_plus_minus(self):
        # 纯数字字符（允许前导符号与小数点）应被接受
        cases = {
            "+12": "12.5",  # 用于校验可解析，不参与求和
            "-3.5": None,
            "0.123456": None,
            ".5": None,
            "00012.50": None,
        }
        rows = [{"日期": "2025-01-01", "金额": s} for s in cases]
        lines = analyze(rows, "trend", metric="金额", date="日期")
        self.assertIn("空值：0", lines[0])
        self.assertIn("条数：5", lines[0])
        # +12 - 3.5 + 0.123456 + 0.5 + 12.5 = 21.623456
        self.assertIn("金额（求和）：21.623456", lines[0])

    def test_decimal_size_and_scale_limits(self):
        # 边界内：20 位整数、6 位小数均可正常解析
        ok_rows = [
            {"日期": "2025-01-01", "金额": "12345678901234567890"},  # 20 位整数且在 10**20 内
            {"日期": "2025-01-01", "金额": "0.123456"},  # 6 位小数
        ]
        lines = analyze(ok_rows, "trend", metric="金额", date="日期")
        self.assertIn("空值：0", lines[0])
        self.assertIn("金额（求和）：12345678901234567890.123456", lines[0])

        # 恰好 10**20（21 位）是上限，允许
        lines = analyze(
            [
                {"日期": "2025-01-01", "金额": "100000000000000000000"},
                {"日期": "2025-01-01", "金额": "1"},
            ],
            "trend", metric="金额", date="日期",
        )
        self.assertIn("空值：0", lines[0])
        self.assertIn("金额（求和）：100000000000000000001", lines[0])

        # 超过上限 10**20（即便 21 位整数）、超长整数、7 位小数、带小数的 10**20+ 都要拒绝
        rejected = [
            "100000000000000000001",       # 大于 10**20（21 位）
            "999999999999999999999",
            "-100000000000000000001",
            "100000000000000000000.1",     # 大于 10**20（带小数）
            "1" + "0" * 30,                # 超长整数
            "0.1234567",                   # 7 位小数
            "1e9999999999",
        ]
        for text in rejected:
            rows = [
                {"日期": "2025-01-01", "金额": text},
                {"日期": "2025-01-01", "金额": "1"},
            ]
            lines = analyze(rows, "trend", metric="金额", date="日期")
            self.assertIn("金额（求和）：1，", lines[0], f"{text!r} 应被拒绝")
            self.assertIn("空值：1", lines[0], f"{text!r} 应被拒绝")

        # 前导零不应导致误判：前导零不计入整数位数
        lines = analyze(
            [
                {"日期": "2025-01-01", "金额": "00" + "12345678901234567890"},
                {"日期": "2025-01-01", "金额": "1"},
            ],
            "trend", metric="金额", date="日期",
        )
        self.assertIn("空值：0", lines[0])
        self.assertIn("金额（求和）：12345678901234567891", lines[0])


if __name__ == "__main__":
    unittest.main()
