import unittest
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parent))
from openclaw_service.assistant.lighthouse_queries import date_window

FIXED_TODAY = date(2026, 12, 31)
DECEMBER = (date(2026, 12, 1), date(2026, 12, 31))
BUSINESS_IDS = (
    "WH261201-611324",
    "SJ-261211-3570",
    "BG-261211-382",
    "WH261202-510170",
)


class DateWindowBusinessIdTestCase(unittest.TestCase):
    def test_business_ids_are_not_dates_and_coexist_with_normal_dates(self):
        for business_id in BUSINESS_IDS:
            with self.subTest(business_id=business_id):
                self.assertIsNone(date_window(business_id, today=FIXED_TODAY))

        for business_id in BUSINESS_IDS:
            for normal_text in ("2026年12月", "本月", "2026-12-01至2026-12-31"):
                with self.subTest(business_id=business_id, normal_text=normal_text):
                    text = f"单号{business_id}，请查{normal_text}的数据"
                    self.assertEqual(date_window(text, today=FIXED_TODAY), DECEMBER)


if __name__ == "__main__":
    unittest.main()
