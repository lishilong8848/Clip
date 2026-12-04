import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from lan_bitable_template_portal.portal_service import (  # noqa: E402
    MaintenancePortalService,
    NOTICE_TEXT_TEMPLATES,
    NOTICE_TIME_SEPARATOR,
    WORK_TYPE_ADJUST,
    WORK_TYPE_CHANGE,
    WORK_TYPE_MAINTENANCE,
    WORK_TYPE_POLLING,
    WORK_TYPE_POWER,
    WORK_TYPE_REPAIR,
)
from lan_bitable_template_portal.server import PortalRuntime  # noqa: E402
from upload_event_module.core.parser import extract_event_info  # noqa: E402
from upload_event_module.config import SPECIALTY_FIRE  # noqa: E402
from upload_event_module.services.feishu_service import _send_robot_message  # noqa: E402
from upload_event_module.services.handlers import NoticePayload, get_notice_handler  # noqa: E402


class NoticeTemplateTests(unittest.TestCase):
    def _assert_lines(self, text: str, expected: list[str]) -> None:
        self.assertEqual(text.splitlines(), expected)

    def test_only_fire_event_notices_skip_group_robot(self):
        handler = Mock()
        handler.send_group_robot_message.return_value = (True, "ok")

        fire_event = NoticePayload(text="event", specialty=SPECIALTY_FIRE)
        handler.build_robot_message.return_value = (
            "C楼 新增",
            "event",
            "事件通告",
            "I1",
        )
        _send_robot_message(handler, fire_event)
        handler.send_group_robot_message.assert_not_called()
        self.assertTrue(getattr(fire_event, "_clipflow_robot_skipped", False))

        handler.reset_mock()
        electric_event = NoticePayload(text="event", specialty="电气")
        _send_robot_message(handler, electric_event)
        handler.send_group_robot_message.assert_called_once()

        handler.reset_mock()
        handler.build_robot_message.return_value = (
            "C楼 开始",
            "maintenance",
            "维保通告",
            "",
        )
        fire_maintenance = NoticePayload(text="maintenance", specialty=SPECIALTY_FIRE)
        _send_robot_message(handler, fire_maintenance)
        handler.send_group_robot_message.assert_called_once()

    def test_fire_event_robot_suppression_is_sticky_after_first_upload(self):
        start = {"notice_type": "事件通告", "specialty": SPECIALTY_FIRE}
        with patch.object(
            PortalRuntime.state_store,
            "resolve_notice_identity",
            return_value=None,
        ):
            self.assertTrue(
                PortalRuntime._apply_event_group_robot_policy(
                    start,
                    action_type="upload",
                )
            )
        self.assertTrue(start["event_group_robot_suppressed"])
        self.assertEqual(start["robot_group_choice"], "skip")

        fire_update = {"notice_type": "事件通告", "specialty": SPECIALTY_FIRE}
        with patch.object(
            PortalRuntime.state_store,
            "resolve_notice_identity",
            return_value=None,
        ):
            self.assertTrue(
                PortalRuntime._apply_event_group_robot_policy(
                    fire_update,
                    action_type="update",
                )
            )
        self.assertEqual(fire_update["robot_group_choice"], "skip")

        update = {"notice_type": "事件通告", "specialty": "电气"}
        with patch.object(
            PortalRuntime.state_store,
            "resolve_notice_identity",
            return_value={"payload": {"event_group_robot_suppressed": True}},
        ):
            self.assertTrue(
                PortalRuntime._apply_event_group_robot_policy(
                    update,
                    action_type="update",
                )
            )
        self.assertEqual(update["robot_group_choice"], "skip")

    def test_maintenance_notice_text_contract(self):
        text = MaintenancePortalService.build_notice_text(
            status="开始",
            title="EA118机房A楼过滤网维护",
            start_time="2026-06-12 09:30",
            end_time="2026-06-12 18:30",
            location="A楼空调间",
            content="更换过滤网",
            reason="周期维保",
            impact="无业务影响",
            progress="准备工作已完成",
        )
        self._assert_lines(
            text,
            [
                "【维保通告】状态：开始",
                "【名称】EA118机房A楼过滤网维护",
                "【时间】2026-06-12 09:30~2026-06-12 18:30",
                "【位置】A楼空调间",
                "【内容】更换过滤网",
                "【原因】周期维保",
                "【影响】无业务影响",
                "【进度】准备工作已完成",
            ],
        )

    def test_change_notice_text_contract(self):
        text = MaintenancePortalService.build_change_notice_text(
            status="更新",
            title="EA118机房C楼蓄电池放电变更",
            level="I3",
            start_time="2026-06-12 09:00",
            end_time="2026-06-12 18:00",
            location="C楼电池室",
            content="蓄电池放电",
            reason="容量测试",
            impact="无业务影响",
            progress="执行中",
        )
        self._assert_lines(
            text,
            [
                "【变更通告】状态：更新",
                "【名称】EA118_C01机房C楼蓄电池放电变更",
                "【等级】I3",
                "【时间】2026-06-12 09:00~2026-06-12 18:00",
                "【位置】C楼电池室",
                "【内容】蓄电池放电",
                "【原因】容量测试",
                "【影响】无业务影响",
                "【进度】执行中",
            ],
        )
        info = extract_event_info(text)
        self.assertIsNotNone(info)
        self.assertEqual(info["notice_type"], "变更通告")
        self.assertEqual(info["title"], "EA118_C01机房C楼蓄电池放电变更")

    def test_repair_notice_text_contract(self):
        text = MaintenancePortalService.build_repair_notice_text(
            status="结束",
            title="EA118机房B楼恒湿机检修",
            specialty="暖通",
            level="低",
            start_time="",
            end_time="",
            location="B-418",
            content="",
            reason="循环泵故障",
            impact="无业务影响",
            progress="设备恢复正常",
            repair_device="B-418-HUM-01",
            repair_fault="循环泵",
            fault_type="设备故障",
            repair_mode="自维",
            discovery="巡检发现",
            symptom="加湿异常",
            solution="更换循环泵",
            spare_parts="无",
            fault_time="2026-06-12T10:44",
            expected_time="2026-06-12T23:30",
        )
        self._assert_lines(
            text,
            [
                "【设备检修】状态：结束",
                "【标题】EA118机房B楼恒湿机检修",
                "【地点】B-418",
                "【紧急程度】低",
                "【专业】暖通",
                "【发现故障时间】2026-06-12 10:44",
                "【期望完成时间】2026-06-12 23:30",
                "【维修设备】B-418-HUM-01",
                "【维修故障】循环泵",
                "【故障类型】设备故障",
                "【维修方式】自维",
                "【影响范围】无业务影响",
                "【故障发现方式】巡检发现",
                "【故障现象】加湿异常",
                "【故障原因】循环泵故障",
                "【解决方案】更换循环泵",
                "【备件更换情况】无",
                "【完成情况】设备恢复正常",
            ],
        )
        for internal_key in ("fault_type", "repair_mode", "discovery", "symptom"):
            self.assertNotIn(internal_key, text)
        fields = get_notice_handler("设备检修").build_update_fields(
            NoticePayload(text=text)
        )
        self.assertEqual(fields["故障原因"], "循环泵故障")
        self.assertEqual(fields["解决方案"], "更换循环泵")

    def test_repair_urgency_does_not_turn_ultra_low_into_low(self):
        handler = get_notice_handler("设备检修")
        self.assertEqual(handler._match_level("超低"), "")
        self.assertEqual(handler._match_level("低"), "低")

    def test_change_qt_upload_payload_defaults_to_i3_when_level_missing(self):
        payload = PortalRuntime._prepared_to_notice_payload(
            {
                "notice_type": "变更通告",
                "text": (
                    "【变更通告】状态：开始\n"
                    "【名称】EA118机房A楼测试变更\n"
                    "【时间】2026-06-12 09:00~2026-06-12 18:00"
                ),
            }
        )
        self.assertEqual(payload.level, "I3")

    def test_change_qt_upload_payload_respects_text_level(self):
        payload = PortalRuntime._prepared_to_notice_payload(
            {
                "notice_type": "变更通告",
                "text": (
                    "【变更通告】状态：开始\n"
                    "【名称】EA118机房A楼测试变更\n"
                    "【等级】中风险\n"
                    "【时间】2026-06-12 09:00~2026-06-12 18:00"
                ),
            }
        )
        self.assertEqual(payload.level, "I2")

    def test_message_batch_does_not_merge_all_scope_maintenance(self):
        original_service = PortalRuntime.service

        class DummyService:
            def get_job(self, job_id):
                return {
                    "job_id": job_id,
                    "request": {
                        "work_type": "maintenance",
                        "scope": "ALL",
                    },
                }

        try:
            PortalRuntime.service = DummyService()
            self.assertEqual(
                PortalRuntime._collect_message_batch_job_ids("job_primary"),
                ["job_primary"],
            )
        finally:
            PortalRuntime.service = original_service

    def test_simple_notice_text_contracts_do_not_include_backend_only_fields(self):
        cases = [
            (
                WORK_TYPE_POWER,
                "开始",
                {
                    "title": "EA118机房E楼上电通告",
                    "cabinet": "E-201 B01",
                    "quantity": "2",
                    "progress": "准备上电",
                },
                [
                    "【上电通告】状态：开始",
                    "【名称】EA118机房E楼上电通告",
                    "【时间】2026-06-12 09:00~2026-06-12 18:00",
                    "【柜号】E-201 B01",
                    "【数量】2",
                    "【进度】准备上电",
                ],
            ),
            (
                WORK_TYPE_POLLING,
                "更新",
                {
                    "title": "EA118机房B楼制冷单元轮巡通告",
                    "device": "B-127制冷单元",
                    "content": "3号轮巡至2号运行",
                    "impact": "无业务影响",
                    "progress": "轮巡中",
                },
                [
                    "【设备轮巡】状态：更新",
                    "【标题】EA118机房B楼制冷单元轮巡通告",
                    "【时间】2026-06-12 09:00~2026-06-12 18:00",
                    "【设备】B-127制冷单元",
                    "【内容】3号轮巡至2号运行",
                    "【影响】无业务影响",
                    "【进度】轮巡中",
                ],
            ),
            (
                WORK_TYPE_ADJUST,
                "结束",
                {
                    "title": "EA118机房D楼空调调整通告",
                    "location": "D-440",
                    "content": "调整空调参数",
                    "reason": "环境优化",
                    "impact": "无业务影响",
                    "progress": "调整完成",
                },
                [
                    "【设备调整】状态：结束",
                    "【名称】EA118机房D楼空调调整通告",
                    "【时间】2026-06-12 09:00~2026-06-12 18:00",
                    "【位置】D-440",
                    "【内容】调整空调参数",
                    "【原因】环境优化",
                    "【影响】无业务影响",
                    "【进度】调整完成",
                ],
            ),
        ]
        for work_type, status, values, expected in cases:
            with self.subTest(work_type=work_type):
                text = MaintenancePortalService.build_simple_notice_text(
                    work_type=work_type,
                    status=status,
                    title=values.get("title", ""),
                    start_time="2026-06-12 09:00",
                    end_time="2026-06-12 18:00",
                    building="D楼",
                    specialty="电气",
                    location=values.get("location", ""),
                    content=values.get("content", ""),
                    reason=values.get("reason", ""),
                    impact=values.get("impact", ""),
                    progress=values.get("progress", ""),
                    device=values.get("device", ""),
                    cabinet=values.get("cabinet", ""),
                    quantity=values.get("quantity", ""),
                )
                self._assert_lines(text, expected)
                self.assertNotIn("【楼栋】", text)
                self.assertNotIn("【专业】", text)
                self.assertNotIn("【维保周期】", text)
                self.assertNotIn("record_id", text)
                self.assertNotIn("target_record_id", text)
                self.assertNotIn("source_record_id", text)

    def test_generated_notice_text_never_leaks_internal_field_keys(self):
        samples = [
            MaintenancePortalService.build_notice_text(
                status="开始",
                title="测试维保",
                start_time="2026-06-12T09:30",
                end_time="2026-06-12T18:30",
                location="测试位置",
                content="测试内容",
                reason="测试原因",
                impact="测试影响",
                progress="测试进度",
            ),
            MaintenancePortalService.build_change_notice_text(
                status="更新",
                title="测试变更",
                level="I3",
                start_time="2026-06-12T09:30",
                end_time="2026-06-12T18:30",
                location="测试位置",
                content="测试内容",
                reason="测试原因",
                impact="测试影响",
                progress="测试进度",
            ),
            MaintenancePortalService.build_repair_notice_text(
                status="更新",
                title="测试检修",
                specialty="电气",
                level="低",
                start_time="",
                end_time="",
                location="测试地点",
                content="",
                reason="测试故障原因",
                impact="测试影响范围",
                progress="测试完成情况",
                repair_device="测试设备",
                repair_fault="测试故障",
                fault_type="设备故障",
                repair_mode="自维",
                discovery="告警发现",
                symptom="测试现象",
                solution="测试方案",
                spare_parts="无",
                fault_time="2026-06-12T10:44",
                expected_time="2026-06-12T23:30",
            ),
            MaintenancePortalService.build_simple_notice_text(
                work_type=WORK_TYPE_POWER,
                status="开始",
                title="测试上电",
                start_time="2026-06-12T09:30",
                end_time="2026-06-12T18:30",
                building="A楼",
                specialty="电气",
                cabinet="A01",
                quantity="2",
                progress="测试进度",
            ),
            MaintenancePortalService.build_simple_notice_text(
                work_type=WORK_TYPE_POLLING,
                status="开始",
                title="测试轮巡",
                start_time="2026-06-12T09:30",
                end_time="2026-06-12T18:30",
                building="A楼",
                specialty="暖通",
                device="测试设备",
                content="测试内容",
                impact="测试影响",
                progress="测试进度",
            ),
            MaintenancePortalService.build_simple_notice_text(
                work_type=WORK_TYPE_ADJUST,
                status="开始",
                title="测试调整",
                start_time="2026-06-12T09:30",
                end_time="2026-06-12T18:30",
                building="A楼",
                specialty="暖通",
                location="测试位置",
                content="测试内容",
                reason="测试原因",
                impact="测试影响",
                progress="测试进度",
            ),
        ]
        forbidden = (
            "fault_type",
            "repair_mode",
            "discovery",
            "symptom",
            "record_id",
            "target_record_id",
            "source_record_id",
            "T09:",
            "T10:",
            "T18:",
            "T23:",
        )
        for text in samples:
            with self.subTest(text=text.splitlines()[0]):
                for token in forbidden:
                    self.assertNotIn(token, text)

    def test_all_notice_templates_use_unified_time_separator(self):
        self.assertEqual(NOTICE_TIME_SEPARATOR, "~")

    def test_final_prepared_fields_are_the_single_text_source(self):
        common = {
            "status": "更新",
            "title": "测试通告",
            "start_time": "2026-07-22T09:30",
            "end_time": "2026-07-22T18:30",
            "building": "A楼",
            "specialty": "电气",
            "location": "A楼",
            "content": "测试内容",
            "reason": "测试原因",
            "impact": "无影响",
            "progress": "测试进度",
            "text": "旧文本 2026-07-22 18:00",
        }
        cases = [
            {**common, "work_type": WORK_TYPE_MAINTENANCE, "notice_type": "维保通告"},
            {
                **common,
                "work_type": WORK_TYPE_CHANGE,
                "notice_type": "变更通告",
                "level": "I3",
            },
            {
                **common,
                "work_type": WORK_TYPE_REPAIR,
                "notice_type": "设备检修",
                "level": "低",
                "fault_time": "2026-07-22T09:30",
                "expected_time": "2026-07-22T18:30",
                "repair_device": "测试设备",
                "repair_fault": "测试故障",
                "fault_type": "设备故障",
                "repair_mode": "自维",
                "discovery": "巡检发现",
                "symptom": "测试现象",
                "solution": "测试方案",
                "spare_parts": "无",
            },
            {
                **common,
                "work_type": WORK_TYPE_POWER,
                "notice_type": "上电通告",
                "cabinet": "A-101",
                "quantity": "2",
            },
            {
                **common,
                "work_type": WORK_TYPE_POLLING,
                "notice_type": "设备轮巡",
                "device": "测试设备",
            },
            {**common, "work_type": WORK_TYPE_ADJUST, "notice_type": "设备调整"},
        ]
        for prepared in cases:
            with self.subTest(work_type=prepared["work_type"]):
                synchronized = MaintenancePortalService._synchronize_prepared_notice_text(
                    dict(prepared)
                )
                self.assertIn("18:30", synchronized["text"])
                self.assertNotIn("18:00", synchronized["text"])
                upload_payload = PortalRuntime._prepared_to_notice_payload(synchronized)
                self.assertEqual(upload_payload.text, synchronized["text"])

    def test_full_width_time_colon_does_not_lose_minutes(self):
        self.assertEqual(
            MaintenancePortalService._format_input_datetime(
                "2026年7月22日18：30"
            ),
            "2026年7月22日18:30",
        )

    def test_target_candidate_match_reason_is_readable(self):
        reason = MaintenancePortalService._target_candidate_match_reason(
            date_matched=True,
            title_matched=True,
            business_match_count=2,
            building_matched=True,
            status="进行中",
        )
        self.assertIn("时间匹配", reason)
        self.assertIn("标题匹配", reason)
        self.assertIn("内容字段匹配 2 项", reason)
        self.assertIn("楼栋匹配", reason)
        self.assertIn("未结束优先", reason)

    def test_candidate_result_meta_distinguishes_returned_and_total(self):
        visible, meta = MaintenancePortalService._candidate_result_meta(
            [{"record_id": str(index)} for index in range(5)],
            limit=3,
        )
        self.assertEqual(len(visible), 3)
        self.assertEqual(meta["count"], 3)
        self.assertEqual(meta["returned_count"], 3)
        self.assertEqual(meta["total_matched"], 5)
        self.assertEqual(meta["limit"], 3)
        self.assertTrue(meta["limited"])
        for work_type in (
            WORK_TYPE_MAINTENANCE,
            WORK_TYPE_CHANGE,
            WORK_TYPE_POWER,
            WORK_TYPE_POLLING,
            WORK_TYPE_ADJUST,
        ):
            with self.subTest(work_type=work_type):
                fields = dict(NOTICE_TEXT_TEMPLATES[work_type]["fields"])
                self.assertEqual(fields.get("时间"), "time_range")
        repair_labels = [label for label, _ in NOTICE_TEXT_TEMPLATES[WORK_TYPE_REPAIR]["fields"]]
        self.assertIn("发现故障时间", repair_labels)
        self.assertIn("期望完成时间", repair_labels)
        self.assertNotIn("时间", repair_labels)


if __name__ == "__main__":
    unittest.main()
