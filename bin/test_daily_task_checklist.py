# -*- coding: utf-8 -*-
from __future__ import annotations

import datetime as dt
import json
import sys
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch


BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from lan_bitable_template_portal.portal_service import (  # noqa: E402
    MaintenancePortalService,
    PortalError,
    REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME,
    REPAIR_SNAPSHOT_SOURCE_FOLLOWUPS,
    REPAIR_SNAPSHOT_SOURCE_PROJECTS,
)
from upload_event_module.services import robot_webhook  # noqa: E402


TEST_DATE = "2026-07-28"


class _DailyTaskStore:
    def __init__(self) -> None:
        self.documents: dict[tuple[str, str], dict[str, Any]] = {}
        self.repair_snapshots = {
            REPAIR_SNAPSHOT_SOURCE_PROJECTS: [
                {
                    "record_id": "rec_project_private",
                    "created_time": f"{TEST_DATE} 09:00",
                    "display_fields": {
                        "维修名称": "E楼冷机维修",
                        "所属数据中心/楼栋-使用": "南通E楼",
                        "所属专业": "暖通",
                        "流程": "维修中",
                    },
                    "raw_fields": {},
                }
            ],
            REPAIR_SNAPSHOT_SOURCE_FOLLOWUPS: [
                {
                    "record_id": "rec_followup_private",
                    "created_time": f"{TEST_DATE} 10:00",
                    "display_fields": {
                        REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME: (
                            "rec_project_private"
                        ),
                        "创建时间": f"{TEST_DATE} 10:00",
                        "维修进度": "60%",
                    },
                    "raw_fields": {
                        REPAIR_FOLLOWUP_PARENT_ID_FIELD_NAME: (
                            "rec_project_private"
                        )
                    },
                }
            ],
        }
        self.water_record = {
            "record_id": "rec_water_private",
            "building": "E楼",
            "meter": "总水表",
            "frequency": "每日",
            "shift": "白班",
            "statistic_date": TEST_DATE,
            "created_time": f"{TEST_DATE} 07:30",
            "computed_usage": 12.5,
            "meter_value": 123.5,
            "previous_value_text": "120",
        }
        self.previous_water_record = {
            "record_id": "rec_water_previous",
            "meter_value": 110,
            "statistic_date": "2026-07-27",
        }
        self.previous_water_lookup: dict[str, Any] = {}
        self.audits = [
            {
                "audit_id": "audit_mop_private",
                "domain": "mop",
                "action": "upload_signed",
                "status": "success",
                "scope": "E",
                "source_record_id": "rec_maintenance_private",
                "metadata": {"file_name": "E楼冷机维护单.xlsx"},
                "completed_at": 1785196800.0,
                "updated_at": 1785196800.0,
                "started_at": 1785196799.0,
            },
            {
                "audit_id": "audit_water_private",
                "domain": "water_consumption",
                "action": "create_record",
                "status": "success",
                "scope": "E",
                "target_record_id": "rec_water_private",
                "metadata": {},
                "completed_at": 1785180000.0,
                "updated_at": 1785180000.0,
                "started_at": 1785179999.0,
            },
        ]

    def get_document(self, namespace: str, key: str) -> dict[str, Any] | None:
        payload = self.documents.get((namespace, key))
        return dict(payload) if isinstance(payload, dict) else None

    def put_document(
        self, namespace: str, key: str, payload: dict[str, Any]
    ) -> None:
        self.documents[(namespace, key)] = dict(payload)

    def list_documents(
        self, namespace: str, **_kwargs: Any
    ) -> list[dict[str, Any]]:
        return [
            {"key": key, "payload": dict(payload)}
            for (stored_namespace, key), payload in self.documents.items()
            if stored_namespace == namespace
        ]

    def get_repair_snapshot(
        self, source_key: str, **_kwargs: Any
    ) -> dict[str, Any]:
        return {"records": list(self.repair_snapshots.get(source_key, []))}

    def list_business_operation_audits(
        self,
        *,
        domain: str = "",
        scope: str = "",
        **_kwargs: Any,
    ) -> list[dict[str, Any]]:
        return [
            dict(item)
            for item in self.audits
            if (not domain or item.get("domain") == domain)
            and (not scope or item.get("scope") == scope)
        ]

    def query_water_consumption_records(
        self, **_kwargs: Any
    ) -> dict[str, Any]:
        return {
            "records": [dict(self.water_record)],
            "total": 1,
            "has_more": False,
        }

    def get_water_consumption_record(
        self, record_id: str
    ) -> dict[str, Any] | None:
        return (
            dict(self.water_record)
            if record_id == self.water_record["record_id"]
            else None
        )

    def find_previous_water_consumption_record(
        self, **kwargs: Any
    ) -> dict[str, Any] | None:
        self.previous_water_lookup = dict(kwargs)
        return dict(self.previous_water_record)


class DailyTaskChecklistTests(unittest.TestCase):
    @staticmethod
    def _card_text(card: dict[str, Any]) -> str:
        parts: list[str] = []

        def collect(value: Any) -> None:
            if isinstance(value, dict):
                for key, item in value.items():
                    if key == "content" and isinstance(item, str):
                        parts.append(item)
                    else:
                        collect(item)
            elif isinstance(value, list):
                for item in value:
                    collect(item)

        collect(card)
        return "\n".join(parts)

    def _service(self) -> MaintenancePortalService:
        service = object.__new__(MaintenancePortalService)
        service._state_store = _DailyTaskStore()
        service._repair_snapshots_enabled = True
        service._load_day_summary_locked = lambda day=None: {  # type: ignore[method-assign]
            "date": day or TEST_DATE,
            "items": [
                {
                    "key": "notice-private",
                    "work_type": "maintenance",
                    "notice_type": "维保通告",
                    "title": "E楼月度维护",
                    "building": "E楼",
                    "building_codes": ["E"],
                    "specialty": "电气",
                    "status": "进行中",
                    "started_at": f"{TEST_DATE} 08:00",
                    "actions": [
                        {
                            "action": "start",
                            "time": f"{TEST_DATE} 08:00",
                        }
                    ],
                }
            ],
        }
        service.get_event_monthly_snapshot = lambda **_kwargs: {  # type: ignore[method-assign]
            "records": [
                {
                    "source_record_id": "rec_event_private",
                    "title": "E楼UPS告警",
                    "alarm_desc": "E楼UPS告警",
                    "building": "E楼",
                    "building_codes": ["E"],
                    "specialty": "电气",
                    "level": "I3",
                    "occurrence_time": f"{TEST_DATE} 08:30",
                    "status": "处理中",
                }
            ]
        }
        return service

    def test_daily_tasks_are_grouped_and_do_not_expose_record_ids(self) -> None:
        payload = self._service().get_daily_task_checklist(
            scope="E",
            date=TEST_DATE,
        )

        self.assertEqual(payload["stats"]["total"], 5)
        self.assertEqual(
            {item["key"]: item["count"] for item in payload["categories"]},
            {
                "notice": 1,
                "event": 1,
                "repair": 1,
                "mop": 1,
                "water": 1,
            },
        )
        repair = next(
            item for item in payload["tasks"] if item["category"] == "repair"
        )
        self.assertEqual(repair["progress_percent"], 60)
        self.assertIn("维修跟进", repair["action_summary"])
        serialized = json.dumps(payload, ensure_ascii=False)
        self.assertNotIn("rec_project_private", serialized)
        self.assertNotIn("rec_event_private", serialized)
        self.assertNotIn("rec_water_private", serialized)

    def test_completed_water_task_keeps_meter_values_in_card(self) -> None:
        service = self._service()
        water = service._daily_water_tasks(scope="E", date=TEST_DATE)[0]

        self.assertEqual(water["level"], "12.5 t")
        self.assertEqual(water["water_current_value"], "123.5")
        self.assertEqual(water["water_previous_value"], "120")
        self.assertEqual(water["water_change_ratio"], "+2.92%")

        report = {
            "window_start": "2026-07-27 17:50:00",
            "window_end": "2026-07-28 17:50:00",
            "stats": service._daily_report_stats([water]),
            "categories": service._daily_report_groups([water]),
            "event_sla": {"stats": {}, "events": []},
            "warnings": [],
        }
        card = service.build_daily_work_report_card(
            report,
            scope_label="E楼",
            link_scope="E",
            public_base="",
        )
        content = self._card_text(card)
        self.assertIn("12.5 t", content)
        self.assertIn("总水表水耗记录", content)

    def test_water_report_falls_back_to_same_type_previous_record(self) -> None:
        service = self._service()
        service._state_store.water_record["previous_value_text"] = ""

        water = service._daily_water_tasks(scope="E", date=TEST_DATE)[0]

        self.assertEqual(water["water_previous_value"], "110")
        self.assertEqual(water["water_change_ratio"], "+12.27%")
        self.assertEqual(
            service._state_store.previous_water_lookup,
            {
                "scope": "E",
                "meter": "总水表",
                "frequency": "每日",
                "shift": "白班",
                "statistic_date": TEST_DATE,
                "exclude_record_id": "rec_water_private",
            },
        )

    def test_water_report_handles_zero_and_missing_baselines(self) -> None:
        service = self._service()
        service._state_store.water_record["previous_value_text"] = "0"
        zero = service._daily_water_tasks(scope="E", date=TEST_DATE)[0]
        self.assertEqual(
            zero["water_change_ratio"], "原值为 0，按大幅变化处理"
        )

        service._state_store.water_record["previous_value_text"] = ""
        service._state_store.previous_water_record = {}
        missing = service._daily_water_tasks(scope="E", date=TEST_DATE)[0]
        self.assertEqual(missing["water_previous_value"], "未填写")
        self.assertEqual(missing["water_change_ratio"], "无法计算")

    def test_invalid_date_is_rejected(self) -> None:
        with self.assertRaisesRegex(PortalError, "YYYY-MM-DD"):
            self._service().get_daily_task_checklist(
                scope="E",
                date="2026/07/28",
            )

    def test_same_day_event_summary_merges_with_snapshot(self) -> None:
        service = self._service()
        original_summary = service._load_day_summary_locked()
        service._load_day_summary_locked = lambda day=None: {  # type: ignore[method-assign]
            "date": day or TEST_DATE,
            "items": [
                *original_summary["items"],
                {
                    "key": "event-summary-private",
                    "work_type": "event",
                    "notice_type": "事件通告",
                    "target_record_id": "rec_event_private",
                    "title": "E楼UPS告警",
                    "building": "E楼",
                    "building_codes": ["E"],
                    "specialty": "电气",
                    "level": "I3",
                    "status": "处理中",
                    "occurrence_time": f"{TEST_DATE} 08:30",
                    "last_updated_at": f"{TEST_DATE} 09:10",
                    "actions": [
                        {
                            "action": "update",
                            "time": f"{TEST_DATE} 09:10",
                        }
                    ],
                },
            ],
        }

        payload = service.get_daily_task_checklist(
            scope="E",
            date=TEST_DATE,
        )
        event_tasks = [
            item for item in payload["tasks"] if item["category"] == "event"
        ]

        self.assertEqual(len(event_tasks), 1)
        self.assertIn("更新", event_tasks[0]["action_summary"])
        self.assertEqual(event_tasks[0]["time"], "09:10")

    def test_same_title_and_minute_do_not_merge_distinct_event_ids(self) -> None:
        service = self._service()
        service.get_daily_summary = lambda **_kwargs: {"items": [{
            "work_type": "event", "target_record_id": "rec_second",
            "title": "E楼UPS告警", "building": "E楼",
            "occurrence_time": f"{TEST_DATE} 08:30",
            "actions": [{"action": "end", "time": f"{TEST_DATE} 08:35"}],
        }]}
        tasks = service._daily_event_tasks(scope="E", date=TEST_DATE)
        self.assertEqual(len(tasks), 2)
        self.assertEqual({task["status"] for task in tasks}, {"处理中", "已结束"})

    def test_event_sla_excludes_recovery_and_uses_previous_response_after_fourth(self) -> None:
        service = self._service()
        occurrence = dt.datetime(2026, 7, 28, 10, 0, 0)
        service._daily_report_event_timelines = lambda **_kwargs: [  # type: ignore[method-assign]
            {
                "event_key": "event-i3",
                "title": "I3事件",
                "building": "E楼",
                "building_codes": ["E"],
                "initial_level": "I3",
                "occurrence_dt": occurrence,
                "occurrence_precision": "second",
                "ended": True,
                "actions": [
                    {"action": "start", "response_dt": occurrence + dt.timedelta(minutes=1), "precision": "second"},
                    {"action": "update", "response_dt": occurrence + dt.timedelta(minutes=4), "precision": "second"},
                    {"action": "recover", "response_dt": occurrence + dt.timedelta(minutes=6), "precision": "second"},
                    {"action": "update", "response_dt": occurrence + dt.timedelta(minutes=9), "precision": "second"},
                    {"action": "update", "response_dt": occurrence + dt.timedelta(minutes=29), "precision": "second"},
                    {"action": "end", "response_dt": occurrence + dt.timedelta(minutes=60, seconds=5), "precision": "second"},
                ],
            }
        ]

        payload = service._daily_report_event_sla(
            scope="E",
            window_start=occurrence - dt.timedelta(hours=1),
            window_end=occurrence + dt.timedelta(hours=2),
        )
        event = payload["events"][0]

        self.assertEqual([row["number"] for row in event["rows"]], [1, 2, 3, 4, 5])
        self.assertEqual(len(event["recoveries"]), 1)
        self.assertEqual(event["rows"][4]["deadline"], "2026-07-28 10:59:00")
        self.assertEqual(event["rows"][4]["late_text"], "1分5秒")
        self.assertIsNone(event["pending"])

    def test_event_report_flags_updates_after_end_and_keeps_same_named_records_separate(self) -> None:
        service = self._service()
        a_event = {
            "record_id": "rec_a", "title": "A楼支路断开", "building": "A楼", "level": "I2",
            "occurrence_time": f"{TEST_DATE} 07:02", "response_time": f"{TEST_DATE} 07:04",
            "progress_update": [f"{TEST_DATE} {value}" for value in ("07:07", "07:12", "07:14", "17:17")],
            "end_time": f"{TEST_DATE} 07:26",
        }
        d_event = {
            "record_id": "rec_d", "active_item_id": "legacy-key",
            "title": "D楼UPS同名告警", "building": "D楼", "level": "I3",
            "occurrence_time": f"{TEST_DATE} 04:15", "response_time": f"{TEST_DATE} 04:15",
            "progress_update": [f"{TEST_DATE} 04:18", f"{TEST_DATE} 04:29"],
            "end_time": f"{TEST_DATE} 04:29",
        }
        previous_d_event = {
            **d_event, "record_id": "rec_previous_d",
            "occurrence_time": f"{TEST_DATE} 03:00", "response_time": f"{TEST_DATE} 03:01",
            "progress_update": [], "end_time": f"{TEST_DATE} 03:04",
        }
        service.get_event_monthly_snapshot = lambda **_kwargs: {
            "records": [a_event, previous_d_event, d_event],
        }
        service._state_store.put_document("daily_event_timeline", "rec_d", {
            "target_record_id": "rec_d", "building_codes": ["D"], "actions": [
                {"action": "update", "response_time": f"{TEST_DATE} 04:18:07", "precision": "second"},
            ],
        })
        sla = service._daily_report_event_sla(
            scope="ALL",
            window_start=dt.datetime.fromisoformat(TEST_DATE),
            window_end=dt.datetime.fromisoformat(f"{TEST_DATE} 18:00"),
        )
        events = {event["event_key"]: event for event in sla["events"]}
        self.assertEqual(set(events), {"rec_a", "rec_d", "rec_previous_d"})
        a = events["rec_a"]
        self.assertEqual(a["updates_after_end"], [f"{TEST_DATE} 17:17:00"])
        self.assertEqual([row["number"] for row in a["rows"]], [1, 2, 3, 4, 5])
        self.assertTrue(all(row["state"] == "on_time" for row in a["rows"]))
        d = events["rec_d"]
        self.assertEqual(d["rows"][1]["response_time"], f"{TEST_DATE} 04:18:07")
        self.assertEqual(d["rows"][2]["late_text"], "4分0秒")
        tasks = [{
            "task_id": service._daily_task_id("event", record_id), "category": "event",
            "title": "D楼UPS同名告警", "status_tone": "completed", "status": "已结束",
        } for record_id in ("rec_d", "rec_previous_d")]
        card = service.build_daily_work_report_card(
            {"scope": "ALL", "categories": [{"tasks": tasks}], "event_sla": sla},
            scope_label="全楼", link_scope="ALL", public_base="",
        )
        content = self._card_text(card)
        self.assertIn("结束后有 1 条更新时间待核对", content)
        self.assertIn("截止 04:25:00，记录时间 04:29:00", content)
        self.assertNotIn("576分", content)
        self.assertEqual(content.count("D楼UPS同名告警"), 2)

    def test_non_i3_pending_is_marked_without_overdue_duration(self) -> None:
        service = self._service()
        occurrence = dt.datetime(2026, 7, 28, 10, 0, 0)
        service._daily_report_event_timelines = lambda **_kwargs: [  # type: ignore[method-assign]
            {
                "event_key": "event-i2",
                "title": "I2事件",
                "building": "E楼",
                "building_codes": ["E"],
                "initial_level": "I2",
                "occurrence_dt": occurrence,
                "occurrence_precision": "second",
                "ended": False,
                "actions": [
                    {"action": "start", "response_dt": occurrence + dt.timedelta(minutes=1), "precision": "second"},
                    {"action": "update", "response_dt": occurrence + dt.timedelta(minutes=4), "precision": "second"},
                    {"action": "update", "response_dt": occurrence + dt.timedelta(minutes=9), "precision": "second"},
                    {"action": "update", "response_dt": occurrence + dt.timedelta(minutes=14), "precision": "second"},
                ],
            }
        ]

        event = service._daily_report_event_sla(
            scope="E",
            window_start=occurrence - dt.timedelta(hours=1),
            window_end=occurrence + dt.timedelta(hours=2),
        )["events"][0]

        self.assertEqual(event["pending"]["number"], 5)
        self.assertEqual(event["pending"]["deadline"], "2026-07-28 10:29:00")
        self.assertNotIn("late_seconds", event["pending"])

    def test_event_timeline_persists_exact_seconds_and_recovery_kind(self) -> None:
        service = self._service()
        payload = {
            "target_record_id": "rec_event_timeline",
            "title": "E楼UPS告警",
            "building": "E楼",
            "time_str": "2026-07-28 23:59:30",
            "response_time": "00:01:05",
            "event_level": "I3",
            "recover_selected": True,
        }

        service._record_event_timeline_action(
            job_id="job-recover",
            action="update",
            payload=payload,
        )
        stored = service._state_store.get_document(
            "daily_event_timeline", "rec_event_timeline"
        )

        self.assertEqual(stored["building_codes"], ["E"])
        self.assertEqual(stored["actions"][0]["action"], "recover")
        self.assertEqual(
            stored["actions"][0]["response_time"], "2026-07-29 00:01:05"
        )
        self.assertEqual(stored["actions"][0]["precision"], "second")

    def test_rolling_window_excludes_both_boundaries_and_merges_task_ids(self) -> None:
        service = self._service()
        start = dt.datetime(2026, 7, 27, 17, 50)
        end = dt.datetime(2026, 7, 28, 17, 50)

        def checklist(*, scope: str, date: str) -> dict[str, Any]:
            del scope
            rows = {
                "2026-07-27": [
                    {"task_id": "before", "title": "过早", "category": "notice", "sort_time": start.timestamp() - 1},
                    {"task_id": "same", "title": "跨日任务", "category": "notice", "sort_time": start.timestamp(), "action_summary": "开始"},
                ],
                "2026-07-28": [
                    {"task_id": "same", "title": "跨日任务", "category": "notice", "sort_time": end.timestamp() - 1, "action_summary": "更新"},
                    {"task_id": "at-end", "title": "下个周期", "category": "notice", "sort_time": end.timestamp()},
                ],
            }
            return {"tasks": rows[date], "warnings": []}

        service.get_daily_task_checklist = checklist  # type: ignore[method-assign]
        tasks, _warnings = service._daily_report_tasks_for_window(
            scope="E", window_start=start, window_end=end
        )

        self.assertEqual([item["task_id"] for item in tasks], ["same"])
        self.assertEqual(tasks[0]["action_summary"], "开始；更新")

    def test_daily_report_delivery_is_idempotent_across_retries(self) -> None:
        service = self._service()
        service._critical_guard_public_base_url = lambda: ""  # type: ignore[method-assign]
        now = dt.datetime(2026, 7, 28, 17, 50)
        document = {
            "report_key": "2026-07-28",
            "cards": {"E": {"header": {}, "elements": []}},
            "deliveries": {
                "E": {
                    "card_key": "E",
                    "open_id": "ou_test",
                    "status": "pending",
                    "attempts": 0,
                    "message_uuid": "stable-uuid",
                }
            },
            "status": "pending",
        }
        service._new_daily_work_report_document = lambda **_kwargs: dict(document)  # type: ignore[method-assign]

        with patch(
            "lan_bitable_template_portal.portal_service.send_interactive_to_open_ids",
            return_value=(True, "ok", []),
        ) as sender:
            first = service.process_daily_work_reports(now=now, force=True)
            second = service.process_daily_work_reports(now=now, force=True)

        self.assertEqual(first["sent"], 1)
        self.assertEqual(second["sent"], 0)
        sender.assert_called_once()
        self.assertEqual(sender.call_args.kwargs["message_uuid"], "stable-uuid")

    def test_daily_report_resolves_current_supervisor_without_redirecting_unverified_send(self) -> None:
        service = self._service()
        service._business_notification_people = lambda: [
            {"name": "C楼现任主管", "position": "运维主管", "scopes": ["C"],
             "open_id": "ou_CurrentSupervisor", "selectable": True},
        ]
        now = dt.datetime(2026, 7, 28, 17, 50)
        attempts = 1

        def new_document(**_kwargs):
            return {
                "cards": {"C": {"header": {}, "elements": []}},
                "deliveries": {"C": {
                    "scope": "C", "card_key": "C", "open_id": "ou_FormerSupervisor",
                    "status": "pending", "attempts": attempts, "message_uuid": "stable-uuid",
                }},
            }

        service._new_daily_work_report_document = new_document
        with patch(
            "lan_bitable_template_portal.portal_service.send_interactive_to_open_ids",
            return_value=(True, "ok", []),
        ) as sender:
            held = service.process_daily_work_reports(now=now, force=True)
            self.assertEqual(held["pending"], 1)
            sender.assert_not_called()

            tomorrow = now + dt.timedelta(days=1)
            attempts = 0
            sent = service.process_daily_work_reports(now=tomorrow, force=True)
            self.assertEqual(sent["sent"], 1)
            self.assertEqual(sender.call_args.args[1], ["ou_CurrentSupervisor"])
            self.assertEqual(sender.call_args.kwargs["message_uuid"], "stable-uuid")

    def test_interactive_sender_forwards_stable_uuid(self) -> None:
        from bin.test_feishu_single_app_delivery import standalone_delivery_fixture
        with standalone_delivery_fixture('ou_test'), patch.object(
            robot_webhook,
            "_get_tenant_access_token",
            return_value=("token", ""),
        ), patch.object(
            robot_webhook,
            "_request_json",
            return_value={"code": 0, "data": {"message_id": "om_fixture", "chat_id": "oc_fixture"}},
        ) as request_json:
            ok, _message, _results = robot_webhook.send_interactive_to_open_ids(
                {"header": {}, "elements": []},
                ["ou_test"],
                message_uuid="stable-card-uuid",
            )

        self.assertTrue(ok)
        self.assertEqual(
            request_json.call_args.kwargs["json_payload"]["uuid"],
            "stable-card-uuid",
        )

    def test_empty_card_keeps_compact_sections_without_text_separators(self) -> None:
        service = self._service()
        service._critical_guard_public_base_url = lambda: ""  # type: ignore[method-assign]
        report = {
            "window_start": "2026-07-27 17:50:00",
            "window_end": "2026-07-28 17:50:00",
            "stats": {"total": 0, "ongoing": 0, "completed": 0, "attention": 0},
            "categories": service._daily_report_groups([]),
            "event_sla": {"stats": {}, "events": []},
            "warnings": [],
        }

        card = service.build_daily_work_report_card(
            report, scope_label="E楼", link_scope="E"
        )
        content = self._card_text(card)

        self.assertIn("07-27 17:50 至 07-28 17:50", content)
        self.assertIn("未完成 · 0 项", content)
        self.assertIn("已完成 · 0 项", content)
        for section in ("分类概览", "异常与待办", "进行中事项", "已完成事项"):
            self.assertNotIn(f"**{section}**", content)

    def test_busy_card_keeps_urgent_items_first_and_counts_hidden_rows(self) -> None:
        service = self._service()

        def tasks(label, tone, count):
            return [{"title": f"{label}第{index:02d}项", "status_tone": tone,
                     "type_key": "maintenance", "category": "notice"} for index in range(1, count + 1)]

        rows = [
            *tasks("普通待核对", "warning", 9),
            *tasks("逾期", "error", 1),
            *tasks("普通进行中", "ongoing", 9),
            *tasks("普通已完成", "completed", 10),
        ]
        report = {
            "window_start": "2026-07-27 17:50:00", "window_end": "2026-07-28 17:50:00",
            "generated_at": "2026-07-28 17:51:30",
            "stats": service._daily_report_stats(rows),
            "categories": [{"tasks": rows}],
            "warnings": ["检修源表暂未核对", "水耗数据待更新"],
        }
        card = service.build_daily_work_report_card(
            report, scope_label="E楼", link_scope="E", public_base="https://fixture.invalid",
        )
        content = self._card_text(card)
        self.assertEqual(card["header"]["template"], "red")
        self.assertIn("未完成 19 项", content)
        self.assertIn("检修源表暂未核对（另有 1 项）", content)
        self.assertLess(content.index("逾期第01项"), content.index("普通待核对第01项"))
        for omitted in ("数据更新", "分类概览"):
            self.assertNotIn(omitted, content)
        for shown in ("普通待核对第09项", "普通进行中第09项", "普通已完成第10项"):
            self.assertIn(shown, content)
        self.assertEqual(card["elements"][-1]["actions"][0]["url"], "https://fixture.invalid/daily-tasks?scope=E")
        self.assertIn("已完成 10 项", content)
        self.assertEqual(len(report["categories"][0]["tasks"]), 29)

    def test_report_without_tasks_keeps_unverified_data_visible(self) -> None:
        card = self._service().build_daily_work_report_card(
            {"warnings": ["检修源表暂未核对"]}, scope_label="E楼", link_scope="E", public_base="",
        )
        content = self._card_text(card)
        self.assertIn("检修源表暂未核对", content)
        self.assertNotIn("暂无待办或进行中事项", content)
        self.assertEqual(card["header"]["template"], "orange")

    def test_single_and_full_cards_include_completed_items(self) -> None:
        service = self._service()
        completed = {
            "task_id": "done-a",
            "category": "notice",
            "type_key": "maintenance",
            "type_label": "维保通告",
            "title": "A楼已完成维护",
            "building": "A楼",
            "status": "已结束",
            "status_tone": "completed",
            "sort_time": 2,
        }
        ongoing = {
            "task_id": "doing-b",
            "category": "notice",
            "type_key": "change",
            "type_label": "变更通告",
            "title": "B楼进行中变更",
            "building": "B楼",
            "status": "进行中",
            "status_tone": "ongoing",
            "sort_time": 1,
        }
        single = {
            "window_start": "start",
            "window_end": "end",
            "stats": service._daily_report_stats([completed]),
            "categories": service._daily_report_groups([completed]),
            "event_sla": {"stats": {}, "events": []},
            "warnings": [],
        }
        single_text = self._card_text(
            service.build_daily_work_report_card(
                single,
                scope_label="A楼",
                link_scope="A",
                public_base="",
            )
        )
        self.assertIn("未完成 0 项", single_text)
        self.assertIn("A楼已完成维护", single_text)

        full = service._combine_daily_work_reports(
            [
                {
                    "scope": "A",
                    "window_start": "start",
                    "window_end": "end",
                    "tasks": [completed],
                    "event_sla": {"events": []},
                    "warnings": [],
                },
                {
                    "scope": "B",
                    "window_start": "start",
                    "window_end": "end",
                    "tasks": [ongoing],
                    "event_sla": {"events": []},
                    "warnings": [],
                },
            ]
        )
        full_text = self._card_text(
            service.build_daily_work_report_card(
                full,
                scope_label="A-E楼全楼",
                link_scope="ALL",
                public_base="",
            )
        )
        self.assertIn("A楼已完成维护", full_text)
        self.assertIn("B楼进行中变更", full_text)

    def test_drill_execution_window_and_category_classification(self) -> None:
        from types import SimpleNamespace
        from lan_bitable_template_portal.daily_report_drills import report_drill_tasks
        service = self._service()
        start = dt.datetime(2026, 7, 27, 17, 50)
        end = dt.datetime(2026, 7, 28, 17, 50)
        definitions = [{"drill_id": key, "name": title, "assigned_scopes": scopes}
                       for key, title, scopes in [
                           ("done", "变压器演练", ["E"]), ("open", "冷站演练", ["E"]),
                           ("old", "上周演练", ["E"]), ("other", "A楼演练", ["A"])]]
        executions = [
            {"drill_id": key, "scope": scope, "status": status, "updated_at": updated}
            for key, scope, status, updated in [
                ("done", "E", "synced", "2026-07-28 11:30:00"),
                ("open", "E", "ready", "2026-07-28 12:00:00"),
                ("old", "E", "synced", "2026-07-26 10:00:00"),
                ("other", "A", "ready", "2026-07-28 12:00:00")]]
        service._state_store = SimpleNamespace(list_documents=lambda ns: [
            {"payload": item} for item in (definitions if ns == "drill_definition" else executions)])
        rows = report_drill_tasks(service, "E", start, end)
        self.assertEqual({row["title"]: row["status_tone"] for row in rows},
                         {"变压器演练": "completed", "冷站演练": "ongoing"})
        rows.append({"category": "training", "title": "已核验培训", "status_tone": "completed"})
        content = self._card_text(service.build_daily_work_report_card(
            {"tasks": rows}, scope_label="E楼", link_scope="E", public_base=""))
        self.assertLess(content.index("冷站演练"), content.index("已完成 · 2 项"))
        self.assertLess(content.index("已完成 · 2 项"), content.index("变压器演练"))
        self.assertIn("培训 · 1 项", content)
        self.assertNotIn("上周演练", content)

    def test_full_report_groups_tasks_by_building_without_duplicates(self) -> None:
        service = self._service()

        def task(task_id: str, title: str, building: str, category: str = "notice") -> dict[str, Any]:
            return {
                "task_id": task_id,
                "title": title,
                "building": building,
                "category": category,
                "category_label": "事件" if category == "event" else "通告",
                "type_label": "事件通告" if category == "event" else "维保通告",
                "status": "进行中",
                "status_tone": "ongoing",
                "time": "10:00",
                "sort_time": 10,
                "action_summary": "开始",
            }

        cross = task("cross", "跨楼事项", "A楼、B楼")
        event = {
            "event_key": "event-c",
            "task_ids": ["event-c"],
            "title": "C楼事件",
            "building": "C楼、D楼",
            "building_codes": ["C", "D"],
            "level": "I3",
            "status": "进行中",
            "occurrence_time": "2026-07-28 09:00:00",
            "rows": [],
            "pending": {"number": 1, "deadline": "2026-07-28 09:02:00"},
        }
        reports = [
            {"scope": "A", "window_start": "start", "window_end": "end", "tasks": [task("a", "A楼事项", "A楼"), cross], "event_sla": {"events": []}},
            {"scope": "B", "window_start": "start", "window_end": "end", "tasks": [cross], "event_sla": {"events": []}},
            {"scope": "C", "window_start": "start", "window_end": "end", "tasks": [task("event-c", "C楼事件", "C楼", "event")], "event_sla": {"events": [event]}},
            {"scope": "D", "window_start": "start", "window_end": "end", "tasks": [], "event_sla": {"events": [event]}},
            {"scope": "E", "window_start": "start", "window_end": "end", "tasks": [task("unknown", "待确认事项", "")], "event_sla": {"events": []}},
        ]

        combined = service._combine_daily_work_reports(reports)
        sections = combined["building_sections"]

        self.assertEqual(
            [item["key"] for item in sections],
            ["A", "B", "C", "D", "E", "CROSS", "UNKNOWN"],
        )
        tasks_by_section = {
            item["key"]: [task["task_id"] for task in item["tasks"]]
            for item in sections
        }
        self.assertEqual(tasks_by_section["A"], ["a"])
        self.assertEqual(tasks_by_section["C"], ["event-c"])
        self.assertEqual(tasks_by_section["CROSS"], ["cross"])
        self.assertEqual(tasks_by_section["UNKNOWN"], ["unknown"])
        self.assertEqual(sum(row == "cross" for rows in tasks_by_section.values() for row in rows), 1)
        self.assertEqual(sections[5]["event_sla"]["stats"]["pending"], 1)

        card = service.build_daily_work_report_card(
            combined,
            scope_label="A-E楼全楼",
            link_scope="ALL",
            public_base="",
        )
        content = self._card_text(card)
        self.assertIn("【A楼】", content)
        self.assertIn("【跨楼栋/园区】", content)
        self.assertIn("【楼栋待确认】", content)
        self.assertIn("未完成 4 项", content)
        self.assertIn("【跨楼栋/园区】C楼事件", content)
        self.assertEqual(content.count("C楼事件"), 1)
        self.assertEqual(content.count("跨楼事项"), 1)

    def test_manual_all_report_builds_the_same_grouped_card(self) -> None:
        service = self._service()
        service._critical_guard_public_base_url = lambda: ""  # type: ignore[method-assign]
        service._load_signature_people = lambda: [  # type: ignore[method-assign]
            {"name": "甲", "open_id": "ou_a"}
        ]

        def snapshot(*, scope: str, report_end: dt.datetime) -> dict[str, Any]:
            del report_end
            task = {
                "task_id": f"task-{scope}",
                "category": "notice",
                "title": f"{scope}楼事项",
                "building": f"{scope}楼",
                "status": "进行中",
                "status_tone": "ongoing",
                "sort_time": 1,
            }
            return {
                "scope": scope,
                "window_start": "start",
                "window_end": "end",
                "tasks": [task],
                "event_sla": {"events": []},
                "warnings": [],
            }

        service.get_daily_work_report_snapshot = snapshot  # type: ignore[method-assign]
        with patch(
            "lan_bitable_template_portal.portal_service.send_interactive_to_open_ids",
            return_value=(True, "ok", []),
        ) as sender:
            service.send_daily_work_report_to_people(
                scope="ALL",
                date=dt.date.today().isoformat(),
                recipient_open_ids=["ou_a"],
                operation_id="manual-all",
            )

        content = self._card_text(sender.call_args.args[0])
        self.assertLess(content.index("【A楼】"), content.index("【E楼】"))
        self.assertNotIn("｜", content)
        self.assertIn("未完成 · ", content)

    def test_manual_today_report_validates_people_and_sends_each_recipient(self) -> None:
        service = self._service()
        service._critical_guard_public_base_url = lambda: ""  # type: ignore[method-assign]
        service._load_signature_people = lambda: [  # type: ignore[method-assign]
            {"name": "甲", "open_id": "ou_a"},
            {"name": "乙", "open_id": "ou_b"},
        ]
        service.get_daily_work_report_snapshot = lambda **_kwargs: {  # type: ignore[method-assign]
            "scope": "E",
            "window_start": f"{dt.date.today().isoformat()} 00:00:00",
            "window_end": f"{dt.date.today().isoformat()} 23:59:59",
            "stats": {"total": 0, "ongoing": 0, "completed": 0, "attention": 0},
            "categories": service._daily_report_groups([]),
            "tasks": [],
            "event_sla": {"stats": {}, "events": []},
            "warnings": [],
        }

        with patch(
            "lan_bitable_template_portal.portal_service.send_interactive_to_open_ids",
            return_value=(True, "ok", []),
        ) as sender:
            result = service.send_daily_work_report_to_people(
                scope="E",
                date=dt.date.today().isoformat(),
                recipient_open_ids=["ou_a", "ou_b", "ou_a"],
                operation_id="manual-operation",
            )

        self.assertEqual(result["sent_count"], 2)
        self.assertEqual(sender.call_count, 2)
        self.assertNotEqual(
            sender.call_args_list[0].kwargs["message_uuid"],
            sender.call_args_list[1].kwargs["message_uuid"],
        )

    def test_manual_today_report_rejects_historical_date(self) -> None:
        service = self._service()
        with self.assertRaisesRegex(PortalError, "今日"):
            service.send_daily_work_report_to_people(
                scope="E",
                date="2020-01-01",
                recipient_open_ids=["ou_a"],
            )

    def test_manual_today_report_reuses_scheduled_card_snapshot(self) -> None:
        service = self._service()
        today = dt.date.today().isoformat()
        scheduled_card = {"header": {"title": {"content": "E楼每日工作汇总"}}, "elements": []}
        service._state_store.put_document(
            "daily_work_report",
            today,
            {
                "reports": {"E": {"stats": {"total": 7}}},
                "cards": {"E": scheduled_card},
            },
        )
        service._load_signature_people = lambda: [  # type: ignore[method-assign]
            {"name": "甲", "open_id": "ou_a"}
        ]
        service.get_daily_work_report_snapshot = lambda **_kwargs: self.fail(  # type: ignore[method-assign]
            "stored snapshot should be reused"
        )

        with patch(
            "lan_bitable_template_portal.portal_service.send_interactive_to_open_ids",
            return_value=(True, "ok", []),
        ) as sender:
            result = service.send_daily_work_report_to_people(
                scope="E",
                date=today,
                recipient_open_ids=["ou_a"],
                operation_id="reuse-snapshot",
            )

        self.assertEqual(result["stats"]["total"], 7)
        self.assertEqual(sender.call_args.args[0], scheduled_card)


if __name__ == "__main__":
    unittest.main()
