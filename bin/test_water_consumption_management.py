# -*- coding: utf-8 -*-
from __future__ import annotations

import io
from contextlib import closing
import tempfile
import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from PIL import Image

BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from lan_bitable_template_portal import portal_service as portal_service_module
from lan_bitable_template_portal.portal_service import (
    FieldMeta,
    MaintenancePortalService,
    PortalConfirmationRequiredError,
    PortalError,
    WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD,
    WATER_CONSUMPTION_ALERT_CHAT_ID,
)
from lan_bitable_template_portal.state_store import LanPortalStateStore


def _record(
    record_id: str,
    scope: str,
    date_key: str,
    *,
    meter: str = "东区水表-总",
    frequency: str = "日",
    shift: str = "白",
    meter_value: float = 100.0,
    usage: float = 1.0,
) -> dict:
    date_ms = int(
        __import__("datetime").datetime.strptime(date_key, "%Y-%m-%d").timestamp()
        * 1000
    )
    token = f"token_{record_id}"
    return {
        "record_id": record_id,
        "scope_code": scope,
        "building": f"{scope}楼",
        "title": f"{scope}楼水耗",
        "auto_number": record_id,
        "meter": meter,
        "frequency": frequency,
        "shift": shift,
        "statistic_date_ms": date_ms,
        "statistic_date_key": date_key,
        "statistic_date": date_key,
        "meter_value": meter_value,
        "corrected_usage": None,
        "computed_usage": usage,
        "previous_date_text": "",
        "previous_value_text": "",
        "previous_usage": None,
        "yoy_ratio": 0.1,
        "created_time": f"{date_key} 08:00",
        "version": "1",
        "source_updated_at": 1.0,
        "formula_pending": False,
        "photos": [
            {
                "image_id": f"image_{record_id}",
                "file_token": token,
                "name": f"{record_id}.jpg",
                "mime_type": "image/jpeg",
                "size": 10,
                "download_url": f"https://example.test/{record_id}.jpg",
            }
        ],
        "search_text": f"{scope}楼\n{meter}\n{date_key}",
    }


class WaterConsumptionStateStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.store = LanPortalStateStore(
            Path(self.tempdir.name) / "water_state.sqlite3"
        )

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_snapshot_query_summary_and_private_attachment_token(self) -> None:
        result = self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={"水表": ["东区水表-总", "西区水表-总"]},
            records=[
                _record("rec_a1", "A", "2026-07-25", usage=3.5),
                _record("rec_a2", "A", "2026-07-27", usage=4.5),
                _record("rec_b1", "B", "2026-07-27", usage=8.0),
            ],
        )
        self.assertEqual(result["record_count"], 3)

        page = self.store.query_water_consumption_records(
            scope="A",
            start_date="2026-07-26",
            end_date="2026-07-27",
            limit=50,
        )
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["records"][0]["record_id"], "rec_a2")
        self.assertNotIn("file_token", page["records"][0]["photos"][0])

        summary = self.store.water_consumption_summary(
            scopes=["A", "B"],
            month="2026-07",
        )
        self.assertEqual(summary["aggregate"]["record_count"], 3)
        self.assertEqual(summary["aggregate"]["total_usage"], 16.0)

        image = self.store.get_water_consumption_image("image_rec_a2")
        self.assertEqual(image["file_token"], "token_rec_a2")
        self.assertEqual(image["scope_code"], "A")
        self.assertEqual(
            image["download_url"],
            "https://example.test/rec_a2.jpg",
        )
        self.assertNotIn(
            "download_url",
            page["records"][0]["photos"][0],
        )

    def test_incomplete_records_filter_before_pagination_and_keep_zero_readings(self):
        base = _record("zero", "A", "2026-07-28", usage=0)
        self.store.replace_water_consumption_snapshot(
            app_token="app", table_id="table", fields=[], options={}, records=[
                {**base, "meter_value":0},
                {**base, "record_id":"missing-value", "meter_value":None},
                {**base, "record_id":"missing-photo", "meter_value":0, "photo_count":0, "photos":[]},
                {**base, "record_id":"elsewhere", "scope_code":"B", "meter_value":None},
            ])
        first = self.store.query_water_consumption_records(scope="A", incomplete=True, limit=1)
        second = self.store.query_water_consumption_records(scope="A", incomplete=True, limit=1, offset=1)
        self.assertEqual(first['total'], 2)
        self.assertEqual({first['records'][0]['record_id'], second['records'][0]['record_id']},
                         {'missing-value','missing-photo'})

    def test_latest_incomplete_is_relative_to_each_meter_frequency_and_shift(self):
        rows = [
            _record("2025-blank", "A", "2025-11-18", meter="已停用", meter_value=None),
            _record("old-blank", "A", "2026-11-17", meter_value=None),
            _record("filled-with-zero", "A", "2026-11-18", meter_value=0),
            _record("old-west", "A", "2026-11-17", meter="西区", meter_value=None),
            _record("latest-west", "A", "2026-11-18", meter="西区", meter_value=None),
            _record("future-west", "A", "2026-11-19", meter="西区"),
            _record("night", "A", "2026-11-17", shift="夜", meter_value=None),
            _record("different-building", "B", "2026-11-18", shift="夜"),
            {**_record("weekly", "A", "2026-11-15", frequency="周"), "photo_count": 0, "photos": []},
        ]
        self.store.replace_water_consumption_snapshot(app_token="app", table_id="table", fields=[], options={}, records=rows)
        query = dict(scope="A", start_date="2026-10-20", end_date="2026-11-18", incomplete=True)
        result = self.store.query_water_consumption_records(**query, latest_only=True)
        self.assertEqual(result["total"], 3)
        self.assertEqual([row["record_id"] for row in result["records"]], ["latest-west", "night", "weekly"])
        self.assertEqual(self.store.query_water_consumption_records(**query)["total"], 5)

    def test_v41_upgrade_indexes_existing_water_history(self):
        rows = [_record('old','A','2026-11-17',meter_value=12),
                _record('due','A','2026-11-18',meter_value=None)]
        self.store.replace_water_consumption_snapshot(app_token='test',table_id='table',fields=[],options={},records=rows)
        query = dict(scope='A',end_date='2026-11-18',latest_only=True,incomplete=True)
        expected = self.store.query_water_consumption_records(**query)
        self.assertEqual(expected['records'][0]['previous_meter_value'],12)
        with closing(self.store._connect()) as conn:
            for index in ('idx_water_scope_day','idx_water_series_day'):
                conn.execute('DROP INDEX '+index)
            conn.execute("UPDATE meta SET value='41' WHERE key IN ('schema_version','schema_migration_version')")
            conn.execute('DELETE FROM schema_migrations WHERE version=42')
            conn.commit()
        upgraded = LanPortalStateStore(self.store.db_path)
        self.assertEqual(upgraded.query_water_consumption_records(**query),expected)
        health = upgraded.schema_health()
        self.assertTrue(health['ok'], health)

    def test_operation_checkpoint_is_replayed(self) -> None:
        started = self.store.begin_water_consumption_operation(
            operation_id="water-op-1",
            operation_type="create",
            request_hash="hash-1",
        )
        self.assertEqual(started["state"], "started")
        self.store.checkpoint_water_consumption_operation(
            "water-op-1",
            result={"saved": True, "record_id": "rec_created"},
        )
        replay = self.store.begin_water_consumption_operation(
            operation_id="water-op-1",
            operation_type="create",
            request_hash="hash-1",
        )
        self.assertEqual(replay["state"], "replay")
        self.assertEqual(replay["result"]["record_id"], "rec_created")

    def test_previous_record_uses_same_meter_frequency_and_shift(self) -> None:
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[
                _record("rec_daily_old", "A", "2026-07-20", meter_value=80),
                _record("rec_daily_previous", "A", "2026-07-27", meter_value=100),
                _record("rec_daily_current", "A", "2026-07-28", meter_value=105),
                _record(
                    "rec_weekly",
                    "A",
                    "2026-07-27",
                    frequency="周",
                    meter_value=500,
                ),
                _record(
                    "rec_other_shift",
                    "A",
                    "2026-07-27",
                    shift="夜",
                    meter_value=900,
                ),
                _record("rec_other_scope", "B", "2026-07-27", meter_value=700),
            ],
        )

        previous = self.store.find_previous_water_consumption_record(
            scope="A",
            meter="东区水表-总",
            frequency="日",
            shift="白",
            statistic_date="2026-07-28",
            exclude_record_id="rec_daily_current",
        )

        self.assertIsNotNone(previous)
        self.assertEqual(previous["record_id"], "rec_daily_previous")
        self.assertEqual(previous["meter_value"], 100)

    def test_non_admin_edit_limit_counts_only_successful_writes(self) -> None:
        failed = self.store.begin_water_consumption_record_edit(
            operation_id="water-edit-failed",
            record_id="rec_limit",
            actor_open_id="ou_test",
            old_meter_value=100,
            new_meter_value=110,
            change_ratio=0.1,
            edit_limit=2,
        )
        self.assertTrue(failed["allowed"])
        self.store.finish_water_consumption_record_edit(
            "water-edit-failed",
            success=False,
        )

        for index in range(2):
            operation_id = f"water-edit-{index}"
            started = self.store.begin_water_consumption_record_edit(
                operation_id=operation_id,
                record_id="rec_limit",
                actor_open_id="ou_test",
                old_meter_value=100 + index,
                new_meter_value=101 + index,
                change_ratio=0.01,
                edit_limit=2,
            )
            self.assertTrue(started["allowed"])
            self.store.finish_water_consumption_record_edit(
                operation_id,
                success=True,
            )

        blocked = self.store.begin_water_consumption_record_edit(
            operation_id="water-edit-third",
            record_id="rec_limit",
            actor_open_id="ou_other",
            old_meter_value=102,
            new_meter_value=103,
            change_ratio=0.01,
            edit_limit=2,
        )
        self.assertFalse(blocked["allowed"])
        self.assertEqual(blocked["state"], "limit_reached")
        policy = self.store.water_consumption_record_edit_policy(
            "rec_limit",
            edit_limit=2,
        )
        self.assertEqual(policy["edit_count"], 2)
        self.assertEqual(policy["remaining_edits"], 0)
        self.assertFalse(policy["can_edit"])


class WaterConsumptionValidationTests(unittest.TestCase):
    @staticmethod
    def _meta(name: str, options: list[str]) -> FieldMeta:
        return FieldMeta(
            field_id=f"fld_{name}",
            field_name=name,
            ui_type="SingleSelect",
            field_type=3,
            is_primary=False,
            options_map={value: value for value in options},
            option_names=options,
            has_formula=False,
        )

    def test_write_fields_only_contains_writable_values(self) -> None:
        metas = {
            "水表": self._meta("水表", ["东区水表-总"]),
            "统计频次": self._meta("统计频次", ["日"]),
            "班次": self._meta("班次", ["白"]),
        }
        fields = MaintenancePortalService._water_write_fields(
            scope="A",
            meter="东区水表-总",
            frequency="日",
            shift="白",
            statistic_date="2026-07-27",
            meter_value="123.5",
            corrected_usage="2.5",
            attachment_tokens=["token-1"],
            meta_by_name=metas,
        )
        self.assertEqual(fields["楼栋"], "A楼")
        self.assertEqual(fields["水表数值"], 123.5)
        self.assertEqual(fields["水表照片"], [{"file_token": "token-1"}])
        self.assertNotIn("当期耗水量（t）", fields)
        self.assertNotIn("耗水量同比", fields)

    def test_invalid_select_value_is_rejected(self) -> None:
        metas = {
            "水表": self._meta("水表", ["东区水表-总"]),
            "统计频次": self._meta("统计频次", ["日"]),
            "班次": self._meta("班次", ["白"]),
        }
        with self.assertRaisesRegex(PortalError, "不在多维表选项中"):
            MaintenancePortalService._water_write_fields(
                scope="A",
                meter="未知水表",
                frequency="日",
                shift="白",
                statistic_date="2026-07-27",
                meter_value=1,
                corrected_usage=None,
                attachment_tokens=["token-1"],
                meta_by_name=metas,
            )

    def test_hash_attachment_name_is_replaced_with_readable_name(self) -> None:
        photos = MaintenancePortalService._water_photos(
            "rec_hash",
            [
                {
                    "file_token": "token-1",
                    "name": "ed5e4b9266d4a7380265b16664b8240d.jpg",
                    "type": "image/jpeg",
                    "url": "https://example.test/download",
                }
            ],
        )
        self.assertEqual(photos[0]["name"], "水表照片 1.jpg")
        self.assertEqual(
            photos[0]["download_url"],
            "https://example.test/download",
        )


class WaterConsumptionWriteFlowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.store = LanPortalStateStore(
            Path(self.tempdir.name) / "water_write.sqlite3"
        )
        self.service = MaintenancePortalService.__new__(MaintenancePortalService)
        self.service._state_store = self.store
        abnormal_meta = FieldMeta(
            field_id="fld_abnormal_note",
            field_name=WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD,
            ui_type="Text",
            field_type=1,
            is_primary=False,
            options_map={},
            option_names=[],
            has_formula=False,
        )
        self.service._water_consumption_fields = Mock(
            return_value=(
                [abnormal_meta],
                {WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD: abnormal_meta},
                {},
            )
        )
        self.service.start_water_consumption_refresh_async = Mock()
        self.service.get_permission_directory_people = Mock(return_value={
            "items": [
                {"name": "马进宇", "employee_no": "18871", "open_id": "ou_CurrentManager", "selectable": True},
            ],
        })

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_list_warning_uses_existing_threshold_and_local_previous_period(self) -> None:
        cases = [(100, 150, False), (100, 150.1, True), (100, 50, False),
                 (100, 49.9, True), (0, 1, True), (0, 0, False),
                 (100, None, False), (None, 200, False)]
        rows = []
        for index, (old, new, _) in enumerate(cases):
            meter = f"水表{index}"
            rows.extend([
                _record(f"rec_previous_{index}", "A", "2026-09-30", meter=meter, meter_value=old),
                _record(f"rec_current_{index}", "A", "2026-10-15", meter=meter, meter_value=new),
                _record(f"rec_other_building_{index}", "B", "2026-10-14", meter=meter, meter_value=999),
                _record(f"rec_other_shift_{index}", "A", "2026-10-14", meter=meter, shift="夜", meter_value=999),
                _record(f"rec_other_frequency_{index}", "A", "2026-10-14", meter=meter, frequency="月", meter_value=999),
            ])
        self.store.replace_water_consumption_snapshot(app_token="app", table_id="table", fields=[], options={}, records=rows)
        self.service.ensure_water_consumption_snapshot = Mock()
        self.service.water_consumption_refresh_running = Mock(return_value=False)
        result = self.service.list_water_consumption_records(scope="A", start_date="2026-10-15", end_date="2026-10-15")
        self.assertEqual(result["total"], len(cases))
        by_id = {row["record_id"]: row for row in result["records"]}
        for index, (old, new, expected) in enumerate(cases):
            row = by_id[f"rec_current_{index}"]
            self.assertEqual(row["large_change"]["requires_confirmation"], expected)
            self.assertEqual(row["large_change"]["old_value"], old)
            self.assertEqual(row["large_change"]["new_value"], new)
            self.assertNotIn("large_change", self.store.get_water_consumption_record(row["record_id"]))
        self.service._water_consumption_fields.assert_not_called()

    def test_create_writes_uploaded_photo_token_once_and_replays(self) -> None:
        self.service._water_upload_staged_images = Mock(
            return_value=(["photo-token-1"], ["upload-1"])
        )
        self.service._create_record_fields = Mock(
            return_value={"data": {"record": {"record_id": "rec_created"}}}
        )
        self.service._water_remote_record = Mock(
            return_value=_record("rec_created", "A", "2026-07-28")
        )

        kwargs = {
            "scope": "A",
            "meter": "东区水表-总",
            "frequency": "日",
            "shift": "白",
            "statistic_date": "2026-07-28",
            "meter_value": "101.5",
            "corrected_usage": None,
            "upload_ids": ["upload-1"],
            "operation_id": "water-create-op",
            "operator_open_id": "ou_test",
            "operator_is_admin": True,
        }
        first = self.service.create_water_consumption_record(**kwargs)
        second = self.service.create_water_consumption_record(**kwargs)

        self.assertTrue(first["saved"])
        self.assertEqual(second["record_id"], "rec_created")
        self.assertEqual(self.service._create_record_fields.call_count, 1)
        written = self.service._create_record_fields.call_args.kwargs["fields"]
        self.assertEqual(
            written["水表照片"],
            [{"file_token": "photo-token-1"}],
        )

    def test_create_large_change_uses_previous_same_type_and_requires_note(
        self,
    ) -> None:
        previous = _record(
            "rec_create_previous",
            "A",
            "2026-07-27",
            meter_value=100,
        )
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[previous],
        )
        created = _record(
            "rec_create_large",
            "A",
            "2026-07-28",
            meter_value=180,
        )
        self.service._water_upload_staged_images = Mock(
            return_value=(["photo-token-large"], ["upload-large"])
        )
        self.service._create_record_fields = Mock(
            return_value={"data": {"record": {"record_id": "rec_create_large"}}}
        )
        self.service._water_remote_record = Mock(return_value=created)
        self.service._notify_water_large_change = Mock(
            return_value={"sent": True, "message": "发送成功", "results": []}
        )
        kwargs = {
            "scope": "A",
            "meter": "东区水表-总",
            "frequency": "日",
            "shift": "白",
            "statistic_date": "2026-07-28",
            "meter_value": "180",
            "corrected_usage": None,
            "upload_ids": ["upload-large"],
            "operation_id": "water-create-large-op",
            "operator_open_id": "ou_admin",
            "operator_name": "管理员",
            "operator_is_admin": True,
        }

        with self.assertRaises(PortalConfirmationRequiredError) as raised:
            self.service.create_water_consumption_record(
                large_change_confirmed=False,
                **kwargs,
            )
        self.assertEqual(
            raised.exception.details["previous_record_id"],
            "rec_create_previous",
        )
        self.service._water_upload_staged_images.assert_not_called()

        with self.assertRaises(PortalConfirmationRequiredError) as missing_note:
            self.service.create_water_consumption_record(
                large_change_confirmed=True,
                abnormal_note="",
                **kwargs,
            )
        self.assertTrue(missing_note.exception.details["note_required"])
        self.service._water_upload_staged_images.assert_not_called()

        result = self.service.create_water_consumption_record(
            large_change_confirmed=True,
            abnormal_note="水表更换后首次录入，现场已复核。",
            **kwargs,
        )

        self.assertTrue(result["saved"])
        written = self.service._create_record_fields.call_args.kwargs["fields"]
        self.assertEqual(
            written[WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD],
            "水表更换后首次录入，现场已复核。",
        )
        self.service._notify_water_large_change.assert_called_once()

    def test_non_admin_cannot_create_record(self) -> None:
        with self.assertRaisesRegex(PortalError, "只有管理员"):
            self.service.create_water_consumption_record(
                scope="A",
                meter="东区水表-总",
                frequency="日",
                shift="白",
                statistic_date="2026-07-28",
                meter_value="101.5",
                corrected_usage=None,
                upload_ids=[],
                operation_id="water-create-denied",
                operator_open_id="ou_test",
                operator_is_admin=False,
            )

    def test_staged_image_is_uploaded_as_bitable_image(self) -> None:
        image = Image.new("RGB", (24, 24), "#1e63b7")
        buffer = io.BytesIO()
        image.save(buffer, "PNG")
        staged = self.store.put_notice_upload_attachment(
            open_id="ou_test",
            file_name="meter.png",
            mime_type="image/png",
            content=buffer.getvalue(),
            ttl_seconds=3600,
        )
        self.service._upload_drive_media_file = Mock(
            return_value="photo-token-uploaded"
        )

        tokens, used_ids = self.service._water_upload_staged_images(
            upload_ids=[staged["upload_id"]],
            open_id="ou_test",
        )

        self.assertEqual(tokens, ["photo-token-uploaded"])
        self.assertEqual(used_ids, [staged["upload_id"]])
        upload_call = self.service._upload_drive_media_file.call_args.kwargs
        self.assertEqual(upload_call["parent_type"], "bitable_image")
        self.assertEqual(
            upload_call["parent_node"],
            portal_service_module.WATER_CONSUMPTION_APP_TOKEN,
        )
        self.assertEqual(upload_call["file_name"], "meter.png")

    def test_update_retains_existing_photo_and_appends_uploaded_photo(self) -> None:
        existing = _record("rec_update", "A", "2026-07-28")
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[existing],
        )
        updated = {
            **existing,
            "version": "2",
            "meter_value": 120.0,
            "photos": [
                *existing["photos"],
                {
                    "image_id": "image_new",
                    "file_token": "photo-token-new",
                    "name": "new.jpg",
                    "mime_type": "image/jpeg",
                    "size": 20,
                },
            ],
        }
        self.service._water_remote_record = Mock(
            side_effect=[existing, updated]
        )
        self.service._water_upload_staged_images = Mock(
            return_value=(["photo-token-new"], ["upload-new"])
        )
        self.service._patch_record_fields_exact = Mock()

        result = self.service._update_water_consumption_record_unlocked(
            "rec_update",
            scope="A",
            meter="东区水表-总",
            frequency="日",
            shift="白",
            statistic_date="2026-07-28",
            meter_value="120",
            corrected_usage=None,
            retained_image_ids=["image_rec_update"],
            upload_ids=["upload-new"],
            expected_version="1",
            operation_id="water-update-op",
            operator_open_id="ou_test",
        )

        self.assertTrue(result["saved"])
        written = self.service._patch_record_fields_exact.call_args.kwargs["fields"]
        self.assertEqual(
            written["水表照片"],
            [
                {"file_token": "token_rec_update"},
                {"file_token": "photo-token-new"},
            ],
        )
        self.assertNotIn(WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD, written)

    def test_update_compares_with_previous_record_not_current_edit_value(
        self,
    ) -> None:
        previous = _record(
            "rec_baseline_previous",
            "A",
            "2026-07-27",
            meter_value=1000,
        )
        current = _record(
            "rec_baseline_current",
            "A",
            "2026-07-28",
            meter_value=100,
        )
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[previous, current],
        )
        updated = {**current, "version": "2", "meter_value": 1100}
        self.service._water_remote_record = Mock(side_effect=[current, updated])
        self.service._water_upload_staged_images = Mock(return_value=([], []))
        self.service._patch_record_fields_exact = Mock()

        result = self.service._update_water_consumption_record_unlocked(
            "rec_baseline_current",
            scope="A",
            meter="东区水表-总",
            frequency="日",
            shift="白",
            statistic_date="2026-07-28",
            meter_value="1100",
            corrected_usage=None,
            retained_image_ids=["image_rec_baseline_current"],
            upload_ids=[],
            expected_version="1",
            operation_id="water-baseline-op",
            operator_open_id="ou_admin",
            operator_is_admin=True,
        )

        self.assertFalse(result["large_change"]["requires_confirmation"])
        self.assertEqual(result["large_change"]["old_value"], 1000)
        self.assertAlmostEqual(result["large_change"]["ratio"], 0.1)
        written = self.service._patch_record_fields_exact.call_args.kwargs["fields"]
        self.assertNotIn(WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD, written)

    def test_large_change_requires_confirmation_then_notifies(self) -> None:
        existing = _record("rec_large", "A", "2026-07-28")
        previous = _record(
            "rec_large_previous",
            "A",
            "2026-07-27",
            meter_value=100,
        )
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[previous, existing],
        )
        updated = {
            **existing,
            "version": "2",
            "meter_value": 180.0,
        }
        self.service._water_remote_record = Mock(
            side_effect=[existing, existing, updated]
        )
        self.service._water_upload_staged_images = Mock(
            return_value=([], [])
        )
        self.service._patch_record_fields_exact = Mock()
        self.service._notify_water_large_change = Mock(
            return_value={
                "sent": True,
                "message": "发送成功",
                "recipients": [
                    "ou_operator",
                    "ou_CurrentSupervisor",
                    "ou_CurrentManager",
                ],
                "results": [],
            }
        )
        kwargs = {
            "scope": "A",
            "meter": "东区水表-总",
            "frequency": "日",
            "shift": "白",
            "statistic_date": "2026-07-28",
            "meter_value": "180",
            "corrected_usage": None,
            "retained_image_ids": ["image_rec_large"],
            "upload_ids": [],
            "expected_version": "1",
            "operation_id": "water-large-op",
            "operator_open_id": "ou_operator",
            "operator_name": "测试用户",
            "operator_is_admin": False,
        }

        with self.assertRaises(PortalConfirmationRequiredError):
            self.service._update_water_consumption_record_unlocked(
                "rec_large",
                large_change_confirmed=False,
                **kwargs,
            )
        self.service._patch_record_fields_exact.assert_not_called()
        policy_before = self.store.water_consumption_record_edit_policy(
            "rec_large",
            edit_limit=2,
        )
        self.assertEqual(policy_before["edit_count"], 0)

        result = self.service._update_water_consumption_record_unlocked(
            "rec_large",
            large_change_confirmed=True,
            abnormal_note="现场核查为抄表数值异常，已复核。",
            **kwargs,
        )

        self.assertTrue(result["saved"])
        self.assertTrue(result["large_change"]["requires_confirmation"])
        self.assertEqual(result["edit_policy"]["remaining_edits"], 1)
        self.service._patch_record_fields_exact.assert_called_once()
        self.service._notify_water_large_change.assert_called_once()
        written = self.service._patch_record_fields_exact.call_args.kwargs["fields"]
        self.assertEqual(
            written[WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD],
            "现场核查为抄表数值异常，已复核。",
        )
        self.assertEqual(result["large_change"]["previous_date"], "2026-07-27")
        self.assertEqual(
            self.service._notify_water_large_change.call_args.kwargs[
                "abnormal_note"
            ],
            written[WATER_CONSUMPTION_ABNORMAL_NOTE_FIELD],
        )

    def test_large_change_notification_targets_operator_supervisor_and_ma_jinyu(
        self,
    ) -> None:
        self.service._water_supervisor_recipient = Mock(
            return_value={
                "name": "施小东",
                "open_id": "ou_CurrentSupervisor",
            }
        )
        with (
            patch.object(
                portal_service_module,
                "send_text_to_open_ids",
                return_value=(True, "发送成功", []),
            ) as sender,
            patch.object(
                portal_service_module,
                "send_text_to_chat_id",
                return_value=(True, "发送成功"),
            ) as group_sender,
        ):
            result = self.service._notify_water_large_change(
                scope="A",
                record_id="rec_notice",
                meter="东区水表-总",
                statistic_date="2026-07-28",
                change={
                    "old_value": 100,
                    "new_value": 180,
                    "ratio": 0.8,
                    "ratio_percent": 80,
                    "baseline_zero": False,
                    "previous_date": "2026-07-27",
                },
                operator_open_id="ou_operator",
                operator_name="测试用户",
                abnormal_note="已现场复核水表读数。",
            )

        self.assertTrue(result["sent"])
        self.assertTrue(result["personal_sent"])
        self.assertTrue(result["group_sent"])
        self.assertEqual(result["group_chat_id"], WATER_CONSUMPTION_ALERT_CHAT_ID)
        recipients = sender.call_args.args[1]
        self.assertEqual(
            recipients,
            [
                "ou_operator",
                "ou_CurrentSupervisor",
                "ou_CurrentManager",
            ],
        )
        sent_text = sender.call_args.args[0]
        self.assertIn("【水耗每日录入异常提醒】", sent_text)
        self.assertIn("统计日期：2026-07-28", sent_text)
        self.assertIn("上期日期：2026-07-27", sent_text)
        self.assertIn("上期数值：100", sent_text)
        self.assertIn("当前录入数值：180", sent_text)
        self.assertIn("变化率：+80.00%", sent_text)
        self.assertIn("异常备注：已现场复核水表读数。", sent_text)
        self.assertNotIn("变化率超过±50%", sent_text)
        self.assertEqual(sent_text.count("统计日期：2026-07-28"), 1)
        self.assertNotIn("记录标识", sent_text)
        self.assertNotIn("操作人 openid", sent_text)
        group_sender.assert_called_once_with(sent_text, WATER_CONSUMPTION_ALERT_CHAT_ID)

    def test_large_change_notification_reports_group_failure_without_hiding_personal_success(
        self,
    ) -> None:
        self.service._water_supervisor_recipient = Mock(return_value={})
        with (
            patch.object(
                portal_service_module,
                "send_text_to_open_ids",
                return_value=(True, "ok", []),
            ),
            patch.object(
                portal_service_module,
                "send_text_to_chat_id",
                return_value=(False, "群不可用"),
            ),
        ):
            result = self.service._notify_water_large_change(
                scope="A",
                record_id="rec_notice",
                meter="东区水表-总",
                statistic_date="2026-07-28",
                change={
                    "old_value": 100,
                    "new_value": 180,
                    "ratio": 0.8,
                    "ratio_percent": 80,
                    "baseline_zero": False,
                    "previous_date": "2026-07-27",
                },
                operator_open_id="ou_operator",
                operator_name="测试用户",
                abnormal_note="已现场复核水表读数。",
            )

        self.assertFalse(result["sent"])
        self.assertTrue(result["personal_sent"])
        self.assertFalse(result["group_sent"])
        self.assertIn("群通知失败：群不可用", result["message"])

    def test_supervisor_resolution_requires_matching_scope_and_position(
        self,
    ) -> None:
        self.service.get_permission_directory_people = Mock(
            return_value={
                "items": [
                    {
                        "name": "A楼工程师",
                        "position": "电气工程师",
                        "open_id": "ou_engineer",
                        "scopes": ["A"],
                        "selectable": True,
                    },
                    {
                        "name": "B楼主管",
                        "position": "设施运维主管",
                        "open_id": "ou_b_supervisor",
                        "scopes": ["B"],
                        "selectable": True,
                    },
                    {
                        "name": "A楼主管",
                        "position": "设施运维主管",
                        "open_id": "ou_AcurrentSupervisor",
                        "scopes": ["A"],
                        "selectable": True,
                    },
                ]
            }
        )

        recipient = self.service._water_supervisor_recipient("A")

        self.assertEqual(
            recipient,
            {"name": "A楼主管", "open_id": "ou_AcurrentSupervisor"},
        )

    def test_missing_abnormal_note_field_stops_before_upload_and_remote_write(
        self,
    ) -> None:
        existing = _record("rec_missing_note", "A", "2026-07-28")
        previous = _record(
            "rec_missing_note_previous",
            "A",
            "2026-07-27",
            meter_value=100,
        )
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[previous, existing],
        )
        self.service._water_consumption_fields = Mock(
            return_value=([], {}, {})
        )
        self.service._water_remote_record = Mock(return_value=existing)
        self.service._water_upload_staged_images = Mock()
        self.service._patch_record_fields_exact = Mock()

        with self.assertRaisesRegex(PortalError, "异常备注"):
            self.service._update_water_consumption_record_unlocked(
                "rec_missing_note",
                scope="A",
                meter="东区水表-总",
                frequency="日",
                shift="白",
                statistic_date="2026-07-28",
                meter_value="180",
                corrected_usage=None,
                retained_image_ids=["image_rec_missing_note"],
                upload_ids=["upload-should-not-run"],
                expected_version="1",
                operation_id="water-missing-note-op",
                operator_open_id="ou_operator",
                operator_name="测试用户",
                operator_is_admin=False,
                large_change_confirmed=True,
                abnormal_note="已核查。",
            )

        self.service._water_upload_staged_images.assert_not_called()
        self.service._patch_record_fields_exact.assert_not_called()

    def test_remote_write_failure_does_not_consume_non_admin_edit(self) -> None:
        existing = _record("rec_remote_fail", "A", "2026-07-28")
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[existing],
        )
        self.service._water_remote_record = Mock(return_value=existing)
        self.service._water_upload_staged_images = Mock(
            return_value=([], [])
        )
        self.service._patch_record_fields_exact = Mock(
            side_effect=PortalError("模拟飞书写入失败")
        )

        with self.assertRaisesRegex(PortalError, "模拟飞书写入失败"):
            self.service._update_water_consumption_record_unlocked(
                "rec_remote_fail",
                scope="A",
                meter="东区水表-总",
                frequency="日",
                shift="白",
                statistic_date="2026-07-28",
                meter_value="110",
                corrected_usage=None,
                retained_image_ids=["image_rec_remote_fail"],
                upload_ids=[],
                expected_version="1",
                operation_id="water-remote-fail-op",
                operator_open_id="ou_operator",
                operator_is_admin=False,
            )

        policy = self.store.water_consumption_record_edit_policy(
            "rec_remote_fail",
            edit_limit=2,
        )
        self.assertEqual(policy["edit_count"], 0)
        self.assertEqual(policy["remaining_edits"], 2)

    def test_notification_failure_keeps_successful_remote_update(self) -> None:
        existing = _record("rec_notice_fail", "A", "2026-07-28")
        previous = _record(
            "rec_notice_fail_previous",
            "A",
            "2026-07-27",
            meter_value=100,
        )
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[previous, existing],
        )
        updated = {
            **existing,
            "version": "2",
            "meter_value": 180.0,
        }
        self.service._water_remote_record = Mock(
            side_effect=[existing, updated]
        )
        self.service._water_upload_staged_images = Mock(
            return_value=([], [])
        )
        self.service._patch_record_fields_exact = Mock()
        self.service._notify_water_large_change = Mock(
            return_value={
                "sent": False,
                "message": "模拟消息发送失败",
                "recipients": [
                    "ou_operator",
                    "ou_CurrentSupervisor",
                    "ou_CurrentManager",
                ],
                "results": [],
            }
        )

        result = self.service._update_water_consumption_record_unlocked(
            "rec_notice_fail",
            scope="A",
            meter="东区水表-总",
            frequency="日",
            shift="白",
            statistic_date="2026-07-28",
            meter_value="180",
            corrected_usage=None,
            retained_image_ids=["image_rec_notice_fail"],
            upload_ids=[],
            expected_version="1",
            operation_id="water-notice-fail-op",
            operator_open_id="ou_operator",
            operator_name="测试用户",
            operator_is_admin=False,
            large_change_confirmed=True,
            abnormal_note="已现场核查。",
        )

        self.assertTrue(result["saved"])
        self.assertTrue(result["remote_written"])
        self.assertFalse(result["large_change_notification"]["sent"])
        self.assertTrue(
            any(
                "大幅变化提醒发送失败" in warning
                for warning in result["warnings"]
            )
        )
        self.service._patch_record_fields_exact.assert_called_once()
        policy = self.store.water_consumption_record_edit_policy(
            "rec_notice_fail",
            edit_limit=2,
        )
        self.assertEqual(policy["edit_count"], 1)

    def test_admin_update_bypasses_exhausted_non_admin_edit_limit(self) -> None:
        existing = _record("rec_admin_edit", "A", "2026-07-28")
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[existing],
        )
        for index in range(2):
            operation_id = f"water-edit-seed-{index}"
            reservation = self.store.begin_water_consumption_record_edit(
                operation_id=operation_id,
                record_id="rec_admin_edit",
                actor_open_id=f"ou_seed_{index}",
                old_meter_value=100.0,
                new_meter_value=110.0 + index,
                change_ratio=0.1,
                edit_limit=2,
            )
            self.assertTrue(reservation["allowed"])
            self.store.finish_water_consumption_record_edit(
                operation_id,
                success=True,
            )
        exhausted = self.store.water_consumption_record_edit_policy(
            "rec_admin_edit",
            edit_limit=2,
        )
        self.assertFalse(exhausted["can_edit"])

        updated = {
            **existing,
            "version": "2",
            "meter_value": 120.0,
        }
        self.service._water_remote_record = Mock(
            side_effect=[existing, updated]
        )
        self.service._water_upload_staged_images = Mock(
            return_value=([], [])
        )
        self.service._patch_record_fields_exact = Mock()

        result = self.service._update_water_consumption_record_unlocked(
            "rec_admin_edit",
            scope="A",
            meter="东区水表-总",
            frequency="日",
            shift="白",
            statistic_date="2026-07-28",
            meter_value="120",
            corrected_usage=None,
            retained_image_ids=["image_rec_admin_edit"],
            upload_ids=[],
            expected_version="1",
            operation_id="water-admin-edit-op",
            operator_open_id="ou_admin",
            operator_name="管理员",
            operator_is_admin=True,
        )

        self.assertTrue(result["saved"])
        self.assertTrue(result["edit_policy"]["is_admin"])
        self.assertTrue(result["edit_policy"]["can_edit"])
        self.service._patch_record_fields_exact.assert_called_once()

    def test_large_change_threshold_is_strictly_over_fifty_percent(self) -> None:
        self.assertFalse(
            self.service._water_meter_change(100, 150)[
                "requires_confirmation"
            ]
        )
        self.assertFalse(
            self.service._water_meter_change(100, 50)[
                "requires_confirmation"
            ]
        )
        self.assertTrue(
            self.service._water_meter_change(100, 150.01)[
                "requires_confirmation"
            ]
        )
        self.assertTrue(
            self.service._water_meter_change(100, 49.99)[
                "requires_confirmation"
            ]
        )


class WaterConsumptionImageProxyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.store = LanPortalStateStore(
            Path(self.tempdir.name) / "water_image.sqlite3"
        )
        self.store.replace_water_consumption_snapshot(
            app_token="app",
            table_id="table",
            fields=[],
            options={},
            records=[_record("rec_photo", "A", "2026-07-28")],
        )
        image = Image.new("RGB", (40, 60), "#1e63b7")
        buffer = io.BytesIO()
        image.save(buffer, "JPEG")
        self.image_bytes = buffer.getvalue()
        self.service = MaintenancePortalService.__new__(MaintenancePortalService)
        self.service._state_store = self.store
        self.service._water_consumption_image_cache_lock = threading.RLock()
        self.service._water_consumption_image_http_client = Mock()
        self.service._water_consumption_image_http_client.request_bytes.return_value = (
            self.image_bytes,
            "image/jpeg",
        )
        self.service._auth_headers = Mock(return_value={"Authorization": "Bearer test"})

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def test_image_proxy_uses_bitable_download_url_and_builds_thumbnail(self) -> None:
        cache_root = Path(self.tempdir.name) / "runtime"
        with patch.object(
            portal_service_module,
            "get_data_file_path",
            side_effect=lambda name: str(cache_root / name),
        ):
            thumb, content_type, file_name = (
                self.service.get_water_consumption_image_bytes(
                    "image_rec_photo",
                    scope="A",
                    variant="thumb",
                )
            )
            original, original_type, _ = (
                self.service.get_water_consumption_image_bytes(
                    "image_rec_photo",
                    scope="A",
                    variant="original",
                )
            )

        request = (
            self.service._water_consumption_image_http_client.request_bytes.call_args
        )
        self.assertEqual(
            request.args[1],
            "https://example.test/rec_photo.jpg",
        )
        self.assertEqual(content_type, "image/jpeg")
        self.assertEqual(original_type, "image/jpeg")
        self.assertEqual(original, self.image_bytes)
        self.assertTrue(file_name.endswith("_缩略图.jpg"))
        with Image.open(io.BytesIO(thumb)) as loaded:
            self.assertEqual(loaded.size, (360, 240))

    def test_old_snapshot_resolves_download_url_from_remote_record(self) -> None:
        self.service._request_json = Mock(
            return_value={
                "data": {
                    "record": {
                        "fields": {
                            "水表照片": [
                                {
                                    "file_token": "old-token",
                                    "url": "https://example.test/bitable-download",
                                }
                            ]
                        }
                    }
                }
            }
        )
        url = self.service._water_image_download_url(
            {
                "record_id": "rec_old",
                "file_token": "old-token",
            }
        )
        self.assertEqual(url, "https://example.test/bitable-download")


if __name__ == "__main__":
    unittest.main()
