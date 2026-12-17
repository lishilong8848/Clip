# -*- coding: utf-8 -*-
from __future__ import annotations

from typing import Any, Literal, TypeVar

from pydantic import BaseModel, Field, ValidationError


class APIModel(BaseModel):
    """Pydantic base model for public backend APIs.

    The current portal payloads still carry many feature-specific fields. Models
    therefore allow extra keys while locking down the stable envelope fields.
    """

    class Config:
        extra = "allow"
        arbitrary_types_allowed = True

    def to_payload(self) -> dict[str, Any]:
        if hasattr(self, "model_dump"):
            return self.model_dump(exclude_none=False)  # type: ignore[attr-defined]
        return self.dict(exclude_none=False)


class WorkbenchActionRequest(APIModel):
    dingtalk_robot_ids: list[str] = Field(default_factory=list, max_length=20)
    plan_convergence_confirmation: str = Field(default="", max_length=48)
    planned_notice_version: str = Field(default="", max_length=64)
    source_month: str = Field(default="", max_length=20)
    scope: str = "ALL"
    action: str = ""
    work_type: str = "maintenance"
    notice_type: str = ""
    record_id: str = ""
    source_record_id: str = ""
    target_record_id: str = ""
    active_item_id: str = ""
    manual_id: str = ""
    manual_key: str = ""
    manual_binding_choice: str = ""
    manual_binding_required: bool = False
    operation_id: str = ""
    execution_party: str = ""
    ali_confirmation_images: list[dict[str, Any]] = Field(default_factory=list, max_length=1)
    polling_work_order_exempt: bool = False
    polling_sop_id: str = Field(default="", max_length=80)
    polling_sop_version: int = 0
    polling_run_count: int = 0
    polling_runs: list[dict[str, str]] = Field(default_factory=list, max_length=6)
    polling_operator_record_id: str = Field(default="", max_length=80)
    polling_operator_record_ids: list[str] | None = Field(default=None, max_length=100)
    polling_reviewer_record_id: str = Field(default="", max_length=80)


class PollingSopRequest(APIModel):
    sop_id: str = Field(default="", max_length=80)
    work_type: str = Field(default="polling", max_length=24)
    adjust_sop_type: str | None = Field(default=None, pattern="^(normal|cooling)$")
    scope: str = Field(min_length=1, max_length=16)
    name: str = Field(min_length=1, max_length=160)
    expected_version: int = 0
    steps: list[dict[str, Any]] = Field(default_factory=list, max_length=200)

    class Config(APIModel.Config):
        extra = "forbid"


class PollingWorkOrderConfirmRequest(APIModel):
    token: str = Field(min_length=20, max_length=512)
    step_key: str = Field(min_length=1, max_length=32)
    expected_version: int

    class Config(APIModel.Config):
        extra = "forbid"


class PollingWorkOrderActivateRequest(APIModel):
    token: str = Field(min_length=20, max_length=512)
    run_index: int = Field(ge=1, le=6)
    expected_version: int

    class Config(APIModel.Config):
        extra = "forbid"


class ChangeConfirmationScreenshotRequest(APIModel):
    work_type: str = Field(default="", max_length=32)
    upload_id: str = Field(default="", max_length=128)
    local_image_id: str = Field(default="", max_length=80)

    class Config(APIModel.Config):
        extra = "forbid"


class ChangeConfirmationConfirmRequest(APIModel):
    expected_fingerprint: str | None = Field(default=None, max_length=128)

    class Config(APIModel.Config):
        extra = "forbid"


class OngoingDeleteRequest(APIModel):
    scope: str = "ALL"
    work_type: str = "maintenance"
    notice_type: str = ""
    active_item_id: str = ""
    record_id: str = ""
    target_record_id: str = ""
    source_record_id: str = ""
    title: str = ""
    name: str = ""
    text: str = ""
    building: str = ""
    operation_id: str = Field(default="", max_length=128)
    expected_record_version: str = Field(default="", max_length=128)


class NoticeUndoApplyRequest(APIModel):
    scope: str = "ALL"


class RepairManagementRecordRequest(APIModel):
    operation_id: str = Field(default="", max_length=128)
    expected_version: str = Field(default="", max_length=128)
    scope: str = "ALL"
    source_event_id: str = ""
    source_repair_ids: list[str] = Field(default_factory=list, max_length=1)
    replace_source_relations: bool = False
    source_month: str = ""
    fields: dict[str, Any] = Field(default_factory=dict)

    class Config(APIModel.Config):
        extra = "forbid"


class RepairManagementPrefillRequest(APIModel):
    scope: str = "ALL"
    source_event_id: str = ""
    source_repair_ids: list[str] = Field(default_factory=list, max_length=1)
    source_month: str = ""

    class Config(APIModel.Config):
        extra = "forbid"


class RepairNoticeEventBindRequest(APIModel):
    scope: str = "ALL"
    source_record_id: str = ""
    event_record_id: str
    candidate_project_record_id: str
    active_item_id: str = ""
    target_record_id: str = ""

    class Config(APIModel.Config):
        extra = "forbid"


class RepairFollowupRecordRequest(APIModel):
    operation_id: str = Field(default="", max_length=128)
    expected_version: str = Field(default="", max_length=128)
    scope: str = "ALL"
    summary_record_id: str
    cmdb_record_ids: list[str] | None = None
    ledger_device_ids: list[str] | None = Field(default=None, max_length=500)
    fields: dict[str, Any] = Field(default_factory=dict)


class RepairSyncRetryRequest(APIModel):
    scope: str = "ALL"
    summary_record_id: str
    operation_id: str = ""

    class Config(APIModel.Config):
        extra = "forbid"


class RepairScopeRequest(APIModel):
    scope: str = "ALL"

    class Config(APIModel.Config):
        extra = "forbid"


class RepairFollowupBindRequest(APIModel):
    scope: str = "ALL"
    summary_record_id: str
    followup_record_ids: list[str] = Field(default_factory=list, max_length=100)

    class Config(APIModel.Config):
        extra = "forbid"


class EventTransferRepairRequest(APIModel):
    scope: str = "ALL"
    month: str = ""
    record_id: str = ""


class WaterConsumptionRecordRequest(APIModel):
    operation_id: str = Field(default="", max_length=128)
    expected_version: str = Field(default="", max_length=128)
    large_change_confirmed: bool = False
    abnormal_note: str = Field(default="", max_length=1000)
    scope: str
    meter: str
    frequency: str
    shift: str
    statistic_date: str
    meter_value: float | int | str | None = None
    corrected_usage: float | int | str | None = None
    upload_ids: list[str] = Field(default_factory=list, max_length=20)
    retained_image_ids: list[str] = Field(default_factory=list, max_length=50)

    class Config(APIModel.Config):
        extra = "forbid"


class CriticalGuardTaskRequest(APIModel):
    operation_id: str = Field(default="", max_length=128)
    name: str = Field(default="", max_length=160)
    sheet_types: list[str] = Field(default_factory=list, max_length=6)
    target_scopes: list[str] = Field(default_factory=list, max_length=5)

    class Config(APIModel.Config):
        extra = "forbid"


class CriticalGuardWeatherPauseRequest(APIModel):
    paused: bool
    operation_id: str = Field(default="", max_length=128)

    class Config(APIModel.Config):
        extra = "forbid"


class CriticalGuardResponseRequest(APIModel):
    scope: str
    cells: dict[str, Any] = Field(default_factory=dict)
    signatures: list[dict[str, Any]] = Field(default_factory=list, max_length=50)
    signature_source: str = Field(default="", max_length=32)
    signature_record_id: str = Field(default="", max_length=128)
    generate_image: bool = False
    expected_version: int | str | None = None
    operation_id: str = Field(default="", max_length=128)

    class Config(APIModel.Config):
        extra = "forbid"


class CriticalGuardScopeTemplateRequest(APIModel):
    scope: str = Field(default="", max_length=16)
    sheet_type: str = Field(default="", max_length=64)
    items: list[dict[str, Any]] = Field(default_factory=list, max_length=200)
    response_id: str = Field(default="", max_length=128)
    cells: dict[str, Any] = Field(default_factory=dict)
    expected_revision: int | str | None = None
    expected_response_version: int | str | None = None
    operation_id: str = Field(min_length=8, max_length=128)

    class Config(APIModel.Config):
        extra = "forbid"


class DrillConfigurationRequest(APIModel):
    expected_version: int = Field(ge=0)
    configuration: dict[str, Any] = Field(default_factory=dict)

    class Config(APIModel.Config):
        extra = "forbid"


class DrillPublishRequest(APIModel):
    expected_version: int = Field(ge=0)

    class Config(APIModel.Config):
        extra = "forbid"


class DrillExecutionRequest(APIModel):
    expected_version: int = Field(ge=0)
    drill_date: str = Field(default="", max_length=32)
    first_start_time: str = Field(default="", max_length=16)
    simulation_scenario: str = Field(default="", max_length=5000)
    commander: dict[str, Any] = Field(default_factory=dict)
    evaluator: dict[str, Any] = Field(default_factory=dict)
    signature_time: str | None = Field(default=None, max_length=16)
    evaluation_time: str = Field(default="", max_length=16)
    participants: list[dict[str, Any]] = Field(default_factory=list, max_length=10)
    step_signers: dict[str, list[str]] = Field(default_factory=dict)

    class Config(APIModel.Config):
        extra = "forbid"


class DrillGenerateRequest(APIModel):
    expected_version: int = Field(ge=0)

    class Config(APIModel.Config):
        extra = "forbid"


class PermissionRequestCreate(APIModel):
    scopes: list[str] = Field(default_factory=list)
    reason: str = ""
    approver_open_id: str = Field(default="", max_length=100)
    requested_access: dict[str, Any] | None = None


class PermissionRequestConfirm(APIModel):
    request_id: str = ""
    code: str = ""


class PermissionRequestReviewRequest(APIModel):
    scopes: list[str] = Field(default_factory=list)
    reason: str = ""


class PermissionRequestBulkReviewRequest(APIModel):
    request_ids: list[str] = Field(min_length=1, max_length=200)
    scopes_by_request_id: dict[str, list[str]] = Field(default_factory=dict)
    reason: str = ""


class HandoverLinksSaveRequest(APIModel):
    links: dict[str, Any] = Field(default_factory=dict)
    password: str = ""


class HandoverLinksAuthRequest(APIModel):
    password: str = ""


class HandoverPasswordResetConfirmRequest(APIModel):
    reset_id: str = ""
    code: str = ""
    new_password: str = ""


class AuthPermissionsSaveRequest(APIModel):
    users: list[dict[str, Any]] = Field(default_factory=list)


class AuthPermissionRemoveRequest(APIModel):
    open_id: str = ""
    operation_id: str = Field(default="", max_length=128)


class PermissionDirectoryGrantRequest(APIModel):
    record_ids: list[str] = Field(default_factory=list)
    scopes: list[str] = Field(default_factory=list)


class GenerateTemplatesRequest(APIModel):
    scope: str = "ALL"
    drafts: list[dict[str, Any]] = Field(default_factory=list)


class DailyTaskSendRequest(APIModel):
    scope: str = "ALL"
    date: str = ""
    recipient_open_ids: list[str] = Field(default_factory=list, max_length=20)
    operation_id: str = Field(default="", max_length=128)

    class Config(APIModel.Config):
        extra = "forbid"


class MorningMeetingGenerateRequest(APIModel):
    date: str = Field(default="", max_length=10)
    weather_condition: str = Field(default="", max_length=40)
    dry_bulb_temperature: float | int | str | None = None
    wet_bulb_temperature: float | int | str | None = None
    operation_id: str = Field(default="", max_length=128)

    class Config(APIModel.Config):
        extra = "forbid"


class NoticeMemoryImportRequest(APIModel):
    scope: str = "ALL"
    text: str = ""


class NoticeMemoryHistoryScanRequest(APIModel):
    work_types: list[str] | str = Field(default_factory=list)
    months: int = 3


class NoticeMemoryHistorySaveRequest(APIModel):
    matches: list[dict[str, Any]] = Field(default_factory=list)


class EngineerMopBindRequest(APIModel):
    scope: str = "ALL"
    notice_key: str = ""
    notice_title: str = ""
    notice_status: str = ""
    source_record_id: str = ""
    target_record_id: str = ""
    active_item_id: str = ""
    mop_app_token: str = ""
    mop_table_id: str = ""
    mop_record_id: str = ""
    mop_title: str = ""
    mop_attachment_token: str = ""
    mop_attachment_name: str = ""
    selected_sheet: str = ""


class EngineerMopSettingsSaveRequest(APIModel):
    mop_app_token: str = ""
    mop_table_id: str = ""
    mop_view_id: str = ""
    mop_title_field: str = "文件名"
    mop_attachment_field: str = "文件"


class SignatureSaveRequest(APIModel):
    record_id: str = ""
    token: str = ""
    signature_png: str = ""
    signer_name: str = ""


class SignatureSendLinkRequest(APIModel):
    record_id: str = ""
    signer_name: str = ""
    scope: str = ""
    context_type: str = Field(default="mop", max_length=32)
    context_title: str = Field(default="", max_length=200)
    request_base_url: str = ""


class SignatureUsageConfirmationSendRequest(APIModel):
    scope: str = "ALL"
    notice_key: str = ""
    notice_title: str = ""
    mop_attachment_name: str = ""
    context_type: str = Field(default="mop", max_length=32)
    signatures: list[dict[str, Any]] = Field(default_factory=list)
    request_base_url: str = ""


class TemporarySignatureSendLinkRequest(APIModel):
    temporary_id: str = ""
    scope: str = "ALL"
    notice_key: str = ""
    notice_title: str = ""
    specialty: str = ""
    display_name: str = ""
    role: str = "implementer"
    context_type: str = Field(default="mop", max_length=32)
    origin_staff_record_id: str = Field(default="", max_length=128)
    origin_staff_open_id: str = Field(default="", max_length=128)
    recipient_open_ids: list[str] = Field(default_factory=list)
    request_base_url: str = ""


class TemporarySignatureCreateRequest(APIModel):
    scope: str = "ALL"
    notice_key: str = ""
    notice_title: str = ""
    specialty: str = ""
    display_name: str = ""
    role: str = "implementer"
    context_type: str = Field(default="mop", max_length=32)
    origin_staff_record_id: str = Field(default="", max_length=128)
    origin_staff_open_id: str = Field(default="", max_length=128)


class TemporarySignatureSaveRequest(APIModel):
    temporary_id: str = ""
    token: str = ""
    signature_png: str = ""


class ExternalSignatureSaveRequest(APIModel):
    record_id: str = ""
    signature_png: str = ""
    signer_name: str = ""
    scope: str = "ALL"
    notice_key: str = ""
    role: str = Field(default="implementer", max_length=32)


class EngineerMopFillRequest(APIModel):
    scope: str = "ALL"
    local_file_path: str = ""
    mop_record_id: str = ""
    mop_title: str = ""
    mop_file_name: str = ""
    notice_key: str = ""
    signature_context_key: str = ""
    sheet_name: str = ""
    fields: list[dict[str, Any]] = Field(default_factory=list)
    checkboxes: list[dict[str, Any]] = Field(default_factory=list)
    cell_edits: list[dict[str, Any]] = Field(default_factory=list)
    signatures: list[dict[str, Any]] = Field(default_factory=list)


class EngineerMopUploadSignedRequest(EngineerMopFillRequest):
    operation_id: str = Field(default="", max_length=128)
    source_record_id: str = ""
    notice_title: str = ""


class EngineerMopResetRequest(APIModel):
    scope: str = "ALL"
    filled_file_path: str = ""
    mop_record_id: str = ""
    file_token: str = ""
    file_name: str = ""


class ChangeTargetLookupRequest(APIModel):
    scope: str = "ALL"
    lookup_context: str = "target_table"
    title: str = ""
    start_time: str = ""
    end_time: str = ""
    action: str = "update"
    content: str = ""
    reason: str = ""
    impact: str = ""
    progress: str = ""
    text: str = ""


class NoticeTargetLookupRequest(ChangeTargetLookupRequest):
    work_type: str = "change"
    view: Literal["full", "picker"] = "full"


class NoticeIdentityBindRequest(APIModel):
    scope: str = "ALL"
    binding_context: str = "ongoing"
    work_type: str = "maintenance"
    notice_type: str = ""
    active_item_id: str = ""
    source_record_id: str = ""
    source_month: str = ""
    source_binding_only: bool = False
    target_record_id: str = ""
    record_id: str = ""
    title: str = ""
    reason: str = ""
    start_time: str = ""
    end_time: str = ""
    status: str = ""


class ChangeTargetConfirmRequest(ChangeTargetLookupRequest):
    record_id: str = ""


class SendGeneratedRequest(APIModel):
    scope: str = "ALL"
    items: list[dict[str, Any]] = Field(default_factory=list)


class MockPressureRequest(APIModel):
    count: int = 10
    concurrency: int = 5
    scopes: list[str] | str = Field(default_factory=list)
    per_scope: int = 0
    scenario: str = "accepted"
    include_site_photos: bool = False
    site_photo_count: int = 1
    site_photo_kb: int = 32
    max_submit_average_ms: float = 300.0
    max_total_seconds: float = 20.0
    max_failed: int = 0


class QtCommandRequest(APIModel):
    command: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)


class QtDialogResultRequest(APIModel):
    session_id: str = ""
    status: str = "completed"
    result: dict[str, Any] = Field(default_factory=dict)
    payload: dict[str, Any] = Field(default_factory=dict)


class QtDialogSessionRequest(APIModel):
    session_id: str = ""
    type: str = ""
    dialog_type: str = ""
    action_type: str = ""
    record_id: str = ""
    source_record_id: str = ""
    target_record_id: str = ""
    active_item_id: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)


class QtClipboardAckRequest(APIModel):
    ok: bool = True
    status: str = ""


class QtEventAckRequest(APIModel):
    ok: bool = True
    error: str = ""


class QtLocalHeartbeatRequest(APIModel):
    payload: dict[str, Any] = Field(default_factory=dict)


class QtClipboardEventRequest(APIModel):
    content: str = ""
    ts: int | float | None = None
    source: str = "clipboard"
    target_record_id: str = ""
    source_record_id: str = ""
    qt_active_item_id: str = ""
    qt_upload_in_progress: bool = False


class QtOngoingSnapshotRequest(APIModel):
    items: list[dict[str, Any]] = Field(default_factory=list)


class QtActiveItemsDeltaRequest(APIModel):
    upserts: list[Any] = Field(default_factory=list)
    items: list[Any] = Field(default_factory=list)
    deletes: list[Any] = Field(default_factory=list)
    deleted: list[Any] = Field(default_factory=list)


class QtJobProgressRequest(APIModel):
    phase: str = ""
    status: str = ""
    message: str = ""
    error: str = ""
    queue_position: int | None = None
    message_queue_position: int | None = None
    upload_queue_position: int | None = None
    qt_queue_position: int | None = None


class QtJobResultRequest(APIModel):
    success: bool = False
    message: str = ""
    record_id: str = ""
    target_record_id: str = ""
    active_item_id: str = ""


class JobMarkStuckFailedRequest(APIModel):
    reason: str = "管理员手动标记卡住任务，请核对后重试。"
    record_id: str = ""
    target_record_id: str = ""
    source_record_id: str = ""
    active_item_id: str = ""


ModelT = TypeVar("ModelT", bound=APIModel)


def parse_api_model(model_cls: type[ModelT], payload: dict[str, Any]) -> ModelT:
    try:
        if hasattr(model_cls, "model_validate"):
            return model_cls.model_validate(payload)  # type: ignore[attr-defined]
        return model_cls.parse_obj(payload)
    except ValidationError as exc:
        raise ValueError(_format_validation_error(exc)) from exc


def _format_validation_error(exc: ValidationError) -> str:
    errors = []
    for item in exc.errors():
        loc = ".".join(str(part) for part in item.get("loc", []) if part != "__root__")
        message = str(item.get("msg") or "字段无效")
        errors.append(f"{loc or '请求体'}: {message}")
    return "请求参数无效：" + "；".join(errors)
