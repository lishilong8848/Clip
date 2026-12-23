"""Daily work summaries use real drill execution dates and cached plans."""
from . import zhihang_data_sources as zhihang
from .drill_management import DRILL_DEFINITION_NAMESPACE, DRILL_EXECUTION_NAMESPACE, drill_assigned_scopes
from .workbench_drills import read_batch


def report_drill_tasks(service, scope, start, end):
    store = service._state_store
    if not hasattr(store, "list_documents"):
        return []
    scope = service._normalize_scope(scope)
    definitions = {row["payload"].get("drill_id"): row["payload"]
                   for row in store.list_documents(DRILL_DEFINITION_NAMESPACE)
                   if isinstance(row.get("payload"), dict)}
    tasks = []
    start_ts, end_ts = start.timestamp(), end.timestamp()

    for row in store.list_documents(DRILL_EXECUTION_NAMESPACE):
        item = row.get("payload") or {}
        building = str(item.get("scope") or "").upper()
        drill_id = item.get("drill_id")
        definition = definitions.get(drill_id)
        if not drill_id or not definition or building not in "ABCDE" or len(building) != 1:
            continue
        if scope != "ALL" and building != scope:
            continue
        if building not in drill_assigned_scopes(definition):
            continue
        status = str(item.get("status") or "")
        completed = status in {"synced", "completed"}
        # Completion is counted by actual archive/sync time; a draft without a
        # drill date is counted only when worked on in the report interval.
        sync = item.get("sync") or {}
        updated = service._daily_task_sort_time(sync.get("synced_at") if completed else None,
                                                item.get("updated_at"))
        performed = service._daily_task_sort_time(
            " ".join(filter(None, (item.get("drill_date"), item.get("first_start_time")))))
        timestamp = updated if start_ts <= updated < end_ts else performed
        if completed and not start_ts <= updated < end_ts:
            continue
        if not start_ts <= timestamp < end_ts:
            continue
        labels = {"draft": "待填写", "ready": "待生成归档", "queued": "等待生成",
                  "generating": "生成中", "syncing": "同步中", "sync_pending": "待同步归档",
                  "error": "办理异常"}
        label = "已完成" if completed else labels.get(status, "未完成")
        tasks.append({
            "task_id": service._daily_task_id("drill", f"{drill_id}:{building}"),
            "category": "drill", "category_label": "演练", "type_key": "drill",
            "type_label": "演练", "title": service._daily_task_public_title(definition.get("name"), "未命名演练"),
            "building": f"{building}楼", "building_codes": [building],
            "status": label, "status_tone": "completed" if completed else "error" if status == "error" else "ongoing",
            "sort_time": timestamp, "sort_date": service._daily_task_date_text(timestamp),
            "time": service._daily_task_time_text(timestamp),
            "action_summary": "归档完成" if completed else "",
        })
    return tasks


def report_zhihang_drills(service, scope, start, end):
    """Use verified group assignments and real closure dates from the local plan cache."""
    current = end.astimezone(zhihang._BEIJING) if end.tzinfo else end.replace(tzinfo=zhihang._BEIJING)
    start = start.astimezone(zhihang._BEIJING) if start.tzinfo else start.replace(tzinfo=zhihang._BEIJING)
    tasks = []
    for plan in read_batch(service._state_store, current):
        if not plan.get("id") or not plan.get("active") or not plan.get("title"):
            continue
        planned = [zhihang._date(plan.get(key)) for key in ("start", "deadline")]
        today = next((value for value in planned if value and value.date() == current.date()), None)
        completed = set(plan.get("completed") or [])
        for assignment in plan.get("assigned") or []:
            building, _, group = assignment.partition(":")
            if building not in "ABCDE" or len(building) != 1 or group not in ("A", "B", "C", "D"):
                continue
            if scope != "ALL" and building != scope:
                continue
            done = assignment in completed
            closed = zhihang._date((plan.get("completed_at") or {}).get(assignment))
            if done and (not closed or not start <= closed < current):
                continue
            if not done and today is None:
                continue
            timestamp = (closed if done else today).timestamp()
            tasks.append({
                "task_id": service._daily_task_id("zhihang_drill", f"{plan['id']}:{assignment}"),
                "category": "drill", "category_label": "演练", "type_key": "drill",
                "type_label": "演练", "title": service._daily_task_public_title(plan["title"], "未命名演练"),
                "building": f"{building}楼", "building_codes": [building],
                "status": "已完成" if done else "待完成", "status_tone": "completed" if done else "ongoing",
                "sort_time": timestamp, "sort_date": service._daily_task_date_text(timestamp),
                "time": service._daily_task_time_text(timestamp),
                "specialty": plan.get("specialty") or "",
                "action_summary": f"智航·{group}班" + ("关闭" if done else "计划"),
            })
    return tasks
