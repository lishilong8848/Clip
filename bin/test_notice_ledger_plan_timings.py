"""Offline business-path comparison: python -m bin.test_notice_ledger_plan_timings [--source-ref REF]."""
import argparse
from contextlib import ExitStack, closing
import copy
import datetime as dt
import hashlib
import json
import logging
import os
from pathlib import Path
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch


def timed(samples, key, fn, *args, **kwargs):
    start = time.perf_counter()
    result = fn(*args, **kwargs)
    samples.setdefault(key, []).append((time.perf_counter() - start) * 1000)
    return result


def ledger(samples, output):
    from bin.test_notice_timeline import TimelineTests, Remote

    case = TimelineTests()
    def delayed(fn):
        def call(*args):
            time.sleep(.020)
            return fn(*args)
        return call
    def observe(key, fn):
        def call(*args, **kwargs):
            result = timed(samples, key, fn, *args, **kwargs)
            output.append(result)
            return result
        return call

    try:
        case.setUp()
        with ExitStack() as stack:
            for name in ('fields', 'get', 'update'):
                stack.enter_context(patch.object(Remote, name, delayed(getattr(Remote, name))))
            for name in ('detail', 'save'):
                stack.enter_context(patch.object(case.page, name, observe(name, getattr(case.page, name))))
            # One maintenance target, one bound plan and both original send receipts.
            case.test_bound_maintenance_updates_exact_plan_and_preserves_send_receipts()
        output.append(case.runtime.writes)
    finally:
        case.doCleanups()


def plans(samples, output):
    from bin.test_notice_panel import FakeAuth, FakeController
    from bin.test_notice_panel_data import PanelDataTests
    from lan_bitable_template_portal import notice_panel_data as data
    from lan_bitable_template_portal import notice_panel as panel
    from lan_bitable_template_portal.notice_plan_binding import binding_match

    case = PanelDataTests()
    current = dt.datetime(2026, 12, 2, 9, tzinfo=data.ZONE)
    with patch.object(data, 'now', return_value=current):
        try:
            case.setUp()
            service, rows = case.service, case.fixture.records
            template = rows.pop()
            service._current_month_label = lambda: '12月'
            template['display_fields']['计划维护月份'] = '12月'
            for index in range(80):
                row = copy.deepcopy(template)
                row['record_id'] = f'recPlan{index}'
                row['display_fields']['维护总项'] = f'冷机{index}维护'
                rows.append(row)
            store = service._state_store
            store.replace_source_scope_snapshot('A', records=rows, meta={})
            del store.get_source_scope_snapshot  # Use the seeded SQLite snapshot in this scenario.
            with closing(sqlite3.connect(store.db_path)) as db, db:
                db.executemany('''INSERT INTO notice_identity_map(identity_id, work_type, source_record_id,
                    target_record_id, title, building_codes_json, created_at, updated_at)
                    VALUES(?, 'maintenance', ?, ?, ?, '["A"]', 1, 1)''',
                    [(f'identity{i}', f'recOld{i}', f'recTargetOld{i}', f'其它事项{i}') for i in range(2000)])
            matched = timed(samples, 'binding', binding_match, service, case.fixture.manual_start(
                title='EA118机房A楼冷机0维护通告'), selected='recPlan0')
            assert matched['required'] and matched['selection_valid']
            output.append(matched)
            ongoing = [{'work_type': 'maintenance', 'building': 'A楼', 'building_codes': ['A'],
                        'source_record_id': f'recPlan{i}', 'active_item_id': f'active{i}',
                        'target_record_id': f'recTarget{i}', 'title': f'A楼冷机{i}维护', 'status': '开始'}
                       for i in range(1, 41)]
            ongoing.append(dict(ongoing[0], source_record_id='', active_item_id='independent', target_record_id='recFree'))
            items = timed(samples, 'open_panel', data.build_items, service, 'A', 'maintenance', ongoing, current)
            assert len(items) == 81
            output.append(copy.deepcopy(items))
            selected = {'recPlan0', 'recPlan1'}
            for item in items:
                if item['draft'].get('source_record_id') in selected:
                    item['selected'] = True
                    item['draft'].update(progress='现场核对', location='冷机房', content='检查设备', reason='计划维护',
                        impact='无影响', specialty='暖通', execution_party='厂维', maintenance_cycle='每月',
                        start_time='2026-12-02T09:00', end_time='2026-12-02T12:00', notice_sop={'exempt': True})
            auth = FakeAuth()
            auth.register('user', ['A'], 'building')
            runtime = SimpleNamespace(auth_manager=auth, service=service, state_store=store)
            controller = FakeController(runtime, auth)
            controller._get_ongoing = lambda scope: ongoing
            manager = panel.NoticePanel(controller, runtime)
            case.addCleanup(manager.close)
            doc = manager._new_run('user', 'A', current.date().isoformat(), 'morning')
            doc.update(items=items, state='edit')
            store.put_document(panel.NS, doc['id'], doc)
            session = {'user': {'open_id': 'user'}, 'allowed_scopes': ['A']}
            # Stop at durable admission. No live or simulated sender is allowed to claim the queue.
            with patch.object(panel, 'now', return_value=current), patch.object(time, 'time', return_value=current.timestamp()), \
                    patch.object(manager, '_queue', return_value=True) as queue:
                preview = timed(samples, 'preview', manager.run_action, session, doc['id'], {'action': 'preview', 'revision': 1})
                assert preview['state'] == 'confirm', preview['error']
                confirmed = timed(samples, 'confirm', manager.run_action, session, doc['id'],
                                  {'action': 'confirm', 'revision': preview['revision']})
                assert confirmed['state'] == 'running'
                queue.assert_called_once()
            assert store.get_document(panel.NS, 'pending')['ids'] == [doc['id']]
            picked = [i for i in store.get_document(panel.NS, doc['id'])['items'] if i['selected']]
            assert len(picked) == 2 and all(i['phase'] == 'queued' for i in picked)
            assert {i['payload']['action'] for i in picked} == {'start', 'update'}
            output.extend([preview, confirmed, picked])
        finally:
            case.doCleanups()


def run(rounds):
    samples, hashes = {}, set()
    for _ in range(rounds):
        output = []
        ledger(samples, output)
        plans(samples, output)
        hashes.add(hashlib.sha256(json.dumps(output, sort_keys=True, ensure_ascii=False).encode()).hexdigest())
    assert len(hashes) == 1, hashes
    print(json.dumps({'rounds': rounds, 'transport_ms': 20, 'output_sha256': hashes.pop(),
                      'median_ms': {k: round(statistics.median(v), 2) for k, v in samples.items()}}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--source-ref')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root / 'bin'))
    with tempfile.TemporaryDirectory() as folder:
        os.environ['CLIPFLOW_DATA_DIR'] = folder
        if args.source_ref:
            import lan_bitable_template_portal as package
            for name in ('notice_history', 'notice_timeline', 'notice_panel', 'notice_panel_data', 'notice_plan_binding'):
                path = 'bin/lan_bitable_template_portal/' + name + '.py'
                (Path(folder) / (name + '.py')).write_bytes(subprocess.check_output(
                    ['git', 'show', args.source_ref + ':' + path], cwd=root))
            package.__path__.insert(0, folder)
        try:
            with patch.object(socket.socket, 'connect', side_effect=AssertionError('unexpected network connection')):
                run(args.rounds)
        finally:
            from upload_event_module import logger
            logger._stop_logging_listener()
            logger._close_crash_trace_stream()
            logging.shutdown()
