"""Isolated write benchmarks. Run with python -m bin.test_notice_tool_write_timings."""
import argparse
import copy
import datetime
import hashlib
import importlib.util
import itertools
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
import uuid
from contextlib import closing
from unittest.mock import patch


STAMP = 1796083200
DELAY = 0.020


class FixedDateTime(datetime.datetime):
    @classmethod
    def now(cls, tz=None):
        return cls.fromtimestamp(STAMP, tz)


def delayed(fn):
    def call(*args, **kwargs):
        time.sleep(DELAY)
        return fn(*args, **kwargs)
    return call


def measure(samples, name, fn, *args):
    start = time.perf_counter()
    value = fn(*args)
    samples.setdefault(name, []).append(1000 * (time.perf_counter() - start))
    return value


def event_cycle(samples):
    from bin.test_event_notice_delivery import EventDeliveryTests
    from lan_bitable_template_portal.event_notice_delivery import CHANNEL
    from upload_event_module.services import service_registry

    case = EventDeliveryTests()
    records, calls, output = {}, [], []

    def create(kind, fields, **kwargs):
        calls.append('create')
        assert case.manager.get(case.event)['create_intent']['client_token'] == kwargs['client_token']
        records.update(fields)
        return True, 'recFixture'

    def read(identity, kind):
        assert identity == 'recFixture'
        calls.append('read')
        return True, {'fields': copy.deepcopy(records)}

    def update(identity, kind, fields):
        assert identity == 'recFixture'
        calls.append('update')
        records.update(fields)
        return True, {}

    try:
        case.setUp()
        case.manager.ding.transport.send = delayed(case.manager.ding.transport.send)
        connections = 0
        connect = case.store._connect
        def counted_connect():
            nonlocal connections
            connections += 1
            return connect()
        case.store._connect = counted_connect
        with patch.multiple(service_registry, create_bitable_record_fields=delayed(create),
                            query_record_by_id=delayed(read), update_bitable_record_fields=delayed(update)):
            for index, action in enumerate(('start', 'update', 'end')):
                def handle():
                    accepted = case.accept(action)
                    case.assertEqual(accepted['delivery']['state'], 'pending')
                    case.process()
                    case.manager.process_metadata()
                    row = case.manager.get(case.event)
                    view = case.manager.public(row)
                    case.assertEqual((view['delivery']['state'], row['sync_state']), ('sent', 'synced'))
                    case.assertEqual(view['state'], 'ended' if action == 'end' else 'active')
                    return accepted, view, copy.deepcopy(records)

                with patch.object(time, 'time', return_value=STAMP + 60 * index):
                    before = connections
                    output.append(measure(samples, 'event_' + action, handle))
                    samples.setdefault(action + '_connections', []).append(connections - before)
                    replay = case.accept(action)
                    case.assertEqual(replay, output[-1][1])
                    case.process()
        case.assertEqual(len(case.calls), 6)
        case.assertEqual(len(case.store.list_outbox_events(CHANNEL, status='done')), 3)
        case.assertEqual(calls, ['create', 'read', 'read', 'update', 'read', 'read', 'update', 'read'])
        return [output, calls, sorted(text for _, text in case.calls)]
    finally:
        case.doCleanups()


def tool_report(samples):
    from bin.test_tool_workspace import WorkspaceTests
    from bin.lan_bitable_template_portal.tool_self_check import TZ

    case = WorkspaceTests()
    try:
        with patch.object(datetime, 'datetime', FixedDateTime):
            case.setUp()
            batch = case.open('external')
            service, actor = case.service, case.filler
            report = b'%PDF-' + b'A' * (8 * 1024 * 1024 - 5)
            args = actor, batch['id'], batch['revision'], 'fixture.pdf', report
            saved = measure(samples, 'tool_report_save', service.workspace_report, *args)
            repeated = measure(samples, 'tool_report_replay', service.workspace_report,
                               actor, batch['id'], saved['revision'], 'fixture.pdf', report)
            case.assertEqual(saved, repeated)
            case.assertEqual(saved, service.workspace_get(actor, batch['id']))
            day = FixedDateTime.now(TZ).date().isoformat()
            case.cloud.write = delayed(case.cloud.write)
            def submit_and_archive():
                body = {'revision': saved['revision'], 'actual': day}
                submitted = service.workspace_submit(actor, batch['id'], body)
                case.assertTrue(all(row['archive_status'] == 'pending' for row in submitted['items']))
                for _ in batch['items']:
                    case.assertTrue(service.sync_one())
                return submitted, service.workspace_submit(actor, batch['id'], body)
            submitted, archived = measure(samples, 'tool_submit_archive', submit_and_archive)
            case.assertEqual(archived['archived_count'], 2)
            case.assertFalse(service.sync_one())
            case.assertEqual(len(case.cloud.tokens), 1)
            receipts = []
            for key, (_, name, content, actual, token) in sorted(case.cloud.writes.items()):
                case.assertEqual(content, report)
                receipts.append([key, name, hashlib.sha256(content).hexdigest(), actual, token])
            case.assertEqual(len(receipts), 2)
            return [saved, repeated, submitted, archived, receipts]
    finally:
        case.doCleanups()


def report_pairs(baseline_path, pairs):
    """Restore exactly the same pre-save SQLite image before each timed upload."""
    from bin.test_tool_workspace import WorkspaceTests, RiskInspections, ToolManagement

    spec = importlib.util.spec_from_file_location('bin.lan_bitable_template_portal._baseline_workspace', baseline_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    class BaselineTools(module.ToolWorkspaceMixin, ToolManagement):
        pass

    case = WorkspaceTests()
    samples = {}
    try:
        with patch.object(datetime, 'datetime', FixedDateTime), closing(sqlite3.connect(':memory:')) as seed:
            case.setUp()
            baseline = BaselineTools(RiskInspections(case.path, case.service.person_for), case.cloud)
            batch = case.open('external')
            with case.service.connect() as db:
                db.backup(seed)
            args = (case.filler, batch['id'], batch['revision'], 'fixture.pdf', b'%PDF-' + b'A' * (8*1024*1024-5))
            variants = [('baseline', baseline), ('current', case.service)]
            for index in range(pairs):
                results = []
                for name, service in (reversed(variants) if index % 2 else variants):
                    with service.connect() as db:
                        seed.backup(db)
                    results.append(measure(samples, name, service.workspace_report, *args))
                    case.assertEqual(service.workspace_report_attachment(case.filler, batch['id']), args[-2:])
                case.assertEqual(*results)
        print(json.dumps({'report_pairs': pairs, 'current_faster': sum(
            new < old for old, new in zip(samples['baseline'], samples['current'])),
            'median_ms': {k: round(statistics.median(v), 2) for k, v in samples.items()},
            'p90_ms': {k: round(statistics.quantiles(v, n=10, method='inclusive')[8], 2) for k, v in samples.items()}}))
    finally:
        case.doCleanups()


def run(runs):
    # Import both fixture modules before seeding IDs (some dependencies allocate UUIDs on import).
    from bin import test_event_notice_delivery, test_tool_workspace
    samples, hashes = {}, set()
    for _ in range(runs):
        # Fixture identities are deterministic. Concurrent lease owners still receive unique IDs.
        sequence = itertools.count(1)
        with patch.object(uuid, 'uuid4', side_effect=lambda: uuid.UUID(int=next(sequence))):
            event = event_cycle(samples)
        sequence = itertools.count(1)
        with patch.object(uuid, 'uuid4', side_effect=lambda: uuid.UUID(int=next(sequence))):
            tool = tool_report(samples)
        payload = json.dumps([event, tool], sort_keys=True, ensure_ascii=False).encode()
        hashes.add(hashlib.sha256(payload).hexdigest())
    assert len(hashes) == 1, 'Fixture business outputs changed between runs'
    medians = {key: round(statistics.median(values), 2) for key, values in samples.items()}
    print(json.dumps({'runs': runs, 'external_ms': DELAY * 1000, 'output_sha256': hashes.pop(),
                      'median_ms': {k: v for k, v in medians.items() if not k.endswith('_connections')},
                      'sqlite_connections': {k: v for k, v in medians.items() if k.endswith('_connections')}}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runs', type=int, default=7)
    parser.add_argument('--source-ref', help='Use these three business modules from a local Git revision')
    parser.add_argument('--report-pairs', type=int, help='Alternate both versions for the first report save')
    options = parser.parse_args()
    if options.report_pairs is not None and (not options.source_ref or options.report_pairs < 2):
        parser.error('--report-pairs requires at least two pairs and --source-ref')
    with tempfile.TemporaryDirectory() as folder:
        root = Path(__file__).resolve().parents[1]
        sys.path.insert(0, str(root / 'bin'))
        os.environ['CLIPFLOW_DATA_DIR'] = folder
        if options.source_ref:
            import bin.lan_bitable_template_portal as tool_package
            import lan_bitable_template_portal as notice_package
            for name in ('event_notice_delivery', 'dingtalk_notices', 'tool_workspace'):
                path = 'bin/lan_bitable_template_portal/' + name + '.py'
                (Path(folder) / (name + '.py')).write_bytes(subprocess.check_output(
                    ['git', 'show', options.source_ref + ':' + path], cwd=root))
            if not options.report_pairs:
                for package in (tool_package, notice_package):
                    package.__path__.insert(0, folder)
        try:
            with patch.object(socket.socket, 'connect', side_effect=AssertionError('unexpected network connection')):
                if options.report_pairs:
                    report_pairs(Path(folder) / 'tool_workspace.py', options.report_pairs)
                else:
                    run(options.runs)
        finally:
            from upload_event_module import logger
            logger._stop_logging_listener()
            logger._close_crash_trace_stream()
            logging.shutdown()
