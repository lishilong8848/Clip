import copy
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest

from lan_bitable_template_portal.notice_memory_titles import normalize_notice_memory_titles
from lan_bitable_template_portal.state_store import LanPortalStateStore


PREFIX = 'EA118_C01机房'
PHYSICAL = 'change-from-maintenance:泵-01|cycle:monthly'


def document(building='D楼'):
    return {'building': building, 'updated_at': 'before', 'items': {PHYSICAL: {
        'work_type': 'change', 'building': building, 'maintenance_cycle': '每月',
        'memory_name': '泵-01', 'maintenance_total': '泵-01', 'converted_title': '启用备用泵',
        'updated_at': 'then', 'success_order': 1.25, 'content': 'A楼协助',
        'receipt': {'title': '旧回执', 'converted_title': '回执原文', 'time': 1234567890123456789}}}}


class V42(LanPortalStateStore):
    SCHEMA_VERSION = 42


def dump(obj):
    return json.dumps(obj, ensure_ascii=False)


@pytest.mark.parametrize('building,title,expected', [
    ('D楼', 'EA118数据中心d栋UPS-01维保', PREFIX + 'D楼UPS-01维保'),
    ('D栋', 'EA118-D楼UPS-01维保', PREFIX + 'D楼UPS-01维保'),
    ('D楼', 'EA118－D栋UPS-01维保', PREFIX + 'D楼UPS-01维保'),
    ('南通D楼', 'EA118—D楼UPS-01维保', PREFIX + 'D楼UPS-01维保'),
    ('D数据中心', 'EA118-C01数据中心D栋UPS-01维保', PREFIX + 'D楼UPS-01维保'),
    ('D楼', 'EA118-数据中心D楼UPS-01维保', PREFIX + 'D楼UPS-01维保'),
    ('D楼', 'EA118_C01数据中心UPS-01维保', PREFIX + 'D楼UPS-01维保'),
    ('D楼', 'UPS-01维保（参考E楼方案）', PREFIX + 'D楼UPS-01维保（参考E楼方案）'),
    ('E', 'E-212-CRAH-01检查', PREFIX + 'E楼E-212-CRAH-01检查'),
    ('D楼、E楼', 'EA118机房DE楼联调', PREFIX + 'DE楼联调'),
    ('D楼、E楼', '联调', PREFIX + '联调'),
    ('110站', 'EA118-110KV阿里中天变例行维护', PREFIX + '110KV阿里中天变例行维护'),
    ('园区', '全园联调', PREFIX + '全园联调'),
])
def test_known_prefix_is_frozen_and_idempotent(building, title, expected):
    row = {'memory_name': title, 'content': title}
    payload = {'items': {'legacy physical key': row}}
    assert normalize_notice_memory_titles(payload, building)
    assert list(payload['items']) == ['legacy physical key']
    assert row == {'memory_name': expected, 'content': title}
    assert not normalize_notice_memory_titles(payload, building)


@pytest.mark.parametrize('building,top,fields', [
    ('unknown', {}, {}), ('D楼或其他', {}, {}), ('DEAD', {}, {}), ('', {}, {}),
    ('D楼', {'building': 'E楼'}, {}), ('D楼', {}, {'building': 'D楼、E楼'}),
    ('D楼', {}, {'building_codes': ['E']}), ('D楼', {}, {'scope': 'unknown'}),
    ('D楼', {}, {'converted_title': 'E楼启用备用泵'}), ('D楼', {}, {'memory_name': 'D楼及E楼联调'}),
    ('D楼', {}, {'memory_name': 'D楼 / 110站联调'}), ('D楼', {}, {'memory_name': 'F楼检修'}),
    ('D楼', {}, {'memory_name': 'EA119机房D楼检修'}), ('D楼', {}, {'memory_name': PREFIX + 'D楼'}),
    ('D楼', {}, {'memory_name': 'EA118-E楼UPS-01维保'}),
    ('D楼', {}, {'memory_name': 'EA118-C01数据中心E栋UPS-01维保'}),
    ('D楼', {}, {'work_type': 'event'}), ('D楼', {}, {'notice_type': '事件通告'}),
    ('D楼', {}, {'work_type': 'other'}), ('D楼', {}, {'converted_title': {'name': 'not a title'}}),
])
def test_conflicting_or_unknown_entry_keeps_all_fields(building, top, fields):
    payload = document(building)
    payload.update(top)
    payload['items'][PHYSICAL].update(fields)
    before = copy.deepcopy(payload)
    assert not normalize_notice_memory_titles(payload, building)
    assert payload == before


def test_existing_data_and_legacy_fallback_keep_keys_receipts_and_times(tmp_path):
    path = tmp_path / 'v42.sqlite'
    assert V42(path).schema_health()['latest_migration_version'] == 42
    expected = document()
    original = dump(expected)
    item = expected['items'][PHYSICAL]
    for name in ('memory_name', 'maintenance_total', 'converted_title'):
        item[name] = PREFIX + 'D楼' + item[name]
    legacy = dump(document('H楼'))
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.executemany('INSERT INTO notice_memory VALUES (?,?,?)', [
            ('D楼', original, 2.5), ('A楼', '{"items":{"unparsed":1,"unparsed":2}}', 3),
            ('其他用途', original, 4), ('B楼', '{broken', 5)])
        conn.executemany('INSERT INTO json_documents VALUES (?,?,?,?)', [
            ('notice_memory','D楼', 'stale shadow', 81), ('notice_memory','H楼', legacy, 82),
            ('unrelated_namespace','D楼', original, 83)])
        conn.execute("INSERT INTO work_status VALUES ('D楼',?,84)", (original,))
        conn.execute("INSERT INTO qt_notice_history VALUES ('D楼',?,85)", (original,))
    store = LanPortalStateStore(path)
    assert store.schema_health()['latest_migration_version'] == 43
    assert store.get_document('notice_memory', 'D楼') == expected
    assert store.get_document('notice_memory', 'H楼')['items'][PHYSICAL]['converted_title'] == PREFIX + 'H楼启用备用泵'
    with closing(sqlite3.connect(path)) as conn, conn:
        assert dict(conn.execute('SELECT key,updated_at FROM notice_memory')) == {
            'D楼':2.5, 'A楼':3, '其他用途':4,'B楼':5, 'H楼':82}
        assert dict(conn.execute("SELECT key,payload_json FROM notice_memory WHERE key NOT IN ('D楼','H楼')")) == {
            'A楼':'{"items":{"unparsed":1,"unparsed":2}}','其他用途':original,'B楼':'{broken'}
        assert list(conn.execute('SELECT namespace,key,payload_json,updated_at FROM json_documents ORDER BY updated_at')) == [
            ('notice_memory','D楼','stale shadow',81), ('notice_memory','H楼',legacy,82),
            ('unrelated_namespace','D楼',original,83)]
        for table, at in [('work_status',84), ('qt_notice_history',85)]:
            assert conn.execute(f'SELECT * FROM {table}').fetchone() == ('D楼',original,at)
        conn.execute("CREATE TRIGGER no_more_migrations BEFORE UPDATE ON notice_memory "
                     "BEGIN SELECT RAISE(ABORT,'repeated migration'); END")
        conn.execute("INSERT INTO notice_memory VALUES ('C楼',?,1)", (dump(document('C楼')),))
    assert LanPortalStateStore(path).get_document('notice_memory','C楼') == document('C楼')


@pytest.mark.parametrize('legacy', [False, True], ids=['dedicated', 'legacy-json'])
def test_dashed_floor_and_data_center_alias_upgrade_from_sqlite_v42(tmp_path, legacy):
    path = tmp_path / 'alias.sqlite'
    V42(path).schema_health()
    payload = document('D栋')
    row = payload['items'][PHYSICAL]
    row.update(memory_name='EA118-D楼UPS-01维保', maintenance_total='EA118数据中心D栋备用电源',
               converted_title='EA118_C01数据中心D楼备用电源切换')
    physical = '旧."键"\\1|cycle:monthly'
    payload['items'][physical] = payload['items'].pop(PHYSICAL)
    row['receipt']['amount'] = 0.12345678901234568
    raw = json.dumps(payload).replace('0.12345678901234568', '0.12345678901234567890123456789')
    expected = copy.deepcopy(payload)
    expected['items'][physical].update(memory_name=PREFIX+'D楼UPS-01维保',
        maintenance_total=PREFIX+'D楼备用电源', converted_title=PREFIX+'D楼备用电源切换')
    with closing(sqlite3.connect(path)) as conn, conn:
        if legacy:
            conn.execute("INSERT INTO json_documents VALUES ('notice_memory','D栋',?,123.5)", (raw,))
        else:
            conn.execute("INSERT INTO notice_memory VALUES ('D栋',?,123.5)", (raw,))
    assert LanPortalStateStore(path).get_document('notice_memory', 'D栋') == expected
    with closing(sqlite3.connect(path)) as conn:
        stored, stamp = conn.execute("SELECT payload_json,updated_at FROM notice_memory WHERE key='D栋'").fetchone()
        assert stamp == 123.5 and '0.12345678901234567890123456789' in stored
        if legacy:
            assert conn.execute("SELECT payload_json FROM json_documents WHERE namespace='notice_memory' AND key='D栋'").fetchone() == (raw,)


def test_migration_keeps_the_exact_business_suffix():
    suffix = "  UPS-01 维护  \n"
    row = {"memory_name": "EA118_C01机房" + suffix}
    payload = {"items": {"ups-01 维护": row}}
    assert normalize_notice_memory_titles(payload, "C楼")
    assert row["memory_name"] == "EA118_C01机房C楼" + suffix
    assert not normalize_notice_memory_titles(payload, "C楼")


def test_partial_failure_rolls_back_data_version_and_retries_once(tmp_path):
    path = tmp_path / 'retry.sqlite'
    V42(path).schema_health()
    original = dump(document())
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("INSERT INTO notice_memory VALUES ('D楼',?,1)", (original,))
        conn.execute("INSERT INTO json_documents VALUES ('notice_memory','H楼',?,2)", (dump(document('H楼')),))
        conn.execute("CREATE TRIGGER stop_copy BEFORE INSERT ON notice_memory "
                     "BEGIN SELECT RAISE(ABORT,'interrupted'); END")
    store = LanPortalStateStore(path)
    with pytest.raises(sqlite3.IntegrityError, match='interrupted'):
        store.schema_health()
    with closing(sqlite3.connect(path)) as conn, conn:
        assert conn.execute('SELECT key,payload_json FROM notice_memory').fetchall() == [('D楼',original)]
        assert dict(conn.execute("SELECT key,value FROM meta WHERE key IN ('schema_version','schema_migration_version')")) == {
            'schema_version':'42','schema_migration_version':'42'}
        assert not conn.execute('SELECT 1 FROM schema_migrations WHERE version=43').fetchone()
        conn.execute('DROP TRIGGER stop_copy')
    barrier = Barrier(2)
    def reopen(_):
        barrier.wait(timeout=10)
        return LanPortalStateStore(path).schema_health()['ok']
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(reopen, range(2))) == [True, True]
    assert store.get_document('notice_memory','D楼')['items'][PHYSICAL]['memory_name'] == PREFIX + 'D楼泵-01'
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute('SELECT count(*) FROM schema_migrations WHERE version=43').fetchone() == (1,)
