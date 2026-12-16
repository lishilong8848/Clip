import copy
import datetime as dt
import io
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from openpyxl import load_workbook

from lan_bitable_template_portal.daily_inspection import (
    ARCHIVE, ARCHIVE_VIEW, CN, SOURCES, TEMPLATES, DailyInspection, RiskError, duty_period, resolve_duty,
)
from lan_bitable_template_portal.daily_inspection_reminders import due_slots, process_reminders
from lan_bitable_template_portal.state_store import LanPortalStateStore


BATCH = 1793695864749
DAY = {'scope': 'D', 'date': '2026-11-03', 'shift': '白'}
NIGHT = {**DAY, 'shift': '夜'}


class InspectionCloud:
    def __init__(self):
        self.tables = {TEMPLATES[0]: [self.row('recTemplate', 楼栋='D楼', 专业='电气',
                                             附件=[{'name': '模板.xlsx'}])], ARCHIVE: []}
        for scope, ((table, _), (config, _)) in SOURCES.items():
            common = {'楼栋': scope + '楼', '专业': '电气', '上传日期': BATCH}
            self.tables[table] = [
                self.row('rec' + scope + '1', **common, 记录类型='设备巡检', 设备编号='144-AH-109',
                         位置='变电所', **{'电流(A)': 0}),
                self.row('rec' + scope + '2', **common, 记录类型='设备巡检', 设备编号='144-AH-110',
                         位置='变电所', **{'电流(A)': 6}),
                self.row('rec' + scope + '3', **common, 记录类型='测点明细',
                         设备编号=scope + '-144-AH-109_电量仪', 测点ID='p1', 测点值='0'),
            ]
            self.tables[config] = [self.row('recConfig' + scope, 专业='电气', 测点ID='p1',
                                            测点名称='电流', 目标巡检表='模板.xlsx', 目标工作表='表单', 目标单元格='B2', 启用=True)]
        self.schema = {'文本': 1}
        self.file = None
        self.files = {}
        self.uploads = self.creates = self.updates = 0
        self.lose_receipt = False
        self.fail_before_update = False
        self.auto_marker = True

    @staticmethod
    def row(rid, **fields):
        return {'record_id': rid, 'fields': fields}

    @staticmethod
    def table_path(_base, table):
        return table

    def all(self, _path):
        return [{'field_name': name, 'type': kind} for name, kind in self.schema.items()]

    def request(self, method, path, **kwargs):
        if path == 'drive/v1/medias/upload_all':
            self.uploads += 1
            self.file = kwargs['files']['file'][1]
            token = f'archive_file_{self.uploads}'
            self.files[token] = self.file
            return {'file_token': token}
        table, operation, *extra = path.split('/')
        data = kwargs.get('json', {})
        if operation == 'fields':
            self.schema[data['field_name']] = data['type']
            return {}
        if extra == ['search']:
            rows = self.tables[table]
            if self.auto_marker and table in {source[0][0] for source in SOURCES.values()}:
                for row in rows:
                    if str(row['fields'].get('备注', '')).startswith('INSPECTION_BATCH_V1:'):
                        row['fields'].pop('备注')
                devices = [row for row in rows if row['fields'].get('记录类型') == '设备巡检']
                if devices:
                    fields = devices[0]['fields']
                    marker = {'status':'completed', 'building':fields['楼栋'], 'upload_time':fields['上传日期'],
                              'device_count':len(devices), 'point_count':sum(row['fields'].get('记录类型')=='测点明细' for row in rows),
                              'record_ids_sha256':hashlib.sha256(json.dumps(sorted(row['record_id'] for row in rows),
                                  ensure_ascii=False,separators=(',',':')).encode()).hexdigest()}
                    fields['备注'] = 'INSPECTION_BATCH_V1:' + json.dumps(marker,ensure_ascii=False,separators=(',',':'))
            conditions = (data.get('filter') or data).get('conditions')
            if conditions:
                def _match(row, condition):
                    actual = row['fields'].get(condition['field_name'])
                    expected = condition['value'][0]
                    if condition.get('operator') == 'contains':
                        return str(expected) in str(actual or '')
                    return actual == expected
                rows = [row for row in rows if all(_match(row, condition) for condition in conditions)]
            return copy.deepcopy({'items': rows[:kwargs['params']['page_size']], 'total': len(rows), 'has_more': False})
        if method == 'GET':
            return {'record': copy.deepcopy(next(row for row in self.tables[table] if row['record_id'] == extra[0]))}
        if method == 'PUT':
            if self.fail_before_update:
                raise RiskError('模拟写入前断线', 503)
            self.updates += 1
            row = next(row for row in self.tables[table] if row['record_id'] == extra[0])
            row['fields'].update(copy.deepcopy(data['fields']))
            if self.lose_receipt:
                raise RiskError('模拟响应丢失', 503)
            return {'record': copy.deepcopy(row)}
        self.creates += 1
        row = self.row('recArchive' + str(self.creates), **data['fields'])
        self.tables[table].append(row)
        if self.lose_receipt:
            raise RiskError('模拟响应丢失', 503)
        return {'record': row}


class DailyInspectionTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = LanPortalStateStore(folder / 'state.sqlite3')
        self.cloud = InspectionCloud()
        self.service = DailyInspection(self.store, self.cloud)

    @staticmethod
    def submission(active):
        return {'id': active['id'], 'review_version': active['review_version'], 'reviews': {
            device['id']: {'values': {item['id']: '0' for item in device['parameters'] if not item.get('read_only')},
                           'result': '正常', 'note': '', 'revision': 0}
            for device in active['batch']['devices']}}

    def test_incomplete_missing_or_tampered_source_batch_is_not_captured(self):
        from lan_bitable_template_portal.daily_inspection import validate_source_batch
        rows = self.cloud.tables[SOURCES['D'][0][0]]
        self.cloud.request('POST', SOURCES['D'][0][0] + '/records/search', params={'page_size':500}, json={})
        self.cloud.auto_marker = False
        self.assertIsNotNone(validate_source_batch('D',rows))
        self.assertIsNone(validate_source_batch('D',rows[:-1]))
        duplicate = copy.deepcopy(rows)
        duplicate[-1]['record_id'] = duplicate[0]['record_id']
        self.assertIsNone(validate_source_batch('D',duplicate))
        rows[0]['fields'].pop('备注')
        with self.assertRaisesRegex(RiskError, '完整批次'):
            self.service.capture(['D'])

    def test_source_changing_after_first_complete_read_is_rejected(self):
        table = SOURCES['D'][0][0]
        original = self.cloud.request
        reads = 0
        def request(method,path,**kwargs):
            nonlocal reads
            if path == table + '/records/search':
                reads += 1
                if reads == 2:
                    self.cloud.tables[table][0]['fields']['电流(A)'] = 99
            return original(method,path,**kwargs)
        self.cloud.request = request
        with self.assertRaisesRegex(RiskError, '数据发生变化'):
            self.service.capture(['D'])

    def test_archive_numeric_string_roundtrip_is_verified_without_relaxing_text_or_numbers(self):
        from lan_bitable_template_portal.daily_inspection import archive_integer
        DailyInspection.verify_archive_fields({'巡检轮次':'1','现场已核对设备数':'149.0','异常设备数':'0'},
            {'巡检轮次':1,'现场已核对设备数':149,'异常设备数':0})
        self.assertEqual(archive_integer('2.0'),2)
        for value in ('nan','1.5',True,'错误'):
            with self.assertRaises(RiskError):
                archive_integer(value)
        with self.assertRaises(RiskError):
            DailyInspection.verify_archive_fields({'巡检轮次':'2'},{'巡检轮次':1})
        with self.assertRaises(RiskError):
            DailyInspection.verify_archive_fields({'文本':'01'},{'文本':'1'})

    def test_point_configuration_changing_during_source_capture_is_rejected(self):
        table = SOURCES['D'][1][0]
        original = self.cloud.request
        reads = 0
        def request(method,path,**kwargs):
            nonlocal reads
            if path == table + '/records/search':
                reads += 1
                if reads == 2:
                    self.cloud.tables[table][0]['fields']['测点名称'] = '已改变'
            return original(method,path,**kwargs)
        self.cloud.request = request
        with self.assertRaisesRegex(RiskError, '测点配置.*变化'):
            self.service.capture(['D'])

    def test_explicit_round_targets_are_independent_and_do_not_hide_other_blank_rounds(self):
        from lan_bitable_template_portal.daily_inspection import (devices_for, supplemental_form_devices,
                                                                  omit_occupied_form_cells)
        forms=supplemental_form_devices('D')
        form=next(device for device in forms if device['profession']=='电气' and device['points'])
        blank=form['points'][0]
        def row(identity, **fields):return {'record_id':identity,'fields':fields}
        source=[row('point',记录类型='测点明细',设备编号='新增设备',专业='电气',测点ID='new-point',测点名称='新增读数',测点值='8')]
        config=[row('config',专业='电气',测点ID='new-point',测点名称='新增读数',
                    目标巡检表=blank['template'],目标工作表=blank['sheet'].strip(),
                    **{slot+'目标单元格':address for slot,address in blank['round_cells'].items()})]
        devices=devices_for('D',source,config,{})
        self.assertEqual(devices[0]['points'][0]['round_cells'],blank['round_cells'])
        filtered=omit_occupied_form_cells(copy.deepcopy(forms),devices)
        self.assertFalse(any(point['id']==blank['id'] for device in filtered for point in device['points']))
        for slot in ('白1','夜1','夜2'):config[0]['fields'].pop(slot+'目标单元格')
        devices=devices_for('D',source,config,{})
        self.assertEqual(devices[0]['points'][0]['round_cells'],{'白2':blank['round_cells']['白2']})
        filtered=omit_occupied_form_cells(copy.deepcopy(forms),devices)
        remaining=next(point for device in filtered for point in device['points'] if point['id']==blank['id'])
        self.assertEqual(set(remaining['round_cells']),{'白1','夜1','夜2'})
        config[0]['fields']['白2目标单元格']='XFD1000'
        self.assertEqual(devices_for('D',source,config,{})[0]['points'][0]['round_cells'],{})

    def test_round_targets_reject_duplicate_normal_and_allow_fixed_chiller(self):
        from lan_bitable_template_portal.daily_inspection import validate_round_locations
        electric='21V-JSNTFOC-RM-422 南通数据中心D栋电气巡检表单(2024.11.30）.xlsx'
        with self.assertRaisesRegex(ValueError,'不同位置'):
            validate_round_locations('D','电气',electric,'柴发巡检表',{'白1':'B23','白2':'B23'})
        with self.assertRaisesRegex(ValueError,'空白'):
            validate_round_locations('D','电气',electric,'柴发巡检表',{'白1':'B21'})
        cold='21V-JSNTFOC-RM-423 南通数据中心D栋暖通巡检表单(2024.11.30）.xlsx'
        self.assertEqual(validate_round_locations('D','暖通',cold,'暖通冷机系统巡检表',
            {'白1':'C8','白2':'C8','夜1':'C8','夜2':'C8'}),{'白1':'C8','白2':'C8','夜1':'C8','夜2':'C8'})
        with self.assertRaisesRegex(ValueError,'同一固定位置'):
            validate_round_locations('D','暖通',cold,'暖通冷机系统巡检表',{'白1':'C8','白2':'D8'})

    def test_explicitly_missing_source_fields_are_editable_without_hiding_values(self):
        first = self.cloud.tables[SOURCES['D'][0][0]][0]['fields']
        first['缺少源数据'] = '运行状态、启停状态、电流(A)'
        active = self.service.change('owner', '甲', DAY, 'start', {'duty': DAY})['active']
        device = active['batch']['devices'][0]
        fields = {row['name']: row for row in device['parameters']}
        self.assertEqual(fields['电流(A)']['reference'], 0)
        self.assertEqual(fields['运行状态']['reference'], '')
        self.assertEqual(fields['启停状态']['reference'], '')
        draft = {'id': active['id'], 'reviews': {device['id']: {'revision': 0, 'result': '', 'note': '',
                 'values': {fields['运行状态']['id']: '正常', fields['启停状态']['id']: '运行'}}}}
        with self.assertRaisesRegex(RiskError, '现场填写无效'):
            self.service.change('owner', '甲', DAY, 'draft', draft)
        marks = {fields[name]['id']: '√' for name in ('运行状态', '启停状态')}
        draft['reviews'][device['id']]['values'] = marks
        saved = self.service.change('owner', '甲', DAY, 'draft', draft)['active']
        self.assertEqual(saved['reviews'][device['id']]['values'], marks)
        from lan_bitable_template_portal.daily_inspection import finalize_reviews
        completed = finalize_reviews([device], saved['reviews'], '甲')[device['id']]
        self.assertEqual(completed['result'], '正常')

    def test_old_active_snapshot_exposes_omitted_fields(self):
        from lan_bitable_template_portal.daily_inspection import finalize_reviews, parameters
        active = self.service.change('owner', '甲', DAY, 'start', {'duty': DAY})['active']
        device = active['batch']['devices'][0]
        device['sections'][0]['missing'] = '运行状态'
        rows = parameters(device)
        field = next(item for item in rows if item['name'] == '运行状态')
        self.assertEqual(field['reference'], '')
        self.assertEqual(finalize_reviews([device], {}, '甲')[device['id']]['result'], '')

    def test_confirmed_hvdc_alias_is_scoped_and_does_not_override_exact_device(self):
        from lan_bitable_template_portal.daily_inspection import devices_for
        def row(identity, **fields):
            return {'record_id': identity, 'fields': fields}
        rows = [row('recMain', 记录类型='设备巡检', 设备编号='245-HVDC-111', 专业='电气'),
                row('recPoint', 记录类型='测点明细', 设备编号='D-245-HVDC-112', 专业='电气', 测点ID='p1', 测点值=234)]
        devices = devices_for('D', rows, [], {})
        self.assertEqual(len(devices), 1)
        self.assertEqual(devices[0]['name'], '245-HVDC-111')
        self.assertEqual(devices[0]['points'][0]['value'], 234)
        e_rows = [row('recMainE', 记录类型='设备巡检', 设备编号='245-HVDC-111', 专业='电气'),
                  row('recPointE', 记录类型='测点明细', 设备编号='E-245-HVDC-112', 专业='电气', 测点ID='p1', 测点值=235)]
        self.assertEqual(len(devices_for('E', e_rows, [], {})), 1)
        rows[1]['fields']['专业'] = '暖通'
        self.assertEqual(len(devices_for('D', rows, [], {})), 2)
        rows[1]['fields']['专业'] = '电气'
        rows[1]['fields']['设备编号'] = 'D-245-HVDC-122'
        rows[0]['fields']['设备编号'] = '245-HVDC-121'
        self.assertEqual(len(devices_for('D', rows, [], {})), 1)
        rows[1]['fields']['设备编号'] = 'D-245-HVDC-112'
        rows[0]['fields']['设备编号'] = '245-HVDC-111'
        rows.append(row('recExact', 记录类型='设备巡检', 设备编号='D-245-HVDC-112', 专业='电气'))
        exact = devices_for('D', rows, [], {})
        self.assertEqual(len(exact), 2)
        self.assertEqual(next(item for item in exact if item['name']=='D-245-HVDC-112')['points'][0]['value'], 234)
        rows[1]['fields']['设备编号'] = 'D-245-HVDC-112_电量仪'
        exact = devices_for('D', rows, [], {})
        self.assertEqual(next(item for item in exact if item['name']=='D-245-HVDC-112')['points'][0]['value'], 234)

    def test_confirmed_hvdc_four_round_cells_use_exact_point_and_preserve_explicit_config(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_hvdc_cells
        confirmed = confirmed_hvdc_cells()
        self.assertEqual(len(confirmed), 136)
        def row(identity, **fields):
            return {'record_id': identity, 'fields': fields}
        source = [row('recMain', 记录类型='设备巡检', 设备编号='245-HVDC-111', 专业='电气'),
                  row('recPoint', 记录类型='测点明细', 设备编号='D-245-HVDC-112', 专业='电气',
                      测点ID='13_0_133_1_653_0', 测点名称='直流电压_V', 测点值=234)]
        point = devices_for('D', source, [], {})[0]['points'][0]
        self.assertEqual(point['round_cells'], {'白1': 'B6', '白2': 'B7', '夜1': 'B8', '夜2': 'B9'})
        self.assertEqual((point['sheet'], point['cell']), ('M1HVDC巡检表', 'B6'))
        config = [row('recConfig', 专业='电气', 测点ID='13_0_133_1_653_0', 测点名称='直流电压_V',
                      目标巡检表='已有.xlsx', 目标工作表='旧表', 目标单元格='Z2')]
        point = devices_for('D', source, config, {})[0]['points'][0]
        self.assertEqual((point['template'], point['sheet'], point['cell']), ('已有.xlsx', '旧表', 'Z2'))
        self.assertEqual(point['round_cells'], {})

    def test_confirmed_hvdc_cells_are_preserved_in_archive(self):
        source = self.cloud.tables[SOURCES['D'][0][0]]
        source[0]['fields']['设备编号'] = '245-HVDC-111'
        source[2]['fields'].update(设备编号='D-245-HVDC-112', 测点ID='13_0_133_1_653_0', 测点名称='直流电压_V')
        active = self.service.change('owner', '甲', DAY, 'start', {'duty': DAY})['active']
        self.service.change('owner', '甲', DAY, 'finish', self.submission(active))
        book = load_workbook(io.BytesIO(self.cloud.file), read_only=True)
        try:
            columns, *rows = list(book['测点读数'].values)
            row = next(item for item in rows if item[columns.index('测点ID')]=='13_0_133_1_653_0')
            self.assertEqual([row[columns.index(label)] for label in ('白班1单元格','白班2单元格','夜班1单元格','夜班2单元格')],
                             ['B6', 'B7', 'B8', 'B9'])
        finally:
            book.close()

    def test_humidity_mapping_requires_exact_scope_device_and_parameter(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_humidity_cells
        self.assertEqual(len(confirmed_humidity_cells()), 92)
        def row(identity, **fields):
            return {'record_id': identity, 'fields': fields}
        rows = [row('recHum', 记录类型='设备巡检', 设备编号='121-HUM-01', 专业='暖通'),
                row('recPoint', 记录类型='测点明细', 设备编号='D-121-HUM-01', 专业='暖通',
                    测点ID='70_0_1166_1_601_0', 测点名称='湿度显示', 测点值=60)]
        point = devices_for('D', rows, [], {})[0]['points'][0]
        self.assertEqual(point['round_cells'], {'白1':'D23','白2':'D24','夜1':'D25','夜2':'D26'})
        rows[1]['fields']['测点名称'] = '其他读数'
        self.assertEqual(devices_for('D', rows, [], {})[0]['points'][0]['round_cells'], {})

    def test_electrical_room_climate_maps_only_exact_point_and_keeps_explicit_mapping(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_electrical_environment_cells
        self.assertEqual(len(confirmed_electrical_environment_cells()), 60)
        def row(identity, **fields):
            return {'record_id': identity, 'fields': fields}
        source = [row('recPoint', 记录类型='测点明细', 设备编号='E-245-TH_01', 专业='电气',
                      测点ID='55_0_249_1_1_0', 测点名称='温度', 测点值=24)]
        point = devices_for('E', source, [], {})[0]['points'][0]
        self.assertEqual(point['round_cells'], {'白1':'J20','白2':'J21','夜1':'J22','夜2':'J23'})
        source[0]['fields']['设备编号'] = 'E-246-TH_01'
        self.assertEqual(devices_for('E', source, [], {})[0]['points'][0]['round_cells'], {})
        source[0]['fields']['设备编号'] = 'E-245-TH_01'
        source[0]['fields']['测点名称'] = '湿度'
        self.assertEqual(devices_for('E', source, [], {})[0]['points'][0]['round_cells'], {})
        source[0]['fields']['测点名称'] = '温度'
        config = [row('recConfig', 专业='电气', 测点ID='55_0_249_1_1_0', 测点名称='温度',
                      目标巡检表='已有.xlsx', 目标工作表='旧表', 目标单元格='Z2')]
        point = devices_for('E', source, config, {})[0]['points'][0]
        self.assertEqual((point['template'], point['sheet'], point['cell']), ('已有.xlsx', '旧表', 'Z2'))
        self.assertEqual(point['round_cells'], {})
        verified=confirmed_electrical_environment_cells()[('E','电气','55_0_249_1_1_0')]
        config[0]['fields'].update({'目标巡检表':verified['template'], '目标工作表':verified['sheet'],
                                    '目标单元格':verified['cells']['白1']})
        self.assertEqual(devices_for('E',source,config,{})[0]['points'][0]['round_cells'],verified['cells'])
        config[0]['fields']['目标单元格']='Z2'
        self.assertEqual(devices_for('E',source,config,{})[0]['points'][0]['round_cells'],{})

    def test_confirmed_chiller_fills_missing_reference_without_overwriting_real_values(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_chiller_cells
        self.assertEqual(len(confirmed_chiller_cells()),174)
        def row(identity, **fields):
            return {'record_id':identity,'fields':fields}
        rows=[row('device',记录类型='设备巡检',设备编号='1号冷机',专业='暖通',位置='冷冻站',
                  巡检表单='暖通冷机系统巡检表',缺少源数据='冷凝饱和温度(℃)'),
              row('point',记录类型='测点明细',设备编号='E-150-101-MOXA_150-CH1',专业='暖通',
                  测点ID='55_40_0_228_1_12_0',测点名称='M4031冷凝器饱和温度',测点值='25.00')]
        devices=devices_for('E',rows,[],{})
        section=next(item for item in devices if item['name']=='1号冷机')['sections'][0]
        self.assertEqual(section['values']['冷凝饱和温度(℃)'],'25.00')
        point=next(item for item in devices if item['points'])['points'][0]
        self.assertEqual(set(point['round_cells'].values()),{'B12'})
        rows[0]['fields']['冷凝饱和温度(℃)']=27
        devices=devices_for('E',rows,[],{})
        self.assertEqual(next(item for item in devices if item['name']=='1号冷机')['sections'][0]['values']['冷凝饱和温度(℃)'],27)
        rows[0]['fields'].pop('冷凝饱和温度(℃)')
        rows[1]['fields']['设备编号']='E-150-102-MOXA_150-CH2'
        devices=devices_for('E',rows,[],{})
        self.assertEqual(next(item for item in devices if item['name']=='1号冷机')['sections'][0]['values']['冷凝饱和温度(℃)'],'')

    def test_d_chiller_and_plate_pressure_each_keep_their_per_round_form_cell(self):
        from lan_bitable_template_portal.daily_inspection import devices_for
        rows=[{'record_id':'p1','fields':{'记录类型':'测点明细','设备编号':'一层D-150-GW-102网络控制器',
            '专业':'暖通','测点ID':'70_27_0_31_1_17_0','测点名称':'2#冷机压缩机供油温度','测点值':'49'}},
            {'record_id':'p2','fields':{'记录类型':'测点明细','设备编号':'一层D-150-BAS-102网络控制器',
            '专业':'暖通','测点ID':'70_3_0_14_1_11_0','测点名称':'2#冷机冷却水进口压力','测点值':'0.4'}}]
        points={point['point_id']:point for device in devices_for('D',rows,[],{}) for point in device['points']}
        self.assertEqual(set(points['70_27_0_31_1_17_0']['round_cells'].values()),{'C5'})
        self.assertEqual(set(points['70_3_0_14_1_11_0']['round_cells'].values()),{'L10'})

    def test_e_plate_temperatures_reuse_chiller_points_without_moving_the_original(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_chiller_cells

        def row(record_id, **fields):
            return {'record_id': record_id, 'fields': fields}

        inlet = '冷却水进水温度(℃)'
        outlet = '冷冻水出水温度(℃)'
        rows = [
            row('plate', 记录类型='设备巡检', 设备编号='1号板换', 专业='暖通', 位置='冷冻站',
                巡检表单='暖通冷机系统巡检表', 缺少源数据=f'{inlet}、{outlet}'),
            row('inlet', 记录类型='测点明细', 设备编号='E-150-101-MOXA_150-CH1', 专业='暖通',
                测点ID='55_40_0_228_1_7_0', 测点名称='M4019冷却水进水温度', 测点值='19.80'),
            row('outlet', 记录类型='测点明细', 设备编号='E-150-101-MOXA_150-CH1', 专业='暖通',
                测点ID='55_40_0_228_1_6_0', 测点名称='M4017冷冻水出水温度', 测点值='16.20'),
        ]

        def plate(devices):
            return next(item for item in devices if item['name']=='1号板换')['sections'][0]

        self.assertEqual({item['shared_plate_cell'] for item in confirmed_chiller_cells().values()
                          if item.get('shared_plate_cell')},
                         {f'{column}{line}' for column in 'KLMNOP' for line in (14, 15)})
        devices = devices_for('E', rows, [], {})
        self.assertEqual(plate(devices)['values'], {inlet: '19.80', outlet: '16.20'})
        self.assertEqual(plate(devices)['shared_temperature_points'][inlet], '55_40_0_228_1_7_0')
        self.assertEqual({point['cell'] for device in devices for point in device['points']}, {'B11', 'B14'})
        self.assertEqual(plate(devices_for('D', rows, [], {}))['values'], {inlet: '', outlet: ''})

        rows[0]['fields'][inlet] = '19.17'
        rows[2]['fields']['设备编号'] = 'E-150-102-MOXA_150-CH2'
        failed = devices_for('E', rows, [], {})
        self.assertEqual(plate(failed)['values'], {inlet: '19.17', outlet: ''})
        self.assertNotIn('shared_temperature_points', plate(failed))

    def test_d_plate_temperatures_are_filled_in_each_running_mode(self):
        from lan_bitable_template_portal.daily_inspection import apply_operating_marks, devices_for, parameters

        def row(record_id, **fields):
            return {'record_id': record_id, 'fields': fields}

        inlet, outlet = '冷却水进水温度(℃)', '冷冻水出水温度(℃)'
        rows = [
            row('plate', 记录类型='设备巡检', 设备编号='1号板换', 专业='暖通', 位置='冷冻站',
                巡检表单='暖通冷机系统巡检表', 缺少源数据=f'{inlet}、{outlet}'),
            row('inlet', 记录类型='测点明细', 设备编号='一层D-150-GW-101网络控制器', 专业='暖通',
                测点ID='70_33_0_30_1_46_0', 测点名称='1#冷机冷却水进水温度', 测点值='20.15'),
            row('outlet', 记录类型='测点明细', 设备编号='一层D-150-GW-101网络控制器', 专业='暖通',
                测点ID='70_33_0_30_1_45_0', 测点名称='1#冷机冷冻水出水温度', 测点值='17.82'),
        ]
        devices = devices_for('D', rows, [], {})
        plate = next(device for device in devices if device['name']=='1号板换')
        template = next(point['template'] for device in devices for point in device['points'])
        batch = {'devices': devices}
        self.assertEqual({p['cell'] for d in devices for p in d['points']}, {'B11', 'B14'})
        for mode in ('K7', 'K8', 'K9'):
            with self.subTest(mode=mode):
                marks = {k: '√' if k==mode else '/' for k in ('K7', 'K8', 'K9')}
                apply_operating_marks('D', batch, {'K4': '√', **marks}, template=template)
                self.assertEqual({p['name']: p['reference'] for p in parameters(plate)},
                                 {inlet: '20.15', outlet: '17.82'})
        apply_operating_marks('D', batch, {'K4':'△','K14':'/','K15':'/'}, template=template)
        self.assertEqual({p['reference'] for p in parameters(plate)}, {'/'})

    def test_e_plate_and_svg_mapping_require_exact_source_and_scope(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_svg_cells
        self.assertEqual(len(confirmed_svg_cells()),8)
        rows=[{'record_id':'p1','fields':{'记录类型':'测点明细','设备编号':'E-150-DDC-101','专业':'暖通',
            '测点ID':'55_16_0_48_1_2_0','测点名称':'E-150-DDC-101_冷冻水侧板换出口压力','测点值':'0.4'}},
              {'record_id':'p2','fields':{'记录类型':'测点明细','设备编号':'D-144-SVG-101_SVG动态补偿装置_动态补偿装置',
            '专业':'电气','测点ID':'8_0_366_1_603_0','测点名称':'装置温度_℃','测点值':'30'}}]
        epoint=devices_for('E',rows[:1],[],{})[0]['points'][0]
        self.assertEqual(set(epoint['round_cells'].values()),{'K13'})
        dpoint=devices_for('D',rows[1:],[],{})[0]['points'][0]
        self.assertEqual(dpoint['round_cells']['白1'],'C7')
        rows[0]['fields']['设备编号']='E-124-DDC-101'
        self.assertEqual(devices_for('E',rows[:1],[],{})[0]['points'][0]['round_cells'],{})

    def test_e_west_incomer_voltage_uses_604_only_and_keeps_the_current(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, validate_round_locations
        meter = 'E-144-AH-202_2#市电进线_电量仪'
        voltage = '1_0_164_1_604_0'
        sheet = '电气系统西区'
        def record(rid, **fields):
            return {'record_id': rid, 'fields': {'楼栋':'E楼', '专业':'电气', **fields}}
        device = record('main', 记录类型='设备巡检', 设备编号='144-AH-202', 位置=sheet,
                        巡检表单=sheet, 缺少源数据='电压(kV)', **{'电流(A)':16.80})
        sample = record('voltage', 记录类型='测点明细', 设备编号=meter, 测点ID=voltage,
                        测点名称='平均_线电压_kV', 测点值='10.21', 测点原始值=[{'text':'10.21'}],
                        数据完整性='完整')
        def inspect(*extra, configs=(), **changes):
            reading = {'record_id':'v', 'fields':{**sample['fields'], **changes}}
            data = devices_for('E', [device, reading, *extra], configs, {})
            return data[0]['sections'][0]['values']
        point = devices_for('E',[device,sample],[],{})[0]['points'][0]
        expected = {'白1':'L5','白2':'L6','夜1':'L7','夜2':'L8'}
        self.assertEqual(point['round_cells'], expected)
        self.assertEqual(validate_round_locations('E','电气',point['template'],sheet,expected),expected)
        self.assertEqual(inspect(),{'电压(kV)':'10.21','电流(A)':16.80})
        for name in ('线电压_kV', '电压(kV)', 'BC_线电压_kV', '线电压_BC_kV', 'Ubc_线电压_kV'):
            self.assertEqual(inspect(测点名称=name)['电压(kV)'],'10.21')
        self.assertEqual(inspect(测点值='0',测点原始值='0')['电压(kV)'],'0')
        self.assertEqual(inspect(测点值=0,测点原始值=0,测点类型='直接填充')['电压(kV)'],'0')
        self.assertEqual(inspect(测点值='0',测点原始值='',数据完整性='缺少源数据')['电压(kV)'],'')
        self.assertEqual(inspect(测点值='0',测点原始值=[],数据完整性='缺少源数据')['电压(kV)'],'')
        for changes in ({'设备编号':'E-144-AH-102_1#市电进线_电量仪'}, {'楼栋':'D楼'},
                        {'测点ID':'1_0_164_1_614_0'}, {'测点ID':'1_0_164_1_606_0'},
                        {'测点名称':'平均_线电压_V'}, {'测点名称':'平均_电流_A'},
                        {'测点名称':'A相电压_kV'}, {'测点原始值':'NaN'}, {'位置':'D楼/D-144-AH-202'}):
            with self.subTest(changes=changes):
                self.assertEqual(inspect(**changes)['电压(kV)'],'')
        self.assertEqual(devices_for('D',[sample],[],{})[0]['points'][0]['round_cells'],{})
        self.assertEqual(inspect(sample)['电压(kV)'],'')
        cfg = record('cfg',测点ID=voltage,启用=True,目标巡检表=point['template'],目标工作表=sheet,目标单元格='L6')
        self.assertEqual(inspect(configs=[cfg])['电压(kV)'],'10.21')
        cfg['fields'].update({slot+'目标单元格': cell for slot,cell in expected.items()})
        self.assertEqual(inspect(configs=[cfg])['电压(kV)'],'10.21')
        cfg['fields']['白1目标单元格']='M5'
        self.assertFalse(devices_for('E',[device,sample],[cfg],{})[0]['points'][0]['round_cells'])
        cfg['fields']['白1目标单元格']='L5'
        self.assertEqual(inspect(configs=[cfg,cfg])['电压(kV)'],'')
        cfg['fields']['启用'] = False
        self.assertEqual(inspect(configs=[cfg])['电压(kV)'],'')
        occupied = record('other',测点ID='other',启用=True,目标巡检表=point['template'],目标工作表=sheet,夜2目标单元格='L8')
        self.assertEqual(inspect(configs=[occupied])['电压(kV)'],'')
        device['fields']['电压(kV)'] = '10.18'
        self.assertEqual(inspect()['电压(kV)'],'10.18')

    def test_confirmed_d_dc_screen_uses_four_distinct_form_cells(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_dc_screen_cells
        self.assertEqual(len(confirmed_dc_screen_cells()),3)
        rows=[{'record_id':'p1','fields':{'记录类型':'测点明细','设备编号':'D-178-AD001_直流屏','专业':'电气',
            '测点ID':'11_0_443_1_600_0','测点名称':'主路输入 UV 线电压','测点值':'380'}}]
        point=devices_for('D',rows,[],{})[0]['points'][0]
        self.assertEqual(point['round_cells'],{'白1':'B23','白2':'B24','夜1':'B25','夜2':'B26'})
        rows[0]['fields']['设备编号']='D-179-AD001_直流屏'
        self.assertEqual(devices_for('D',rows,[],{})[0]['points'][0]['round_cells'],{})

    def test_e_dc_screen_six_points_map_to_distinct_columns_and_replace_manual_cells(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, supplemental_form_devices, omit_occupied_form_cells
        template='21V-JSNTFOC-RM-428 南通数据中心E栋电气巡检表单.xlsx'
        points=[('E-178-AD-001_直流屏','45_0_197_1_600_0','主路输入 UV 线电压','H'),
                ('E-178-AD-001_直流屏','45_0_197_1_609_0','合母电压','I'),
                ('E-178-AD-001_直流屏','45_0_197_1_610_0','控母电压','J'),
                ('E-279-AD-001_直流屏','34_0_157_1_600_0','主路输入 UV 线电压','K'),
                ('E-279-AD-001_直流屏','34_0_157_1_609_0','合母电压','L'),
                ('E-279-AD-001_直流屏','34_0_157_1_610_0','控母电压','M')]
        slots=('白1','白2','夜1','夜2')
        rows=[{'record_id':f'p{i}','fields':{'记录类型':'测点明细','设备编号':device,'专业':'电气',
            '测点ID':identity,'测点名称':name,'测点值':123}} for i,(device,identity,name,col) in enumerate(points)]
        configs=[{'record_id':f'c{i}','fields':{'专业':'电气','测点ID':identity,'测点名称':name,
            '目标巡检表':template,'目标工作表':'柴发巡检表',
            **{slot+'目标单元格':f'{col}{number}' for slot,number in zip(slots,range(23,27))}}}
            for i,(device,identity,name,col) in enumerate(points)]
        devices=devices_for('E',rows,configs,{})
        actual={point['point_id']:point['round_cells'] for device in devices for point in device['points']}
        for device,identity,name,col in points:
            self.assertEqual(actual[identity],{slot:f'{col}{number}' for slot,number in zip(slots,range(23,27))})
        forms=omit_occupied_form_cells(copy.deepcopy(supplemental_form_devices('E')),devices)
        for device in forms:
            for point in device['points']:
                if point['template']==template and point['sheet'].strip()=='柴发巡检表':
                    self.assertFalse(any(cell in {f'{col}{number}' for _,_,_,col in points for number in range(23,27)}
                                         for cell in point['round_cells'].values()))

    def test_diesel_volume_only_converts_to_missing_level_for_exact_source(self):
        from lan_bitable_template_portal.daily_inspection import devices_for
        def row(identity, **fields):return {'record_id':identity,'fields':fields}
        template='21V-JSNTFOC-RM-422 南通数据中心D栋电气巡检表单(2024.11.30）.xlsx'
        rows=[row('device',记录类型='设备巡检',设备编号='1#柴发',专业='电气',位置='柴发巡检表',
                  巡检表单='柴发巡检表',缺少源数据='柴油液位(cm)'),
              row('point',记录类型='测点明细',设备编号='D-178-燃油自控系统',专业='电气',
                  测点ID='oil-1',测点名称='1#油箱体积',测点值='554.29')]
        config=[row('config',专业='电气',测点ID='oil-1',测点名称='1#油箱体积',启用=True,
                    目标巡检表=template,目标工作表='柴发巡检表',
                    白1目标单元格='D5',白2目标单元格='D6',夜1目标单元格='D7',夜2目标单元格='D8')]
        devices=devices_for('D',rows,config,{})
        section=next(item for item in devices if item['name']=='1#柴发')['sections'][0]
        self.assertEqual(section['values']['柴油液位(cm)'],'55.43')
        self.assertEqual(next(item for item in devices if item['points'])['points'][0]['value'],'554.29')
        disabled = copy.deepcopy(config)
        del disabled[0]['fields']['启用']
        self.assertEqual(devices_for('D',rows,disabled,{})[0]['sections'][0]['values']['柴油液位(cm)'],'')
        rows[1]['fields']['设备编号']='其他来源'
        devices=devices_for('D',rows,config,{})
        self.assertEqual(next(item for item in devices if item['name']=='1#柴发')['sections'][0]['values']['柴油液位(cm)'],'')

    def test_return_air_mapping_uses_correct_temperature_rows(self):
        from lan_bitable_template_portal.daily_inspection import devices_for, confirmed_return_air_cells
        self.assertEqual(len(confirmed_return_air_cells()), 32)
        for signal, row in (('600', 6), ('602', 7)):
            item = confirmed_return_air_cells()['D', '暖通', f'70_0_775_1_{signal}_0']
            self.assertEqual(item['source_device'], '118-CRAC-02')
            self.assertEqual(list(item['cells'].values()), [f'F{row + offset}' for offset in (0, 2, 4, 6)])
        rows = [
            {'record_id': 'recDevice', 'fields': {'记录类型':'设备巡检','设备编号':'246-CRAC-01','专业':'暖通'}},
            {'record_id': 'recPoint', 'fields': {'记录类型':'测点明细','设备编号':'D-246-CRAC-01','专业':'暖通',
                '测点ID':'70_0_1220_1_600_0','测点名称':'1#回风温度','测点值':26}},
        ]
        point = devices_for('D', rows, [], {})[0]['points'][0]
        self.assertEqual(point['round_cells'], {'白1':'G6','白2':'G8','夜1':'G10','夜2':'G12'})
        rows[1]['fields']['测点名称'] = '1#回风湿度'
        self.assertEqual(devices_for('D', rows, [], {})[0]['points'][0]['round_cells'], {})

    def test_freezes_duty_building_and_recovers_same_archive_after_restart(self):
        active = self.service.change('owner', '值班员', DAY, 'start', {'duty': DAY})['active']
        self.assertEqual(active['round'], 1)
        first, second = active['batch']['devices']
        self.assertEqual(first['sections'][0]['values']['电流(A)'], 0)
        self.assertTrue(first['points'][0]['template_known'])
        self.service.change('owner', '', DAY, 'order', {'id': active['id'], 'order': [second['id'], first['id']]})
        coworker = self.service.view(self.service.load('D'), 'coworker', DAY)['active']
        self.assertEqual(coworker['batch']['devices'][0]['id'], first['id'])
        self.assertNotEqual(coworker['draft_key'], active['draft_key'])
        source = self.cloud.tables[SOURCES['D'][0][0]]
        for row in source:
            row['fields']['上传日期'] += 3600000
        source[0]['fields']['电流(A)'] = 99
        submitted = self.submission(active)
        submitted['reviews'][first['id']].update(result='异常', note='现场读数异常，已记录')
        self.cloud.lose_receipt = True
        with self.assertRaisesRegex(RiskError, '模拟响应丢失'):
            self.service.change('owner', '当班人员甲', DAY, 'finish', submitted)
        self.assertTrue(self.service.view(self.service.load('D'), 'owner', DAY)['active']['pending'])
        restarted = DailyInspection(self.store, self.cloud)
        result = restarted.change('coworker', '当班人员乙', NIGHT, 'finish', {'id': active['id']})
        self.assertIsNone(result['active'])
        self.assertEqual((self.cloud.creates, self.cloud.uploads), (1, 1))
        self.assertEqual(result['history'][0]['id'], active['id'])
        self.assertEqual(result['history'][0]['actor'], '当班人员甲')
        self.assertEqual(result['history'][0]['duty'], DAY)
        self.assertEqual(result['completed_rounds'], 0)
        archived = self.cloud.tables[ARCHIVE][0]['fields']
        self.assertEqual((archived['开始人员'], archived['巡检人员']), ('值班员', '当班人员甲'))
        self.assertEqual((archived['设备数'], archived['源表记录数']), (2, 3))
        self.assertEqual((archived['现场已核对设备数'], archived['异常设备数']), (2, 1))
        self.assertEqual(archived['开始时间'], active['started'])
        book = load_workbook(io.BytesIO(self.cloud.file), read_only=True)
        try:
            raw = list(book['D楼源表快照'].values)
            self.assertEqual(raw[1][raw[0].index('电流(A)')], 0)
            self.assertEqual(raw[1][raw[0].index('上传日期')], BATCH)
            self.assertNotIn('E楼源表快照', book.sheetnames)
            self.assertEqual(list(book['DE巡检表'].values)[1][2], '144-AH-110')
            columns, *checked = list(book['现场核对'].values)
            self.assertEqual(checked[0][columns.index('设备')], '144-AH-110')
            self.assertEqual(checked[1][columns.index('现场读数')], '0')
            self.assertEqual(checked[1][columns.index('核对结论')], '异常')
            self.assertEqual(checked[1][columns.index('现场备注')], '现场读数异常，已记录')
        finally:
            book.close()
        next_run = restarted.change('owner', '值班员', NIGHT, 'start', {'duty': NIGHT})['active']
        self.assertNotEqual(next_run['id'], active['id'])
        self.assertEqual(next_run['batch']['devices'][0]['id'], second['id'])
        self.assertEqual(next_run['batch']['devices'][1]['sections'][0]['values']['电流(A)'], 99)

    def test_denies_other_buildings_and_rejects_mixed_refresh(self):
        with self.assertRaisesRegex(RiskError, '安排已变化'):
            self.service.change('owner', '', DAY, 'start', {'duty': {**DAY, 'scope': 'E'}})
        self.cloud.tables[SOURCES['D'][0][0]][1]['fields']['上传日期'] += 3600000
        with self.assertRaisesRegex(RiskError, '完整批次'):
            self.service.change('owner', '', DAY, 'start', {'duty': DAY})
        self.assertIsNone(self.service.load('D')['active'])

    def test_two_rounds_are_shared_per_building_and_shift(self):
        for number in (1, 2):
            active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
            self.assertEqual(active['round'], number)
            self.assertEqual(self.service.view(self.service.load('D'), 'b', DAY)['active']['id'], active['id'])
            with self.assertRaisesRegex(RiskError, '已有'):
                self.service.change('b', '乙', DAY, 'start', {'duty': DAY})
            result = self.service.change('b', '乙', DAY, 'finish', self.submission(active))
            self.assertEqual(result['completed_rounds'], number)
        with self.assertRaisesRegex(RiskError, '本楼本班已无可开始的巡检轮次'):
            self.service.change('a', '甲', DAY, 'start', {'duty': DAY})
        self.assertEqual(self.service.change('a', '甲', NIGHT, 'start', {'duty': NIGHT})['active']['round'], 1)
        e_day = {**DAY, 'scope': 'E'}
        self.assertEqual(self.service.change('c', '丙', e_day, 'start', {'duty': e_day})['active']['round'], 1)
        with self.assertRaisesRegex(RiskError, '已变化'):
            self.service.change('c', '丙', e_day, 'finish', {'id': active['id']})

    def test_archive_records_roster_group_and_counts_same_round_across_group_metadata(self):
        duty = {**DAY, 'group': 'B班'}
        active = self.service.change('a', '甲', duty, 'start', {'duty': DAY})['active']
        result = self.service.change('a', '甲', duty, 'finish', self.submission(active))
        self.assertEqual(self.cloud.tables[ARCHIVE][0]['fields']['班组'], 'B班')
        self.assertIn(f'table={ARCHIVE}&view={ARCHIVE_VIEW}', result['history'][0]['url'])
        next_duty = {**DAY, 'group': 'B班、C班'}
        self.assertEqual(self.service.change('b', '乙', next_duty, 'start', {'duty': next_duty})['active']['round'], 2)

    def test_whole_round_uses_source_values_without_requiring_a_note(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        submitted = self.submission(active)
        review = next(iter(submitted['reviews'].values()))
        review['values'].clear()
        review['result'] = '异常'
        self.service.change('a', '甲', DAY, 'finish', submitted)
        book = load_workbook(io.BytesIO(self.cloud.file), read_only=True)
        try:
            header, *rows = list(book['现场核对'].values)
            self.assertEqual(rows[0][header.index('现场读数')], '0')
            self.assertEqual(rows[0][header.index('核对结论')], '异常')
            self.assertIsNone(rows[0][header.index('现场备注')])
        finally:
            book.close()

    def test_unmodified_sources_need_no_manual_input_and_empty_is_not_fabricated(self):
        self.cloud.tables[SOURCES['D'][0][0]][0]['fields']['湿度'] = ''
        self.cloud.tables[SOURCES['D'][0][0]][0]['fields']['缺少源数据'] = '湿度'
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        device = active['batch']['devices'][0]
        value = next(item for item in device['parameters'] if item['name'] == '电流(A)')
        draft = {device['id']: {'values': {value['id']: ''}, 'result': '', 'note': '', 'revision': 0}}
        self.service.change('a', '甲', DAY, 'finish', {'id': active['id'], 'review_version': 0, 'reviews': draft})
        book = load_workbook(io.BytesIO(self.cloud.file), read_only=True)
        try:
            columns, *rows = list(book['现场核对'].values)
            by_name = {(row[columns.index('设备')], row[columns.index('参数')]): row for row in rows}
            changed = by_name[(device['name'], '电流(A)')]
            missing = by_name[(device['name'], '湿度')]
            other = by_name[('144-AH-110', '电流(A)')]
            self.assertIsNone(changed[columns.index('现场读数')])
            self.assertIsNone(missing[columns.index('现场读数')])
            self.assertIn('源数据不完整', missing[columns.index('参数状态')])
            self.assertEqual(other[columns.index('现场读数')], '6')
            self.assertEqual(other[columns.index('核对结论')], '正常')
            self.assertEqual(self.cloud.tables[ARCHIVE][0]['fields']['现场已核对设备数'], 1)
        finally:
            book.close()

    def test_shared_drafts_survive_restart_and_prevent_stale_overwrite(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        submitted = self.submission(active)
        first, second = submitted['reviews']
        first_save = {'id': active['id'], 'reviews': {first: submitted['reviews'][first]}}
        saved = self.service.change('a', '甲', DAY, 'draft', first_save)['active']
        self.assertEqual(saved['review_version'], 1)
        restarted = DailyInspection(self.store, self.cloud)
        retried = restarted.change('a', '甲', DAY, 'draft', first_save)['active']
        self.assertEqual(retried['review_version'], 1)
        changed = copy.deepcopy(first_save)
        changed['reviews'][first]['note'] = '过时的写入'
        with self.assertRaisesRegex(RiskError, '已被其他页面更新'):
            restarted.change('b', '乙', DAY, 'draft', changed)
        with self.assertRaisesRegex(RiskError, '取消本轮功能已移除'):
            restarted.change('b', '乙', DAY, 'cancel', {'id': active['id'], 'review_version': 0})
        with self.assertRaisesRegex(RiskError, '资料已变化'):
            restarted.change('b', '乙', DAY, 'finish', submitted)
        result = restarted.change('b', '乙', DAY, 'finish', {
            'id': active['id'], 'review_version': 1, 'reviews': {second: submitted['reviews'][second]},
        })
        self.assertEqual(result['completed_rounds'], 1)
        self.assertEqual((self.cloud.creates, self.cloud.uploads), (1, 1))
        book = load_workbook(io.BytesIO(self.cloud.file), read_only=True)
        try:
            rows = list(book['现场核对'].values)
            self.assertEqual({row[-1] for row in rows[1:]}, {'甲', '乙'})
        finally:
            book.close()

    def test_pending_archive_from_previous_version_can_still_be_recovered(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        state = self.service.load('D')
        self.cloud.lose_receipt = True
        with self.assertRaisesRegex(RiskError, '模拟响应丢失'):
            self.service.finish('building:D', state, state['active'], '甲', [])
        self.assertNotIn('现场已核对设备数', self.cloud.tables[ARCHIVE][0]['fields'])
        restarted = DailyInspection(self.store, self.cloud)
        result = restarted.change('b', '乙', NIGHT, 'finish', {'id': active['id']})
        self.assertEqual(result['history'][0]['duty'], DAY)
        self.assertEqual((self.cloud.creates, self.cloud.uploads), (1, 1))

    def test_archive_with_wrong_shift_stays_pending_until_original_record_is_verified(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        self.cloud.lose_receipt = True
        with self.assertRaisesRegex(RiskError, '模拟响应丢失'):
            self.service.change('a', '甲', DAY, 'finish', self.submission(active))
        fields = self.cloud.tables[ARCHIVE][0]['fields']
        fields['班次'] = '夜班'
        self.cloud.lose_receipt = False
        restarted = DailyInspection(self.store, self.cloud)
        with self.assertRaisesRegex(RiskError, '存档回读未确认'):
            restarted.change('a', '甲', DAY, 'finish', {'id': active['id']})
        self.assertIn('completed', restarted.load('D')['active'])
        fields['班次'] = [{'type': 'text', 'text': '白班'}]
        result = restarted.change('a', '甲', DAY, 'finish', {'id': active['id']})
        self.assertIsNone(result['active'])
        self.assertEqual(result['completed_rounds'], 1)
        self.assertEqual((self.cloud.creates, self.cloud.uploads), (1, 1))

    def test_historical_edit_updates_original_record_and_reconciles_lost_receipt(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        self.service.change('a', '甲', DAY, 'finish', self.submission(active))
        listed = self.service.archive_history('D', DAY['date'])
        self.assertEqual(len(listed), 1)
        self.assertFalse(self.service.archive_history('E', DAY['date']))
        self.assertFalse(self.service.archive_history('D', '2026-11-04'))
        rid = listed[0]['id']
        self.service.download_archive = lambda attachment: self.cloud.files[attachment['file_token']]
        with self.assertRaisesRegex(RiskError, '找不到本楼'):
            self.service.archive_detail('E', rid)
        detail = self.service.archive_detail('D', rid)
        device = detail['devices_data'][0]
        row = device['rows'][0]
        payload = {'version': detail['version'], 'changes': {
            device['id']: {'values': {row['id']: ''}, 'result': '异常', 'note': '等现场复测'}}}
        self.cloud.lose_receipt = True
        with self.assertRaisesRegex(RiskError, '模拟响应丢失'):
            self.service.edit_archive('D', rid, payload, '乙')
        restarted = DailyInspection(self.store, self.cloud)
        restarted.download_archive = self.service.download_archive
        archive_fields = self.cloud.tables[ARCHIVE][0]['fields']
        previous_attachment = archive_fields.pop('上版巡检快照')
        with self.assertRaisesRegex(RiskError, '尚未完整确认'):
            restarted.edit_archive('D', rid, payload, '乙')
        archive_fields['上版巡检快照'] = previous_attachment
        result = restarted.edit_archive('D', rid, payload, '乙')
        self.assertEqual((self.cloud.creates, self.cloud.updates, self.cloud.uploads), (1, 1, 2))
        self.assertEqual((result['id'], result['actor'], result['editor'], result['confirmed'], result['abnormal']),
                         (rid, '甲', '乙', 1, 1))
        saved = result['devices_data'][0]
        self.assertEqual((saved['rows'][0]['value'], saved['note'], saved['rows'][0]['reference']), ('', '等现场复测', 0))
        self.assertEqual(self.cloud.tables[ARCHIVE][0]['fields']['上版巡检快照'], [{'file_token': 'archive_file_1'}])
        with self.assertRaisesRegex(RiskError, '已被修改'):
            restarted.edit_archive('D', rid, {**payload, 'changes': {device['id']: {
                'values': {row['id']: '23'}, 'result': '正常', 'note': ''}}}, '丙')
        book = load_workbook(io.BytesIO(self.cloud.files['archive_file_2']), read_only=True)
        try:
            raw = list(book['D楼源表快照'].values)
            self.assertEqual(raw[1][raw[0].index('电流(A)')], 0)
        finally:
            book.close()

    def test_unconfirmed_archive_cannot_be_revised_before_original_retry(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        self.cloud.lose_receipt = True
        with self.assertRaisesRegex(RiskError, '模拟响应丢失'):
            self.service.change('a', '甲', DAY, 'finish', self.submission(active))
        rid = self.cloud.tables[ARCHIVE][0]['record_id']
        with self.assertRaisesRegex(RiskError, '本轮归档尚未确认'):
            self.service.edit_archive('D', rid, {}, '乙')
        result = self.service.change('a', '甲', DAY, 'finish', {'id': active['id']})
        self.assertEqual(result['history'][0]['id'], active['id'])
        self.assertEqual((self.cloud.creates, self.cloud.updates, self.cloud.uploads), (1, 0, 1))

    def test_later_historical_edit_does_not_replace_unconfirmed_write(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        self.service.change('a', '甲', DAY, 'finish', self.submission(active))
        rid = self.cloud.tables[ARCHIVE][0]['record_id']
        self.service.download_archive = lambda attachment: self.cloud.files[attachment['file_token']]
        detail = self.service.archive_detail('D', rid)
        device = detail['devices_data'][0]
        first = {'version': detail['version'], 'changes': {
            device['id']: {'values': {}, 'result': '异常', 'note': '第一份修订'}}}
        second = {'version': detail['version'], 'changes': {
            device['id']: {'values': {}, 'result': '异常', 'note': '另一份修订'}}}
        self.cloud.fail_before_update = True
        with self.assertRaisesRegex(RiskError, '模拟写入前断线'):
            self.service.edit_archive('D', rid, first, '乙')
        self.cloud.fail_before_update = False
        with self.assertRaisesRegex(RiskError, '上一份修改已确认'):
            self.service.edit_archive('D', rid, second, '丙')
        saved = self.service.edit_archive('D', rid, first, '乙')
        self.assertEqual(saved['editor'], '乙')
        self.assertEqual(saved['devices_data'][0]['note'], '第一份修订')
        self.assertEqual((self.cloud.creates, self.cloud.updates, self.cloud.uploads), (1, 1, 2))

    def test_invalid_excel_text_does_not_lock_round(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        submitted = self.submission(active)
        next(iter(submitted['reviews'].values()))['note'] = '复制内容\x0b'
        with self.assertRaisesRegex(RiskError, '现场填写无效'):
            self.service.change('a', '甲', DAY, 'finish', submitted)
        self.assertNotIn('completed', self.service.load('D')['active'])
        result = self.service.change('a', '甲', DAY, 'finish', self.submission(active))
        self.assertEqual(result['history'][0]['id'], active['id'])

    def test_legacy_archive_exposes_blank_review_without_replacing_references(self):
        active = self.service.change('a', '甲', DAY, 'start', {'duty': DAY})['active']
        state = self.service.load('D')
        self.service.finish('building:D', state, state['active'], '甲', [])
        book = load_workbook(io.BytesIO(self.cloud.file))
        del book['现场核对']
        legacy = io.BytesIO()
        book.save(legacy)
        book.close()
        self.cloud.files['archive_file_1'] = legacy.getvalue()
        self.service.download_archive = lambda attachment: self.cloud.files[attachment['file_token']]
        detail = self.service.archive_detail('D', self.cloud.tables[ARCHIVE][0]['record_id'])
        device = detail['devices_data'][0]
        self.assertEqual([(row['reference'], row['value']) for row in device['rows']], [(0, ''), ('0', '')])
        self.assertEqual(detail['round_id'], active['id'])

    def test_roster_and_cutoffs_decide_scope_without_manual_switch(self):
        at = lambda day, hour, minute=0: dt.datetime(2026, 11, day, hour, minute, tzinfo=CN)
        self.assertEqual(duty_period(at(3, 8, 59)), ('2026-11-02', '夜'))
        self.assertEqual(duty_period(at(3, 9)), ('2026-11-03', '白'))
        self.assertEqual(duty_period(at(3, 18)), ('2026-11-03', '夜'))
        self.assertEqual(duty_period(at(4, 8, 59)), ('2026-11-03', '夜'))
        people = [{'open_id': 'ou_a', 'scope': 'D', 'shift': '白'},
                  {'open_id': 'ou_b', 'scope': 'E', 'shift': '夜'}]
        roster = lambda day: {'date': day, 'complete': True, 'people': people}
        self.assertEqual(resolve_duty(roster, {'open_id': 'ou_a'}, ['D', 'E'], at(3, 9)), DAY)
        self.assertIsNone(resolve_duty(roster, {'open_id': 'ou_a'}, ['E'], at(3, 9)))
        self.assertIsNone(resolve_duty(roster, {'open_id': 'ou_a'}, ['D', 'E'], at(3, 18)))
        self.assertEqual(resolve_duty(roster, {'open_id': 'ou_b'}, ['D', 'E'], at(4, 8)), {**NIGHT, 'scope': 'E'})
        people[0]['group'] = 'A班'
        self.assertEqual(resolve_duty(roster, {'open_id': 'ou_a'}, ['D', 'E'], at(3, 9)), {**DAY, 'group': 'A班'})


class DailyInspectionReminderTests(unittest.TestCase):
    def test_changed_building_keeps_original_shift_and_retry_content(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        store = LanPortalStateStore(folder / 'state.sqlite3')
        person = {'record_id': 'recD', 'scope': 'D', 'shift': '白', 'open_id': 'ou_User'}
        cards = []
        def card_send(card, recipients, *, message_uuid):
            cards.append((card, message_uuid))
            if len(cards) == 1:
                return False, '', [{'open_id': recipients[0], 'ok': False, 'failure_kind': 'not_sent'}]
            raise TimeoutError('结果不确定')
        def tick(minute):
            now = dt.datetime(2026, 11, 3, 10, minute, tzinfo=CN)
            process_reminders(store, lambda day: {'date': day, 'complete': True, 'people': [person],
                                                  'observed_at': now.timestamp()},
                lambda **_: 'https://inspection.example', card_send, send_card=card_send,
                current=now)
        tick(0)
        person['scope'] = 'E'
        tick(5)
        self.assertEqual([item[0]['header']['title']['content'] for item in cards], ['D楼 · 日常巡检', 'D楼 · 日常巡检'])
        self.assertEqual(cards[0][1], cards[1][1], '补发应保留原班次内容和消息编号')
        person['scope'] = 'D'
        tick(10)
        self.assertEqual(len(cards), 3)
        self.assertEqual(cards[1], cards[2], '结果不确定时只能使用原内容和消息编号重试')

    def test_uncertain_legacy_text_retry_keeps_original_content_and_message_id(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        store = LanPortalStateStore(folder / 'state.sqlite3')
        old = '【日常巡检提醒】D楼 2026-11-03 白班 · 第 1 次\n旧内容\nhttps://inspection.example/daily-inspection'
        store.put_document('daily_inspection_reminders', '2026-11-03:白:1', {
            'targets': {'ou_DayD': old}, 'inflight_records': {'recD': 'ou_DayD'},
            'inflight_since': {'recD': dt.datetime(2026, 11, 3, 9, 59, tzinfo=CN).timestamp()}})
        sent = []
        def text_send(text, recipients, *, message_uuid):
            sent.append((text, recipients, message_uuid))
            return True, '', [{'open_id': recipients[0], 'ok': True}]
        def card_send(*_args, **_kwargs):
            self.fail('旧任务不能改变消息类型重发')
        process_reminders(store, lambda day: {'date': day, 'complete': True,
            'observed_at': dt.datetime(2026, 11, 3, 10, tzinfo=CN).timestamp(), 'people': [
            {'record_id': 'recD', 'scope': 'D', 'shift': '白', 'open_id': 'ou_DayD'}]},
            lambda **_: 'https://inspection.example', text_send, send_card=card_send,
            current=dt.datetime(2026, 11, 3, 10, tzinfo=CN))
        self.assertEqual(sent[0][0], old)
        self.assertEqual(len(sent), 1)
        self.assertEqual(store.get_document('daily_inspection_reminders', '2026-11-03:白:1')['sent'], ['ou_DayD'])

    def test_retries_with_corrected_identity_and_ignores_ambiguous_assignments(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        rows = [
            {'record_id': 'recD', 'scope': 'D', 'shift': '白', 'open_id': 'ou_OldD'},
            {'record_id': 'recE', 'scope': 'E', 'shift': '白', 'open_id': 'ou_DayE'},
            {'record_id': 'recOther', 'scope': 'C', 'shift': '夜', 'open_id': 'ou_DayE'},
        ]
        attempts = []

        def send(message, recipients, *, message_uuid):
            recipient, = recipients
            attempts.append(recipient)
            ok = recipient != 'ou_OldD'
            return ok, '', [{'open_id': recipient, 'ok': ok, 'failure_kind': '' if ok else 'not_sent',
                             'sender_app_id': 'cli_test', 'message_uuid': message_uuid,
                             'message_id': 'om_fixture', 'chat_id': 'oc_fixture'}]

        def resolve(record_id, _open_id, _app_id, _person):
            return next(row['open_id'] for row in rows if row['record_id'] == record_id)

        def tick(minute):
            now = dt.datetime(2026, 11, 3, 10, minute, tzinfo=CN)
            process_reminders(
                LanPortalStateStore(folder / 'state.sqlite3'),
                lambda day: {'date': day, 'app_id': 'cli_test', 'complete': True, 'people': rows,
                             'observed_at': now.timestamp()},
                lambda **_: 'https://inspection.example', send,
                current=now, resolve_recipient=resolve)

        tick(0)
        self.assertEqual(attempts, ['ou_OldD'])
        rows[0]['open_id'] = 'ou_NewD'
        tick(5)
        self.assertEqual(attempts, ['ou_OldD', 'ou_NewD'])
        rows[0]['open_id'] = 'ou_NewerD'
        rows.pop()
        tick(10)
        tick(15)
        self.assertEqual(attempts, ['ou_OldD', 'ou_NewD', 'ou_DayE'])

    def test_four_scheduled_times_and_midnight_duty_date(self):
        def at(day, hour, minute=0):
            return dt.datetime(2026, 11, day, hour, minute, tzinfo=CN)

        self.assertFalse(due_slots(at(3, 9, 29)))
        self.assertEqual(due_slots(at(3, 9, 30)), [('2026-11-03', '白', 1)])
        self.assertEqual(due_slots(at(3, 10, 40)), [('2026-11-03', '白', 1)])
        self.assertEqual(due_slots(at(3, 12)), [('2026-11-03', '白', 1), ('2026-11-03', '白', 2)])
        self.assertFalse(due_slots(at(3, 18)))
        self.assertEqual(due_slots(at(3, 20)), [('2026-11-03', '夜', 1)])
        self.assertEqual(due_slots(at(4, 0).astimezone(dt.timezone.utc)),
                         [('2026-11-03', '夜', 1), ('2026-11-03', '夜', 2)])
        self.assertFalse(due_slots(at(4, 9)))

    def test_unconfirmed_reminder_is_not_resent_to_changed_account_after_restart(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        person = {'record_id': 'recD', 'scope': 'D', 'shift': '白', 'open_id': 'ou_FirstD'}
        attempts = []

        def send(message, recipients, *, message_uuid):
            recipient, = recipients
            attempts.append((recipient, message_uuid))
            if len(attempts) == 1:
                raise TimeoutError
            return True, '', [{'open_id': recipient, 'ok': True, 'sender_app_id': 'cli_test',
                               'message_uuid': message_uuid, 'message_id': 'om_fixture', 'chat_id': 'oc_fixture'}]

        def tick(minute):
            now = dt.datetime(2026, 11, 3, 10, minute, tzinfo=CN)
            process_reminders(
                LanPortalStateStore(folder / 'state.sqlite3'),
                lambda day: {'date': day, 'app_id': 'cli_test', 'complete': True, 'people': [person],
                             'observed_at': now.timestamp()},
                lambda **_: 'https://inspection.example', send,
                current=now,
                resolve_recipient=lambda _rid, _old, _app, _person: person['open_id'])

        tick(0)
        person['open_id'] = 'ou_ChangedD'
        tick(5)
        self.assertEqual(len(attempts), 1)
        person['open_id'] = 'ou_FirstD'
        tick(10)
        tick(15)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])

    def test_midnight_routes_to_previous_night_staff_and_retries_only_unconfirmed(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        midnight = dt.datetime(2026, 11, 4, 0, tzinfo=CN)
        roster_dates, sent, deliveries, clock = [], [], set(), [midnight]

        def roster(day):
            roster_dates.append(day)
            return {'date': day, 'complete': True, 'observed_at': clock[0].timestamp(), 'people': [
                {'record_id': 'recNightD', 'scope': 'D', 'shift': '夜', 'open_id': 'ou_NightD'},
                {'record_id': 'recNightE', 'scope': 'E', 'shift': '夜', 'open_id': 'ou_NightE'},
                {'record_id': 'recDayD', 'scope': 'D', 'shift': '白', 'open_id': 'ou_DayD'},
                {'record_id': 'recNightC', 'scope': 'C', 'shift': '夜', 'open_id': 'ou_NightC'},
            ]}

        def send(message, recipients, *, message_uuid):
            recipient, = recipients
            key = (recipient, message_uuid)
            content = message['elements'][0]['text']['content']
            ok = recipient != 'ou_NightE' or '第 1 次' in content or key in deliveries
            deliveries.add(key)
            sent.append((recipient, message_uuid, message))
            return ok, '', [{'open_id': recipient, 'ok': ok}]

        def tick(minute):
            reopened = LanPortalStateStore(folder / 'state.sqlite3')
            clock[0] = midnight + dt.timedelta(minutes=minute)
            process_reminders(reopened, roster, lambda **_: 'https://inspection.example', send,
                              current=clock[0])

        for minute in (-240, 0, 1, 5, 10):
            tick(minute)
        self.assertEqual(roster_dates, ['2026-11-03'] * 2)
        self.assertEqual([item[0] for item in sent], ['ou_NightD', 'ou_NightE', 'ou_NightD', 'ou_NightE', 'ou_NightE'])
        self.assertEqual(sent[3], sent[4])
        self.assertEqual(len(deliveries), 4)
        self.assertIn('2026-11-03', sent[0][2]['elements'][0]['text']['content'])
        self.assertIn('夜班', sent[0][2]['elements'][0]['text']['content'])
        self.assertIn('第 1 次', sent[0][2]['elements'][0]['text']['content'])
        self.assertIn('第 2 次', sent[2][2]['elements'][0]['text']['content'])
        self.assertEqual(sent[2][2]['elements'][2]['actions'][0]['url'], 'https://inspection.example/daily-inspection')

    def test_restart_catches_up_both_day_slots_and_retries_late_identity(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        sent, roster_dates, clock = [], [], [dt.datetime(2026, 11, 3, 14, 10, tzinfo=CN)]
        rows = [
            {'record_id': 'recD', 'scope': 'D', 'shift': '白', 'open_id': 'ou_DayD'},
            {'record_id': 'recE', 'scope': 'E', 'shift': '白', 'open_id': ''},
            {'scope': 'D', 'shift': '夜', 'open_id': 'ou_NightD'},
            {'scope': 'E', 'shift': '白', 'duty_kind': '长白', 'open_id': 'ou_OfficeE'},
        ]

        def roster(day):
            roster_dates.append(day)
            return {'date': day, 'app_id': 'cli_test', 'complete': True, 'people': rows,
                    'observed_at': clock[0].timestamp()}

        def send(message, recipients, *, message_uuid):
            recipient, = recipients
            sent.append((recipient, message_uuid, message))
            return True, '', [{'open_id': recipient, 'ok': True, 'sender_app_id': 'cli_test',
                               'message_uuid': message_uuid, 'message_id': 'om_fixture', 'chat_id': 'oc_fixture'}]

        def tick(hour, minute):
            clock[0] = dt.datetime(2026, 11, 3, hour, minute, tzinfo=CN)
            process_reminders(LanPortalStateStore(folder / 'state.sqlite3'), roster,
                              lambda **_: 'https://inspection.example', send,
                              current=clock[0],
                              resolve_recipient=lambda record_id, _old, _app, _person:
                                  next(row['open_id'] for row in rows if row.get('record_id') == record_id))

        tick(14, 10)
        rows[1]['open_id'] = 'ou_DayE'
        tick(14, 15)
        tick(15, 0)
        self.assertEqual(roster_dates, ['2026-11-03'])
        self.assertEqual([item[0] for item in sent], ['ou_DayD', 'ou_DayD', 'ou_DayE', 'ou_DayE'])
        self.assertEqual(len({item[1] for item in sent}), 4)
        self.assertEqual(sent[0][2]['header']['title']['content'], 'D楼 · 日常巡检')
        self.assertEqual(sent[3][2]['header']['title']['content'], 'E楼 · 日常巡检')
        self.assertIn('白班', sent[0][2]['elements'][0]['text']['content'])
        self.assertIn('如发现不符可直接修改', sent[0][2]['elements'][1]['text']['content'])
        self.assertEqual(sent[0][2]['elements'][2]['actions'][0]['text']['content'], '查看并核对巡检')
        self.assertIn('第 1 次', sent[0][2]['elements'][0]['text']['content'])
        self.assertIn('第 2 次', sent[1][2]['elements'][0]['text']['content'])
