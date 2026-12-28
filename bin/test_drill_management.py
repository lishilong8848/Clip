# -*- coding: utf-8 -*-
from __future__ import annotations

import io
import sys
import tempfile
import unittest
import warnings
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path
from unittest.mock import patch

from PIL import Image, ImageDraw


BIN_DIR = Path(__file__).resolve().parent
if str(BIN_DIR) not in sys.path:
    sys.path.insert(0, str(BIN_DIR))

from lan_bitable_template_portal.drill_management import (  # noqa: E402
    DRILL_DEFINITION_NAMESPACE,
    DRILL_EXECUTION_NAMESPACE,
    DRILL_GENERATION_RULE_VERSION,
    DrillError,
    DrillForbiddenError,
    DrillConflictError,
    DrillManagementService,
    _horizontal_signature_layout,
    _parse_workbook,
    _row_col_pixels,
    _sheet_preview_model,
    _verify_generated_workbook,
    _derived_values,
    _validate_execution,
    _validate_configuration,
    build_time_chain,
    detect_drill_configuration,
    drill_signature_layout,
    normalize_drill_signature_png,
    parse_duration_minutes,
)
from lan_bitable_template_portal.state_store import LanPortalStateStore  # noqa: E402


def _inline_cell(reference: str, text: str) -> str:
    return (
        f'<c r="{reference}" t="inlineStr"><is><t xml:space="preserve">'
        f"{text}</t></is></c>"
    )


def _row(number: int, cells: list[tuple[str, str]], *, height: int = 30) -> str:
    return (
        f'<row r="{number}" ht="{height}" customHeight="1">'
        + "".join(_inline_cell(reference, value) for reference, value in cells)
        + "</row>"
    )


def _fixture_xlsx(
    *,
    recognized: bool = True,
    with_drawing: bool = True,
    with_table_parts: bool = False,
    shared_drawing: bool = False,
    with_evaluator: bool = False,
) -> bytes:
    record_title = "演练记录表" if recognized else "待配置记录"
    record_rows = [
        _row(2, [("C2", record_title)]),
        _row(5, [("B5", "机房名称"), ("F5", "演练时间")]),
        _row(6, [("B6", "演练名称"), ("C6", "模板演练名称"), ("F6", "演练方式"), ("G6", "实操演练")]),
        _row(7, [("B7", "涉及区域"), ("C7", "ECC、IT包间"), ("F7", "EOP支持文档"), ("G7", "模板EOP文档")]),
        _row(8, [("B8", "总指挥人"), ("F8", "涉及专业"), ("G8", "配电")]),
        _row(9, [("B9", "模拟场景（包括故障点与故障现象）"), ("C9", "模板模拟场景")]),
        _row(10, [("B10", "参演人员")]),
        _row(
            12,
            [
                ("C12", "演练位置"),
                ("D12", "演练步骤"),
                ("E12", "预估时间"),
                ("F12", "开始时间"),
                ("G12", "结束时间"),
                ("H12", "步骤执行人"),
                ("I12", "确认结果"),
            ],
        ),
        _row(13, [("C13", "ECC"), ("D13", "第一步"), ("E13", "2分钟")], height=60),
        _row(14, [("C14", "IT包间"), ("D14", "第二步"), ("E14", "3分")], height=90),
        _row(15, [("C15", "IT包间"), ("D15", "第三步"), ("E15", "5分钟")], height=120),
        _row(16, [("C16", "预估总用时"), ("D16", "0 时 10 分"), ("F16", "演练总用时")]),
        _row(17, [("B17", "演练参演人（签字）"), ("F17", "演练记录人（签字）")], height=70),
    ]
    if with_evaluator:
        record_rows.append(_row(18, [("B18", "演练审核人（签字）"), ("F18", "签字时间"), ("G18", "年 月 日 时 分")], height=70))
    assessment_title = "演练评估表" if recognized else "待配置评估"
    assessment_rows = [
        _row(2, [("D2", assessment_title)]),
        _row(5, [("B5", "演练名称"), ("D5", "模板评估演练名称"), ("F5", "演练日期")]),
        _row(6, [("B6", "参演人员"), ("F6", "开始时间"), ("H6", "结束时间")]),
        _row(8, [("H8", "分值"), ("I8", "得分")]),
        _row(9, [("H9", "40")]),
        _row(10, [("H10", "60")]),
        _row(11, [("B11", "总分")]),
    ]
    if with_evaluator:
        assessment_rows.append(_row(12, [("B12", "演练评估人"), ("G12", "评估时间"), ("H12", "年 月 日 时 分")], height=70))
    worksheet = lambda rows, merges, drawing="": (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheetFormatPr defaultRowHeight="15"/><cols><col min="1" max="11" width="12" customWidth="1"/></cols>'
        f'<sheetData>{"".join(rows)}</sheetData><mergeCells count="{len(merges)}">'
        + "".join(f'<mergeCell ref="{item}"/>' for item in merges)
        + f"</mergeCells>{drawing}</worksheet>"
    )
    drawing_reference = '<drawing r:id="rId1"/>' if with_drawing else ""
    table_parts = '<tableParts count="0"/>' if with_table_parts else ""
    record_xml = worksheet(
        record_rows,
        ["C2:I4", "C5:E5", "G5:I5", "C6:E6", "G6:I6", "C7:E7", "G7:I7", "G8:I8", "C9:I9", "C10:I10", "D16:E16", "G16:I16", "C17:E17", "G17:I17"]
        + (["C18:E18", "G18:I18"] if with_evaluator else []),
        drawing_reference + table_parts,
    )
    record_xml = record_xml.replace('<c r="C2"', '<c r="C2" s="1"', 1)
    assessment_xml = worksheet(
        assessment_rows,
        ["D2:K4", "B5:C5", "D5:E5", "G5:K5", "B6:C6", "D6:E6", "H6:I6", "J6:K6", "B11:G11", "H11:K11"]
        + (["B12:C12", "D12:F12", "H12:K12"] if with_evaluator else []),
        drawing_reference if shared_drawing else "",
    )

    def connector(row_zero: int) -> str:
        return (
            '<xdr:twoCellAnchor><xdr:from><xdr:col>7</xdr:col><xdr:colOff>0</xdr:colOff>'
            f'<xdr:row>{row_zero}</xdr:row><xdr:rowOff>100</xdr:rowOff></xdr:from>'
            '<xdr:to><xdr:col>7</xdr:col><xdr:colOff>1000</xdr:colOff>'
            f'<xdr:row>{row_zero}</xdr:row><xdr:rowOff>100</xdr:rowOff></xdr:to>'
            '<xdr:cxnSp><xdr:nvCxnSpPr/><xdr:spPr/></xdr:cxnSp><xdr:clientData/></xdr:twoCellAnchor>'
        )

    logo_anchor = (
        '<xdr:twoCellAnchor><xdr:from><xdr:col>1</xdr:col><xdr:colOff>0</xdr:colOff>'
        '<xdr:row>1</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:from>'
        '<xdr:to><xdr:col>1</xdr:col><xdr:colOff>900000</xdr:colOff>'
        '<xdr:row>3</xdr:row><xdr:rowOff>0</xdr:rowOff></xdr:to>'
        '<xdr:pic><xdr:nvPicPr><xdr:cNvPr id="1" name="测试Logo"/><xdr:cNvPicPr/></xdr:nvPicPr>'
        '<xdr:blipFill><a:blip r:embed="rId1"/><a:stretch><a:fillRect/></a:stretch></xdr:blipFill>'
        '<xdr:spPr><a:prstGeom prst="rect"><a:avLst/></a:prstGeom></xdr:spPr></xdr:pic>'
        '<xdr:clientData/></xdr:twoCellAnchor>'
    )
    drawing_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<xdr:wsDr xmlns:xdr="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing" '
        'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        + logo_anchor
        + connector(13) * 2
        + connector(14) * 3
        + "</xdr:wsDr>"
    )
    content_types = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Default Extension="png" ContentType="image/png"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/drawings/drawing1.xml" ContentType="application/vnd.openxmlformats-officedocument.drawing+xml"/>'
        '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        '</Types>'
    )
    workbook = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheets><sheet name="本月记录" sheetId="1" r:id="rId1"/>'
        '<sheet name="评估表" sheetId="2" r:id="rId2"/></sheets></workbook>'
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        '</Relationships>'
    )
    workbook_rels = (
        '<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>'
        '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        '</Relationships>'
    )
    sheet_rels = (
        '<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="../drawings/drawing1.xml"/>'
        '</Relationships>'
    )
    drawing_rels = (
        '<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/image" Target="../media/logo.png"/>'
        '</Relationships>'
    )
    styles = (
        '<?xml version="1.0" encoding="UTF-8"?><styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<fonts count="2"><font><sz val="10"/></font><font><b/><sz val="16"/><color rgb="FF000000"/></font></fonts>'
        '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="solid"><fgColor rgb="FFFFCC00"/></patternFill></fill></fills>'
        '<borders count="2"><border/><border><left style="thin"><color rgb="FF000000"/></left><right style="thin"><color rgb="FF000000"/></right><top style="thin"><color rgb="FF000000"/></top><bottom style="thin"><color rgb="FF000000"/></bottom></border></borders>'
        '<cellXfs count="2"><xf fontId="0" fillId="0" borderId="0"/><xf fontId="1" fillId="1" borderId="1"><alignment horizontal="center" vertical="center" wrapText="1"/></xf></cellXfs>'
        '</styleSheet>'
    )
    logo_output = io.BytesIO()
    Image.new("RGB", (24, 12), "#1678ff").save(logo_output, "PNG")
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        parts = {
            "[Content_Types].xml": content_types,
            "_rels/.rels": root_rels,
            "xl/workbook.xml": workbook,
            "xl/_rels/workbook.xml.rels": workbook_rels,
            "xl/styles.xml": styles,
            "xl/worksheets/sheet1.xml": record_xml,
            "xl/worksheets/sheet2.xml": assessment_xml,
            "docProps/custom.xml": b"preserve-this-byte-for-byte",
        }
        if with_drawing:
            parts.update(
                {
                    "xl/worksheets/_rels/sheet1.xml.rels": sheet_rels,
                    "xl/drawings/drawing1.xml": drawing_xml,
                    "xl/drawings/_rels/drawing1.xml.rels": drawing_rels,
                    "xl/media/logo.png": logo_output.getvalue(),
                }
            )
            if shared_drawing:
                parts["xl/worksheets/_rels/sheet2.xml.rels"] = sheet_rels
        for name, content in parts.items():
            archive.writestr(name, content)
    return output.getvalue()


def _signature_png() -> bytes:
    output = io.BytesIO()
    image = Image.new("RGBA", (160, 50), (255, 255, 255, 0))
    ImageDraw.Draw(image).line((5, 40, 155, 8), fill="black", width=4)
    image.save(output, "PNG")
    return output.getvalue()


def _replace_zip_part(source: bytes, name: str, transform) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(source)) as archive, zipfile.ZipFile(
        output, "w", zipfile.ZIP_DEFLATED
    ) as target:
        for info in archive.infolist():
            content = archive.read(info.filename)
            target.writestr(info, transform(content) if info.filename == name else content)
    return output.getvalue()


def _duplicate_workbook_part(source: bytes) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(source)) as archive, zipfile.ZipFile(
        output, "w", zipfile.ZIP_DEFLATED
    ) as target:
        for info in archive.infolist():
            target.writestr(info, archive.read(info.filename))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            target.writestr("xl/workbook.xml", archive.read("xl/workbook.xml"))
    return output.getvalue()


class DrillManagementTests(unittest.TestCase):
    def test_manual_label_mapping_keeps_detected_step_rows(self) -> None:
        source = _replace_zip_part(
            _fixture_xlsx(), "xl/worksheets/sheet1.xml",
            lambda content: content.replace("总指挥人".encode(), "现场指挥".encode()),
        )
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(
                LanPortalStateStore(Path(temporary) / "state.sqlite3"),
                data_root=Path(temporary) / "drills",
            )
            definition = service.create_definition(
                name="手动补充映射", year=2026, month=10,
                file_name="test.xlsx", source=source,
            )
            self.assertIn("commander", definition["detection_error"])
            saved = service.save_configuration(
                definition["drill_id"],
                {"record_sheet": "本月记录", "assessment_sheet": "评估表",
                 "mapping": {"commander": "C8:E8"}},
                expected_version=definition["version"],
            )
            self.assertEqual(saved["configuration"]["mapping"]["steps"]["header_row"], 12)
            self.assertEqual([s["row"] for s in saved["configuration"]["steps"]], [13, 14, 15])
            published = service.publish(saved["drill_id"], expected_version=saved["version"])
            self.assertEqual(published["status"], "published")
            self.assertEqual(published["detection_error"], "")

    def test_step_range_failure_explains_missing_header_instead_of_order(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "template.xlsx"
            path.write_bytes(_fixture_xlsx())
            workbook = _parse_workbook(path)
        workbook["sheets"][0]["cells"]["D12"] = "未识别的标题"
        with self.assertRaisesRegex(DrillError, "未识别到完整.*步骤表头"):
            _validate_configuration(workbook, {
                "record_sheet": "本月记录", "assessment_sheet": "评估表",
            })

    def test_sheet_tab_with_trailing_space_saves_publishes_and_previews(self) -> None:
        source = _replace_zip_part(
            _fixture_xlsx(), "xl/workbook.xml",
            lambda content: content.replace('name="本月记录"'.encode(), 'name="大火 "'.encode()),
        )
        with tempfile.TemporaryDirectory() as temporary:
            store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
            service = DrillManagementService(store, data_root=Path(temporary) / "drills")
            definition = service.create_definition(
                name="电池间火灾应急演练", year=2026, month=11,
                file_name="fire.xlsx", source=source,
            )
            config = definition["configuration"]
            drill_id = definition["drill_id"]
            self.assertEqual(config["record_sheet"], "大火 ")
            config["record_sheet"] = "大火"
            store.put_document(DRILL_DEFINITION_NAMESPACE, drill_id, definition)
            self.assertEqual(service.get_definition(drill_id)["configuration"]["record_sheet"], "大火 ")
            saved = service.save_configuration(drill_id, config, expected_version=definition["version"])
            self.assertEqual(saved["configuration"]["record_sheet"], "大火 ")
            published = service.publish(drill_id, expected_version=saved["version"])
            self.assertEqual(published["configuration"]["record_sheet"], "大火 ")
            self.assertTrue(service.preview_model(drill_id, "A", "record")["images"])

            path = Path(published["source"]["path"])
            workbook = _parse_workbook(path, include_assets_for={"大火"})
            with self.assertRaisesRegex(DrillError, "两个不同的工作表"):
                _validate_configuration(workbook, {"record_sheet": "大火", "assessment_sheet": "大火 "})
            workbook["sheets"].append({**workbook["sheets"][0], "name": " 大火"})
            with self.assertRaisesRegex(DrillError, "匹配到多个页签"):
                _validate_configuration(workbook, config)
            self.assertEqual(_validate_configuration(workbook, saved["configuration"])["record_sheet"], "大火 ")

    def test_invalid_step_ranges_are_rejected_without_overwriting_configuration(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(
                LanPortalStateStore(Path(temporary) / "state.sqlite3"),
                data_root=Path(temporary) / "drills",
            )
            definition = service.create_definition(
                name="行号校验", year=2026, month=10,
                file_name="test.xlsx", source=_fixture_xlsx(),
            )
            cases = [
                ({"header_row": 13, "start_row": 13, "end_row": 15}, "表头行.*13.*起始行.*13.*结束行.*15"),
                ({"header_row": 12, "start_row": 15, "end_row": 13}, "表头行.*12.*起始行.*15.*结束行.*13"),
                ({"start_row": 13.5}, "起始行.*整数"),
                ({"end_row": 501}, "500"),
            ]
            for rows, message in cases:
                with self.subTest(rows=rows), self.assertRaisesRegex(DrillError, message):
                    service.save_configuration(definition["drill_id"], {
                        "record_sheet": "本月记录", "assessment_sheet": "评估表",
                        "mapping": {"steps": rows},
                    }, expected_version=definition["version"])
                self.assertEqual(service.get_definition(definition["drill_id"])["version"], definition["version"])
                self.assertEqual(service.get_definition(definition["drill_id"])["configuration"]["mapping"]["steps"], definition["configuration"]["mapping"]["steps"])

    def test_evaluator_is_independent_and_only_generated_file_contains_signature(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
            service = DrillManagementService(store, data_root=Path(temporary) / "drills")
            definition = service.create_definition(
                name="评估签名演练", year=2026, month=9, file_name="test.xlsx",
                source=_fixture_xlsx(with_evaluator=True),
            )
            mapping = definition["configuration"]["mapping"]
            self.assertEqual(
                [mapping["reviewer_signature"], mapping["review_time"],
                 mapping["assessment"]["evaluator_signature"], mapping["assessment"]["evaluation_time"]],
                ["C18:E18", "G18:I18", "D12:F12", "H12:K12"],
            )
            stored = store.get_document(DRILL_DEFINITION_NAMESPACE, definition["drill_id"])
            for key in ("reviewer_signature", "review_time"):
                stored["configuration"]["mapping"].pop(key)
            for key in ("evaluator_signature", "evaluation_time"):
                stored["configuration"]["mapping"]["assessment"].pop(key)
            store.put_document(DRILL_DEFINITION_NAMESPACE, definition["drill_id"], stored)
            restored = service.get_definition(definition["drill_id"])
            self.assertEqual(restored["version"], definition["version"])
            self.assertEqual(restored["configuration"]["mapping"]["reviewer_signature"], "C18:E18")
            self.assertEqual(service.list_definitions("2026-09")[0]["configuration"]["mapping"]["assessment"]["evaluator_signature"], "D12:F12")
            definition = service.publish(definition["drill_id"], expected_version=definition["version"])
            people = [{"record_id": f"p{index}", "name": f"人员{index}"} for index in range(1, 6)]
            payload = {
                "drill_date": "2026-09-29", "first_start_time": "09:00",
                "commander": people[0], "participants": people[:4],
                "step_signers": {
                    str(step["row"]): [item["record_id"] for item in people[:step["signature_slots"]]]
                    for step in definition["configuration"]["steps"]
                },
            }
            draft = service.save_execution(definition["drill_id"], "A", payload, expected_version=0)
            self.assertEqual(draft["status"], "ready")
            self.assertEqual(draft["validation_errors"], [])
            legacy = {**draft, "generated_version": draft["execution_version"],
                      "generated": {"rule_version": DRILL_GENERATION_RULE_VERSION}}
            store.put_document(DRILL_EXECUTION_NAMESPACE, legacy["key"], legacy)
            self.assertTrue(service.print_model(definition["drill_id"], "A", "record")["generated_current"])
            saved = service.save_execution(
                definition["drill_id"], "A",
                {**payload, "evaluator": people[4], "signature_time": "2026-09-29T10:15", "evaluation_time": "2026-09-29T11:32"},
                expected_version=draft["version"],
            )
            self.assertEqual(saved["status"], "ready")
            reloaded = service.get_execution(definition["drill_id"], "A")
            self.assertEqual((reloaded["signature_time"], reloaded["evaluation_time"]),
                             ("2026-09-29T10:15", "2026-09-29T11:32"))
            self.assertEqual(_validate_execution(definition, {**saved, "signature_time": ""}), [])
            self.assertIn("请选择有效的演练审核人签名时间。", _validate_execution(definition, {**saved, "signature_time": "invalid"}))
            self.assertIn("请选择有效的演练评估人评估时间。", _validate_execution(definition, {**saved, "evaluation_time": "2026-02-30T09:00"}))
            old_execution = {key: value for key, value in saved.items() if key != "signature_time"}
            self.assertEqual(_derived_values(definition, old_execution)["record_values"]["G18"], "2026年09月29日 11时32分")
            record_preview = service.preview_model(definition["drill_id"], "A", "record")
            assessment_preview = service.preview_model(definition["drill_id"], "A", "assessment")
            self.assertEqual(record_preview["rows"][17][6], "2026年09月29日 10时15分")
            self.assertEqual(assessment_preview["rows"][11][7], "2026年09月29日 11时32分")
            self.assertEqual(next(item for item in record_preview["signature_cells"] if item["range"] == "C18:E18")["signers"][0]["name"], "人员5")
            self.assertEqual(next(item for item in assessment_preview["signature_cells"] if item["range"] == "D12:F12")["signers"][0]["name"], "人员5")
            self.assertFalse(any("image_data_url" in item for item in record_preview["signature_cells"]))
            signatures = {person["record_id"]: _signature_png() for person in people}
            generated = service.generate(definition["drill_id"], "A", signatures=signatures)
            output = Path(generated["generated"]["path"])
            book = _parse_workbook(output)
            record = next(sheet for sheet in book["sheets"] if sheet["name"] == "本月记录")
            assessment = next(sheet for sheet in book["sheets"] if sheet["name"] == "评估表")
            self.assertEqual(record["cells"]["G18"], "2026年09月29日 10时15分")
            self.assertEqual(assessment["cells"]["H12"], "2026年09月29日 11时32分")
            with zipfile.ZipFile(output) as archive:
                media = [name for name in archive.namelist() if "drill_signature_" in name]
                self.assertEqual(len(media), 1)
                self.assertEqual(archive.read(media[0]), normalize_drill_signature_png(_signature_png()))
            source_sheet = _parse_workbook(Path(definition["source"]["path"]))["sheets"][0]
            source_sheet["preview_images"] = [
                {"row": 1, "col": 1, "data_url": "data:image/png;base64,LOGO"},
                {"row": 17, "col": 1, "range": "B18:D18", "data_url": "data:image/png;base64,SIGNATURE"},
            ]
            derived = _derived_values(definition, saved)
            filtered = _sheet_preview_model(source_sheet, sheet_type="record", derived=derived, generated_current=True)
            self.assertEqual([item["data_url"] for item in filtered["images"]], ["data:image/png;base64,LOGO"])
            printed = service.print_model(definition["drill_id"], "A", "record")
            self.assertFalse(any("image_data_url" in item for item in printed["signature_cells"]))

    def test_optional_review_times_restore_handwriting_placeholders_when_cleared(self):
        source = _fixture_xlsx(with_evaluator=True)
        with tempfile.TemporaryDirectory() as temporary:
            store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
            service = DrillManagementService(store, data_root=Path(temporary) / "drills")
            definition = service.create_definition(name="可选评估", year=2026, month=9,
                file_name="test.xlsx", source=source)
            definition = service.publish(definition["drill_id"], expected_version=definition["version"])
            commander = {"record_id": "p1", "name": "指挥人"}
            reviewer = {"record_id": "p2", "name": "评估人"}
            payload = {"drill_date": "2026-09-29", "first_start_time": "09:00",
                "commander": commander, "participants": [commander],
                "step_signers": {str(step["row"]): ["p1"] for step in definition["configuration"]["steps"]}}
            blank = service.save_execution(definition["drill_id"], "A", payload, expected_version=0)
            self.assertEqual(blank["status"], "ready")
            for sheet_type, row, col in (("record", 17, 6), ("assessment", 11, 7)):
                preview = service.preview_model(definition["drill_id"], "A", sheet_type)
                self.assertEqual(preview["rows"][row][col], "　　　　年　　月　　日　　时　　分")
            for fields in ({"evaluator": reviewer}, {"signature_time": "2026-09-29T10:15"}, {"evaluation_time": "2026-09-29T11:32"}):
                self.assertEqual(_validate_execution(definition, {**blank, **fields}), [])
                derived = _derived_values(definition, {**blank, **fields})
                self.assertEqual(derived["record_values"]["G18"],
                    "2026年09月29日 10时15分" if "signature_time" in fields else "　　　　年　　月　　日　　时　　分")
                self.assertEqual(derived["assessment_values"]["H12"],
                    "2026年09月29日 11时32分" if "evaluation_time" in fields else "　　　　年　　月　　日　　时　　分")
            filled = service.save_execution(definition["drill_id"], "A", {**payload,
                "evaluator": reviewer, "signature_time": "2026-09-29T10:15", "evaluation_time": "2026-09-29T11:32"}, expected_version=blank["version"])
            cleared = service.save_execution(definition["drill_id"], "A", {**payload,
                "evaluator": {}, "signature_time": "", "evaluation_time": ""}, expected_version=filled["version"])
            reloaded = service.get_execution(definition["drill_id"], "A")
            self.assertEqual(reloaded["signature_time"], "")
            self.assertEqual(reloaded["evaluation_time"], "")
            self.assertFalse(reloaded["evaluator"].get("record_id"))
            self.assertEqual(cleared["status"], "ready")
            derived = _derived_values(definition, reloaded)
            for cell in derived["signature_cells"]:
                if cell["range"] in ("C18:E18", "D12:F12"):
                    self.assertEqual(cell["signers"], [])
            generated = service.generate(definition["drill_id"], "A", signatures={"p1": _signature_png()})
            sheets = {sheet["name"]: sheet for sheet in _parse_workbook(Path(generated["generated"]["path"]))["sheets"]}
            for sheet, signature, time in (("本月记录", "C18", "G18"), ("评估表", "D12", "H12")):
                self.assertEqual(sheets[sheet]["cells"].get(signature, ""), "")
                self.assertEqual(sheets[sheet]["cells"][time], "　　　　年　　月　　日　　时　　分")
            with zipfile.ZipFile(generated["generated"]["path"]) as archive:
                for sheet, time in (("本月记录", "G18"), ("评估表", "H12")):
                    root = ET.fromstring(archive.read(sheets[sheet]["path"]))
                    node = root.find(f".//{{*}}c[@r='{time}']/{{*}}is/{{*}}t")
                    self.assertEqual(node.attrib.get("{http://www.w3.org/XML/1998/namespace}space"), "preserve")
            for sheet_type, row, col in (("record", 17, 6), ("assessment", 11, 7)):
                printed = service.print_model(definition["drill_id"], "A", sheet_type)
                self.assertEqual(printed["rows"][row][col], "　　　　年　　月　　日　　时　　分")
            self.assertEqual(Path(definition["source"]["path"]).read_bytes(), source)

    def test_missing_review_times_do_not_reuse_dates_in_uploaded_template(self):
        source = _fixture_xlsx(with_evaluator=True)
        for part in ("xl/worksheets/sheet1.xml", "xl/worksheets/sheet2.xml"):
            source = _replace_zip_part(source, part, lambda content: content.replace(
                "年 月 日 时 分".encode(), "2025年01月01日 10时30分".encode()))
        with tempfile.TemporaryDirectory() as temporary:
            store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
            service = DrillManagementService(store, data_root=Path(temporary) / "drills")
            definition, execution, signatures = self._ready_drill(service, source)
            generated = service.generate(definition["drill_id"], "A", signatures=signatures)
            sheets = {sheet["name"]: sheet for sheet in _parse_workbook(Path(generated["generated"]["path"]))["sheets"]}
            self.assertEqual(sheets["本月记录"]["cells"]["G18"], "　　　　年　　月　　日　　时　　分")
            self.assertEqual(sheets["评估表"]["cells"]["H12"], "　　　　年　　月　　日　　时　　分")
            saved = store.get_document(DRILL_EXECUTION_NAMESPACE, execution["key"])
            saved["generated"]["rule_version"] = DRILL_GENERATION_RULE_VERSION - 1
            store.put_document(DRILL_EXECUTION_NAMESPACE, execution["key"], saved)
            with self.assertRaisesRegex(DrillConflictError, "重新生成"):
                service.print_model(definition["drill_id"], "A", "record")
            with self.assertRaisesRegex(DrillConflictError, "重新生成"):
                service.generated_file(definition["drill_id"], "A")

    def test_step_signature_slots_allow_zero_or_partial_selection(self):
        definition = {
            "configuration": {
                "steps": [{"row": 14, "signature_slots": 3, "location": "机房"}],
            }
        }
        base = {
            "drill_date": "2026-09-04",
            "first_start_time": "09:00",
            "commander": {"record_id": "p1", "name": "甲"},
            "participants": [
                {"record_id": "p1", "name": "甲"},
                {"record_id": "p2", "name": "乙"},
                {"record_id": "p3", "name": "丙"},
                {"record_id": "p4", "name": "丁"},
            ],
        }
        for selected in ([], ["p1"], ["p1", "p2"], ["p1", "p2", "p3"]):
            execution = {**base, "step_signers": {"14": selected}}
            self.assertEqual(_validate_execution(definition, execution), [])
        too_many = {**base, "step_signers": {"14": ["p1", "p2", "p3", "p4"]}}
        self.assertIn("最多选择 3 名执行人", "".join(_validate_execution(definition, too_many)))
        ecc_definition = {"configuration": {"steps": [{"row": 14, "signature_slots": 3, "location": "ECC"}]}}
        for selected in (["p1"], ["p2", "p1"], ["p2", "", "p1"]):
            self.assertEqual(
                _validate_execution(ecc_definition, {**base, "step_signers": {"14": selected}}),
                [],
            )
        for selected in ([], ["p2", "p3"]):
            self.assertIn(
                "需选择指挥人签名",
                "".join(_validate_execution(ecc_definition, {**base, "step_signers": {"14": selected}})),
            )

    def _ready_drill(self, service: DrillManagementService, source: bytes) -> tuple[dict, dict, dict]:
        definition = service.create_definition(name="回归演练", year=2026, month=9, file_name="test.xlsx", source=source)
        definition = service.publish(definition["drill_id"], expected_version=definition["version"])
        people = [{"record_id": f"person-{index}", "name": f"测试{index}"} for index in range(1, 5)]
        execution = service.save_execution(
            definition["drill_id"], "A",
            {
                "drill_date": "2026-09-03", "first_start_time": "09:00",
                "commander": people[0], "participants": people,
                "step_signers": {str(step["row"]): [person["record_id"] for person in people[:step["signature_slots"]]] for step in definition["configuration"]["steps"]},
            },
            expected_version=0,
        )
        signatures = {person["record_id"]: normalize_drill_signature_png(_signature_png()) for person in people}
        return definition, execution, signatures

    def test_upload_ignores_out_of_range_empty_formatting_but_retains_visible_borders(self) -> None:
        source = _replace_zip_part(
            _fixture_xlsx(), "xl/worksheets/sheet1.xml",
            lambda content: content.replace(
                b"</sheetData>",
                b'<row r="20"><c r="K20" s="1"/></row>'
                + b"".join(f'<row r="{row}"><c r="XFD{row}" s="1"/></row>'.encode() for row in range(501, 40511))
                + b"</sheetData>",
            ).replace(b"</mergeCells>", b'<mergeCell ref="A100000:B100000"/></mergeCells>'),
        )
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(LanPortalStateStore(Path(temporary) / "state.sqlite3"), data_root=Path(temporary) / "drills")
            definition = service.create_definition(name="空格式", year=2026, month=9, file_name="test.xlsx", source=source)
            source_path = Path(definition["source"]["path"])
            self.assertEqual(source_path.read_bytes(), source)
            sheet = _parse_workbook(source_path)["sheets"][0]
            self.assertEqual(sheet["max_row"], 20)
            self.assertEqual(sheet["max_col"], 11)
            self.assertTrue(sheet["cell_styles"]["K20"])
            self.assertNotIn("A100000:B100000", sheet["merges"])

    def test_upload_still_rejects_out_of_range_formulas_without_cached_values(self) -> None:
        source = _replace_zip_part(
            _fixture_xlsx(), "xl/worksheets/sheet1.xml",
            lambda content: content.replace(b"</sheetData>", b'<row r="501"><c r="A501"><f>1+1</f></c></row></sheetData>'),
        )
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(LanPortalStateStore(Path(temporary) / "state.sqlite3"), data_root=Path(temporary) / "drills")
            with self.assertRaisesRegex(DrillError, "A501.*最多支持 500 行"):
                service.create_definition(name="越界公式", year=2026, month=9, file_name="test.xlsx", source=source)

    def test_generated_workbook_can_be_reused_as_template_without_accumulating_signatures(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(LanPortalStateStore(Path(temporary) / "state.sqlite3"), data_root=Path(temporary) / "drills")
            definition, _execution, signatures = self._ready_drill(service, _fixture_xlsx())
            generated = service.generate(definition["drill_id"], "A", signatures=signatures)
            reused = Path(generated["generated"]["path"]).read_bytes()
            for _ in range(2):
                definition, execution, signatures = self._ready_drill(service, reused)
                generated = service.generate(definition["drill_id"], "A", signatures=signatures)
                output = Path(generated["generated"]["path"])
                _verify_generated_workbook(output, definition, _derived_values(definition, execution), signatures)
                with zipfile.ZipFile(output) as archive:
                    drawings = [ET.fromstring(archive.read(name)) for name in archive.namelist() if name.startswith("xl/drawings/drawing") and name.endswith(".xml")]
                    self.assertEqual(sum(len(root.findall('.//{*}cxnSp')) for root in drawings), 5)
                    self.assertEqual(sum(1 for root in drawings for prop in root.findall('.//{*}cNvPr') if prop.attrib.get('name') == '测试Logo'), 1)
                reused = output.read_bytes()

    def test_zero_signature_steps_save_publish_preview_and_generate(self) -> None:
        for counts in ((0, 10, 0), (0, 0, 0)):
            with self.subTest(counts=counts), tempfile.TemporaryDirectory() as temporary:
                store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
                service = DrillManagementService(store, data_root=Path(temporary) / "drills")
                source = _fixture_xlsx()
                definition = service.create_definition(name="零人签名", year=2026, month=10,
                    file_name="test.xlsx", source=source)
                config = definition["configuration"]
                for step, count in zip(config["steps"], counts):
                    step["signature_slots"] = count
                definition = service.save_configuration(definition["drill_id"], config, expected_version=1)
                definition = service.publish(definition["drill_id"], expected_version=2)
                restarted = DrillManagementService(store, data_root=Path(temporary) / "drills")
                self.assertEqual([s["signature_slots"] for s in restarted.get_definition(definition["drill_id"])["configuration"]["steps"]], list(counts))
                people = [{"record_id": f"p{i}", "name": f"人员{i}"} for i in range(10)]
                execution = service.save_execution(definition["drill_id"], "A", {
                    "drill_date": "2026-10-17", "first_start_time": "09:00",
                    "commander": people[0], "participants": people,
                    "step_signers": {str(s["row"]): [p["record_id"] for p in people[:s["signature_slots"]]] for s in config["steps"]},
                }, expected_version=0)
                self.assertEqual(execution["validation_errors"], [])
                preview = service.preview_model(definition["drill_id"], "A", "record")
                for cell in preview["signature_cells"]:
                    if cell.get("layout") == "vertical":
                        count = counts[int(cell["range"][1:]) - 13]
                        self.assertEqual((cell["signature_slots"], len(cell["signers"])), (count, count))
                result = service.generate(definition["drill_id"], "A",
                    signatures={p["record_id"]: _signature_png() for p in people})
                output = Path(result["generated"]["path"])
                with zipfile.ZipFile(output) as archive:
                    drawing = ET.fromstring(archive.read(_parse_workbook(output)["sheets"][0]["drawing_path"]))
                for row in (13, 15):
                    anchors = [a for a in drawing if (m := a.find("{*}from")) is not None
                               and m.findtext("{*}row") == str(row - 1) and m.findtext("{*}col") == "7"]
                    self.assertEqual(anchors, [], "zero-signature steps have neither signatures nor dividers")
                self.assertEqual(Path(definition["source"]["path"]).read_bytes(), source)

    def test_signature_count_rejects_invalid_values_without_saving(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(LanPortalStateStore(Path(temporary) / "state.sqlite3"), data_root=Path(temporary) / "drills")
            definition = service.create_definition(name="签名人数边界", year=2026, month=10, file_name="test.xlsx", source=_fixture_xlsx())
            for value in (-1, 11, 0.5, False, None, ""):
                config = service.get_definition(definition["drill_id"])["configuration"]
                config["steps"][0]["signature_slots"] = value
                with self.subTest(value=value), self.assertRaises(DrillError):
                    service.save_configuration(definition["drill_id"], config, expected_version=1)
                self.assertEqual(service.get_definition(definition["drill_id"])["version"], 1)

    def test_changed_step_signature_slots_replace_template_dividers(self) -> None:
        source = _replace_zip_part(
            _fixture_xlsx(), "xl/worksheets/sheet1.xml",
            lambda content: content.replace(b'<row r="14" ht="90"', b'<row r="14" ht="20"')
            .replace(b'<row r="15" ht="120"', b'<row r="15" ht="30"'),
        )
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(
                LanPortalStateStore(Path(temporary) / "state.sqlite3"),
                data_root=Path(temporary) / "drills",
            )
            definition = service.create_definition(
                name="签名分区", year=2026, month=9, file_name="test.xlsx", source=source,
            )
            configuration = dict(definition["configuration"])
            configuration["steps"] = [
                {**step, "signature_slots": {14: 2, 15: 3}.get(step["row"], step["signature_slots"])}
                for step in configuration["steps"]
            ]
            definition = service.save_configuration(
                definition["drill_id"], configuration, expected_version=definition["version"],
            )
            definition = service.publish(definition["drill_id"], expected_version=definition["version"])
            people = [{"record_id": f"p{index}", "name": f"人员{index}"} for index in range(1, 4)]
            service.save_execution(
                definition["drill_id"], "A",
                {
                    "drill_date": "2026-09-03", "first_start_time": "09:00",
                    "commander": people[0], "participants": people,
                    "step_signers": {
                        str(step["row"]): [person["record_id"] for person in people[:step["signature_slots"]]]
                        for step in definition["configuration"]["steps"]
                    },
                },
                expected_version=0,
            )
            result = service.generate(
                definition["drill_id"], "A",
                signatures={person["record_id"]: _signature_png() for person in people},
            )
            output = Path(result["generated"]["path"])
            record = _parse_workbook(output)["sheets"][0]
            self.assertGreaterEqual(record["row_heights"][14], 72)
            self.assertGreaterEqual(record["row_heights"][15], 108)
            self.assertGreaterEqual(result["print_models"]["record"]["row_heights"]["13"], 96)
            self.assertGreaterEqual(result["print_models"]["record"]["row_heights"]["14"], 144)
            for row, expected in ((13, 0), (14, 1), (15, 2)):
                dividers = [
                    line for line in record["connectors"]
                    if line["from_row"] == row - 1 and line["to_row"] == row - 1
                    and min(line["from_col"], line["to_col"]) <= 7 <= max(line["from_col"], line["to_col"])
                ]
                self.assertEqual(len(dividers), expected, f"H{row}")
            with zipfile.ZipFile(output) as archive:
                drawing = ET.fromstring(archive.read(record["drawing_path"]))
            for row, slots in ((14, 2), (15, 3)):
                area_height = _row_col_pixels(record, f"H{row}")[5]
                for index in range(1, slots):
                    name = f"演练步骤分隔线-{row}-{index}"
                    divider = next(
                        anchor for anchor in drawing
                        if any(item.attrib.get("name") == name for item in anchor.findall(".//{*}cNvPr"))
                    )
                    marker = divider.find("{*}from")
                    offset = int(marker.findtext("{*}rowOff") or 0) / 9525
                    self.assertAlmostEqual(offset, area_height * index / slots, delta=1)
                images = [
                    anchor for anchor in drawing
                    if any(item.attrib.get("name", "").startswith("演练签名-") for item in anchor.findall(".//{*}cNvPr"))
                    and (marker := anchor.find("{*}from")) is not None
                    and marker.findtext("{*}row") == str(row - 1)
                    and marker.findtext("{*}col") == "7"
                ]
                self.assertEqual(len(images), slots)
                centers = sorted(
                    int(anchor.find("{*}from").findtext("{*}rowOff") or 0) / 9525
                    + int(anchor.find("{*}ext").attrib["cy"]) / 9525 / 2
                    for anchor in images
                )
                for index, center in enumerate(centers):
                    self.assertGreater(center, area_height * index / slots)
                    self.assertLess(center, area_height * (index + 1) / slots)
            self.assertEqual(Path(definition["source"]["path"]).read_bytes(), source)

    def test_step_signatures_follow_native_cells_in_preview_print_and_download(self) -> None:
        def split_step(content: bytes) -> bytes:
            root = ET.fromstring(content)
            namespace = root.tag.split("}")[0] + "}"
            rows = root.find(f"{namespace}sheetData")
            for row in rows:
                number = int(row.attrib["r"])
                if number == 14:
                    cell = ET.SubElement(row, f"{namespace}c", {"r": "H14", "t": "inlineStr"})
                    inline = ET.SubElement(cell, f"{namespace}is")
                    ET.SubElement(inline, f"{namespace}t").text = "旧模板执行人"
                if number < 15:
                    continue
                row.attrib["r"] = str(number + 2)
                for cell in row:
                    cell.attrib["r"] = cell.attrib["r"].removesuffix(str(number)) + str(number + 2)
            next_step = next(row for row in rows if row.attrib["r"] == "17")
            start = list(rows).index(next_step)
            for offset, height in enumerate((40, 65)):
                rows.insert(
                    start + offset,
                    ET.Element(f"{namespace}row", {"r": str(15 + offset), "ht": str(height)}),
                )
            merges = root.find(f"{namespace}mergeCells")
            for merge in merges:
                merge.attrib["ref"] = merge.attrib["ref"].replace("17", "19").replace("16", "18")
            for col in "CDEFGI":
                ET.SubElement(merges, f"{namespace}mergeCell", {"ref": f"{col}14:{col}16"})
            merges.attrib["count"] = str(len(merges))
            return ET.tostring(root)

        source = _replace_zip_part(_fixture_xlsx(), "xl/worksheets/sheet1.xml", split_step)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            service = DrillManagementService(LanPortalStateStore(root / "state.sqlite3"), data_root=root / "drills")
            definition = service.create_definition(name="分格演练", year=2026, month=11, file_name="test.xlsx", source=source)
            drill_id = definition["drill_id"]
            self.assertEqual([(s["row"], s["signature_slots"]) for s in definition["configuration"]["steps"] if s["row"] <= 16],
                             [(13, 1), (14, 3)])
            definition = service.publish(drill_id, expected_version=definition["version"])
            people = [{"record_id": f"p{n}", "name": f"测试人员{n}"} for n in range(1, 4)]
            ids = [person["record_id"] for person in people]
            assignments = {"13": ids[:1], "14": ids, "17": []}
            service.save_execution(drill_id, "A", {
                "drill_date": "2026-11-26", "first_start_time": "21:05",
                "commander": people[0], "participants": people, "step_signers": assignments,
            }, expected_version=0)

            preview = service.preview_model(drill_id, "A", "record")
            generated = service.generate(drill_id, "A", signatures={key: _signature_png() for key in ids})
            print_model = service.print_model(drill_id, "A", "record")
            for model in (preview, print_model, generated["print_models"]["record"]):
                self.assertEqual(model["rows"][13][7], "")
                self.assertEqual(
                    [(item["range"], [signer["record_id"] for signer in item["signers"]])
                     for item in model["signature_cells"] if item["range"] in {"H14", "H15", "H16", "H17"}],
                    [("H14", ids[:1]), ("H15", ids[1:2]), ("H16", ids[2:]), ("H17", [])],
                )
            path, _name = service.generated_file(drill_id, "A")
            record = _parse_workbook(path)["sheets"][0]
            source_sheet = _parse_workbook(Path(definition["source"]["path"]))["sheets"][0]
            self.assertEqual(record["merges"], source_sheet["merges"])
            self.assertEqual([record["row_heights"][row] for row in (14, 15, 16)], [90, 40, 65])
            self.assertFalse(record["cells"].get("H14"))
            self.assertEqual(record["cells"]["F14"], "21:07")
            self.assertEqual(record["cells"]["F17"], "21:10")
            with zipfile.ZipFile(path) as archive:
                drawing = ET.fromstring(archive.read(record["drawing_path"]))
            images = [
                element.find("{*}from")
                for element in drawing
                if any(item.attrib.get("name", "").startswith("演练签名-") for item in element.findall(".//{*}cNvPr"))
            ]
            self.assertEqual([image.findtext("{*}row") for image in images if image.findtext("{*}col") == "7"],
                             ["12", "13", "14", "15"])
            self.assertFalse(any(line["from_row"] in {13, 14, 15} for line in record["connectors"]))
            sparse = _derived_values(
                definition,
                {**generated["execution"], "step_signers": {**assignments, "14": [ids[0], "", ids[2]]}},
                record_sheet=source_sheet,
            )
            self.assertEqual(
                [(item["range"], [signer["record_id"] for signer in item["signers"]])
                 for item in sparse["signature_cells"] if item["range"] in {"H14", "H15", "H16"}],
                [("H14", ids[:1]), ("H15", []), ("H16", ids[2:])],
            )

            def partially_merge_executor(content: bytes) -> bytes:
                sheet = ET.fromstring(content)
                merges = sheet.find("{*}mergeCells")
                ET.SubElement(merges, merges.tag.replace("mergeCells", "mergeCell"), {"ref": "H15:H16"})
                merges.attrib["count"] = str(len(merges))
                return ET.tostring(sheet)

            mixed_source = _replace_zip_part(source, "xl/worksheets/sheet1.xml", partially_merge_executor)
            people.append({"record_id": "p4", "name": "测试人员4"})
            ordered_ids = [person["record_id"] for person in people]
            for count in (1, 4):
                with self.subTest(published_signature_count=count):
                    mixed = service.create_definition(name="部分合并", year=2026, month=11, file_name="mixed.xlsx", source=mixed_source)
                    mixed_id = mixed["drill_id"]
                    config = mixed["configuration"]
                    target = next(step for step in config["steps"] if step["row"] == 14)
                    self.assertEqual(target["signature_slots"], 2)
                    target["signature_slots"] = count
                    mixed = service.save_configuration(mixed_id, config, expected_version=mixed["version"])
                    service.publish(mixed_id, expected_version=mixed["version"])
                    selected = ordered_ids[:count]
                    saved = service.save_execution(mixed_id, "A", {
                        "drill_date": "2026-11-26", "first_start_time": "21:05",
                        "commander": people[0], "participants": people,
                        "step_signers": {**assignments, "14": selected},
                    }, expected_version=0)
                    self.assertEqual(saved["validation_errors"], [])
                    preview = service.preview_model(mixed_id, "A", "record")
                    service.generate(mixed_id, "A", signatures={key: _signature_png() for key in ordered_ids})
                    for model in (preview, service.print_model(mixed_id, "A", "record")):
                        self.assertEqual(
                            [(item["range"], item["signature_slots"], [signer["record_id"] for signer in item["signers"]])
                             for item in model["signature_cells"] if item["range"] in {"H14", "H15:H16"}],
                            [("H14", 1, selected[:1]), ("H15:H16", count - 1, selected[1:])],
                        )
                    path, _ = service.generated_file(mixed_id, "A")
                    record = _parse_workbook(path)["sheets"][0]
                    self.assertIn("H15:H16", record["merges"])
                    with zipfile.ZipFile(path) as archive:
                        drawing = ET.fromstring(archive.read(record["drawing_path"]))
                    signature_rows = [
                        int(marker.findtext("{*}row")) + 1
                        for item in drawing
                        if any(node.attrib.get("name", "").startswith("演练签名-") for node in item.findall(".//{*}cNvPr"))
                        and (marker := item.find("{*}from")).findtext("{*}col") == "7"
                    ]
                    self.assertEqual(sum(14 <= row <= 16 for row in signature_rows), count)

    def test_shared_drawing_is_detached_for_record_and_assessment_signatures(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(LanPortalStateStore(Path(temporary) / "state.sqlite3"), data_root=Path(temporary) / "drills")
            definition, execution, signatures = self._ready_drill(service, _fixture_xlsx(shared_drawing=True))
            generated = service.generate(definition["drill_id"], "A", signatures=signatures)
            output = Path(generated["generated"]["path"])
            sheets = _parse_workbook(output)["sheets"]
            self.assertNotEqual(sheets[0]["drawing_path"], sheets[1]["drawing_path"])
            _verify_generated_workbook(output, definition, _derived_values(definition, execution), signatures)

    def test_failed_signature_verification_does_not_overwrite_previous_file(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(LanPortalStateStore(Path(temporary) / "state.sqlite3"), data_root=Path(temporary) / "drills")
            definition, _execution, signatures = self._ready_drill(service, _fixture_xlsx())
            generated = service.generate(definition["drill_id"], "A", signatures=signatures)
            output = Path(generated["generated"]["path"])
            output.write_bytes(b"preserve-previous-good-file")
            with patch("lan_bitable_template_portal.drill_management._verify_generated_workbook", side_effect=DrillError("签名图片数量不正确")):
                with self.assertRaisesRegex(DrillError, "签名图片数量不正确"):
                    service.generate(definition["drill_id"], "A", signatures=signatures)
            self.assertEqual(output.read_bytes(), b"preserve-previous-good-file")
            self.assertEqual(list(output.parent.glob("*.tmp")), [])

    def test_assigned_scopes_control_obligations_and_execution_access(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(LanPortalStateStore(Path(temporary) / "state.sqlite3"), data_root=Path(temporary) / "drills")
            definition = service.create_definition(name="仅A和C", year=2026, month=9, file_name="test.xlsx", source=_fixture_xlsx(), assigned_scopes=["c", "A", "C"])
            self.assertEqual(definition["assigned_scopes"], ["A", "C"])
            definition = service.publish(definition["drill_id"], expected_version=definition["version"])
            self.assertEqual(service.pending_counts([definition], ["A", "B", "C", "D", "E"]), {"A": 1, "B": 0, "C": 1, "D": 0, "E": 0})
            self.assertEqual(service.get_execution(definition["drill_id"], "C", create=True)["scope"], "C")
            with self.assertRaises(DrillForbiddenError):
                service.get_execution(definition["drill_id"], "B", create=True)
            with self.assertRaises(DrillForbiddenError):
                service.save_execution(definition["drill_id"], "B", {}, expected_version=0)
            for scopes in ([], ["H"], "A"):
                with self.subTest(scopes=scopes), self.assertRaises(DrillError):
                    service.create_definition(name="错误范围", year=2026, month=9, file_name="test.xlsx", source=_fixture_xlsx(), assigned_scopes=scopes)

    def test_pending_counts_use_published_execution_state(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
            service = DrillManagementService(
                store, data_root=Path(temporary) / "drills"
            )
            definitions = [
                {"drill_id": "d1", "status": "published"},
                {"drill_id": "d2", "status": "published"},
                {"drill_id": "draft", "status": "draft"},
            ]
            for key, payload in {
                "d1:A": {"drill_id": "d1", "scope": "A", "status": "synced"},
                "d2:A": {"drill_id": "d2", "scope": "A", "status": "syncing"},
                "d1:B": {"drill_id": "d1", "scope": "B", "status": "draft"},
                "d2:B": {
                    "drill_id": "d2",
                    "scope": "B",
                    "status": "sync_pending",
                    "last_error": "同步失败",
                },
            }.items():
                store.put_document(DRILL_EXECUTION_NAMESPACE, key, payload)

            self.assertEqual(
                service.pending_counts(definitions, ["A", "B", "C"]),
                {"A": 0, "B": 2, "C": 2},
            )

    @unittest.skipUnless(
        Path(r"D:\下载\21V-JSNTFOC-EOP-PD-306 机柜单路断电故障应急处理流程V1.3.xlsx").is_file(),
        "reference drill workbook is not available",
    )
    def test_reference_workbook_detects_expected_sheets_and_signature_slots(self) -> None:
        workbook = _parse_workbook(
            Path(r"D:\下载\21V-JSNTFOC-EOP-PD-306 机柜单路断电故障应急处理流程V1.3.xlsx")
        )
        configuration = detect_drill_configuration(workbook)
        # Two exports use the same filename. The four-sheet version has two
        # horizontal dividers in H14 and one in H15, not three in H15.
        names = [sheet["name"] for sheet in workbook["sheets"]]
        four_sheet_export = names == ["封面", "正文", "记录表", "评估表"]
        self.assertEqual(configuration["record_sheet"], "记录表" if four_sheet_export else "本月（PDU故障）)")
        self.assertEqual(configuration["assessment_sheet"], "评估表")
        slots = {int(item["row"]): int(item["signature_slots"]) for item in configuration["steps"]}
        self.assertEqual(slots[14], 3)
        self.assertEqual(slots[15], 2 if four_sheet_export else 4)
        preview_workbook = _parse_workbook(
            Path(r"D:\下载\21V-JSNTFOC-EOP-PD-306 机柜单路断电故障应急处理流程V1.3.xlsx"),
            include_assets_for={
                configuration["record_sheet"],
                configuration["assessment_sheet"],
            },
        )
        record = next(
            item
            for item in preview_workbook["sheets"]
            if item["name"] == configuration["record_sheet"]
        )
        self.assertEqual(record["preview_images"][0]["range"], "B2:B4")
        self.assertTrue(record["preview_images"][0]["data_url"].startswith("data:image/png;base64,"))
        self.assertEqual(record["cell_styles"]["C2"]["font_size"], 16.0)
        self.assertTrue(record["cell_styles"]["C2"]["bold"])

    def test_duration_and_time_chain_support_spaces_and_midnight(self) -> None:
        self.assertEqual(parse_duration_minutes("1 小时 05 分钟"), 65)
        self.assertEqual(parse_duration_minutes("3分"), 3)
        timeline = build_time_chain("2026-08-27", "23:58", [3, 5])
        self.assertEqual(timeline[0]["end_at"], "2026-08-28T00:01")
        self.assertEqual(timeline[1]["start_time"], "00:01")

    def test_existing_published_definition_recovers_scenario_without_changing_template_fields(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
            data_root = Path(temporary) / "drills"
            service = DrillManagementService(store, data_root=data_root)
            definition = service.create_definition(
                name="系统演练名称",
                year=2026,
                month=9,
                file_name="template.xlsx",
                source=_fixture_xlsx(),
            )
            definition = service.publish(
                definition["drill_id"], expected_version=definition["version"]
            )
            stored = store.get_document(DRILL_DEFINITION_NAMESPACE, definition["drill_id"])
            stored["configuration"]["mapping"].pop("scenario", None)
            stored["configuration"].pop("scenario_default_text", None)
            store.put_document(DRILL_DEFINITION_NAMESPACE, definition["drill_id"], stored)

            restarted = DrillManagementService(store, data_root=data_root)
            recovered = restarted.get_definition(definition["drill_id"])
            self.assertEqual(recovered["configuration"]["mapping"]["scenario"], "C9:I9")
            execution = restarted.get_execution(definition["drill_id"], "A", create=True)
            self.assertEqual(execution["simulation_scenario"], "模板模拟场景")

    def test_assessment_scores_must_be_integers(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(
                LanPortalStateStore(Path(temporary) / "state.sqlite3"),
                data_root=Path(temporary) / "drills",
            )
            definition = service.create_definition(
                name="整数得分",
                year=2026,
                month=9,
                file_name="template.xlsx",
                source=_fixture_xlsx(),
            )
            configuration = definition["configuration"]
            scores = configuration["mapping"]["assessment"]["score_rows"]
            scores[0]["score"] = 39.5
            scores[1]["score"] = 60.5
            with self.assertRaisesRegex(DrillError, "分值必须为整数"):
                service.save_configuration(
                    definition["drill_id"],
                    configuration,
                    expected_version=definition["version"],
                )

    def test_upload_rejects_sparse_rows_duplicate_parts_and_external_relationships(self) -> None:
        sparse = _replace_zip_part(
            _fixture_xlsx(),
            "xl/worksheets/sheet1.xml",
            lambda content: content.replace(b'C16"', b'C1048576"'),
        )
        external = _replace_zip_part(
            _fixture_xlsx(),
            "_rels/.rels",
            lambda content: content.replace(
                b'Target="xl/workbook.xml"',
                b'Target="https://example.invalid/book.xlsx" TargetMode="External"',
            ),
        )
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(
                LanPortalStateStore(Path(temporary) / "state.sqlite3"),
                data_root=Path(temporary) / "drills",
            )
            for source, message in (
                (sparse, "最多支持 500 行"),
                (_duplicate_workbook_part(_fixture_xlsx()), "重复的内部路径"),
                (external, "外部链接关系"),
            ):
                with self.subTest(message=message), self.assertRaisesRegex(
                    Exception, message
                ):
                    service.create_definition(
                        name="不安全模板",
                        year=2026,
                        month=8,
                        file_name="unsafe.xlsx",
                        source=source,
                    )

    def test_signature_image_limits_are_checked_before_rgba_conversion(self) -> None:
        oversized = io.BytesIO()
        Image.new("RGBA", (4097, 1), (255, 255, 255, 0)).save(
            oversized, "PNG"
        )
        with self.assertRaisesRegex(Exception, "尺寸过大"):
            normalize_drill_signature_png(oversized.getvalue())

    def test_horizontal_signatures_pack_left_and_shrink_to_fit(self) -> None:
        roomy = _horizontal_signature_layout([(160, 50)] * 3, 600, 40)
        self.assertLessEqual(roomy[0][0], 4)
        roomy_gaps = [
            roomy[index + 1][0] - roomy[index][0] - roomy[index][2]
            for index in range(len(roomy) - 1)
        ]
        # A sufficiently wide cell keeps a ~8px (HORIZONTAL_SIGNATURE_GAP_PX) gap.
        for gap in roomy_gaps:
            self.assertAlmostEqual(gap, 8.0, delta=0.01)
        self.assertLess(roomy[-1][0] + roomy[-1][2], 600)

        crowded = _horizontal_signature_layout([(160, 50)] * 10, 200, 40)
        # Crowded cells reduce the gap to keep handwriting width but stay >0 and <=8.
        crowded_gaps = [
            crowded[index + 1][0] - crowded[index][0] - crowded[index][2]
            for index in range(len(crowded) - 1)
        ]
        self.assertGreater(min(crowded_gaps), 0)
        self.assertLessEqual(max(crowded_gaps), 8.0)
        self.assertLessEqual(crowded[-1][0] + crowded[-1][2], 200)
        self.assertTrue(all(width < 20 for _x, _y, width, _height in crowded))

    def test_natural_signature_still_rejects_blank_images(self) -> None:
        for color in ("white", (0, 0, 0, 0)):
            with self.subTest(color=color):
                content = io.BytesIO()
                Image.new("RGBA", (40, 20), color).save(content, format="PNG")
                with self.assertRaisesRegex(DrillError, "可见笔迹"):
                    normalize_drill_signature_png(content.getvalue())

    def test_vertical_signatures_keep_an_empty_middle_slot(self) -> None:
        placements = drill_signature_layout(
            [(160, 50), (160, 50)], 160, 144, "vertical",
            slot_count=3, slot_indices=[0, 2],
        )
        self.assertLess(placements[0][1] + placements[0][3], 48)
        self.assertGreaterEqual(placements[1][1], 96)

    def test_new_drawing_is_inserted_before_later_worksheet_nodes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(
                LanPortalStateStore(Path(temporary) / "state.sqlite3"),
                data_root=Path(temporary) / "drills",
            )
            definition = service.create_definition(
                name="无绘图模板演练",
                year=2026,
                month=8,
                file_name="template.xlsx",
                source=_fixture_xlsx(with_drawing=False, with_table_parts=True),
            )
            definition = service.publish(
                definition["drill_id"], expected_version=definition["version"]
            )
            person = {"record_id": "person-1", "name": "人员1"}
            execution = service.save_execution(
                definition["drill_id"],
                "A",
                {
                    "drill_date": "2026-08-27",
                    "first_start_time": "09:00",
                    "commander": person,
                    "participants": [person],
                    "step_signers": {
                        str(step["row"]): ["person-1"]
                        for step in definition["configuration"]["steps"]
                    },
                },
                expected_version=0,
            )
            generated = service.generate(
                definition["drill_id"],
                "A",
                signatures={"person-1": _signature_png()},
                expected_execution_version=execution["execution_version"],
            )
            with zipfile.ZipFile(generated["generated"]["path"]) as archive:
                root = ET.fromstring(archive.read("xl/worksheets/sheet1.xml"))
            names = [item.tag.rsplit("}", 1)[-1] for item in list(root)]
            self.assertLess(names.index("drawing"), names.index("tableParts"))

    def test_unrecognized_template_is_saved_for_manual_configuration(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            service = DrillManagementService(
                LanPortalStateStore(Path(temporary) / "state.sqlite3"),
                data_root=Path(temporary) / "drills",
            )
            definition = service.create_definition(
                name="待配置演练",
                year=2026,
                month=8,
                file_name="template.xlsx",
                source=_fixture_xlsx(recognized=False),
            )
            self.assertTrue(definition["detection_error"])
            self.assertEqual(definition["configuration"]["record_sheet"], "")
            self.assertTrue(Path(definition["source"]["path"]).is_file())
            configured = service.save_configuration(
                definition["drill_id"],
                {
                    "record_sheet": "本月记录",
                    "assessment_sheet": "评估表",
                    "mapping": {},
                    "steps": [],
                },
                expected_version=definition["version"],
            )
            self.assertEqual(len(configured["configuration"]["steps"]), 3)
            changed = dict(configured["configuration"])
            changed["mapping"] = dict(changed["mapping"])
            changed["mapping"]["steps"] = dict(changed["mapping"]["steps"])
            changed["mapping"]["steps"]["start_col"] = "J"
            changed["mapping"]["steps"]["content_col"] = "C"
            configured = service.save_configuration(
                definition["drill_id"],
                changed,
                expected_version=configured["version"],
            )
            self.assertEqual(
                configured["configuration"]["mapping"]["steps"]["start_col"],
                "J",
            )
            self.assertEqual(
                configured["configuration"]["steps"][0]["content"], "ECC"
            )

    def test_queued_generation_survives_restart_and_is_version_pinned(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "state.sqlite3"
            data_root = Path(temporary) / "drills"
            store = LanPortalStateStore(database)
            service = DrillManagementService(store, data_root=data_root)
            definition = service.create_definition(
                name="排队恢复演练",
                year=2026,
                month=8,
                file_name="template.xlsx",
                source=_fixture_xlsx(),
            )
            definition = service.publish(
                definition["drill_id"], expected_version=definition["version"]
            )
            people = [
                {
                    "record_id": f"person-{index}",
                    "name": "@人员1" if index == 1 else f"人员{index}",
                }
                for index in range(1, 5)
            ]
            execution = service.save_execution(
                definition["drill_id"],
                "A",
                {
                    "drill_date": "2026-08-27",
                    "first_start_time": "09:00",
                    "simulation_scenario": "修改后的模拟场景",
                    "commander": people[0],
                    "participants": people,
                    "step_signers": {
                        "13": ["person-1"],
                        "14": ["person-1", "person-2", "person-3"],
                        "15": ["person-1", "person-2", "person-3", "person-4"],
                    },
                },
                expected_version=0,
            )
            queued = service.queue_generation(
                definition["drill_id"],
                "A",
                expected_version=execution["version"],
            )
            expected_execution_version = queued["generation_queue"][
                "execution_version"
            ]
            restarted = DrillManagementService(store, data_root=data_root)
            pending = restarted.recover_pending()
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0]["status"], "queued")
            with self.assertRaisesRegex(DrillConflictError, "正在生成或同步"):
                restarted.save_execution(
                    definition["drill_id"],
                    "A",
                    {
                        "drill_date": "2026-08-28",
                        "first_start_time": "09:00",
                        "commander": people[0],
                        "participants": people,
                        "step_signers": execution["step_signers"],
                    },
                    expected_version=queued["version"],
                )
            with self.assertRaisesRegex(DrillConflictError, "排队后已修改"):
                restarted.generate(
                    definition["drill_id"],
                    "A",
                    expected_execution_version=expected_execution_version + 1,
                )

    def test_full_workflow_preserves_workbook_and_separates_sheet_values(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            store = LanPortalStateStore(Path(temporary) / "state.sqlite3")
            service = DrillManagementService(store, data_root=Path(temporary) / "drills")
            definition = service.create_definition(
                name="机柜断电演练",
                year=2026,
                month=8,
                file_name="template.xlsx",
                source=_fixture_xlsx(),
                actor="admin",
            )
            self.assertEqual(
                [(item["row"], item["signature_slots"]) for item in definition["configuration"]["steps"]],
                [(13, 1), (14, 3), (15, 4)],
            )
            definition = service.publish(
                definition["drill_id"], expected_version=definition["version"]
            )
            preview = service.preview_model(definition["drill_id"], "E", "record")
            self.assertLessEqual(preview["column_count"], 9)
            self.assertFalse(preview["generated_current"])
            self.assertEqual(preview["images"][0]["range"], "B2:B4")
            self.assertTrue(preview["images"][0]["data_url"].startswith("data:image/png;base64,"))
            self.assertEqual(preview["cell_styles"]["C2"]["font_size"], 16.0)
            self.assertEqual(preview["cell_styles"]["C2"]["fill"], "#FFCC00")
            self.assertEqual(preview["cell_styles"]["C2"]["borders"]["bottom"]["style"], "thin")
            self.assertEqual(preview["cell_styles"]["C2"]["borders"]["right"]["style"], "thin")
            self.assertGreater(preview["sheet_width_px"], 0)
            self.assertGreater(preview["sheet_height_px"], 0)
            people = [
                {
                    "record_id": f"person-{index}",
                    "name": "@人员1" if index == 1 else f"人员{index}",
                }
                for index in range(1, 5)
            ]
            execution = service.save_execution(
                definition["drill_id"],
                "E",
                {
                    "drill_date": "2026-08-27",
                    "first_start_time": "09:00",
                    "simulation_scenario": "修改后的模拟场景",
                    "commander": people[0],
                    "participants": people,
                    "step_signers": {
                        "13": ["person-1"],
                        "14": ["person-1", "person-2", "person-3"],
                        "15": ["person-1", "person-2", "person-3", "person-4"],
                    },
                },
                expected_version=0,
            )
            self.assertEqual(execution["status"], "ready")
            signature = _signature_png()
            with self.assertRaises(DrillConflictError):
                service.generate(definition["drill_id"], "E", signatures={})
            self.assertEqual(
                service.get_execution(definition["drill_id"], "E")["status"],
                "error",
            )
            generated = service.generate(
                definition["drill_id"],
                "E",
                signatures={item["record_id"]: signature for item in people},
            )
            self.assertEqual(
                generated["generated"]["name"],
                "E楼-2026年08月27日-机柜断电演练-演练记录.xlsx",
            )
            output_path = Path(generated["generated"]["path"])
            with zipfile.ZipFile(output_path) as archive:
                self.assertEqual(
                    archive.read("docProps/custom.xml"),
                    b"preserve-this-byte-for-byte",
                )
                drawing = archive.read("xl/drawings/drawing1.xml")
                self.assertEqual(drawing.count(b"cxnSp"), 10)
                self.assertIn(b"drill_signature_", b"\n".join(name.encode() for name in archive.namelist()))
                first_signature = next(name for name in archive.namelist() if "drill_signature_" in name)
                with Image.open(io.BytesIO(archive.read(first_signature))) as printed:
                    self.assertEqual(set(printed.getchannel("A").getdata()), {0, 255})
            workbook = _parse_workbook(output_path)
            record = next(item for item in workbook["sheets"] if item["name"] == "本月记录")
            assessment = next(item for item in workbook["sheets"] if item["name"] == "评估表")
            self.assertEqual(record["cells"]["I13"], "符合【 √ 】 不符【   】")
            self.assertEqual(assessment["cells"]["I9"], "40")
            self.assertEqual(record["cells"]["C5"], "南通机房E楼")
            self.assertEqual(record["cells"]["C6"], "模板演练名称")
            self.assertEqual(record["cells"]["C7"], "ECC、IT包间")
            self.assertEqual(record["cells"]["G6"], "实操演练")
            self.assertEqual(record["cells"]["G7"], "模板EOP文档")
            self.assertEqual(record["cells"]["G8"], "配电")
            self.assertEqual(record["cells"]["C9"], "修改后的模拟场景")
            self.assertEqual(assessment["cells"]["D5"], "模板评估演练名称")
            self.assertEqual(record["cells"]["C8"], "")
            self.assertEqual(record["cells"]["C10"], "")
            for reference in ("F13", "G13"):
                self.assertEqual(record["cell_styles"][reference]["align"], "center")
                self.assertEqual(
                    record["cell_styles"][reference]["vertical_align"], "center"
                )
            for reference in ("G6", "J6"):
                self.assertEqual(
                    assessment["cell_styles"][reference]["align"], "center"
                )
                self.assertEqual(
                    assessment["cell_styles"][reference]["vertical_align"],
                    "center",
                )
            print_model = service.print_model(definition["drill_id"], "E", "record")
            self.assertTrue(print_model["generated_current"])
            self.assertTrue({"C8", "C10:I10"}.issubset({item["range"] for item in print_model["signature_cells"]}))
            assessment_print = service.print_model(
                definition["drill_id"], "E", "assessment"
            )
            self.assertEqual(
                {item["range"] for item in assessment_print["signature_cells"]},
                {definition["configuration"]["mapping"]["assessment"]["participants"]},
            )
            syncing = service.begin_sync(
                definition["drill_id"],
                "E",
                generated_version=generated["execution"]["generated_version"],
            )
            self.assertEqual(syncing["status"], "syncing")
            self.assertEqual(service.recover_pending()[0]["status"], "syncing")
            with self.assertRaisesRegex(DrillConflictError, "正在生成或同步"):
                service.save_execution(
                    definition["drill_id"],
                    "E",
                    {
                        "drill_date": "2026-08-28",
                        "first_start_time": "09:00",
                        "commander": people[0],
                        "participants": people,
                        "step_signers": execution["step_signers"],
                    },
                    expected_version=syncing["version"],
                )
            synced = service.mark_sync_result(
                definition["drill_id"],
                "E",
                generated_version=generated["execution"]["generated_version"],
                record_id="record-1",
                file_token="file-1",
            )
            updated = service.save_execution(
                definition["drill_id"],
                "E",
                {
                    "drill_date": "2026-08-28",
                    "first_start_time": "09:00",
                    "commander": people[0],
                    "participants": people,
                    "step_signers": execution["step_signers"],
                },
                expected_version=synced["version"],
            )
            self.assertNotEqual(updated["generated_version"], updated["execution_version"])
            with self.assertRaises(DrillConflictError):
                service.print_model(definition["drill_id"], "E", "record")
            deleted = service.delete_definition(
                definition["drill_id"], expected_version=definition["version"]
            )
            self.assertTrue(deleted["archived"])
            with self.assertRaisesRegex(DrillConflictError, "已归档"):
                service.generate(
                    definition["drill_id"],
                    "E",
                    signatures={item["record_id"]: signature for item in people},
                )


if __name__ == "__main__":
    unittest.main()
