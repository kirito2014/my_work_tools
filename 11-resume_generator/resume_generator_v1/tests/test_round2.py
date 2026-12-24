# -*- coding: utf-8 -*-
"""第二轮优化回归：模板解析、渲染数据、校验纯函数、主备解析契约。"""
import inspect
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


class TemplateResolverTests(unittest.TestCase):
    def test_standard_and_legacy_names_and_alias(self):
        from package.utils.template_resolver import resolve_bank_template, list_configured_banks_with_templates
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "template").mkdir()
            legacy = root / "template" / "简历模板"
            legacy.mkdir()
            (root / "config").mkdir()
            (root / "template" / "标准银行_简历模板.docx").write_bytes(b"docx")
            (root / "template" / "双模板银行_简历模板.docx").write_bytes(b"docx")
            (root / "template" / "双模板银行_简历模板.xlsx").write_bytes(b"xlsx")
            (legacy / "旧版银行-简历格式.docx").write_bytes(b"docx")
            (legacy / "威海商行-简历格式.docx").write_bytes(b"docx")
            config = root / "config" / "bank_list.config"
            config.write_text("标准银行\n双模板银行\n旧版银行\n威海市商业银行\n无模板银行\n", encoding="utf-8")
            template_root = str(root / "template")
            self.assertEqual(Path(resolve_bank_template(template_root, "标准银行")).name, "标准银行_简历模板.docx")
            self.assertTrue(resolve_bank_template(template_root, "双模板银行").endswith(".xlsx"))
            self.assertTrue(resolve_bank_template(template_root, "旧版银行").endswith("旧版银行-简历格式.docx"))
            self.assertTrue(resolve_bank_template(template_root, "威海市商业银行").endswith("威海商行-简历格式.docx"))
            self.assertIsNone(resolve_bank_template(template_root, "无模板银行"))
            self.assertIsNone(resolve_bank_template(template_root, "../evil"))
            self.assertEqual(set(list_configured_banks_with_templates(str(config), template_root)),
                             {"标准银行", "双模板银行", "旧版银行", "威海市商业银行"})

    def test_all_configured_repository_banks_are_resolvable(self):
        from package.utils.template_resolver import list_configured_banks_with_templates
        config = ROOT / "config" / "bank_list.config"
        banks = [x.strip() for x in config.read_text(encoding="utf-8").splitlines() if x.strip()]
        resolved = list_configured_banks_with_templates(str(config), str(ROOT / "template"))
        self.assertEqual(set(banks), set(resolved))


class RenderDataTests(unittest.TestCase):
    def test_only_numeric_filter_fields_are_coerced(self):
        from package.functions.render_from_docx import sanitize_template_data
        source = {
            "ai": {"age": "35", "work": "10年", "years": "8.5", "emp": "07003",
                   "id": "012345678901234567", "phone": "013800138000"},
            "we": [{"dur": "12", "start": "2020/01"}],
        }
        ready = sanitize_template_data(source)
        self.assertEqual(ready["ai"]["age"], 35)
        self.assertEqual(ready["ai"]["work"], 10)
        self.assertEqual(ready["ai"]["years"], 8.5)
        self.assertEqual(ready["ai"]["emp"], "07003")
        self.assertEqual(ready["ai"]["id"], "012345678901234567")
        self.assertEqual(ready["ai"]["phone"], "013800138000")
        self.assertEqual(ready["we"][0]["dur"], 12)
        self.assertEqual(ready["we"][0]["start"], "2020/01")

    def test_word_template_round_filter_no_longer_raises_on_numeric_age_string(self):
        from docx import Document
        from package.functions.render_from_docx import generate_resume_from_json
        with tempfile.TemporaryDirectory() as tmp:
            template = os.path.join(tmp, "tpl.docx")
            doc = Document()
            doc.add_paragraph("年龄:{{ ai.age|round|int }} 工号:{{ ai.emp }} 证件:{{ ai.id }}")
            doc.save(template)
            output_dir = os.path.join(tmp, "out")
            os.makedirs(output_dir)
            result = generate_resume_from_json(
                {"ai": {"age": "35", "emp": "07003", "id": "012345678901234567"}},
                template, output_dir, "测试甲", "交通银行",
            )
            self.assertTrue(result and os.path.isfile(result))
            text = "\n".join(p.text for p in Document(result).paragraphs)
            self.assertIn("年龄:35", text)
            self.assertIn("工号:07003", text)
            self.assertIn("证件:012345678901234567", text)

    def test_excel_sanitize_keeps_strings_and_normalizes_long_keys(self):
        from package.functions import render_2_excel as r
        person = {
            "BasicInfo": {"EmpNo": "07003", "Name": "测试甲", "WorkYears": "3"},
            "WorkExperience": [{"CompanyName": "A", "StartTime": "2020/01"}],
            "ProjectExperience": [],
            "WorkAbility": {},
            "AdditionInfo": {"PhoneNumber": "01234567890"},
        }
        short = r.normalize_person_data(person)
        self.assertIn("bi", short)
        self.assertIn("we", short)
        self.assertEqual(short["bi"]["emp"], "07003")
        self.assertEqual(short["bi"]["name"], "测试甲")
        copied = r.sanitize_data(short)
        self.assertEqual(copied["bi"]["emp"], "07003")
        self.assertEqual(copied["ai"]["phone"], "01234567890")
        self.assertIsNot(copied, short)

    def test_process_json_data_returns_false_instead_of_exiting(self):
        from package.functions import render_from_docx as r
        with tempfile.TemporaryDirectory() as tmp:
            missing_template = os.path.join(tmp, "missing.docx")
            result = r.process_json_data(os.path.join(tmp, "a.json"), missing_template,
                                         None, tmp, "all", "测试银行")
            self.assertIs(result, False)

    def test_alt_extract_contract_has_memory_mode(self):
        from package.functions import doc_2_json_alter as d
        sig = inspect.signature(d.extract_resume_alt)
        self.assertIn("write_file", sig.parameters)
        self.assertTrue(sig.parameters["write_file"].default)
        self.assertIs(d.extract_resume_alt(os.path.join(str(ROOT), "不存在.docx"), write_file=False), False)


class ValidationPureFunctionTests(unittest.TestCase):
    def test_validate_resume_data_returns_error_rows_and_honors_cancel(self):
        from package.functions import check_resume_valid as v
        rows = v.validate_resume_data({"测试甲": {}})
        self.assertIsInstance(rows, list)
        self.assertTrue(rows and rows[0]["人员名称"] == "测试甲")
        self.assertTrue(rows[0]["校验结果"])

        event = threading.Event()
        event.set()
        with self.assertRaises(InterruptedError):
            v.validate_resume_data({"测试甲": {}}, event)

    def test_validate_resume_data_type_error_for_non_dict(self):
        from package.functions import check_resume_valid as v
        with self.assertRaises(TypeError):
            v.validate_resume_data(["not", "a", "dict"])


class IconSafetyTests(unittest.TestCase):
    def test_corrupt_image_does_not_create_placeholder_or_report_success(self):
        from package.utils.icon_converter import convert_png_to_ico
        with tempfile.TemporaryDirectory() as tmp:
            bad = os.path.join(tmp, "bad.png")
            out = os.path.join(tmp, "bad.ico")
            Path(bad).write_bytes(b"not a real png")
            self.assertFalse(convert_png_to_ico(bad, out, size=32))
            self.assertFalse(os.path.exists(out))


class PreviewExcelTests(unittest.TestCase):
    def _context(self, tmp):
        from package.functions import preview_server as ps
        ctx = ps.PreviewContext.__new__(ps.PreviewContext)
        ctx.base_dir = tmp
        ctx.template_dir = os.path.join(tmp, "template")
        ctx.temp_dir = os.path.join(tmp, "temp")
        os.makedirs(ctx.template_dir, exist_ok=True)
        os.makedirs(ctx.temp_dir, exist_ok=True)
        return ctx

    def test_xlsx_only_bank_preview_uses_excel_renderer_and_request_dir(self):
        from package.functions import preview_server as ps
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._context(tmp)
            os.makedirs(os.path.join(tmp, "config"), exist_ok=True)
            Path(tmp, "config", "bank_list.config").write_text("测试银行\n", encoding="utf-8")
            Path(ctx.template_dir, "测试银行_简历模板.xlsx").write_bytes(b"placeholder")
            self.assertEqual(ctx.get_available_banks(), ["测试银行"])
            ctx.pick_random_person = lambda: ("测试甲", {"BasicInfo": {"Name": "测试甲"}})
            ctx.key_map_convert = None

            def make_xlsx(_data, _template, out_dir, _name, _bank):
                path = os.path.join(out_dir, "preview.xlsx")
                Path(path).write_bytes(b"xlsx")
                return path

            def make_pdf(_xlsx, out_dir):
                path = os.path.join(out_dir, "preview.pdf")
                Path(path).write_bytes(b"%PDF-test")
                return path

            ctx.excel_render_module = SimpleNamespace(generate_resume_from_excel_original=make_xlsx)
            ctx.render_module = None
            with mock.patch.object(ps, "_convert_xlsx_to_pdf", side_effect=make_pdf):
                pdf_path, name = ctx.render_preview_pdf("测试银行")
            self.assertEqual(name, "测试甲")
            self.assertTrue(pdf_path.startswith(ctx.temp_dir))
            self.assertTrue(os.path.isfile(pdf_path))
            import shutil
            shutil.rmtree(os.path.dirname(pdf_path), ignore_errors=True)

    def test_xlsx_preview_error_cleans_request_dir(self):
        from package.functions import preview_server as ps
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._context(tmp)
            os.makedirs(os.path.join(tmp, "config"), exist_ok=True)
            Path(tmp, "config", "bank_list.config").write_text("测试银行\n", encoding="utf-8")
            Path(ctx.template_dir, "测试银行_简历模板.xlsx").write_bytes(b"placeholder")
            ctx.pick_random_person = lambda: ("测试甲", {"BasicInfo": {"Name": "测试甲"}})
            ctx.key_map_convert = None

            def fail(*_args, **_kwargs):
                raise RuntimeError("render failed")

            ctx.excel_render_module = SimpleNamespace(generate_resume_from_excel_original=fail)
            ctx.render_module = None
            with self.assertRaises(RuntimeError):
                ctx.render_preview_pdf("测试银行")
            self.assertEqual(os.listdir(ctx.temp_dir), [])


if __name__ == "__main__":
    unittest.main()
