# -*- coding: utf-8 -*-
"""隔离回归测试：只使用临时目录/内存数据，不触碰真实简历或 Word。"""
import inspect
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from package.utils.safety import (
    atomic_write_json,
    atomic_write_text,
    is_valid_docx,
    normalize_emp_no,
    normalize_emp_nos,
    parse_employee_text,
)


class SafetyUtilityTests(unittest.TestCase):
    def test_employee_number_variants(self):
        self.assertEqual(normalize_emp_no(7003), "07003")
        self.assertEqual(normalize_emp_no(7003.0), "07003")
        self.assertEqual(normalize_emp_no("7003.0"), "07003")
        self.assertEqual(normalize_emp_no(" 07003 "), "07003")
        self.assertEqual(normalize_emp_no("A001"), "A001")
        self.assertEqual(normalize_emp_no(None), "")
        self.assertEqual(normalize_emp_no(float("nan")), "")
        # 非整数形态不能静默截断成另一名员工。
        self.assertEqual(normalize_emp_no("7003.5"), "7003.5")

    def test_normalize_deduplicates_preserving_order(self):
        self.assertEqual(normalize_emp_nos(["7003", "07003", 7003.0, "", "A1", "A1"]),
                         ["07003", "A1"])

    def test_text_parser_supports_all_and_rejects_noise(self):
        self.assertEqual(parse_employee_text("\ufeffALL\n"), ["ALL"])
        text = "员工编号,姓名\n07003,张三\n7003,张三\n13800138000,李四\n20251201,王五\n"
        self.assertEqual(parse_employee_text(text), ["07003"])
        self.assertEqual(parse_employee_text("7003 7003.0 07003"), ["07003"])
        self.assertEqual(parse_employee_text(""), [])

    def test_atomic_json_serialization_failure_keeps_old_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "data.json")
            atomic_write_json(path, {"ok": True})
            old = Path(path).read_bytes()
            with self.assertRaises(TypeError):
                atomic_write_json(path, {"bad": object()})
            self.assertEqual(Path(path).read_bytes(), old)
            self.assertEqual(json.loads(Path(path).read_text(encoding="utf-8")), {"ok": True})
            self.assertEqual([p.name for p in Path(tmp).iterdir()], ["data.json"])

    def test_atomic_text_replaces_and_leaves_no_temp(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "nested", "a.txt")
            atomic_write_text(path, "第一版")
            atomic_write_text(path, "第二版")
            self.assertEqual(Path(path).read_text(encoding="utf-8"), "第二版")
            self.assertEqual([p.name for p in Path(path).parent.iterdir()], ["a.txt"])

    def test_docx_structural_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            good = os.path.join(tmp, "good.docx")
            with zipfile.ZipFile(good, "w") as archive:
                archive.writestr("word/document.xml", "<w:document/>")
            self.assertTrue(is_valid_docx(good))
            self.assertFalse(is_valid_docx(os.path.join(tmp, "missing.docx")))
            empty = os.path.join(tmp, "empty.docx")
            Path(empty).write_bytes(b"")
            self.assertFalse(is_valid_docx(empty))
            bad = os.path.join(tmp, "bad.docx")
            Path(bad).write_bytes(b"not a zip")
            self.assertFalse(is_valid_docx(bad))


class RenderContractTests(unittest.TestCase):
    def test_template_strings_keep_leading_zero_and_type(self):
        from package.functions.render_from_docx import sanitize_template_data
        source = {
            "BasicInfo": {"EmpNo": "07003", "IDNumber": "012345678901234567"},
            "We": [{"StartTime": "2020.01"}],
            "number": 5,
        }
        ready = sanitize_template_data(source)
        self.assertEqual(ready["BasicInfo"]["EmpNo"], "07003")
        self.assertEqual(ready["BasicInfo"]["IDNumber"], "012345678901234567")
        self.assertEqual(ready["We"][0]["StartTime"], "2020.01")
        self.assertEqual(ready["number"], 5)
        self.assertIsNot(ready, source)
        self.assertIsNot(ready["BasicInfo"], source["BasicInfo"])

    def test_excel_render_legacy_symbol_exists(self):
        from package.functions import render_2_excel
        self.assertTrue(callable(render_2_excel.generate_resume_from_excel))

    def test_special_info_process_function_exposed_by_package_import(self):
        from package.functions import update_specific_jsons
        self.assertTrue(update_specific_jsons.has_special_info_module)
        self.assertTrue(callable(update_specific_jsons.process_special_info))

    def test_batch_module_project_root_is_repository_root(self):
        from package.functions import batch_render_from_docx
        self.assertEqual(Path(batch_render_from_docx.project_root).resolve(), ROOT)


class UpdateServiceTests(unittest.TestCase):
    def test_info_update_returns_actual_written_count(self):
        from package.functions import update_specific_jsons as u
        with tempfile.TemporaryDirectory() as tmp:
            excel = [{"EmpNo": "7003", "Name": "测试甲", "DepartmentLevel1": "技术中心"}]
            count = u.update_info_jsons(["7003"], excel, base_dir=tmp)
            self.assertEqual(count, 1)
            written = list((Path(tmp) / "info_json").glob("*.json"))
            self.assertEqual(len(written), 1)
            self.assertTrue(written[0].name.startswith("07003_"))
            payload = json.loads(written[0].read_text(encoding="utf-8"))
            # 磁盘格式为 {"AdditionInfo": {...}}；GUI 的 _extract_addition_info 能直接读取。
            self.assertEqual(payload["AdditionInfo"]["EmpNo"], "07003")

    def test_resume_addition_update_package_import_and_write(self):
        from package.functions import update_specific_jsons as u
        with tempfile.TemporaryDirectory() as tmp:
            modify = Path(tmp) / "modify_json"
            modify.mkdir()
            path = modify / "07003_测试甲_人员简历.json"
            payload = {"测试甲": {
                "BasicInfo": {"Name": "测试甲", "EmpNo": "07003", "WorkYears": "3"},
                "WorkExperience": [{"CompanyName": "A公司", "Position": "工程师",
                                    "JobDescription": "负责测试"}],
                "ProjectExperience": [],
                "AdditionInfo": {"Old": "old"},
            }}
            path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            excel = [{"EmpNo": "7003", "Name": "测试甲", "WorkYears": "3",
                      "DepartmentLevel1": "技术中心", "HighestEducation": "本科"}]
            count = u.update_resume_jsons(["7003"], excel, base_dir=tmp, word_dir="")
            self.assertEqual(count, 1)
            updated = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(updated["测试甲"]["AdditionInfo"]["EmpNo"], "07003")
            self.assertEqual(updated["测试甲"]["AdditionInfo"]["DepartmentLevel1"], "技术中心")


class MergeSafetyTests(unittest.TestCase):
    def test_no_global_process_kill_in_source(self):
        source = (ROOT / "package/functions/merge_files.py").read_text(encoding="utf-8")
        self.assertNotIn("subprocess.run(['taskkill'", source)
        self.assertNotIn("subprocess.run(['pkill'", source)

    def test_cleanup_never_kills_word(self):
        from package.functions.merge_files import DocumentMerger
        merger = DocumentMerger.__new__(DocumentMerger)

        class DummyLogger:
            def debug(self, *_args, **_kwargs):
                pass

        merger.logger = DummyLogger()
        self.assertIsNone(merger.cleanup_word_processes())

    def test_parse_filename_uses_rightmost_date(self):
        from package.functions.merge_files import DocumentMerger
        merger = DocumentMerger.__new__(DocumentMerger)
        bank, name, date = merger.parse_filename("某_银行人员简历_张_三_20251201.docx")
        self.assertEqual(bank, "某_银行人员简历")
        self.assertEqual(name, "张_三")
        self.assertEqual(date, "20251201")
        self.assertEqual(merger.parse_filename("abc_张_三_20251201.docx")[2], "20251201")
        self.assertEqual(merger.parse_filename("xx_姓名_short.docx"), ("", "", ""))


class ResumeValidatorTests(unittest.TestCase):
    def test_missing_or_bad_end_is_not_ongoing(self):
        from package.functions import check_resume_valid as v
        self.assertIsNone(v.parse_end_date(""))
        self.assertIsNone(v.parse_end_date("不是日期"))
        self.assertIsNotNone(v.parse_end_date("至今"))
        work = [
            {"StartTime": "2020/01", "EndTime": "", "CompanyName": "A"},
            {"StartTime": "2021/01", "EndTime": "2021/06", "CompanyName": "B"},
        ]
        self.assertEqual(v.validate_work_period_overlap(work), [])
        errors = v.validate_work_experience(work)
        self.assertTrue(any("结束时间缺失" in e for e in errors))

    def test_invalid_project_start_does_not_raise(self):
        from package.functions import check_resume_valid as v
        work = [{"StartTime": "2020/01", "EndTime": "2022/06", "CompanyName": "A"}]
        projects = [
            {"StartTime": "坏日期", "EndTime": "2021/06", "ProjectName": "P", "CompanyName": "A"},
            {"StartTime": "坏日期2", "EndTime": "2021/07", "ProjectName": "P", "CompanyName": "B"},
        ]
        errors = v.validate_project_experience(projects, work)
        self.assertTrue(any("开始时间缺失或格式错误" in e for e in errors))

    def test_project_start_before_work_is_flagged(self):
        from package.functions import check_resume_valid as v
        from dateutil.relativedelta import relativedelta
        now = __import__("datetime").datetime.now()
        start = now - relativedelta(years=5, months=1)
        years = relativedelta(now, start).years + relativedelta(now, start).months / 12
        work = [{"StartTime": start.strftime("%Y/%m")}]
        projects = [{"StartTime": (start - relativedelta(months=1)).strftime("%Y/%m")}]
        data = {"BasicInfo": {
            "WorkYears": f"{years:.1f}",
            "GraduationTime": "【全日制】" + (start - relativedelta(years=1)).strftime("%Y年%m月"),
        }}
        errors = v.validate_work_years(data, work, projects)
        self.assertTrue(any("项目开始日期早于最早工作" in e for e in errors))

    def test_project_in_last_work_month_is_not_orphan(self):
        from package.functions import check_resume_valid as v
        work = [{"StartTime": "2020/01", "EndTime": "2021/06", "CompanyName": "A"}]
        projects = [{"StartTime": "2021/06", "EndTime": "2021/06",
                     "ProjectName": "P", "CompanyName": "A"}]
        self.assertEqual(v.validate_cross_work_projects(work, projects), [])
        projects[0]["CompanyName"] = "B"
        errors = v.validate_cross_work_projects(work, projects)
        self.assertTrue(any("所属公司与工作经历不一致" in e for e in errors))


class PreviewSafetyTests(unittest.TestCase):
    def test_url_contains_access_token(self):
        from package.functions import preview_server as ps
        old_port = ps._server_port
        ps._server_port = 12345
        try:
            url = ps.get_preview_url("交通银行")
            self.assertIn("token=", url)
            self.assertIn("bank=", url)
        finally:
            ps._server_port = old_port

    def test_traversal_bank_is_rejected_before_file_access(self):
        from package.functions import preview_server as ps
        with tempfile.TemporaryDirectory() as tmp:
            ctx = ps.PreviewContext.__new__(ps.PreviewContext)
            ctx.template_dir = tmp
            ctx.render_module = object()
            with self.assertRaises(ValueError):
                ctx.render_preview_pdf("../secret")
            with self.assertRaises(ValueError):
                ctx.render_preview_pdf(os.path.abspath(os.path.join(tmp, "..", "x")))

    def test_page_template_accepts_token_placeholder(self):
        from package.functions import preview_server as ps
        page = ps._PAGE_TEMPLATE.format(options="<option>demo</option>",
                                         preview_token_literal=json.dumps("abc"))
        self.assertIn("var previewToken = \"abc\";", page)
        self.assertIn("token=", page)


if __name__ == "__main__":
    unittest.main()
