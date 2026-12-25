# -*- coding: utf-8 -*-
"""打包瘦身相关回归：移除 active pandas/numpy、轻量 Excel 读取、懒加载预览。"""
import ast
import contextlib
import inspect
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


ACTIVE_SOURCE_FILES = [
    "resume_gui_qt5.py", "bank_management.py", "check_ui.py",
    "package/functions/doc_2_json.py", "package/functions/doc_2_json_alter.py",
    "package/functions/doc_converter.py", "package/functions/render_from_docx.py",
    "package/functions/render_2_excel.py", "package/functions/key_map_convert.py",
    "package/functions/batch_render_from_docx.py", "package/functions/merge_files.py",
    "package/functions/preview_server.py", "package/functions/get_emp_list.py",
    "package/functions/excel_2_info_json.py", "package/functions/add_special_info.py",
    "package/functions/update_specific_jsons.py", "package/functions/check_resume_valid.py",
    "package/utils/excel_reader.py", "package/utils/excel_helper.py",
    "package/utils/safety.py", "package/utils/template_resolver.py",
    "package/utils/icon_converter.py", "package/utils/resume_photo.py",
]


class DependencySlilmTests(unittest.TestCase):
    def test_active_modules_do_not_import_pandas_or_numpy(self):
        offenders = []
        for relative in ACTIVE_SOURCE_FILES:
            tree = ast.parse((ROOT / relative).read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                names = []
                if isinstance(node, ast.Import):
                    names = [a.name.split(".")[0] for a in node.names]
                elif isinstance(node, ast.ImportFrom) and node.module:
                    names = [node.module.split(".")[0]]
                if any(name in ("pandas", "numpy") for name in names):
                    offenders.append((relative, node.lineno))
        self.assertEqual(offenders, [])

    def test_excel_reader_and_emp_list_work_without_pandas_values(self):
        from openpyxl import Workbook
        from package.utils.excel_reader import ExcelReader
        from package.functions import get_emp_list
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "roster.xlsx")
            wb = Workbook()
            ws = wb.active
            ws.title = "人员表"
            ws.append(["员工编号", "姓名", "一级部门", "二级部门"])
            ws.append([7003.0, "测试甲", "技术中心", "开发组"])
            ws.append([None, "忽略", "技术中心", "开发组"])
            wb.save(path)
            reader = ExcelReader(path)
            first = reader.read_first_sheet()
            self.assertEqual(first["headers"][:2], ["员工编号", "姓名"])
            self.assertEqual(len(first["data"]), 2)
            named = reader.read_excel("人员表")
            self.assertEqual(len(named["data"]), 2)
            with contextlib.redirect_stdout(io.StringIO()):
                employees = get_emp_list.get_employee_info(path)
            self.assertEqual(len(employees), 1)
            self.assertEqual(employees[0]["EmpNo"], "07003")
            self.assertEqual(employees[0]["JobName"], "测试甲")
            self.assertEqual(employees[0]["Level1Dept"], "技术中心")
            self.assertEqual(employees[0]["Level2Dept"], "开发组")


class LazyPreviewSourceTests(unittest.TestCase):
    def test_initialize_backend_does_not_eagerly_start_preview(self):
        full_source = (ROOT / "resume_gui_qt5.py").read_text(encoding="utf-8")
        start = full_source.index("    def initialize_backend(self):")
        end = full_source.index("    def _start_preview_server(self):", start)
        source = full_source[start:end]
        self.assertNotIn("self._start_preview_server()", source)
        self.assertIn("按需启动", source)
        preview = __import__("package.functions.preview_server", fromlist=["x"])
        start_source = inspect.getsource(preview.start_server_background)
        self.assertNotIn("_warmup_word_com()", start_source)


if __name__ == "__main__":
    unittest.main()
