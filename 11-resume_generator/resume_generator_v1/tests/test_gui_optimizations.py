# -*- coding: utf-8 -*-
"""GUI 状态/互斥回归测试（offscreen，不启动后台服务、不读写真实配置）。"""
import inspect
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from types import SimpleNamespace
from unittest import mock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

try:
    import PyQt5  # noqa: F401
    HAS_QT = True
except ImportError:
    HAS_QT = False

if HAS_QT:
    from PyQt5.QtWidgets import QApplication
    import resume_gui_qt5 as gui
    import check_ui
    import bank_management as bank_gui
    from package.utils.safety import atomic_write_json


@unittest.skipUnless(HAS_QT, "当前解释器没有 PyQt5")
class GuiStateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = QApplication.instance() or QApplication([])
        cls._old_show_info = gui.show_info
        gui.show_info = lambda *_args, **_kwargs: None

    @classmethod
    def tearDownClass(cls):
        gui.show_info = cls._old_show_info

    def bare_gui(self):
        obj = gui.ResumeGeneratorGUI.__new__(gui.ResumeGeneratorGUI)
        obj._task_guard = threading.Lock()
        obj._active_task = None
        obj._log = lambda _message: None
        return obj

    def test_task_guard_is_single_flight(self):
        obj = self.bare_gui()
        self.assertTrue(obj._begin_task("A"))
        self.assertFalse(obj._begin_task("B"))
        self.assertEqual(obj._active_task, "A")
        obj._end_task("A")
        self.assertIsNone(obj._active_task)
        self.assertTrue(obj._begin_task("B"))
        obj._end_task("B")

    def test_main_window_busy_state_disables_actions_and_restores(self):
        win = gui.ResumeGeneratorGUI()
        try:
            self.assertTrue(win._main_action_buttons)
            self.assertTrue(all(button.isEnabled() for button in win._main_action_buttons))
            self.assertTrue(win._begin_task("单元测试"))
            self.assertFalse(any(button.isEnabled() for button in win._main_action_buttons))
            self.assertIn("单元测试", win.windowTitle())
            win._end_task("单元测试")
            self.assertTrue(all(button.isEnabled() for button in win._main_action_buttons))
            self.assertEqual(win.windowTitle(), win._base_window_title)
        finally:
            win._end_task()
            win.close()

    def test_fake_generation_fallback_is_gone(self):
        worker_src = inspect.getsource(gui.ResumeGeneratorGUI._generate_worker)
        save_src = inspect.getsource(gui.ResumeGeneratorGUI._save_selected_emp_numbers)
        self.assertNotIn("_save_selected_emp_numbers(person_names", worker_src)
        self.assertNotIn("使用备用生成逻辑", worker_src)
        self.assertNotIn("success_count += 1", save_src)
        self.assertNotIn("模拟生成过程", save_src)

    def test_read_text_supports_all_and_normalizes(self):
        obj = self.bare_gui()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "ids.txt")
            Path(path).write_text("7003,张三 13800138000\n", encoding="utf-8")
            self.assertEqual(obj._read_text_file(path), ["07003"])
            Path(path).write_text("ALL", encoding="utf-8")
            self.assertEqual(obj._read_text_file(path), ["ALL"])

    def test_department_filter_exact_not_substring(self):
        obj = self.bare_gui()

        class DummyItem:
            hidden = False

            def isHidden(self):
                return self.hidden

            def setHidden(self, value):
                self.hidden = bool(value)

        class DummyTree:
            def setUpdatesEnabled(self, _value):
                pass

        a, b = DummyItem(), DummyItem()
        obj.person_tree = DummyTree()
        obj._person_rows = [
            (a, "00001", "张三", "技术中心-开发组", "技术中心-开发组", "技术中心", "开发组"),
            (b, "00002", "李四", "信息技术中心-开发组", "信息技术中心-开发组", "信息技术中心", "开发组"),
        ]
        obj._apply_filters("", "技术中心", "开发组")
        self.assertFalse(a.isHidden())
        self.assertTrue(b.isHidden())
        obj._apply_filters("", "信息技术中心", "开发组")
        self.assertTrue(a.isHidden())
        self.assertFalse(b.isHidden())

    def test_saved_selection_never_writes_fake_resume_output(self):
        obj = self.bare_gui()
        old_base = gui.base_dir
        with tempfile.TemporaryDirectory() as tmp:
            gui.base_dir = tmp
            try:
                obj._save_selected_emp_numbers(["7003", "07003", "A1"], timestamp="20260101000000")
                config_dir = Path(tmp) / "config"
                self.assertEqual((config_dir / "selected_list.txt").read_text(encoding="utf-8"), "07003,A1")
                self.assertEqual(
                    (config_dir / "selected_list_20260101000000.txt").read_text(encoding="utf-8"),
                    "07003,A1",
                )
                self.assertFalse((Path(tmp) / "output").exists())
            finally:
                gui.base_dir = old_base

    def test_main_parser_exception_falls_back_in_memory_and_writes_target(self):
        obj = self.bare_gui()
        valid = {"测试甲": {
            "BasicInfo": {"Name": "测试甲", "EmpNo": "07003", "WorkYears": "3",
                          "GraduationTime": "2020年06月", "GraduationSchool": "测试大学",
                          "Major": "计算机", "HighestEducation": "本科",
                          "Department": "技术中心", "PersonalProfile": "简介", "Title": "工程师"},
            "WorkExperience": [{"CompanyName": "A公司", "Position": "开发",
                                "JobDescription": "负责开发"}],
            "ProjectExperience": [],
        }}
        old_dj, old_alt = gui.dj, gui.dj_alter
        seen = {}

        def boom(_path):
            raise RuntimeError("坏文档结构")

        def alt(_path, write_file=True):
            seen["write_file"] = write_file
            return valid

        gui.dj = SimpleNamespace(extract_resume_universal=boom)
        gui.dj_alter = SimpleNamespace(extract_resume_alt=alt)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                target = os.path.join(tmp, "07003_测试甲_人员简历.json")
                self.assertTrue(obj._doc_to_json_file("x.docx", target, "07003"))
                self.assertIs(seen.get("write_file"), False)
                self.assertTrue(os.path.isfile(target))
                self.assertFalse(os.path.exists(os.path.join(tmp, "x_已转换.json")))
        finally:
            gui.dj, gui.dj_alter = old_dj, old_alt

    def test_source_fingerprint_controls_skip(self):
        obj = self.bare_gui()
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "7003+测试甲.docx"
            source.write_bytes(b"v1")
            target = Path(tmp) / "7003_测试甲_人员简历.json"
            atomic_write_json(str(target), {"测试甲": {"BasicInfo": {
                "Name": "测试甲", "EmpNo": "07003", "WorkYears": "3",
                "GraduationTime": "2020年06月", "GraduationSchool": "测试大学",
                "Major": "计算机", "HighestEducation": "本科",
                "Department": "技术中心", "PersonalProfile": "简介", "Title": "工程师"},
                "WorkExperience": [{"CompanyName": "A", "Position": "开发", "JobDescription": "开发"}],
                "ProjectExperience": []}})
            entry = obj._source_fingerprint(str(source))
            index = {target.name: entry}
            self.assertTrue(obj._json_file_is_valid(str(target), str(source), index))
            self.assertFalse(obj._json_file_is_valid(str(target), str(source), {}))
            source.write_bytes(b"version-2")
            os.utime(source, ns=(entry["mtime_ns"] + 2_000_000_000,) * 2)
            self.assertFalse(obj._json_file_is_valid(str(target), str(source), index))

    def test_batch_parse_fingerprint_skip_and_conflict(self):
        obj = self.bare_gui()
        obj.temp_dir = None
        obj._update_progress = lambda _v: None
        valid_body = {"BasicInfo": {"Name": "测试甲", "EmpNo": "07003", "WorkYears": "3",
                                    "GraduationTime": "2020年06月", "GraduationSchool": "测试大学",
                                    "Major": "计算机", "HighestEducation": "本科",
                                    "Department": "技术中心", "PersonalProfile": "简介", "Title": "工程师"},
                      "WorkExperience": [{"CompanyName": "A", "Position": "开发", "JobDescription": "开发"}],
                      "ProjectExperience": []}
        calls = []
        old_base = gui.base_dir
        try:
            with tempfile.TemporaryDirectory() as tmp:
                gui.base_dir = tmp
                obj.temp_dir = os.path.join(tmp, "temp")
                inbox = Path(tmp) / "inbox"
                (inbox / "a").mkdir(parents=True)
                (inbox / "b").mkdir(parents=True)
                src1 = inbox / "a" / "7003+测试甲.docx"
                src1.write_bytes(b"v1")

                def fake_parse(_doc, json_file, _emp):
                    calls.append(json_file)
                    body = json.loads(json.dumps(valid_body, ensure_ascii=False))
                    body["BasicInfo"]["Title"] = Path(_doc).read_text(encoding="utf-8", errors="ignore")
                    atomic_write_json(json_file, {"测试甲": body})
                    return True

                obj._doc_to_json_file = fake_parse
                self.assertEqual(obj._batch_convert_to_json(str(inbox)), (1, 0))
                self.assertEqual(obj._batch_convert_to_json(str(inbox)), (1, 0))
                self.assertEqual(len(calls), 1)  # 第二次内容有效且指纹一致，跳过
                self.assertEqual(os.listdir(os.path.join(tmp, "temp")), [])

                src1.write_text("version-2", encoding="utf-8")
                self.assertEqual(obj._batch_convert_to_json(str(inbox)), (1, 0))
                self.assertEqual(len(calls), 2)  # 源文件变更后重新解析
                out = Path(tmp) / "output" / "modify_json" / "7003_测试甲_人员简历.json"
                self.assertEqual(json.loads(out.read_text(encoding="utf-8"))["测试甲"]["BasicInfo"]["Title"], "version-2")

                # 同名 .docx 在不同子目录映射到同一 JSON：不能静默覆盖。
                src2 = inbox / "b" / "7003+测试甲.docx"
                src2.write_bytes(b"different")
                os.utime(src1, ns=(1_700_000_000_000_000_000,) * 2)
                self.assertEqual(obj._batch_convert_to_json(str(inbox)), (1, 1))
                after = json.loads(out.read_text(encoding="utf-8"))["测试甲"]["BasicInfo"]["Title"]
                self.assertNotEqual(after, "different")
        finally:
            gui.base_dir = old_base

    def test_check_ui_report_is_unique_path_safe_atomic(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "check_result_test.xlsx")
            rows = [{"人员名称": "测试甲", "校验结果": "示例错误", "来源文件": "a.json"}]
            check_ui.ResumeValidationDialog._save_report(rows, path)
            self.assertTrue(os.path.isfile(path))
            import pandas as pd
            df = pd.read_excel(path)
            self.assertIn("校验结果", df.columns)
            self.assertIn("来源文件", df.columns)
            self.assertEqual(df.iloc[0]["来源文件"], "a.json")
            leftovers = [n for n in os.listdir(tmp) if n.startswith(".check_result_")]
            self.assertEqual(leftovers, [])

    def test_bank_config_roundtrip_is_atomic(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = os.path.join(tmp, "config", "bank_list.config")
            with mock.patch.object(bank_gui, "BANK_LIST_CONFIG", target):
                bank_gui.BankManagementDialog._write_banks(["测试银行", "另一银行"])
                self.assertEqual(bank_gui.BankManagementDialog._read_banks(), ["测试银行", "另一银行"])
                self.assertEqual(os.listdir(os.path.dirname(target)), ["bank_list.config"])

    def test_check_ui_worker_distinguishes_invalid_from_passed_and_writes_once(self):
        dlg = check_ui.ResumeValidationDialog()
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "a.json").write_text('{"甲": {}}', encoding="utf-8")
            Path(tmp, "b.json").write_text('{"乙": {}}', encoding="utf-8")

            class FakeValidator:
                @staticmethod
                def validate_resume_data(data, _event=None):
                    if "甲" in data:
                        return [{"人员名称": "甲", "校验结果": "【重要】示例错误"}]
                    return []

            dlg._get_check_module = lambda: FakeValidator
            dlg.sig_done.disconnect()  # 避免本同步测试弹出模态完成框
            result_path = os.path.join(tmp, "result.xlsx")
            dlg._validation_thread(tmp, ["a.json", "b.json"], threading.Event(), result_path)
            self.assertTrue(os.path.isfile(result_path))
            import pandas as pd
            df = pd.read_excel(result_path)
            self.assertEqual(len(df), 1)
            self.assertEqual(df.iloc[0]["来源文件"], "a.json")
            self.assertEqual(dlg.progress_bar.value(), 100)
        dlg.deleteLater()


if __name__ == "__main__":
    unittest.main()
