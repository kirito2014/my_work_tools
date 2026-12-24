# -*- coding: utf-8 -*-
"""第三轮回归：特殊字段重算、特殊更新服务、批处理 CLI 解析步骤。"""
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _person(education, school="测试大学", major="计算机", start="2020/01", old_special=None):
    data = {
        "BasicInfo": {
            "Name": "测试甲", "EmpNo": "07003", "WorkYears": "3",
            "GraduationTime": "2020年06月", "GraduationSchool": school,
            "Major": major, "HighestEducation": education,
            "Department": "技术中心", "PersonalProfile": "简介", "Title": "工程师",
        },
        "AdditionInfo": {"HighestEducation": education, "Name": "测试甲", "EmpNo": "07003"},
        "WorkExperience": [{"StartTime": start, "CompanyName": "A", "Position": "开发",
                            "JobDescription": "开发"}],
        "ProjectExperience": [],
    }
    if old_special is not None:
        data["SpecialInfo"] = old_special
    return data


class SpecialInfoTests(unittest.TestCase):
    def test_all_persons_recomputed_and_stale_generated_fields_removed(self):
        from package.functions import add_special_info as s
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "multi.json")
            old = {"Degree": "旧值", "StartWorkDate": "旧日期", "EducationList": [{"旧": 1}], "Custom": "保留"}
            payload = {
                "甲": _person("本科", old_special=dict(old)),
                "乙": _person("研究生", school="B大学", major="软件", start="2021/03", old_special=dict(old)),
            }
            Path(path).write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            self.assertTrue(s.process_special_info(path))
            result = json.loads(Path(path).read_text(encoding="utf-8"))
            self.assertEqual(result["甲"]["SpecialInfo"]["Degree"], "学士")
            self.assertEqual(result["甲"]["SpecialInfo"]["StartWorkDate"], "2020年01月")
            self.assertEqual(result["乙"]["SpecialInfo"]["Degree"], "硕士")
            self.assertEqual(result["乙"]["SpecialInfo"]["StartWorkDate"], "2021年03月")
            self.assertEqual(result["甲"]["SpecialInfo"]["Custom"], "保留")
            self.assertTrue(result["乙"]["SpecialInfo"]["EducationList"])

            # 源字段清空：不允许旧 Degree/StartWorkDate/EducationList 残留，只保留未知自定义键。
            payload["甲"] = _person("", school="", major="", start="", old_special=dict(old))
            payload["甲"]["BasicInfo"]["HighestEducation"] = ""
            payload["甲"]["BasicInfo"]["GraduationTime"] = ""
            payload["甲"]["AdditionInfo"]["HighestEducation"] = ""
            Path(path).write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            self.assertFalse(s.process_special_info(path))
            result = json.loads(Path(path).read_text(encoding="utf-8"))
            for key in ("Degree", "StartWorkDate", "EducationList"):
                self.assertNotIn(key, result["甲"]["SpecialInfo"])
            self.assertEqual(result["甲"]["SpecialInfo"]["Custom"], "保留")
            self.assertTrue(s.validate_special_info(path) is False)

    def test_empty_shell_fails_validation(self):
        from package.functions import add_special_info as s
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "empty.json")
            Path(path).write_text(json.dumps({"甲": {"SpecialInfo": {}}}, ensure_ascii=False), encoding="utf-8")
            self.assertFalse(s.validate_special_info(path))


class UpdateServiceTests(unittest.TestCase):
    def test_run_update_uses_callback_without_touching_global_streams(self):
        from package.functions import update_specific_jsons as u
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output_dir = root / "output"
            (output_dir / "modify_json").mkdir(parents=True)
            resume = {
                "测试甲": _person("本科"),
            }
            (output_dir / "modify_json" / "07003_测试甲_人员简历.json").write_text(
                json.dumps(resume, ensure_ascii=False), encoding="utf-8")
            excel = root / "fake.xlsx"
            excel.write_bytes(b"dummy")
            excel_data = [{"EmpNo": "7003", "Name": "测试甲", "HighestEducation": "本科",
                           "WorkYears": "3", "DepartmentLevel1": "技术中心"}]
            logs = []
            old_stdout = sys.stdout
            with mock.patch.object(u, "convert_excel_to_json", return_value=excel_data):
                result = u.run_update(3, "7003", str(excel), base_dir=str(output_dir), log_func=logs.append)
            self.assertIs(sys.stdout, old_stdout)
            self.assertTrue(result["success"])
            self.assertEqual(result["update_option"], 3)
            self.assertGreaterEqual(result["resume_updated"], 1)
            self.assertEqual(result["info_updated"], 1)
            self.assertTrue(any("更新完成" in line for line in logs))
            updated = json.loads((output_dir / "modify_json" / "07003_测试甲_人员简历.json").read_text(encoding="utf-8"))
            self.assertEqual(updated["测试甲"]["AdditionInfo"]["EmpNo"], "07003")
            self.assertEqual(updated["测试甲"]["SpecialInfo"]["Degree"], "学士")
            info_files = list((output_dir / "info_json").glob("*.json"))
            self.assertEqual(len(info_files), 1)

    def test_run_update_missing_excel_raises_and_cli_returns_nonzero(self):
        from package.functions import update_specific_jsons as u
        with tempfile.TemporaryDirectory() as tmp:
            missing = os.path.join(tmp, "missing.xlsx")
            with self.assertRaises(FileNotFoundError):
                u.run_update(2, "7003", missing, base_dir=tmp, log_func=lambda _m: None)
            self.assertEqual(u.main(["2", "7003", "--excel", missing]), 1)

    def test_gui_special_update_uses_service_not_global_argv_stdout(self):
        source = (ROOT / "resume_gui_qt5.py").read_text(encoding="utf-8")
        start = source.index("    def _execute_special_update(self):")
        end = source.index("    def _show_preprocess_dialog(self):", start)
        segment = source[start:end]
        self.assertIn("update_module.run_update(", segment)
        self.assertNotIn("sys.argv =", segment)
        self.assertNotIn("sys.argv.", segment)
        self.assertNotIn("sys.stdout =", segment)
        self.assertNotIn("StringIO", segment)
        module_source = (ROOT / "package/functions/update_specific_jsons.py").read_text(encoding="utf-8")
        self.assertNotIn("sys.argv =", module_source)
        self.assertNotIn("sys.stdout =", module_source)

    def test_validity_rejects_missing_required_basic_fields(self):
        from package.functions import update_specific_jsons as u
        data = {"甲": {"BasicInfo": {"Name": "甲", "EmpNo": "07003"},
                       "WorkExperience": [{"CompanyName": "A"}], "ProjectExperience": []}}
        self.assertFalse(u.check_json_data_validity(data))


class BatchCliParseTests(unittest.TestCase):
    def test_parse_resumes_folder_passes_valid_data_and_cleans_temp(self):
        from package.functions import batch_render_from_docx as b
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inbox = root / "inbox"
            inbox.mkdir()
            docx_path = inbox / "7003+测试甲.docx"
            with zipfile.ZipFile(docx_path, "w") as archive:
                archive.writestr("word/document.xml", "<w:document/>")
            result_data = {"测试甲": _person("本科")}
            old_base = b.base_dir
            old_dj, old_alt = b.dj, b.dj_alter
            b.base_dir = tmp
            b.dj = SimpleNamespace(
                extract_resume_universal=lambda _p: {"raw": True},
                convert_to_template_format=lambda _raw, _emp: result_data,
            )
            b.dj_alter = None
            try:
                stats = b.parse_resumes_in_folder(str(inbox))
                self.assertEqual(stats, {"total": 1, "success": 1, "failed": 0})
                target = root / "output" / "modify_json" / "7003_测试甲_人员简历.json"
                self.assertTrue(target.is_file())
                self.assertIn("测试甲", json.loads(target.read_text(encoding="utf-8")))
            finally:
                b.base_dir = old_base
                b.dj, b.dj_alter = old_dj, old_alt


if __name__ == "__main__":
    unittest.main()
