# -*- coding: utf-8 -*-
"""填写示例配置：短键、Jinja 语法及实际 docxtpl 渲染回归。"""
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jinja2 import Environment


class CaseSampleConfigTests(unittest.TestCase):
    def setUp(self):
        self.path = ROOT / "config" / "case_sample.config"
        self.data = json.loads(self.path.read_text(encoding="utf-8"))
        self.tabs = ("personal_info", "education", "work_experience",
                     "project_experience", "skills", "update_log")

    def test_all_example_tabs_have_valid_short_key_jinja(self):
        env = Environment(autoescape=False)
        for key in self.tabs:
            self.assertIn(key, self.data)
            text = self.data[key]["content"]
            self.assertTrue(text.strip(), key)
            env.parse(text.replace("{%tr ", "{% "))
            # 默认批生成/预览只传 key_map_convert 后的短键。
            for long_key in ("BasicInfo", "WorkExperience", "ProjectExperience",
                             "WorkAbility", "AdditionInfo", "SpecialInfo"):
                self.assertNotRegex(text, rf"\{{\{{\s*{long_key}\.")
        self.assertIn("{{ photo }}", self.data["personal_info"]["content"])

    def test_sample_includes_current_photo_fields_durations_and_fix_notes(self):
        self.assertIn("{{ ai.email }}", self.data["personal_info"]["content"])
        self.assertIn("{{ ai.plc }}", self.data["personal_info"]["content"])
        self.assertIn("☑ 男　☐ 女", self.data["personal_info"]["content"])
        self.assertIn("{{ (ai | default({})).years | default(0, true) | float | round | int }}",
                      self.data["personal_info"]["content"])
        self.assertIn("{{ si.degree if si is defined and si.degree else '—' }}",
                      self.data["personal_info"]["content"])
        self.assertIn("work.dur", self.data["work_experience"]["content"])
        self.assertIn("prj.dur", self.data["project_experience"]["content"])
        self.assertIn("selectattr('type', 'equalto', '最高学历')", self.data["education"]["content"])
        self.assertIn("selectattr('type', 'equalto', '第一学历')", self.data["education"]["content"])
        self.assertNotIn("| rstrip", self.data["skills"]["content"])
        self.assertNotIn("'<br>'", self.data["skills"]["content"])

    def test_examples_render_without_leftover_tags_including_empty_education(self):
        data = {
            "bi": {"emp": "07003", "name": "示例甲1", "work": 13,
                   "grad": "2012年6月", "school": "示例大学", "major": "电子商务",
                   "edu": "本科", "dept": "技术中心", "title": "工程师",
                   "profile": "第一段 第二段"},
            "ai": {"dept1": "技术中心", "dept2": "开发组", "pos": "工程师",
                   "job": "技术类", "level": "四级C", "email": "demo@example.com",
                   "status": "在职", "entry": "2020-01-01", "first": "2020-01-01",
                   "years": "11.36", "work": "14.01", "pay": "示例公司", "loc": "北京",
                   "gender": "男", "birth": "1987-01-01", "age": "38.8",
                   "pol": "中国共产党党员", "id": "012345678901234567",
                   "plc": "示例省", "phone": "13800000000", "grad": "2012年6月",
                   "school": "示例大学", "edu": "本科", "major": "电子商务",
                   "legal": "示例法人"},
            "we": [{"start": "2020-01", "end": "2021-06", "comp": "示例甲公司",
                    "pos": "工程师", "desc": "负责示例系统开发", "dur": 17}],
            "pe": [{"start": "2020-06", "end": "2021-06", "proj": "示例项目",
                    "role": "开发工程师", "desc": "完成示例模块", "dur": 12}],
            "wa": {"skill": "业务分析", "cert": "示例证书",
                   "train": "培训一 培训二", "tags": "Java、SQL"},
            "si": {"degree": "学士", "workdt": "2012-07-01",
                   "edu": [{"type": "最高学历", "grad": "2012年6月",
                            "school": "示例大学", "major": "电子商务", "edu": "本科"},
                           {"type": "第一学历", "grad": "2008年6月",
                            "school": "示例学院", "major": "计算机", "edu": "大专"}]},
            "photo": "<photo>",
        }
        env = Environment(autoescape=False)
        for key in ("personal_info", "education", "work_experience",
                    "project_experience", "skills"):
            source = self.data[key]["content"].replace("{%tr ", "{% ")
            rendered = env.from_string(source).render(**data)
            self.assertNotIn("{{", rendered, key)
            self.assertNotIn("{%", rendered, key)
        personal = env.from_string(self.data["personal_info"]["content"]).render(**data)
        self.assertIn("<photo>", personal)
        self.assertIn("☑ 男　☐ 女", personal)
        self.assertIn("司龄（取整）：11 年", personal)
        education = env.from_string(self.data["education"]["content"]).render(**data)
        self.assertIn("最高学历：2012年6月 毕业于 示例大学", education)
        self.assertIn("第一学历：2008年6月 毕业于 示例学院", education)
        self.assertNotIn("\\n", education)
        skills = env.from_string(self.data["skills"]["content"]).render(**data)
        self.assertNotIn("\\n", skills)
        self.assertIn("培训一\n培训二", skills)

        # 教育经历为空时示例不能抛异常（某些人员没有 SpecialInfo.EducationList）。
        empty_edu = dict(data, si={"degree": "", "workdt": "", "edu": []})
        env.from_string(self.data["education"]["content"]).render(**empty_edu)

    def test_examples_render_in_real_docx(self):
        try:
            from docx import Document
            from docxtpl import DocxTemplate
        except ImportError:
            self.skipTest("docxtpl/python-docx 不可用")
        data = {"bi": {"name": "示例甲1", "profile": "第一段 第二段"},
                "ai": {"gender": "男"}, "wa": {"train": "培训一 培训二"},
                "photo": "（照片占位）"}
        with tempfile.TemporaryDirectory() as tmp:
            for key in ("personal_info", "skills"):
                template = Path(tmp) / f"{key}.docx"
                output = Path(tmp) / f"{key}_out.docx"
                doc = Document()
                doc.add_paragraph(self.data[key]["content"])
                doc.save(str(template))
                tpl = DocxTemplate(str(template))
                tpl.render(data)
                tpl.save(str(output))
                text = "\n".join(p.text for p in Document(str(output)).paragraphs)
                self.assertNotIn("{{", text)
                self.assertNotIn("{%", text)


if __name__ == "__main__":
    unittest.main()
