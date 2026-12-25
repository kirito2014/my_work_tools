# -*- coding: utf-8 -*-
"""简历照片第一轮：命名匹配、无裁切限幅、PDF、Word 插入与默认回退。"""
import contextlib
import hashlib
import io
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

try:
    from PIL import Image
    from docx import Document
    from package.utils import resume_photo as rp
    HAS_DEPS = True
except ImportError:
    HAS_DEPS = False


def _write_image(path, size, color=(210, 225, 245), mode="RGB"):
    path.parent.mkdir(parents=True, exist_ok=True)
    Image.new(mode, size, color).save(path)


def _fake_pdf_convert(_source, output_dir):
    pdf = Path(output_dir) / "preview.pdf"
    pdf.write_bytes(b"%PDF-test")
    return str(pdf)


@unittest.skipUnless(HAS_DEPS, "需要 Pillow/python-docx")
class PhotoNameAndMatchTests(unittest.TestCase):
    def test_parse_multiple_descriptions_and_extensions(self):
        cases = {
            "07003_示例甲1_个人证件照.jpg": ("07003", "示例甲1", "个人证件照", ".jpg"),
            "07003_示例甲1_一寸证件照.PNG": ("07003", "示例甲1", "一寸证件照", ".png"),
            "07003_示例甲1_其他描述_版本2.pdf": ("07003", "示例甲1", "其他描述_版本2", ".pdf"),
            "07003_示例甲1.png": ("07003", "示例甲1", "", ".png"),
        }
        for filename, expected in cases.items():
            candidate = rp.parse_photo_filename(filename)
            self.assertIsNotNone(candidate, filename)
            self.assertEqual(
                (candidate.emp_no, candidate.name, candidate.description_suffix, candidate.extension),
                expected,
            )
        self.assertIsNone(rp.parse_photo_filename("示例甲1.jpg"))
        self.assertIsNone(rp.parse_photo_filename("07003_示例甲1.txt"))

    def test_base_name_only_strips_trailing_digits(self):
        self.assertEqual(rp.base_name_without_digits("示例甲1"), "示例甲")
        self.assertEqual(rp.base_name_without_digits("示例甲１２"), "示例甲")
        self.assertEqual(rp.base_name_without_digits("示例2甲"), "示例2甲")
        self.assertEqual(rp.base_name_without_digits("示例甲"), "示例甲")

    def test_exact_then_base_fallback_and_no_wrong_numeric_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            _write_image(folder / "07003_示例甲1_个人证件照.jpg", (300, 420))
            _write_image(folder / "07003_示例甲_一寸证件照.png", (300, 420))
            _write_image(folder / "07003_示例甲2_镜像.jpg", (300, 420))
            _write_image(folder / "07004_示例甲1_他人.jpg", (300, 420))
            with rp.PhotoLibrary(folder) as library:
                exact = library.prepare_for_person("07003", "示例甲1")
                self.assertIsNotNone(exact)
                self.assertEqual(exact.source_path.name, "07003_示例甲1_个人证件照.jpg")
                self.assertEqual(exact.matched_by, "exact_name")

            folder2 = Path(tmp) / "fallback"
            folder2.mkdir()
            _write_image(folder2 / "07003_示例甲_一寸证件照.png", (300, 420))
            _write_image(folder2 / "07003_示例甲2_镜像.jpg", (300, 420))
            with rp.PhotoLibrary(folder2) as library:
                fallback = library.prepare_for_person("07003", "示例甲1")
                self.assertIsNotNone(fallback)
                self.assertEqual(fallback.source_path.name, "07003_示例甲_一寸证件照.png")
                self.assertEqual(fallback.matched_by, "base_name")
                # 只匹配“去掉末尾数字后的基础姓名”，不能拿其他数字版本替代；
                # 其他工号也不参与兜底，缺照片不能阻断原生成流程。
                self.assertIsNone(library.prepare_for_person("07003", "示例乙1"))
                self.assertIsNone(library.prepare_for_person("07004", "示例甲1"))
                self.assertEqual(library.invalid_count, 0)
                self.assertGreaterEqual(library.missing_count, 2)

    def test_same_name_multiple_formats_prefers_jpg_and_logs_choice(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            _write_image(folder / "07003_示例甲1_个人证件照.png", (300, 420))
            _write_image(folder / "07003_示例甲1_一寸证件照.jpg", (320, 440))
            with rp.PhotoLibrary(folder) as library:
                chosen = library.prepare_for_person("07003", "示例甲1")
                self.assertEqual(chosen.source_path.name, "07003_示例甲1_一寸证件照.jpg")
                self.assertTrue(any("多个同姓名候选" in m for m in library.messages))


@unittest.skipUnless(HAS_DEPS, "需要 Pillow/python-docx")
class PhotoGeometryTests(unittest.TestCase):
    def test_no_crop_keeps_aspect_and_never_exceeds_box(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            _write_image(folder / "07003_示例甲1.png", (800, 300))
            # 透明 PNG 合成白底，但仍不改尺寸比例。
            _write_image(folder / "07003_示例乙1.png", (400, 600), (0, 0, 0, 0), "RGBA")
            with rp.PhotoLibrary(folder, max_width_mm=25, max_height_mm=35) as library:
                wide = library.prepare_for_person("07003", "示例甲1")
                self.assertEqual((wide.pixel_width, wide.pixel_height), (800, 300))
                self.assertAlmostEqual(wide.width_mm / wide.height_mm, 800 / 300, places=1)
                self.assertLessEqual(wide.width_mm, 25.0)
                self.assertLessEqual(wide.height_mm, 35.0)
                with Image.open(wide.prepared_path) as out:
                    self.assertEqual(out.size, (800, 300))
                    self.assertEqual(out.mode, "RGB")
                tall = library.prepare_for_person("07003", "示例乙1")
                self.assertEqual((tall.pixel_width, tall.pixel_height), (400, 600))
                self.assertAlmostEqual(tall.width_mm / tall.height_mm, 400 / 600, places=2)
                self.assertLessEqual(tall.width_mm, 25.0)
                self.assertLessEqual(tall.height_mm, 35.0)

    def test_high_resolution_is_downscaled_but_not_cropped_or_mutated(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            src = folder / "07003_示例甲1_个人证件照.jpg"
            _write_image(src, (2400, 1600))
            before = hashlib.sha256(src.read_bytes()).hexdigest()
            with rp.PhotoLibrary(folder, max_long_edge=1200) as library:
                prepared = library.prepare_for_person("07003", "示例甲1")
                self.assertEqual(max(prepared.pixel_width, prepared.pixel_height), 1200)
                self.assertEqual((prepared.pixel_width, prepared.pixel_height), (1200, 800))
                self.assertAlmostEqual(prepared.width_mm / prepared.height_mm, 1.5, places=2)
                self.assertEqual(hashlib.sha256(src.read_bytes()).hexdigest(), before)
                temp_path = prepared.prepared_path
                self.assertTrue(temp_path.is_file())
            self.assertFalse(temp_path.exists())

    def test_file_byte_and_pixel_limits_produce_clear_warning(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            _write_image(folder / "07003_示例甲1.jpg", (300, 420))
            with rp.PhotoLibrary(folder, max_input_bytes=5) as library:
                self.assertIsNone(library.prepare_for_person("07003", "示例甲1"))
                self.assertEqual(library.invalid_count, 1)
                self.assertTrue(any("MB 限制" in m for m in library.messages))
            with rp.PhotoLibrary(folder, max_input_pixels=100) as library:
                self.assertIsNone(library.prepare_for_person("07003", "示例甲1"))
                self.assertTrue(any("像素限制" in m for m in library.messages))

    def test_corrupt_exact_image_falls_back_to_available_base_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "07003_示例甲1_个人证件照.jpg").write_bytes(b"not-an-image")
            _write_image(folder / "07003_示例甲_一寸证件照.jpg", (300, 420))
            with rp.PhotoLibrary(folder) as library:
                chosen = library.prepare_for_person("07003", "示例甲1")
                self.assertEqual(chosen.source_path.name, "07003_示例甲_一寸证件照.jpg")
                self.assertTrue(any("跳过不可用候选" in m for m in library.messages))


@unittest.skipUnless(HAS_DEPS, "需要 Pillow/python-docx")
class PhotoPdfTests(unittest.TestCase):
    @staticmethod
    def _make_pdf(path, pages=1, size=(120, 180)):
        import pymupdf
        doc = pymupdf.open()
        for _ in range(pages):
            page = doc.new_page(width=size[0], height=size[1])
            page.insert_text((10, 30), "photo", fontsize=12)
        doc.save(str(path))
        doc.close()

    def test_single_page_pdf_is_rasterized_to_full_page_jpeg(self):
        try:
            import pymupdf  # noqa: F401
        except ImportError:
            self.skipTest("PyMuPDF 未安装")
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            self._make_pdf(folder / "07003_示例甲1_一寸证件照.pdf")
            with rp.PhotoLibrary(folder, max_long_edge=1200) as library:
                prepared = library.prepare_for_person("07003", "示例甲1")
                self.assertIsNotNone(prepared)
                self.assertEqual(prepared.source_path.suffix, ".pdf")
                # 120×180pt 的整页在 300 DPI 下约为 500×750；整页都保留，不裁切。
                self.assertEqual((prepared.pixel_width, prepared.pixel_height), (500, 750))
                self.assertAlmostEqual(prepared.width_mm / prepared.height_mm, 120 / 180, places=2)

    def test_multipage_or_password_pdf_is_rejected_with_warning(self):
        try:
            import pymupdf  # noqa: F401
        except ImportError:
            self.skipTest("PyMuPDF 未安装")
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            self._make_pdf(folder / "07003_示例甲1_个人证件照.pdf", pages=2)
            with rp.PhotoLibrary(folder) as library:
                self.assertIsNone(library.prepare_for_person("07003", "示例甲1"))
                self.assertTrue(any("仅支持单页证件照 PDF" in m for m in library.messages))
                self.assertEqual(library.invalid_count, 1)


@unittest.skipUnless(HAS_DEPS, "需要 Pillow/python-docx")
class WordPhotoRenderTests(unittest.TestCase):
    def _template(self, path):
        doc = Document()
        doc.add_paragraph("姓名:{{ bi.name }}")
        doc.add_paragraph("{{ photo }}")
        doc.save(str(path))

    def test_word_template_embeds_photo_without_crop(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            template = folder / "photo_template.docx"
            self._template(template)
            _write_image(folder / "07003_示例甲1_一寸证件照.png", (800, 300))
            from package.functions.render_from_docx import generate_resume_from_json
            (folder / "out").mkdir()
            with rp.PhotoLibrary(folder) as library:
                prepared = library.prepare_for_person("07003", "示例甲1")
                result = generate_resume_from_json(
                    {"bi": {"name": "示例甲1"}}, str(template), str(folder / "out"),
                    "示例甲1", "测试银行", photo=prepared,
                )
                self.assertTrue(result and Path(result).is_file())
                rendered = Document(result)
                self.assertEqual(len(rendered.inline_shapes), 1)
                shape = rendered.inline_shapes[0]
                self.assertAlmostEqual(shape.width / shape.height, 800 / 300, places=1)
                text = "\n".join(p.text for p in rendered.paragraphs)
                self.assertIn("姓名:示例甲1", text)
                self.assertNotIn("{{ photo }}", text)
                media = [n for n in __import__("zipfile").ZipFile(result).namelist()
                         if n.startswith("word/media/")]
                self.assertEqual(len(media), 1)

    def test_missing_photo_or_template_without_placeholder_keeps_old_behavior(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            template = folder / "photo_template.docx"
            self._template(template)
            (folder / "out").mkdir()
            from package.functions.render_from_docx import generate_resume_from_json
            no_photo = generate_resume_from_json(
                {"bi": {"name": "示例甲1"}}, str(template), str(folder / "out"),
                "示例甲1", "测试银行", photo=None,
            )
            self.assertTrue(no_photo and Path(no_photo).is_file())
            rendered = Document(no_photo)
            self.assertEqual(len(rendered.inline_shapes), 0)
            self.assertNotIn("{{ photo }}", "\n".join(p.text for p in rendered.paragraphs))

            _write_image(folder / "07003_示例甲1.jpg", (300, 420))
            with rp.PhotoLibrary(folder) as library:
                prepared = library.prepare_for_person("07003", "示例甲1")
                plain_template = folder / "plain.docx"
                d = Document()
                d.add_paragraph("原模板:{{ bi.name }}")
                d.save(str(plain_template))
                plain = generate_resume_from_json(
                    {"bi": {"name": "示例甲1"}}, str(plain_template), str(folder / "out"),
                    "示例甲1", "测试银行", photo=prepared,
                )
                self.assertEqual(len(Document(plain).inline_shapes), 0)
                self.assertEqual("\n".join(p.text for p in Document(plain).paragraphs), "原模板:示例甲1")


@unittest.skipUnless(HAS_DEPS, "需要 Pillow/python-docx")
class BatchPhotoIntegrationTests(unittest.TestCase):
    def test_batch_default_photo_dir_is_json_dir_and_keeps_old_return_contract(self):
        import json
        from package.functions import batch_render_from_docx as b
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            working = tmp_path / "work"
            modify_dir = working / "output" / "modify_json"
            modify_dir.mkdir(parents=True)
            template = tmp_path / "photo_template.docx"
            doc = Document()
            doc.add_paragraph("姓名:{{ bi.name }}")
            doc.add_paragraph("{{ photo }}")
            doc.save(str(template))
            (modify_dir / "07003_示例甲1_人员简历.json").write_text(
                json.dumps({"示例甲1": {"BasicInfo": {"Name": "示例甲1", "EmpNo": "07003"},
                                         "WorkExperience": [], "ProjectExperience": []}},
                           ensure_ascii=False), encoding="utf-8"
            )
            # 留空 photo_dir：默认在简历 JSON 同一目录寻找照片。
            _write_image(modify_dir / "07003_示例甲_一寸证件照.jpg", (300, 420))
            old_cwd = os.getcwd()
            os.chdir(working)
            try:
                with contextlib.redirect_stdout(io.StringIO()):
                    success, failed = b.batch_generate_resumes(
                        str(modify_dir), str(template), "测试银行", "all",
                        photo_dir=None,
                    )
            finally:
                os.chdir(old_cwd)
            self.assertEqual((success, failed), (1, 0))
            outputs = list((working / "output" / "测试银行").glob("*.docx"))
            self.assertEqual(len(outputs), 1)
            self.assertEqual(len(Document(outputs[0]).inline_shapes), 1)


@unittest.skipUnless(HAS_DEPS, "需要 Pillow/python-docx")
class PreviewPhotoLinkTests(unittest.TestCase):
    def _context(self, tmp):
        from package.functions import preview_server as ps
        ctx = ps.PreviewContext.__new__(ps.PreviewContext)
        root = Path(tmp)
        ctx.base_dir = str(root)
        ctx.template_dir = str(root / "template")
        ctx.temp_dir = str(root / "temp")
        ctx.modify_json_dir = str(root / "output" / "modify_json")
        for directory in (ctx.template_dir, ctx.temp_dir, ctx.modify_json_dir, str(root / "config")):
            Path(directory).mkdir(parents=True, exist_ok=True)
        (root / "config" / "bank_list.config").write_text("测试银行\n", encoding="utf-8")
        template = root / "template" / "测试银行_简历模板.docx"
        doc = Document()
        doc.add_paragraph("预览姓名:{{ bi.name }}")
        doc.add_paragraph("{{ photo }}")
        doc.save(str(template))
        import json
        (Path(ctx.modify_json_dir) / "07003_示例甲1_人员简历.json").write_text(
            json.dumps({"示例甲": {"BasicInfo": {"Name": "示例甲", "EmpNo": "07003"}}},
                       ensure_ascii=False), encoding="utf-8")
        return ctx, root

    def test_pick_person_returns_filename_identity_when_json_name_lost_digits(self):
        with tempfile.TemporaryDirectory() as tmp:
            ctx, _root = self._context(tmp)
            person_name, _data, identity = ctx.pick_random_person()
            self.assertEqual(person_name, "示例甲")
            self.assertEqual(identity, ("07003", "示例甲1"))

    def test_preview_uses_gui_selected_photo_dir_and_embeds_photo(self):
        from package.functions import preview_server as ps
        from package.functions import render_from_docx, key_map_convert
        with tempfile.TemporaryDirectory() as tmp:
            ctx, root = self._context(tmp)
            ctx.render_module = render_from_docx
            ctx.key_map_convert = key_map_convert
            ctx.excel_render_module = None
            photos = root / "chosen_photos"
            photos.mkdir()
            _write_image(photos / "07003_示例甲1_个人证件照.jpg", (800, 300))
            old = ps._preview_photo_dir
            try:
                ps.set_photo_dir(str(photos))
                with mock.patch.object(ps, "_convert_docx_to_pdf",
                                       side_effect=_fake_pdf_convert):
                    pdf_path, person_name = ctx.render_preview_pdf("测试银行")
                self.assertEqual(person_name, "示例甲")
                self.assertTrue(Path(pdf_path).is_file())
                docx_files = list(Path(pdf_path).parent.glob("*.docx"))
                self.assertEqual(len(docx_files), 1)
                rendered = Document(docx_files[0])
                self.assertEqual(len(rendered.inline_shapes), 1)
                text = "\n".join(p.text for p in rendered.paragraphs)
                self.assertIn("预览姓名:示例甲", text)
                self.assertNotIn("{{ photo }}", text)
                __import__("shutil").rmtree(str(Path(pdf_path).parent), ignore_errors=True)
            finally:
                ps.set_photo_dir(old)

    def test_preview_without_explicit_dir_falls_back_to_json_dir_and_missing_is_safe(self):
        from package.functions import preview_server as ps
        from package.functions import render_from_docx, key_map_convert
        with tempfile.TemporaryDirectory() as tmp:
            ctx, root = self._context(tmp)
            ctx.render_module = render_from_docx
            ctx.key_map_convert = key_map_convert
            ctx.excel_render_module = None
            old = ps._preview_photo_dir
            try:
                # 未明确选择目录：默认使用简历 JSON 同目录，精确带数字姓名照片应被预览嵌入。
                ps.set_photo_dir(None)
                _write_image(Path(ctx.modify_json_dir) / "07003_示例甲1.png", (300, 420))
                with mock.patch.object(ps, "_convert_docx_to_pdf",
                                       side_effect=_fake_pdf_convert):
                    pdf_path, _ = ctx.render_preview_pdf("测试银行")
                docx_file = next(Path(pdf_path).parent.glob("*.docx"))
                self.assertEqual(len(Document(docx_file).inline_shapes), 1)
                __import__("shutil").rmtree(str(Path(pdf_path).parent), ignore_errors=True)

                # 缺照片仍能预览：只是不插入图片，不能重新抛出或阻断流程。
                with mock.patch.object(ps, "_convert_docx_to_pdf",
                                       side_effect=_fake_pdf_convert):
                    pdf_path2, _ = ctx.render_preview_pdf("测试银行")
                # 这里仍然找到上一张照片（同工号/基础姓名），清空照片后再验证缺图。
                __import__("shutil").rmtree(str(Path(pdf_path2).parent), ignore_errors=True)
                (Path(ctx.modify_json_dir) / "07003_示例甲1.png").unlink()
                with mock.patch.object(ps, "_convert_docx_to_pdf",
                                       side_effect=_fake_pdf_convert):
                    pdf_path3, _ = ctx.render_preview_pdf("测试银行")
                docx_file3 = next(Path(pdf_path3).parent.glob("*.docx"))
                self.assertEqual(len(Document(docx_file3).inline_shapes), 0)
                self.assertNotIn("{{ photo }}", "\n".join(p.text for p in Document(docx_file3).paragraphs))
                __import__("shutil").rmtree(str(Path(pdf_path3).parent), ignore_errors=True)
            finally:
                ps.set_photo_dir(old)


class GuiPhotoDirectoryTests(unittest.TestCase):
    def test_explicit_and_default_photo_directory_priority(self):
        try:
            from resume_gui_qt5 import ResumeGeneratorGUI, TextVar
        except ImportError:
            self.skipTest("PyQt5 不可用")
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            resume_dir = root / "resume_source"
            chosen_dir = root / "my_photos"
            json_dir = root / "modify_json"
            for directory in (resume_dir, chosen_dir, json_dir):
                directory.mkdir()
            dummy = SimpleNamespace(photo_folder_var=TextVar(), resume_file_path=TextVar())
            # 未选择照片文件夹：有源简历目录时跟随源简历目录。
            dummy.resume_file_path.set(str(resume_dir))
            self.assertEqual(ResumeGeneratorGUI._effective_photo_dir(dummy, str(json_dir)), str(resume_dir))
            # 源简历目录不存在/未选择时回退到简历 JSON 目录。
            dummy.resume_file_path.set(str(root / "missing_source"))
            self.assertEqual(ResumeGeneratorGUI._effective_photo_dir(dummy, str(json_dir)), str(json_dir))
            # 明确选择的照片文件夹优先级最高。
            dummy.photo_folder_var.set(str(chosen_dir))
            self.assertEqual(ResumeGeneratorGUI._effective_photo_dir(dummy, str(json_dir)), str(chosen_dir))

    def test_open_preview_pushes_current_effective_photo_dir_to_preview_server(self):
        try:
            import resume_gui_qt5 as g
        except ImportError:
            self.skipTest("PyQt5 不可用")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            photos = root / "photos"
            photos.mkdir()

            class FakeGui:
                _effective_photo_dir = g.ResumeGeneratorGUI._effective_photo_dir
                _open_preview = g.ResumeGeneratorGUI._open_preview

                def __init__(self):
                    self.photo_folder_var = g.TextVar()
                    self.resume_file_path = g.TextVar()
                    self.photo_folder_var.set(str(photos))
                    self.base_dir = str(root)
                    self._logs = []
                    self.bank_combobox = SimpleNamespace(bank_names=lambda: ["测试银行"])

                def _current_bank(self):
                    return "测试银行"

                def _log(self, message):
                    self._logs.append(message)

            fake_server = SimpleNamespace(
                get_server_port=lambda: 18899,
                set_photo_dir=mock.Mock(),
                get_preview_url=lambda bank: "http://127.0.0.1:18899/?token=t&bank=" + bank,
            )
            fake_gui = FakeGui()
            with mock.patch.object(g, "preview_server", fake_server), \
                 mock.patch.object(g.webbrowser, "open") as opened:
                fake_gui._open_preview()
            fake_server.set_photo_dir.assert_called_once_with(str(photos))
            opened.assert_called_once()
            self.assertTrue(any("预览照片目录" in line for line in fake_gui._logs))


if __name__ == "__main__":
    unittest.main()
