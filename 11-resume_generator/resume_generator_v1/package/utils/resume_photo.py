# -*- coding: utf-8 -*-
"""简历证件照的独立查找与无裁切预处理模块。

第一轮只负责为 Word 模板准备 ``photo`` 图片值：
  * 根据简历 JSON 文件名里的 ``工号`` + ``完整姓名`` 匹配照片；
  * 精确姓名找不到时，再找同工号、去掉姓名末尾数字的基础姓名；
  * 兼容 ``_个人证件照``、``_一寸证件照``、无描述后缀等命名；
  * 支持常见栅格图片，以及单页证件照 PDF；
  * 不裁切、不拉伸，只按 EXIF 摆正并在超限时等比缩小。
原始照片不会被修改，临时 JPEG 在 ``PhotoLibrary.close()`` 时删除。
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import os
from pathlib import Path
import re
import tempfile
import unicodedata
import warnings

from PIL import Image, ImageOps


# 第一轮 Word 照片占位符名与默认最大显示范围（毫米）。
PHOTO_TEMPLATE_VAR = "photo"
DEFAULT_PHOTO_MAX_WIDTH_MM = 25.0
DEFAULT_PHOTO_MAX_HEIGHT_MM = 35.0

# 输入限制：防止异常大图拖慢/占满内存；像素尺寸与文件体积均有限值。
DEFAULT_MAX_INPUT_BYTES = 50 * 1024 * 1024
DEFAULT_MAX_INPUT_PIXELS = 80_000_000
# 嵌入前将最长边限制在此范围，保留足够打印清晰度，避免整张高分辨率原图塞进 docx。
DEFAULT_MAX_OUTPUT_LONG_EDGE = 1200
DEFAULT_JPEG_QUALITY = 90
PDF_RENDER_DPI = 300

# 只列本项目在冻结版中可解码的格式；PDF 走 PyMuPDF 单页栅格化。
RASTER_EXTENSIONS = (".jpg", ".jpeg", ".png", ".bmp", ".tif", ".tiff")
PHOTO_EXTENSIONS = RASTER_EXTENSIONS + (".pdf",)
# 同一姓名存在多种格式时按此顺序确定性选择；精确姓名始终优先于基础姓名。
FORMAT_PRIORITY = {ext: index for index, ext in enumerate(RASTER_EXTENSIONS + (".pdf",))}


class PhotoError(Exception):
    """单张照片无法用于本次生成。"""


class PhotoDirectoryError(Exception):
    """照片目录整体不可用。"""


def normalize_identity(value):
    """仅用于匹配的归一化：全半角兼容、去首尾空白；不改原始姓名/工号。"""
    text = unicodedata.normalize("NFKC", str(value or "")).strip()
    return text


def _identity_key(value):
    return normalize_identity(value).casefold()


def base_name_without_digits(name):
    """去掉姓名末尾数字（支持全角数字，NFKC 后即普通数字），供工号兜底匹配。"""
    normalized = normalize_identity(name)
    return re.sub(r"\d+$", "", normalized).strip()


@dataclass(frozen=True)
class PhotoCandidate:
    path: Path
    emp_no: str
    name: str
    description_suffix: str
    extension: str


@dataclass(frozen=True)
class PreparedPhoto:
    source_path: Path
    prepared_path: Path
    width_mm: float
    height_mm: float
    pixel_width: int
    pixel_height: int
    matched_by: str              # "exact_name" 或 "base_name"


def parse_photo_filename(filename):
    """解析 ``工号_姓名[_任意描述后缀].扩展名``；不合法返回 None。

    第二个下划线之后全部属于描述后缀，可以继续包含下划线和数字，不参与身份匹配。
    """
    path = Path(filename)
    extension = path.suffix.lower()
    if extension not in PHOTO_EXTENSIONS:
        return None
    stem = path.stem
    parts = stem.split("_", 2)
    if len(parts) < 2:
        return None
    emp_no = normalize_identity(parts[0])
    name = normalize_identity(parts[1])
    if not emp_no or not name:
        return None
    suffix = parts[2] if len(parts) == 3 else ""
    return PhotoCandidate(path=path, emp_no=emp_no, name=name,
                          description_suffix=suffix, extension=extension)


def _candidate_sort_key(candidate):
    return (
        FORMAT_PRIORITY.get(candidate.extension, len(FORMAT_PRIORITY)),
        candidate.extension,
        candidate.description_suffix.casefold(),
        candidate.path.name.casefold(),
    )


def fit_dimensions_mm(pixel_width, pixel_height, max_width_mm=DEFAULT_PHOTO_MAX_WIDTH_MM,
                      max_height_mm=DEFAULT_PHOTO_MAX_HEIGHT_MM):
    """按原始比例计算不超过最大宽高的显示尺寸；绝不裁切、绝不拉伸。"""
    if pixel_width <= 0 or pixel_height <= 0:
        raise ValueError("invalid image pixel size")
    if max_width_mm <= 0 or max_height_mm <= 0:
        raise ValueError("invalid photo max dimensions")
    scale = min(float(max_width_mm) / pixel_width, float(max_height_mm) / pixel_height)
    width = pixel_width * scale
    height = pixel_height * scale
    # 保留两位小数，且不超限。
    width = max(0.01, min(float(max_width_mm), math.floor(width * 100) / 100))
    height = max(0.01, min(float(max_height_mm), math.floor(height * 100) / 100))
    return width, height


def _to_opaque_rgb(image):
    """透明图按白底合成；这只改背景，不裁剪、不改变长宽比例。"""
    has_alpha = image.mode in ("RGBA", "LA") or "transparency" in image.info
    if has_alpha:
        rgba = image.convert("RGBA")
        background = Image.new("RGB", rgba.size, (255, 255, 255))
        background.paste(rgba, mask=rgba.getchannel("A"))
        return background
    return image.convert("RGB")


def _limit_image(image, max_long_edge):
    """超限才等比缩小，小图不放大；返回新的 RGB 图。"""
    image = _to_opaque_rgb(image)
    width, height = image.size
    longest = max(width, height)
    if longest > max_long_edge:
        ratio = float(max_long_edge) / longest
        new_size = (max(1, int(round(width * ratio))), max(1, int(round(height * ratio))))
        image = image.resize(new_size, Image.Resampling.LANCZOS)
    return image


def _open_raster(path, max_bytes, max_pixels):
    try:
        size = path.stat().st_size
    except OSError as exc:
        raise PhotoError("无法读取照片文件信息") from exc
    if size <= 0:
        raise PhotoError("照片文件为空")
    if size > max_bytes:
        raise PhotoError(f"照片文件超过 {max_bytes / (1024 * 1024):g} MB 限制")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            with Image.open(str(path)) as img:
                width, height = img.size
                if width <= 0 or height <= 0:
                    raise PhotoError("照片尺寸无效")
                if width * height > max_pixels:
                    raise PhotoError(
                        f"照片像素 {width}×{height} 超过 {max_pixels:,} 像素限制"
                    )
                img.load()
                img = ImageOps.exif_transpose(img)
                return img.copy()
    except PhotoError:
        raise
    except Exception as exc:
        raise PhotoError("照片无法解码或文件已损坏") from exc


def _open_pdf_first_page(path, max_bytes, max_long_edge):
    size = path.stat().st_size if path.exists() else 0
    if size <= 0:
        raise PhotoError("PDF 文件为空")
    if size > max_bytes:
        raise PhotoError(f"PDF 文件超过 {max_bytes / (1024 * 1024):g} MB 限制")
    try:
        import pymupdf
    except ImportError as exc:
        raise PhotoError("当前环境未安装 PDF 支持（PyMuPDF）") from exc
    try:
        with pymupdf.open(str(path)) as document:
            if document.needs_pass:
                raise PhotoError("PDF 已加密，无法读取")
            if document.page_count != 1:
                raise PhotoError(
                    f"仅支持单页证件照 PDF（当前 {document.page_count} 页）"
                )
            page = document[0]
            rect = page.rect
            if rect.is_empty or rect.width <= 0 or rect.height <= 0:
                raise PhotoError("PDF 页面为空")
            # 最多按 300 DPI 且不超过输出最长边栅格化；不裁掉页面中的任何区域。
            longest_pt = max(rect.width, rect.height)
            zoom = min(PDF_RENDER_DPI / 72.0, float(max_long_edge) / longest_pt)
            pix = page.get_pixmap(
                matrix=pymupdf.Matrix(zoom, zoom), alpha=False, colorspace=pymupdf.csRGB
            )
            image = Image.frombytes("RGB", (pix.width, pix.height), pix.samples)
            return image.copy()
    except PhotoError:
        raise
    except Exception as exc:
        raise PhotoError("PDF 照片无法渲染或文件已损坏") from exc


class PhotoLibrary:
    """扫描一个照片目录并按简历身份准备临时图片。

    用法::
        with PhotoLibrary(photo_dir) as library:
            prepared = library.prepare_for_person(emp_no, display_name)

    ``prepared`` 为 ``PreparedPhoto`` 或 ``None``；处理日志保存在 ``messages``。
    """

    def __init__(self, directory, *, max_width_mm=DEFAULT_PHOTO_MAX_WIDTH_MM,
                 max_height_mm=DEFAULT_PHOTO_MAX_HEIGHT_MM,
                 max_long_edge=DEFAULT_MAX_OUTPUT_LONG_EDGE,
                 max_input_bytes=DEFAULT_MAX_INPUT_BYTES,
                 max_input_pixels=DEFAULT_MAX_INPUT_PIXELS,
                 jpeg_quality=DEFAULT_JPEG_QUALITY, temp_parent=None):
        self.directory = Path(directory).expanduser()
        if not self.directory.is_dir():
            raise PhotoDirectoryError(f"照片目录不存在或不是文件夹: {self.directory}")
        self.max_width_mm = float(max_width_mm)
        self.max_height_mm = float(max_height_mm)
        self.max_long_edge = int(max_long_edge)
        self.max_input_bytes = int(max_input_bytes)
        self.max_input_pixels = int(max_input_pixels)
        self.jpeg_quality = int(jpeg_quality)
        self.messages = []
        self.used_count = 0
        self.missing_count = 0
        self.invalid_count = 0
        self._index = {}
        self._candidate_count = 0
        self._prepared_cache = {}
        self._temp = tempfile.TemporaryDirectory(prefix="resume_photos_", dir=temp_parent)
        self._scan()

    @property
    def temp_dir(self):
        return self._temp.name

    @property
    def candidate_count(self):
        return self._candidate_count

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def close(self):
        if self._temp is not None:
            self._temp.cleanup()
            self._temp = None

    def _scan(self):
        for child in sorted(self.directory.iterdir(), key=lambda p: p.name.casefold()):
            if not child.is_file():
                continue
            candidate = parse_photo_filename(child.name)
            if candidate is None:
                continue
            emp_key = _identity_key(candidate.emp_no)
            name_key = _identity_key(candidate.name)
            candidate = PhotoCandidate(child, candidate.emp_no, candidate.name,
                                       candidate.description_suffix, candidate.extension)
            self._index.setdefault((emp_key, name_key), []).append(candidate)
            self._candidate_count += 1

    def _candidate_groups(self, emp_no, name):
        """返回 [(匹配级别, [候选])]，精确完整姓名在前，无数字基础姓名在后。"""
        emp_key = _identity_key(emp_no)
        full_name = normalize_identity(name)
        full_key = full_name.casefold()
        groups = []
        exact = self._index.get((emp_key, full_key), [])
        if exact:
            groups.append(("exact_name", sorted(exact, key=_candidate_sort_key)))
        base = base_name_without_digits(full_name)
        if base and base.casefold() != full_key:
            fallback = self._index.get((emp_key, base.casefold()), [])
            if fallback:
                groups.append(("base_name", sorted(fallback, key=_candidate_sort_key)))
        return groups

    def prepare_for_person(self, emp_no, name):
        emp_text = normalize_identity(emp_no)
        name_text = normalize_identity(name)
        if not emp_text or not name_text:
            self.missing_count += 1
            self.messages.append("[照片] 缺少工号或姓名，无法匹配照片")
            return None
        groups = self._candidate_groups(emp_text, name_text)
        if not groups:
            self.missing_count += 1
            self.messages.append(f"[照片] 未找到 {emp_text}_{name_text} 对应的照片")
            return None

        errors = []
        for matched_by, candidates in groups:
            for candidate in candidates:
                try:
                    prepared = self._prepare_candidate(candidate, matched_by)
                except Exception as exc:
                    errors.append(f"{candidate.path.name}: {exc}")
                    continue
                if len(candidates) > 1:
                    others = "、".join(c.path.name for c in candidates if c.path != candidate.path)
                    self.messages.append(
                        f"[照片提示] {emp_text}_{name_text} 有多个同姓名候选，"
                        f"已选 {candidate.path.name}；其他候选: {others}"
                    )
                if errors:
                    self.messages.append(
                        f"[照片警告] {emp_text}_{name_text} 跳过不可用候选: {'; '.join(errors)}"
                    )
                label = "完整姓名精确匹配" if matched_by == "exact_name" else "无数字姓名兜底"
                self.messages.append(f"[照片] {emp_text}_{name_text} -> {candidate.path.name}（{label}）")
                self.used_count += 1
                return prepared

        self.invalid_count += 1
        self.messages.append(
            f"[照片警告] {emp_text}_{name_text} 找到候选照片但均不可用: {'; '.join(errors)}"
        )
        return None

    def _prepare_candidate(self, candidate, matched_by):
        cache_key = (str(candidate.path.resolve()), candidate.path.stat().st_mtime_ns,
                     candidate.path.stat().st_size, self.max_width_mm, self.max_height_mm,
                     self.max_long_edge, self.max_input_bytes, self.max_input_pixels)
        prepared = self._prepared_cache.get(cache_key)
        if prepared is not None:
            return prepared
        if candidate.extension == ".pdf":
            image = _open_pdf_first_page(candidate.path, self.max_input_bytes, self.max_long_edge)
        else:
            image = _open_raster(candidate.path, self.max_input_bytes, self.max_input_pixels)
        # 旋转后图像和透明合成：不裁切、不拉伸；仅在超过最长边时等比缩小。
        image = ImageOps.exif_transpose(image)
        width, height = image.size
        if width * height > self.max_input_pixels:
            raise PhotoError(f"照片像素 {width}×{height} 超过 {self.max_input_pixels:,} 像素限制")
        image = _limit_image(image, self.max_long_edge)
        width, height = image.size
        width_mm, height_mm = fit_dimensions_mm(
            width, height, self.max_width_mm, self.max_height_mm
        )
        filename = f"photo_{len(self._prepared_cache) + 1:04d}.jpg"
        destination = Path(self.temp_dir) / filename
        try:
            image.save(destination, format="JPEG", quality=self.jpeg_quality, optimize=True)
        except Exception as exc:
            raise PhotoError("照片预处理后无法写入临时文件") from exc
        prepared = PreparedPhoto(
            source_path=candidate.path,
            prepared_path=destination,
            width_mm=width_mm,
            height_mm=height_mm,
            pixel_width=width,
            pixel_height=height,
            matched_by=matched_by,
        )
        self._prepared_cache[cache_key] = prepared
        return prepared

    def summary(self):
        return (f"[照片汇总] 匹配成功 {self.used_count} 人，缺照片 {self.missing_count} 人，"
                f"照片异常 {self.invalid_count} 人（目录: {self.directory}）")


__all__ = [
    "PHOTO_TEMPLATE_VAR", "DEFAULT_PHOTO_MAX_WIDTH_MM", "DEFAULT_PHOTO_MAX_HEIGHT_MM",
    "DEFAULT_MAX_INPUT_BYTES", "DEFAULT_MAX_INPUT_PIXELS", "DEFAULT_MAX_OUTPUT_LONG_EDGE",
    "DEFAULT_JPEG_QUALITY", "RASTER_EXTENSIONS", "PHOTO_EXTENSIONS", "FORMAT_PRIORITY",
    "PhotoError", "PhotoDirectoryError", "PhotoCandidate", "PreparedPhoto", "PhotoLibrary",
    "normalize_identity", "base_name_without_digits", "parse_photo_filename",
    "fit_dimensions_mm",
]
