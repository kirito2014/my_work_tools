# -*- mode: python ; coding: utf-8 -*-
"""独立优化版打包配置。

相对旧 简历生成器.spec：
1) 只携带运行必需的数据：30 家银行实际可解析的模板、两款默认配置和银行 Logo；
   不打包 output/input/logs、历史人员名单、selected_list、临时文件和非模板杂物。
2) 活动链路不再依赖 pandas/numpy（Excel 改 openpyxl/xlrd），从包中排除；
   Pillow 去掉 avif/webp 可选编解码扩展，pywin32 去掉未使用的 Pythonwin。
3) PyQt5 只保留 Widgets GUI 所需的 Core/Gui/Widgets/Qt 插件，
   去掉 Qml/Quick/Network/Sql/Svg、翻译文件、QML 与 OpenGL 软件渲染 DLL。
4) 旧 spec、旧 dist、旧脚本均不改；本配置输出独立名称 简历生成器_优化版.exe。
"""
import os
import posixpath
import sys
from pathlib import Path
from PyInstaller.building.datastruct import TOC

ROOT = Path(SPECPATH).resolve()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from package.utils.template_resolver import resolve_bank_template

BANKS = [line.strip() for line in (ROOT / "config" / "bank_list.config").read_text(encoding="utf-8").splitlines()
         if line.strip()]
TEMPLATE_ROOT = ROOT / "template"

datas = []
# 仅带默认配置，绝不把用户 emp_list/selected_list/刷新标志打进安装包。
for config_name in ("bank_list.config", "case_sample.config"):
    config_file = ROOT / "config" / config_name
    if config_file.is_file():
        datas.append((str(config_file), "config"))

# 银行 Logo 只取与已配置银行同名且 GUI 实际支持的 ico/png。
bank_pics = ROOT / "resources" / "bank_pics"
if bank_pics.is_dir():
    for logo in sorted(bank_pics.iterdir()):
        if logo.is_file() and logo.suffix.lower() in (".ico", ".png") and logo.stem in BANKS:
            datas.append((str(logo), "resources/bank_pics"))

icon_path = ROOT / "resources" / "icons" / "sunline.ico"
if icon_path.is_file():
    datas.append((str(icon_path), "resources/icons"))

# 与正式生成/预览共用的模板解析器：每家银行只带实际选中的一份模板。
included_templates = set()
for bank in BANKS:
    template_path = resolve_bank_template(str(TEMPLATE_ROOT), bank)
    if not template_path:
        print(f"[优化spec] 警告: 银行无可用模板，不打包: {bank}")
        continue
    template_path = Path(template_path).resolve()
    if template_path in included_templates:
        continue
    included_templates.add(template_path)
    relative = template_path.relative_to(TEMPLATE_ROOT)
    directory = relative.parent.as_posix()
    destination = "template" if directory == "." else posixpath.join("template", directory)
    datas.append((str(template_path), destination))

hiddenimports = [
    "package.functions.doc_2_json",
    "package.functions.doc_2_json_alter",
    "package.functions.doc_converter",
    "package.functions.render_from_docx",
    "package.functions.render_2_excel",
    "package.functions.key_map_convert",
    "package.functions.batch_render_from_docx",
    "package.functions.get_emp_list",
    "package.functions.excel_2_info_json",
    "package.functions.add_special_info",
    "package.functions.update_specific_jsons",
    "package.functions.check_resume_valid",
    "package.functions.merge_files",
    "package.functions.preview_server",
    "package.utils.excel_reader",
    "package.utils.excel_helper",
    "package.utils.safety",
    "package.utils.template_resolver",
    "package.utils.icon_converter",
    "package.utils.resume_photo",
    "pymupdf",
    "bank_management",
    "bank_selector",
    "check_ui",
    "pythoncom",
    "pywintypes",
    "win32com.client",
    "win32com.client.gencache",
]

# 只排除不参与活动入口的模块/旧脚本依赖与明确多余的大型可选依赖。
# 注意：不删除源文件；这里只影响“打进优化包”的内容。
excludes = [
    "pandas", "numpy",
    "package.functions.excel_2_json", "excel_2_json",
    "package.functions.docxResume2DF_v2", "package.functions.tools",
    "package.functions.render_from_excel", "render_from_excel",
    "package.render_resumes", "render_resumes", "not_use_resume_gui",
    "matplotlib", "scipy", "cv2", "IPython", "jupyter", "notebook", "pytest",
    "numba", "numexpr", "bottleneck", "tables", "pyarrow", "fastparquet",
    "sqlalchemy", "s3fs", "gcsfs", "fsspec", "odf", "bs4", "html5lib",
    "PySide2", "PySide6", "PyQt6", "tkinter", "_tkinter", "tcl", "tk",
    "unittest", "test", "pydoc", "pydoc_data", "doctest",
    "win32ui", "Pythonwin", "pywin", "win32com.ui",
    "PIL.ImageQt", "PIL.ImageTk", "PIL.ImageShow",
    "PIL.AvifImagePlugin", "PIL.WebPImagePlugin",
    "PyQt5.QtQml", "PyQt5.QtQuick", "PyQt5.QtQuickWidgets", "PyQt5.QtNetwork",
    "PyQt5.QtSql", "PyQt5.QtTest", "PyQt5.QtXml", "PyQt5.QtDBus",
    "PyQt5.QtPrintSupport", "PyQt5.QtDesigner", "PyQt5.QtHelp",
    "PyQt5.QtMultimedia", "PyQt5.QtMultimediaWidgets", "PyQt5.QtOpenGL",
    "PyQt5.QtSvg", "PyQt5.QtWebSockets", "PyQt5.QtWebChannel",
    "PyQt5.QtWebEngine", "PyQt5.QtWebEngineWidgets", "PyQt5.QtWebEngineCore",
]

a = Analysis(
    [str(ROOT / "resume_gui_qt5.py")],
    pathex=[str(ROOT)],
    binaries=[],
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=excludes,
    noarchive=False,
    optimize=2,
)


def _norm(name):
    return str(name).replace("\\", "/").lower()


# PyQt5 允许保留的运行文件白名单（Windows Qt Widgets 最小集合）。
_ALLOWED_QT_FILES = {
    "pyqt5/qtcore.pyd", "pyqt5/qtgui.pyd", "pyqt5/qtwidgets.pyd",
    "pyqt5/qt5/bin/qt5core.dll", "pyqt5/qt5/bin/qt5gui.dll", "pyqt5/qt5/bin/qt5widgets.dll",
    "pyqt5/qt5/bin/msvcp140.dll", "pyqt5/qt5/bin/msvcp140_1.dll",
    "pyqt5/qt5/bin/vcruntime140.dll", "pyqt5/qt5/bin/vcruntime140_1.dll",
    "pyqt5/qt5/plugins/platforms/qwindows.dll", "pyqt5/qt5/plugins/platforms/qoffscreen.dll",
    "pyqt5/qt5/plugins/styles/qwindowsvistastyle.dll",
    "pyqt5/qt5/plugins/imageformats/qico.dll", "pyqt5/qt5/plugins/imageformats/qjpeg.dll",
    "pyqt5/qt5/plugins/imageformats/qgif.dll", "pyqt5/qt5/plugins/imageformats/qpng.dll",
}


def _keep_binary(entry):
    name = _norm(entry[0])
    if name.startswith("pyqt5/"):
        # sip 的扩展名随 Python ABI 变化，用前缀匹配。
        if name in _ALLOWED_QT_FILES or name.startswith("pyqt5/sip."):
            return True
        return False
    # 去掉未使用的 Pythonwin / 图像可选编解码 / 非活动数值栈。
    if name.startswith(("pythonwin/", "numpy/", "numpy.libs/", "pandas/", "pandas.libs/")):
        return False
    if name.startswith("pil/_avif") or name.startswith("pil/_webp") or name.startswith("pil/_imagingtk"):
        return False
    if name.startswith(("pythonwin", "mfc140u")) or name in {"mfc140u.dll", "win32ui.pyd"}:
        return False
    if name in {"opengl32sw.dll", "libegl.dll", "libglesv2.dll", "d3dcompiler_47.dll"}:
        return False
    return True


def _keep_data(entry):
    name = _norm(entry[0])
    if name.startswith("pyqt5/qt5/translations/") or name.startswith("pyqt5/qt5/qml/"):
        return False
    if "/translations/" in name and name.startswith("pyqt5/"):
        return False
    # 去掉临时/缓存字节码类条目（如有）。
    if name.endswith((".pyc", ".pyo")):
        return False
    return True


a.binaries = TOC([entry for entry in a.binaries if _keep_binary(entry)])
a.datas = TOC([entry for entry in a.datas if _keep_data(entry)])

pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name="简历生成器_优化版",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    runtime_tmpdir=None,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    version=str(ROOT / "version_info.txt"),
    icon=[str(ROOT / "resources" / "icons" / "sunline.ico")],
)
