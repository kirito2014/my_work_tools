# -*- mode: python ; coding: utf-8 -*-
"""get_data_from_json.py 的独立瘦身打包配置。

依赖分析（脚本直接/活动导入）：
  - 标准库：os/sys/json/time/threading/concurrent.futures/datetime/csv/tempfile；
  - PyQt5：QtCore(Qt,QUrl,QTimer,pyqtSignal)、QtGui(QDesktopServices,QColor,QPalette,QFont)、
    QtWidgets（仅 Widgets GUI）；
  - openpyxl：读写 xlsx、styles、cell.cell.ILLEGAL_CHARACTERS_RE；依赖 et_xmlfile；
  - 不再需要 ttkthemes、tkinter、pandas、numpy、Pillow、lxml、python-docx、Word/COM 等。

优化：去掉旧 spec 的 ttkthemes/未使用依赖与 Qt QML/Quick/翻译/软件 OpenGL；
运行时只携带 resources/icons/sunline.ico（窗口/任务栏图标）；不打包真实输出/设置。
旧 get_data_from_json.spec、简历数据保存工具.spec、dist 和所有旧脚本保持不变。
"""
import os
import sys
from pathlib import Path
from PyInstaller.building.datastruct import TOC

ROOT = Path(SPECPATH).resolve()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

hiddenimports = [
    "openpyxl",
    "openpyxl.styles",
    "openpyxl.cell.cell",
    "et_xmlfile",
]

excludes = [
    # 该工具不使用任何数据处理/Office 文档/旧 GUI 依赖，排除以显著减小体积。
    "pandas", "numpy", "scipy", "matplotlib", "cv2",
    "PIL", "PIL.Image", "PIL.ImageQt", "PIL.ImageTk", "PIL.ImageDraw",
    "lxml", "docx", "docxtpl", "docxcompose", "Jinja2", "jinja2",
    "comtypes", "win32com", "pythoncom", "pywintypes", "pywin32", "win32ui", "Pythonwin",
    "psutil", "tqdm", "xlrd", "xlwt", "xlutils", "ttkthemes", "tkinter", "_tkinter", "tcl", "tk",
    "turtle", "idlelib", "turtledemo",
    "setuptools", "pkg_resources", "pip", "wheel",
    "matplotlib", "IPython", "jupyter", "notebook", "pytest", "numba", "numexpr",
    "bottleneck", "tables", "pyarrow", "fastparquet", "sqlalchemy", "s3fs", "gcsfs",
    "fsspec", "odf", "bs4", "html5lib", "PySide2", "PySide6", "PyQt6",
    "unittest", "test", "pydoc", "pydoc_data", "doctest", "lib2to3", "curses", "xmlrpc",
    "resume_gui_qt", "resume_gui_qt5", "bank_management", "check_ui",
    "package.functions", "package.utils", "package.render_resumes",
    # PyQt5 未使用模块
    "PyQt5.QtQml", "PyQt5.QtQuick", "PyQt5.QtQuickWidgets", "PyQt5.QtNetwork",
    "PyQt5.QtSql", "PyQt5.QtTest", "PyQt5.QtXml", "PyQt5.QtDBus",
    "PyQt5.QtPrintSupport", "PyQt5.QtDesigner", "PyQt5.QtHelp",
    "PyQt5.QtMultimedia", "PyQt5.QtMultimediaWidgets", "PyQt5.QtOpenGL",
    "PyQt5.QtSvg", "PyQt5.QtWebSockets", "PyQt5.QtWebChannel",
    "PyQt5.QtWebEngine", "PyQt5.QtWebEngineWidgets", "PyQt5.QtWebEngineCore",
]

a = Analysis(
    [str(ROOT / "get_data_from_json.py")],
    pathex=[str(ROOT)],
    binaries=[],
    datas=[(str(ROOT / "resources" / "icons" / "sunline.ico"), "resources/icons")],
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


# 与主程序优化 spec 相同的最小 Qt Widgets 运行集。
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
        return name in _ALLOWED_QT_FILES or name.startswith("pyqt5/sip.")
    if name in {"opengl32sw.dll", "libegl.dll", "libglesv2.dll", "d3dcompiler_47.dll"}:
        return False
    return True


def _keep_data(entry):
    name = _norm(entry[0])
    if name.startswith("pyqt5/qt5/translations/") or name.startswith("pyqt5/qt5/qml/"):
        return False
    if "/translations/" in name and name.startswith("pyqt5/"):
        return False
    return not name.endswith((".pyc", ".pyo"))


a.binaries = TOC([entry for entry in a.binaries if _keep_binary(entry)])
a.datas = TOC([entry for entry in a.datas if _keep_data(entry)])

pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name="简历数据提取工具_优化版",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    runtime_tmpdir=None,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    version=str(ROOT / "version_info.txt"),
    icon=[str(ROOT / "resources" / "icons" / "sunline.ico")],
)
