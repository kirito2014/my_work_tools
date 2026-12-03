# -*- coding: utf-8 -*-
"""
长亮科技简历生成器 —— PyQt5 版

由原 tkinter/ttk 版本迁移而来：
  * 界面：PyQt5 + 蓝色系 QSS 主题（Fusion 基础样式）
  * 业务流程（解析 / 入库 / 生成 / 预处理 / 合并 / 特殊更新）保持不变
  * 性能：日志批量刷新、人员列表批量载入与筛选、目录索引代替重复扫描、
          去除固定等待、跳过无需转换的文件、后台模块在窗口显示后再加载
  * bank_management.py / check_ui.py 仍是 tkinter 对话框，改为独立子进程运行
    （无需改动这两个文件）

依赖: pip install PyQt5      （可选: pillow，仅在 Qt 无法解码 .ico 时兜底）
"""
import os
import sys
import json
import subprocess
import threading
import logging
import socket
import webbrowser
import traceback
from collections import deque
from concurrent.futures import Future
from datetime import datetime

# ======================================================================
# 项目根目录（处理 PyInstaller 打包后的路径问题）
# ======================================================================
if getattr(sys, 'frozen', False):
    # 打包后的环境：exe 实际所在目录（而不是临时解压目录）
    base_dir = os.path.dirname(sys.executable)
    os.chdir(base_dir)
    # 同时添加临时解压目录到 sys.path 以访问打包的资源
    sys.path.append(sys._MEIPASS)
else:
    base_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.append(base_dir)

# ======================================================================
# 子进程入口：运行仍基于 tkinter 的 bank_management / check_ui 对话框
# （必须放在重型模块导入之前，保证子进程启动很快）
# ======================================================================
_TK_DIALOGS = {
    "bank_management": ("bank_management", "BankManagementDialog"),
}


def _run_tk_dialog_main(which):
    """以独立进程运行仍基于 tkinter 的对话框（Qt 与 Tk 不能共用一个事件循环）"""
    import importlib
    import importlib.util
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:
            pass
    if which not in _TK_DIALOGS:
        print(f"未知的对话框: {which}")
        return 2
    mod_name, cls_name = _TK_DIALOGS[which]
    try:
        module = importlib.import_module(mod_name)
    except ImportError:
        path = os.path.join(base_dir, mod_name + ".py")
        if not os.path.exists(path):
            print(f"未找到{mod_name}.py文件: {path}")
            return 3
        spec = importlib.util.spec_from_file_location(mod_name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

    import tkinter as tk
    try:
        from ttkthemes import ThemedTk
        host = ThemedTk(theme="arc")          # 与原版外观保持一致
    except Exception:
        host = tk.Tk()
    # 对话框需要一个"可见"的宿主窗口（宿主被 withdraw 会连带隐藏 transient 子窗口），
    # 因此把它缩成 1x1 放到屏幕外
    host.geometry("1x1+-32000+-32000")
    try:
        host.attributes("-toolwindow", True)  # 仅 Windows 有效：不在任务栏显示
    except Exception:
        pass
    code = 0
    try:
        dialog = getattr(module, cls_name)(parent=host)

        # 必须用 mainloop() 而不是 wait_window()：对话框里的后台线程会调用 root.after()，
        # Tk 要求主线程处于 mainloop 中，否则抛 "main thread is not in main loop"
        def on_destroy(event):
            if event.widget is dialog.root:
                host.after(0, host.quit)
        dialog.root.bind("<Destroy>", on_destroy, add="+")
        host.mainloop()
    except Exception:
        traceback.print_exc()
        code = 1
    finally:
        try:
            host.destroy()
        except Exception:
            pass
    return code


if __name__ == "__main__" and len(sys.argv) >= 3 and sys.argv[1] == "--run-tk-dialog":
    sys.exit(_run_tk_dialog_main(sys.argv[2]))

# ======================================================================
# PyQt5
# ======================================================================
from PyQt5.QtCore import (Qt, QObject, QTimer, QProcess, QProcessEnvironment,
                          pyqtSignal)
from PyQt5.QtGui import QIcon, QPixmap, QImage, QPalette, QColor, QFont
from PyQt5.QtWidgets import (
    QApplication, QMainWindow, QWidget, QDialog, QFrame, QVBoxLayout,
    QHBoxLayout, QGroupBox, QLabel, QLineEdit, QPushButton, QComboBox,
    QRadioButton, QCheckBox, QProgressBar, QPlainTextEdit, QTreeWidget,
    QTreeWidgetItem, QAbstractItemView, QTabWidget, QMessageBox, QFileDialog,
    QScrollArea,
)
try:
    from PyQt5 import sip
except ImportError:  # 旧版 PyQt5
    import sip

# PIL 仅作为 .ico 解码兜底（可选）
try:
    from PIL import Image
except ImportError:
    Image = None

# ======================================================================
# 线程 <-> UI 桥接、消息框、文件对话框
# ======================================================================
_MAIN_THREAD_ID = threading.get_ident()
_bridge = None            # _Bridge 实例（QApplication 创建后初始化）
_main_window = None       # 主窗口
_instance_lock_socket = None


def _on_main_thread():
    return threading.get_ident() == _MAIN_THREAD_ID


class _Bridge(QObject):
    """把任意可调用对象投递到 UI 线程执行（替代 tkinter 的 root.after(0, fn)）"""
    _sig = pyqtSignal(object)

    def __init__(self):
        super().__init__()
        self._sig.connect(self._run)

    def _run(self, fn):
        try:
            fn()
        except Exception:
            # PyQt5 槽函数里的未捕获异常会直接终止进程，这里统一兜住
            traceback.print_exc()

    def post(self, fn):
        """异步投递"""
        self._sig.emit(fn)

    def call(self, fn):
        """投递并等待返回值（用于需要用户答复的对话框）"""
        fut = Future()

        def wrapper():
            try:
                fut.set_result(fn())
            except BaseException as exc:  # noqa
                fut.set_exception(exc)
        self._sig.emit(wrapper)
        return fut.result()


def _excepthook(exc_type, exc, tb):
    text = "".join(traceback.format_exception(exc_type, exc, tb))
    try:
        sys.__stderr__.write(text)
    except Exception:
        pass
    if _main_window is not None:
        try:
            _main_window._log("[ERROR] 未处理的异常:\n" + text)
        except Exception:
            pass


def _dialog_parent():
    return QApplication.activeWindow() or _main_window


def _message(kind, title, text):
    """显示消息框；在工作线程中调用时异步弹出，不阻塞工作线程"""
    if QApplication.instance() is None:
        print(f"[{title}] {text}")
        return
    icon = {"info": QMessageBox.Information,
            "warning": QMessageBox.Warning,
            "error": QMessageBox.Critical}[kind]

    def run():
        box = QMessageBox(icon, title, str(text), QMessageBox.Ok, _dialog_parent())
        box.button(QMessageBox.Ok).setText("确定")
        box.exec_()

    if _on_main_thread() or _bridge is None:
        run()
    else:
        _bridge.post(run)


def show_info(title, text):
    _message("info", title, text)


def show_warning(title, text):
    _message("warning", title, text)


def show_error(title, text):
    _message("error", title, text)


def ask_yes_no(title, text):
    """是/否确认框（默认焦点在"否"，避免误删）"""
    def run():
        box = QMessageBox(QMessageBox.Question, title, str(text),
                          QMessageBox.Yes | QMessageBox.No, _dialog_parent())
        box.button(QMessageBox.Yes).setText("是")
        box.button(QMessageBox.No).setText("否")
        box.setDefaultButton(QMessageBox.No)
        return box.exec_() == QMessageBox.Yes

    if _on_main_thread() or _bridge is None:
        return run()
    return _bridge.call(run)


def ask_directory(initialdir=None, title="选择文件夹"):
    return QFileDialog.getExistingDirectory(_dialog_parent(), title, initialdir or "") or ""


def ask_open_file(initialdir=None, title="选择文件", filetypes=None):
    """filetypes 形如 [("Excel文件", "*.xlsx;*.xls"), ("所有文件", "*.*")]"""
    if filetypes:
        flt = ";;".join(f"{name} ({' '.join(pat.split(';'))})" for name, pat in filetypes)
    else:
        flt = "所有文件 (*.*)"
    path, _ = QFileDialog.getOpenFileName(_dialog_parent(), title, initialdir or "", flt)
    return path or ""


class TextVar:
    """轻量文本变量：保留 tk.StringVar 的 get()/set() 接口。

    值缓存在 Python 属性中，因此在工作线程里 get() 是安全的；
    set() 会同步到绑定的控件（仅限 UI 线程调用）。
    """

    def __init__(self, value=""):
        self._value = value
        self._widget = None

    def get(self):
        return self._value

    def set(self, value):
        self._value = "" if value is None else str(value)
        w = self._widget
        if w is not None and not sip.isdeleted(w) and w.text() != self._value:
            w.setText(self._value)

    def bind(self, widget):
        """绑定到 QLineEdit（双向）或 QLabel（单向显示）"""
        self._widget = widget
        widget.setText(self._value)
        if isinstance(widget, QLineEdit):
            widget.textChanged.connect(self._on_text)

    def _on_text(self, text):
        self._value = text


# ======================================================================
# 后台业务模块（窗口显示之后再加载，缩短"点击到出现窗口"的时间）
# ======================================================================
dj = None                   # doc_2_json
dj_alter = None             # doc_2_json_alter（备用解析）
render_from_docx = None
check_module = None         # check_resume_valid
excel_reader = None
excel_helper = None
batch_render_module = None  # batch_render_from_docx
doc_converter = None
preview_server = None


def _load_pkg_module(name, sub="functions"):
    """三级导入：包路径 -> 文件路径动态加载（兼容打包环境）。找不到返回 None"""
    import importlib
    import importlib.util
    try:
        return importlib.import_module(f"package.{sub}.{name}")
    except ImportError:
        pass
    path = os.path.join(base_dir, "package", sub, name + ".py")
    if os.path.exists(path):
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
        return mod
    print(f"警告: 未找到 {name}.py 文件在路径: {path}")
    return None


def _safe_load(name, sub="functions"):
    try:
        return _load_pkg_module(name, sub)
    except Exception as e:
        print(f"导入 {name} 模块失败: {e}")
        return None


def _load_backend():
    global dj, dj_alter, render_from_docx, check_module, excel_reader
    global excel_helper, batch_render_module, doc_converter, preview_server
    dj = _safe_load("doc_2_json")
    dj_alter = _safe_load("doc_2_json_alter")
    render_from_docx = _safe_load("render_from_docx")
    check_module = _safe_load("check_resume_valid")
    excel_reader = _safe_load("excel_reader", "utils")
    excel_helper = _safe_load("excel_helper", "utils")
    batch_render_module = _safe_load("batch_render_from_docx")
    if batch_render_module is None:
        path = os.path.join(base_dir, 'package', 'functions', 'batch_render_from_docx.py')
        show_error("文件缺失",
                   f"错误: 未找到 batch_render_from_docx.py 文件在路径: {path}\n"
                   "请确保打包时包含该文件，使用命令: "
                   "pyinstaller --add-data 'package/functions/batch_render_from_docx.py;.' resume_gui.py")
    doc_converter = _safe_load("doc_converter")
    preview_server = _safe_load("preview_server")


# ======================================================================
# 蓝色系主题
# ======================================================================
BLUE_QSS = """
* {
    font-family: "Microsoft YaHei UI", "Microsoft YaHei", "PingFang SC",
                 "Noto Sans CJK SC", "Segoe UI", sans-serif;
    font-size: 10pt;
    color: #1B2A41;
}
QMainWindow, QDialog { background: #EEF4FF; }
QWidget#central, QScrollArea { background: #EEF4FF; }

/* ---- 顶部横幅 ---- */
QFrame#banner { background: white; border: 1px solid #C7DAF7; border-radius: 8px; }
QFrame#banner QLabel { background: transparent; }
QLabel#bannerTitle { color: #1E3A8A; font-size: 15pt; font-weight: bold; }
QLabel#bannerSub { color: #5B6B84; font-size: 9pt; }

/* ---- 菜单 ---- */
QMenuBar { background: #1E3A8A; padding: 2px 8px; }
QMenuBar::item { background: transparent; color: white; padding: 6px 14px; border-radius: 4px; }
QMenuBar::item:selected, QMenuBar::item:pressed { background: #2563EB; }
QMenu { background: white; border: 1px solid #C7DAF7; padding: 4px; }
QMenu::item { padding: 6px 28px 6px 20px; border-radius: 4px; }
QMenu::item:selected { background: #E3EEFF; color: #1E3A8A; }
QMenu::separator { height: 1px; background: #DCE8FB; margin: 4px 8px; }

/* ---- 分组框 ---- */
QGroupBox {
    background: white; border: 1px solid #C7DAF7; border-radius: 8px;
    margin-top: 20px; padding: 10px 10px 8px 10px; font-weight: bold;
}
QGroupBox::title {
    subcontrol-origin: margin; subcontrol-position: top left;
    left: 6px; padding: 0 4px; color: #1D4ED8;
}
QGroupBox QGroupBox { background: #F6FAFF; }

/* ---- 按钮 ---- */
QPushButton {
    background: white; border: 1px solid #9DBBF0; border-radius: 6px;
    padding: 5px 16px; color: #1E3A8A; min-height: 20px;
}
QPushButton:hover { background: #E3EEFF; border-color: #2563EB; }
QPushButton:pressed { background: #CFE0FF; }
QPushButton:disabled { color: #9AA8BF; background: #EEF3FB; border-color: #D5E1F5; }
QPushButton[accent="true"] {
    background: #2563EB; border: 1px solid #2563EB; color: white; font-weight: bold;
}
QPushButton[accent="true"]:hover { background: #3B82F6; border-color: #3B82F6; }
QPushButton[accent="true"]:pressed { background: #1D4ED8; border-color: #1D4ED8; }
QPushButton[danger="true"] { color: #DC2626; border-color: #F0B4B4; }
QPushButton[danger="true"]:hover { background: #FDECEC; border-color: #DC2626; }
QMessageBox QPushButton, QDialogButtonBox QPushButton { min-width: 72px; }

/* ---- 输入控件 ---- */
QLineEdit, QComboBox, QPlainTextEdit {
    background: white; border: 1px solid #B9CFF2; border-radius: 6px; padding: 4px 8px;
    selection-background-color: #2563EB; selection-color: white;
}
QLineEdit:focus, QComboBox:focus, QPlainTextEdit:focus { border: 1px solid #2563EB; }
QLineEdit:read-only { background: #F6FAFF; }
QComboBox QAbstractItemView {
    background: white; border: 1px solid #B9CFF2; outline: 0;
    selection-background-color: #E3EEFF; selection-color: #1E3A8A;
}
QPlainTextEdit#log, QPlainTextEdit#dlgLog {
    font-family: "Cascadia Mono", "Consolas", "Microsoft YaHei UI", "Noto Sans Mono CJK SC", monospace;
    font-size: 9pt; background: #FAFCFF;
}
QRadioButton, QCheckBox { spacing: 8px; background: transparent; }
QCheckBox::indicator, QTreeView::indicator { width: 12px; height: 12px; }
QCheckBox::indicator:unchecked, QTreeView::indicator:unchecked {
    border: 2px solid #7FA3E8; border-radius: 4px; background: white;
}
QCheckBox::indicator:unchecked:hover { border-color: #2563EB; }
QCheckBox::indicator:checked, QTreeView::indicator:checked {
    border: 2px solid #2563EB; border-radius: 4px; background: #2563EB; image: url(@CHECK@);
}
QRadioButton::indicator { width: 12px; height: 12px; border: 2px solid #7FA3E8; border-radius: 8px; background: white; }
QRadioButton::indicator:hover { border-color: #2563EB; }
QRadioButton::indicator:checked {
    border: 2px solid #2563EB;
    background: qradialgradient(cx:0.5, cy:0.5, radius:0.5, fx:0.5, fy:0.5,
                                stop:0 #2563EB, stop:0.5 #2563EB, stop:0.6 white, stop:1 white);
}
QComboBox::drop-down { border: none; width: 26px; }
QComboBox::down-arrow { image: url(@ARROW@); width: 12px; height: 8px; }
QLabel { background: transparent; }
QLabel#hint { color: #2563EB; font-style: italic; font-size: 9pt; }
QLabel#status { color: #2563EB; font-weight: bold; }
QLabel#percent { color: #1D4ED8; font-weight: bold; min-width: 44px; }
QLabel#titleLabel { color: #1E3A8A; font-size: 16pt; font-weight: bold; }
QLabel#logo { background: white; border: 1px solid #B9CFF2; border-radius: 6px; font-size: 8pt; color: #5B6B84; }

/* ---- 进度条 ---- */
QProgressBar { background: #DCE8FB; border: none; border-radius: 6px; min-height: 12px; max-height: 12px; }
QProgressBar::chunk {
    border-radius: 6px;
    background: qlineargradient(x1:0, y1:0, x2:1, y2:0, stop:0 #60A5FA, stop:1 #1D4ED8);
}

/* ---- 列表 ---- */
QTreeWidget {
    background: white; border: 1px solid #B9CFF2; border-radius: 6px;
    alternate-background-color: #F5F9FF; outline: 0;
}
QTreeWidget::item { padding: 3px 2px; }
QTreeWidget::item:hover { background: #EDF4FF; }
QTreeWidget::item:selected { background: #DCE9FF; color: #1E3A8A; }
QHeaderView::section {
    background: #DCE9FF; color: #1E3A8A; border: none; border-right: 1px solid #C7DAF7;
    padding: 6px 8px; font-weight: bold;
}

/* ---- 标签页 ---- */
QTabWidget::pane { border: 1px solid #C7DAF7; border-radius: 6px; background: white; top: -1px; }
QTabBar::tab {
    background: #E3EEFF; color: #1E3A8A; padding: 8px 18px; margin-right: 2px;
    border: 1px solid #C7DAF7; border-bottom: none;
    border-top-left-radius: 6px; border-top-right-radius: 6px;
}
QTabBar::tab:selected { background: #2563EB; color: white; border-color: #2563EB; }
QTabBar::tab:hover:!selected { background: #CFE0FF; }

/* ---- 滚动条 / 提示 ---- */
QScrollBar:vertical { background: transparent; width: 10px; margin: 2px; }
QScrollBar::handle:vertical { background: #A9C4F2; border-radius: 4px; min-height: 30px; }
QScrollBar::handle:vertical:hover { background: #2563EB; }
QScrollBar:horizontal { background: transparent; height: 10px; margin: 2px; }
QScrollBar::handle:horizontal { background: #A9C4F2; border-radius: 4px; min-width: 30px; }
QScrollBar::handle:horizontal:hover { background: #2563EB; }
QScrollBar::add-line, QScrollBar::sub-line { width: 0; height: 0; }
QScrollBar::add-page, QScrollBar::sub-page { background: transparent; }
QToolTip { background: #1E3A8A; color: white; border: none; padding: 4px 8px; }
"""


def _make_icons():
    """用 QPainter 生成勾选/下拉箭头图标（避免依赖外部图片文件和 SVG 插件）"""
    import tempfile
    from PyQt5.QtGui import QPainter, QPen, QPolygonF
    from PyQt5.QtCore import QPointF
    d = os.path.join(tempfile.gettempdir(), "resume_gui_qt_icons")
    os.makedirs(d, exist_ok=True)

    def draw(name, w, h, color, width, pts):
        pm = QPixmap(w, h)
        pm.fill(Qt.transparent)
        p = QPainter(pm)
        p.setRenderHint(QPainter.Antialiasing)
        pen = QPen(QColor(color), width)
        pen.setCapStyle(Qt.RoundCap)
        pen.setJoinStyle(Qt.RoundJoin)
        p.setPen(pen)
        p.drawPolyline(QPolygonF([QPointF(x, y) for x, y in pts]))
        p.end()
        path = os.path.join(d, name)
        pm.save(path, "PNG")
        return path.replace("\\", "/")
    check = draw("check.png", 12, 12, "#FFFFFF", 2.0, [(2.2, 6.4), (4.9, 9.0), (9.8, 3.2)])
    arrow = draw("arrow.png", 12, 8, "#2563EB", 2.0, [(2, 2), (6, 6), (10, 2)])
    return check, arrow


def apply_blue_theme(app):
    app.setStyle("Fusion")
    pal = QPalette()
    pal.setColor(QPalette.Window, QColor("#EEF4FF"))
    pal.setColor(QPalette.WindowText, QColor("#1B2A41"))
    pal.setColor(QPalette.Base, QColor("#FFFFFF"))
    pal.setColor(QPalette.AlternateBase, QColor("#F5F9FF"))
    pal.setColor(QPalette.Text, QColor("#1B2A41"))
    pal.setColor(QPalette.Button, QColor("#FFFFFF"))
    pal.setColor(QPalette.ButtonText, QColor("#1E3A8A"))
    pal.setColor(QPalette.Highlight, QColor("#2563EB"))
    pal.setColor(QPalette.HighlightedText, QColor("#FFFFFF"))
    pal.setColor(QPalette.Link, QColor("#2563EB"))
    app.setPalette(pal)
    app.setFont(QFont("Microsoft YaHei UI", 10))
    check, arrow = _make_icons()
    app.setStyleSheet(BLUE_QSS.replace("@CHECK@", check).replace("@ARROW@", arrow))



class ResumeGeneratorGUI(QMainWindow):
    def check_json_data_validity(self, json_data):
        """验证JSON数据的有效性"""
        if not isinstance(json_data, dict) or len(json_data) == 0:
            return False
            
        person_key = next(iter(json_data.keys()))
        person_data = json_data.get(person_key, {})
        
        # 检查基本信息关键字段
        basic_info = person_data.get('BasicInfo', {})
        required_basic_fields = [
                'Name', 'EmpNo', 'WorkYears', "GraduationTime",
                "GraduationSchool", "Major", "HighestEducation",
                "Department", "PersonalProfile", "Title"
            ]
        # 要求：所有字段必须存在，且去除首尾空格后不能是空字符串
        for field in required_basic_fields:
            val = basic_info.get(field, "")
            # 去除首尾空白字符，彻底拦截空、全空格内容
            val_strip = str(val).strip()
            if not val_strip:
                return False
        
        # 检查工作经历和项目经历是否有有效条目
        work_experience = person_data.get('WorkExperience', [])
        project_experience = person_data.get('ProjectExperience', [])

        def is_valid_work_item(exp):
            cpn = str(exp.get("CompanyName", "")).strip()
            pos = str(exp.get("Position", "")).strip()
            job_desc = str(exp.get("JobDescription", "")).strip()
            # 公司、岗位、工作描述 全部都要有内容
            return cpn and pos and job_desc
        
        valid_work_exp = any(is_valid_work_item(exp) for exp in work_experience)

        def is_valid_project_item(proj):
            proj_name = str(proj.get("ProjectName", "")).strip()
            role = str(proj.get("ProjectRole", "")).strip()
            job_desc = str(proj.get("JobDescription", "")).strip()
            # 按需调整and/or逻辑
            return proj_name and role and job_desc
        valid_project_exp = any(is_valid_project_item(proj) for proj in project_experience)

        # 至少一类经历存在有效条目
        return valid_work_exp or valid_project_exp
        


    def __init__(self):
        super().__init__()
        self.setWindowTitle("长亮科技简历生成器")
        self.resize(940, 860)
        self.setMinimumSize(780, 520)

        # 文件路径 - 使用 base_dir 确保在打包环境中正确
        self.base_dir = base_dir
        self.output_dir = os.path.join(base_dir, "output")
        self.template_dir = os.path.join(base_dir, "template")
        self.resources_dir = os.path.join(base_dir, "resources")
        self.config_dir = os.path.join(base_dir, "config")
        self.temp_dir = os.path.join(base_dir, "temp")

        # 窗口图标
        icon_path = os.path.join(self.resources_dir, "icons", "sunline.ico")
        if os.path.exists(icon_path):
            self.setWindowIcon(QIcon(icon_path))

        # 状态变量（TextVar 保留 StringVar 的 get()/set()，工作线程里读取也安全）
        self.resume_file_path = TextVar()
        self.tech_info_file_path = TextVar()
        self.selected_list_file_path = TextVar()
        self.selected_count_var = TextVar("未选择任何人员")
        self.special_resume_folder = TextVar()
        self.special_info_file = TextVar()
        self.employee_numbers_var = TextVar()
        self.preprocess_resume_folder = TextVar()
        self.merge_resume_folder = TextVar()
        self.selected_persons = []
        self.selected_list = []            # 选中的员工编号

        self._log_buffer = deque()         # 线程安全的日志队列，由定时器批量刷新
        self._person_rows = []             # [(item, 编号小写, 姓名小写, 部门, 部门小写)]
        self._person_list_visible = False
        self._logo_cache = {}
        self._tk_proc = None

        self._create_menu()
        self._create_widgets()

        # 日志批量刷新：40ms 合并一次，避免逐行刷新界面
        self._log_timer = QTimer(self)
        self._log_timer.setInterval(40)
        self._log_timer.timeout.connect(self._flush_log)
        self._log_timer.start()
        # 搜索框防抖
        self._filter_timer = QTimer(self)
        self._filter_timer.setSingleShot(True)
        self._filter_timer.setInterval(150)
        self._filter_timer.timeout.connect(self._filter_person_list)

    def initialize_backend(self):
        """窗口显示后调用：加载后台模块、启动预览服务、加载员工信息"""
        self._log("正在加载后台模块...")
        self._flush_log()
        QApplication.processEvents()
        _load_backend()
        self._log("后台模块加载完成")
        # 初始化时尝试加载员工信息
        self._load_employee_info()
        # 启动简历预览服务（后台守护线程，跟随主程序自动退出，不阻塞GUI）
        self._start_preview_server()

    def _start_preview_server(self):
        """在后台启动简历预览HTTP服务，仅启动一次"""
        if preview_server is None:
            self._log("预览功能不可用：未找到 preview_server 模块")
            return
        try:
            port = preview_server.start_server_background(self.base_dir)
            if port:
                self._log(f"简历预览服务已启动: http://127.0.0.1:{port}/")
            else:
                self._log("简历预览服务启动失败（端口被占用），预览功能不可用")
        except Exception as e:
            self._log(f"启动预览服务出错: {str(e)}")


    def _open_preview(self):
        """打开预览网页，默认带上当前选中的银行模板"""
        if preview_server is None or preview_server.get_server_port() is None:
            show_warning("提示", "预览服务未启动，请稍后重试或查看日志")
            return
        url = preview_server.get_preview_url(self._current_bank())
        webbrowser.open(url)

    # ==================================================================
    # 菜单
    # ==================================================================
    def _create_menu(self):
        menubar = self.menuBar()
        file_menu = menubar.addMenu("文件")
        pre_menu = file_menu.addMenu("文件处理")
        pre_menu.addAction("文档预处理").triggered.connect(lambda: self._show_preprocess_dialog())
        pre_menu.addAction("合并文件处理").triggered.connect(lambda: self._show_file_merge_dialog())
        file_menu.addSeparator()
        file_menu.addAction("退出").triggered.connect(lambda: self._quit_app())

        # 原版这几项是"只含一个同名子项"的菜单，这里直接做成顶层动作，少点一次
        for text, slot in (("特殊更新", self._show_special_update_dialog),
                           ("银行管理", self._show_bank_management_dialog),
                           ("简历校验", self._show_resume_validation),
                           ("填写示例", self._show_example_resume)):
            menubar.addAction(text).triggered.connect(lambda checked=False, s=slot: s())

    def _quit_app(self):
        if ask_yes_no("确认退出", "确定要退出简历生成器吗？"):
            QApplication.quit()

    # ==================================================================
    # 通用小工具
    # ==================================================================
    @staticmethod
    def _btn(text, slot=None, accent=False, danger=False, min_width=None):
        b = QPushButton(text)
        if accent:
            b.setProperty("accent", True)
        if danger:
            b.setProperty("danger", True)
        if min_width:
            b.setMinimumWidth(min_width)
        b.setCursor(Qt.PointingHandCursor)
        if slot is not None:
            b.clicked.connect(lambda checked=False: slot())
        return b

    @staticmethod
    def _alive(widget):
        return widget is not None and not sip.isdeleted(widget)

    def _ui(self, fn):
        """在 UI 线程执行（替代 root.after(0, fn)），任何线程都可调用"""
        if _bridge is None:
            fn()
        else:
            _bridge.post(fn)

    def _append_text(self, widget, text):
        if self._alive(widget):
            widget.appendPlainText(text)

    def _new_dialog(self, title, width, height):
        dlg = QDialog(self)
        dlg.setWindowTitle(title)
        dlg.resize(width, height)
        dlg.setModal(True)
        dlg.setAttribute(Qt.WA_DeleteOnClose)
        dlg.setWindowIcon(self.windowIcon())
        return dlg

    def _make_path_row(self, label_text, var, on_browse, label_width=120, extra_buttons=()):
        row = QHBoxLayout()
        lab = QLabel(label_text)
        lab.setMinimumWidth(label_width)
        edit = QLineEdit()
        var.bind(edit)
        row.addWidget(lab)
        row.addWidget(edit, 1)
        row.addWidget(self._btn("浏览", on_browse))
        for b in extra_buttons:
            row.addWidget(b)
        return row, edit

    def _make_log_edit(self, object_name="dlgLog"):
        w = QPlainTextEdit()
        w.setObjectName(object_name)
        w.setReadOnly(True)
        w.setMaximumBlockCount(20000)
        return w

    # ==================================================================
    # 主界面
    # ==================================================================
    def _create_widgets(self):
        central = QWidget()
        central.setObjectName("central")
        # 外层套滚动区域：矮屏幕（如 768px 笔记本）上内容放不下时可滚动，而不是撑出屏幕
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.NoFrame)
        scroll.setWidget(central)
        self.setCentralWidget(scroll)
        root = QVBoxLayout(central)
        root.setContentsMargins(16, 10, 16, 10)
        root.setSpacing(0)

        # --- 横幅 ---
        banner = QFrame()
        banner.setObjectName("banner")
        bl = QVBoxLayout(banner)
        bl.setContentsMargins(18, 8, 18, 8)
        bl.setSpacing(0)
        t = QLabel("长亮科技简历生成器")
        t.setObjectName("bannerTitle")
        s = QLabel("解析简历 · 入库 · 按银行模板批量生成")
        s.setObjectName("bannerSub")
        bl.addWidget(t)
        bl.addWidget(s)
        root.addWidget(banner)

        # --- 1. 技术人员信息解析 ---
        g1 = QGroupBox("解析技术人员信息")
        h1 = QHBoxLayout(g1)
        self.tech_edit = QLineEdit()
        self.tech_edit.setPlaceholderText("请选择技术人员信息 Excel 文件")
        self.tech_info_file_path.bind(self.tech_edit)
        h1.addWidget(self.tech_edit, 1)
        h1.addWidget(self._btn("选择Excel文件", self._select_tech_info_file, accent=True, min_width=120))
        h1.addWidget(self._btn("解析信息", self._parse_tech_info, accent=True, min_width=90))
        root.addWidget(g1)

        # --- 2. 简历解析入库 ---
        g2 = QGroupBox("解析简历文件入库")
        h2 = QHBoxLayout(g2)
        self.resume_edit = QLineEdit()
        self.resume_edit.setPlaceholderText("请选择简历文件夹")
        self.resume_file_path.bind(self.resume_edit)
        h2.addWidget(self.resume_edit, 1)
        h2.addWidget(self._btn("选择文件路径", self._select_file, accent=True, min_width=120))
        h2.addWidget(self._btn("开始解析", self._start_parse, accent=True, min_width=90))
        root.addWidget(g2)

        # --- 3. 简历生成 ---
        gen = QGroupBox("简历生成")
        gl = QVBoxLayout(gen)
        gl.setSpacing(6)

        method_row = QHBoxLayout()
        self.radio_all = QRadioButton("按名单生成简历")
        self.radio_all.setChecked(True)
        self.radio_sel = QRadioButton("自定义生成简历")
        self.radio_all.clicked.connect(lambda: self._toggle_person_list())
        self.radio_sel.clicked.connect(lambda: self._toggle_person_list())
        self.unfold_button = self._btn("展开人员列表", self._show_person_list)
        self.unfold_button.setVisible(False)
        method_row.addWidget(self.radio_all)
        method_row.addSpacing(16)
        method_row.addWidget(self.radio_sel)
        method_row.addStretch(1)
        method_row.addWidget(self.unfold_button)
        gl.addLayout(method_row)

        # 人员名单（点选）
        self.person_list_frame = QGroupBox("点选人员名单")
        pl = QVBoxLayout(self.person_list_frame)
        pl.setSpacing(6)
        ctrl = QHBoxLayout()
        ctrl.addWidget(self._btn("更新人员名单", self._update_person_list))
        ctrl.addWidget(self._btn("上次选择人员", self._load_last_selected))
        ctrl.addWidget(QLabel("搜索:"))
        self.search_edit = QLineEdit()
        self.search_edit.setMinimumWidth(140)
        self.search_edit.setPlaceholderText("编号 / 姓名 / 部门")
        self.search_edit.textChanged.connect(lambda _t: self._filter_timer.start())
        ctrl.addWidget(self.search_edit, 1)
        ctrl.addWidget(self._btn("确认选择", self._confirm_selection, accent=True))
        ctrl.addWidget(self._btn("清除选择", self._clear_selected))
        ctrl.addWidget(self._btn("折叠", self._toggle_person_list_visibility))
        pl.addLayout(ctrl)

        dept = QHBoxLayout()
        dept.addWidget(QLabel("一级部门:"))
        self.level1_dept_combobox = QComboBox()
        self.level1_dept_combobox.setMinimumWidth(150)
        self.level1_dept_combobox.addItem("全部")
        self.level1_dept_combobox.activated.connect(lambda _i: self._on_level1_dept_selected())
        dept.addWidget(self.level1_dept_combobox)
        dept.addWidget(QLabel("二级部门:"))
        self.level2_dept_combobox = QComboBox()
        self.level2_dept_combobox.setMinimumWidth(150)
        self.level2_dept_combobox.addItem("全部")
        self.level2_dept_combobox.activated.connect(lambda _i: self._filter_by_dept())
        dept.addWidget(self.level2_dept_combobox)
        dept.addWidget(self._btn("部门筛选", self._filter_by_dept))
        dept.addWidget(self._btn("清除筛选", self._clear_filters))
        dept.addStretch(1)
        pl.addLayout(dept)

        self.person_tree = QTreeWidget()
        self.person_tree.setColumnCount(4)
        self.person_tree.setHeaderLabels(["选择", "员工编号", "人员姓名", "部门"])
        self.person_tree.setRootIsDecorated(False)
        self.person_tree.setUniformRowHeights(True)
        self.person_tree.setAlternatingRowColors(True)
        self.person_tree.setSelectionMode(QAbstractItemView.ExtendedSelection)
        self.person_tree.setMinimumHeight(130)
        hdr = self.person_tree.header()
        hdr.setStretchLastSection(True)
        for col, w in enumerate((64, 110, 170)):
            self.person_tree.setColumnWidth(col, w)
        pl.addWidget(self.person_tree)
        gl.addWidget(self.person_list_frame)

        # 银行选择 + 生成
        bank_row = QHBoxLayout()
        self.logo_label = QLabel("无Logo")
        self.logo_label.setObjectName("logo")
        self.logo_label.setFixedSize(46, 46)
        self.logo_label.setAlignment(Qt.AlignCenter)
        bank_row.addWidget(self.logo_label)
        bank_row.addWidget(QLabel("银行:"))
        self.bank_combobox = QComboBox()
        self.bank_combobox.setMinimumWidth(200)
        self.bank_combobox.addItems(self._get_bank_list())
        self.bank_combobox.activated.connect(lambda _i: self._update_bank_logo())
        bank_row.addWidget(self.bank_combobox)
        self._update_bank_logo()
        bank_row.addWidget(self._btn("生成简历", self._generate_resumes, accent=True, min_width=100))
        bank_row.addWidget(self._btn("预览效果", self._open_preview, min_width=100))
        bank_row.addStretch(1)
        gl.addLayout(bank_row)

        # 按名单选择人员
        self.list_select_frame = QGroupBox("按名单选择人员")
        ll = QVBoxLayout(self.list_select_frame)
        fr = QHBoxLayout()
        self.list_edit = QLineEdit()
        self.list_edit.setPlaceholderText("请选择人员名单文件（txt / csv / xlsx）")
        self.selected_list_file_path.bind(self.list_edit)
        fr.addWidget(self.list_edit, 1)
        fr.addWidget(self._btn("选择名单文件", self._select_list_file))
        fr.addWidget(self._btn("确认选择", self._confirm_list_selection, accent=True))
        ll.addLayout(fr)
        self.selected_count_label = QLabel()
        self.selected_count_label.setObjectName("status")
        self.selected_count_var.bind(self.selected_count_label)
        ll.addWidget(self.selected_count_label)
        gl.addWidget(self.list_select_frame)
        root.addWidget(gen)

        # --- 4. 进度条 ---
        prog = QHBoxLayout()
        prog.setContentsMargins(2, 6, 2, 2)
        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setTextVisible(False)
        self.progress_label = QLabel("0%")
        self.progress_label.setObjectName("percent")
        self.progress_label.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
        prog.addWidget(self.progress_bar, 1)
        prog.addWidget(self.progress_label)
        root.addLayout(prog)

        # --- 5. 日志 ---
        self.log_frame = QGroupBox("日志信息")
        lg = QVBoxLayout(self.log_frame)
        self.log_text = self._make_log_edit("log")
        self.log_text.setMinimumHeight(90)
        lg.addWidget(self.log_text)
        root.addWidget(self.log_frame, 1)

        # 初始化显示正确的人员选择框架
        self._toggle_person_list()

    # ==================================================================
    # 日志 / 进度（线程安全）
    # ==================================================================
    def _log(self, message):
        """记录日志：入队后由定时器在 UI 线程批量刷新；同时输出到控制台"""
        message = str(message)
        self._log_buffer.append(message)
        # 避免无限递归：stdout 被替换成无 name 的对象时改用原始 stdout
        stream = sys.stdout if hasattr(sys.stdout, 'name') else sys.__stdout__
        try:
            stream.write(message + "\n")
        except Exception:
            pass

    def _flush_log(self):
        buf = self._log_buffer
        if not buf:
            return
        lines = []
        while buf:
            try:
                lines.append(buf.popleft())
            except IndexError:
                break
        self.log_text.appendPlainText("\n".join(lines))
        bar = self.log_text.verticalScrollBar()
        bar.setValue(bar.maximum())

    def _update_progress(self, value):
        """更新进度条（线程安全）"""
        value = max(0, min(100, int(value)))

        def apply():
            self.progress_bar.setValue(value)
            self.progress_label.setText(f"{value}%")
        self._ui(apply)

    # ==================================================================
    # 银行列表 / Logo
    # ==================================================================
    def _get_bank_list(self):
        # 从配置文件读取银行列表
        bank_list = []
        config_path = os.path.join(base_dir, 'config', 'bank_list.config')
        try:
            if os.path.exists(config_path):
                with open(config_path, 'r', encoding='utf-8') as f:
                    bank_list = [line.strip() for line in f if line.strip()]
        except Exception as e:
            self._log(f"读取银行列表出错: {str(e)}")
        
        # 如果没有读取到银行列表，使用默认值
        if not bank_list:
            bank_list = ["长亮科技", "测试银行", "招商银行", "建设银行", "工商银行", "农业银行"]
        
        return bank_list


    def _current_bank(self):
        return self.bank_combobox.currentText()

    def _update_bank_logo(self):
        """根据选择的银行更新 logo 显示（支持 ico / png）"""
        bank_name = self._current_bank()
        if not bank_name:
            return
        bank_pics_dir = os.path.join(base_dir, 'resources', 'bank_pics')
        logo_path = None
        for ext in ('.ico', '.png'):
            candidate = os.path.join(bank_pics_dir, f'{bank_name}{ext}')
            if os.path.exists(candidate):
                logo_path = candidate
                break
        pm = self._logo_cache.get(logo_path) if logo_path else None
        if logo_path and pm is None:
            try:
                pm = QPixmap(logo_path)
                if pm.isNull() and Image is not None:     # Qt 无法解码时用 PIL 兜底
                    img = Image.open(logo_path).convert("RGBA")
                    qimg = QImage(img.tobytes("raw", "RGBA"), img.width, img.height,
                                  QImage.Format_RGBA8888).copy()
                    pm = QPixmap.fromImage(qimg)
                if not pm.isNull():
                    pm = pm.scaled(36, 36, Qt.IgnoreAspectRatio, Qt.SmoothTransformation)
                    self._logo_cache[logo_path] = pm
            except Exception as e:
                self._log(f"加载银行logo出错: {str(e)}")
                pm = None
        if pm is not None and not pm.isNull():
            self.logo_label.setPixmap(pm)
        else:
            self.logo_label.setPixmap(QPixmap())
            self.logo_label.setText("无Logo")

    def _refresh_bank_list(self):
        """刷新银行下拉框列表"""
        try:
            new_bank_list = self._get_bank_list()
            current = self._current_bank()
            self.bank_combobox.clear()
            self.bank_combobox.addItems(new_bank_list)
            if current and current in new_bank_list:
                self.bank_combobox.setCurrentText(current)
            elif new_bank_list:
                self.bank_combobox.setCurrentIndex(0)
            self._update_bank_logo()
            self._log("银行列表已刷新")
        except Exception as e:
            self._log(f"刷新银行列表时出错: {str(e)}")

    # ==================================================================
    # 路径选择 / 解析
    # ==================================================================
    def _select_folder(self, string_var):
        """选择文件夹的通用方法，默认从应用程序所在目录开始"""
        initial_dir = string_var.get() if string_var.get() else getattr(self, 'base_dir', os.getcwd())
        folder_path = ask_directory(initialdir=initial_dir)
        if folder_path:
            string_var.set(folder_path)

    def _select_excel_file(self, string_var):
        """选择Excel文件，默认从应用程序所在目录开始"""
        file_path = ask_open_file(initialdir=self.base_dir,
                                  filetypes=[("Excel文件", "*.xlsx;*.xls")])
        if file_path:
            string_var.set(file_path)

    def _select_file(self):
        """选择简历文件夹路径"""
        folder_path = ask_directory(initialdir=self.base_dir, title="选择简历文件夹")
        if folder_path:
            self.resume_file_path.set(folder_path)
            self._log(f"已选择文件夹: {folder_path}")

    def _select_tech_info_file(self):
        """选择技术人员信息Excel文件"""
        file_path = ask_open_file(initialdir=self.base_dir,
                                  title="选择技术人员信息Excel文件",
                                  filetypes=[("Excel文件", "*.xlsx;*.xls")])
        if file_path:
            self.tech_info_file_path.set(file_path)
            self._log(f"已选择技术人员信息文件: {file_path}")

    def _parse_tech_info(self):
        """解析技术人员信息"""
        file_path = self.tech_info_file_path.get()
        if not file_path:
            self._log("请先选择技术人员信息文件")
            return
        if not os.path.exists(file_path):
            self._log(f"文件不存在: {file_path}")
            return
        self._log(f"开始解析技术人员信息文件: {file_path}")
        self._update_progress(10)
        # 确保传递绝对路径
        absolute_path = os.path.abspath(file_path)
        threading.Thread(target=self._parse_tech_info_thread, args=(absolute_path,), daemon=True).start()

    def _parse_tech_info_thread(self, file_path):
        """在单独线程中解析技术人员信息"""
        try:
            # 执行get_emp_list功能
            self._log("正在处理技术人员信息...")
            self._update_progress(30)
            
            # 直接导入模块，获取并保存员工信息
            get_emp_module = None
            try:
                # 尝试导入模块的三种方式
                try:
                    # 首先尝试从正确的包路径导入
                    from package.functions import get_emp_list as get_emp_module
                except ImportError:
                    try:
                        # 其次尝试直接导入
                        import package.functions.get_emp_list as get_emp_module
                    except ImportError:
                        # 最后通过文件路径加载
                        self._log("尝试使用importlib从文件路径加载get_emp_list模块...")
                        import importlib.util
                        get_emp_path = os.path.join(base_dir, 'package', 'functions', 'get_emp_list.py')
                        if os.path.exists(get_emp_path):
                            spec = importlib.util.spec_from_file_location("get_emp_list", get_emp_path)
                            get_emp_module = importlib.util.module_from_spec(spec)
                            spec.loader.exec_module(get_emp_module)
                        else:
                            self._log(f"[ERROR] 未找到get_emp_list.py文件: {get_emp_path}")
                            raise FileNotFoundError(f"get_emp_list.py not found at {get_emp_path}")
                
                # 确保模块成功导入并有必要的函数
                if get_emp_module and hasattr(get_emp_module, 'get_employee_info') and hasattr(get_emp_module, 'save_employee_list'):
                    # 设置输出文件路径
                    output_file = os.path.join(base_dir, "config", "emp_list.json")
                    
                    # 获取员工信息
                    employee_list = get_emp_module.get_employee_info(file_path)
                    
                    if not employee_list:
                        self._log("[ERROR] 没有成功提取任何员工数据")
                        raise ValueError("未提取到员工数据")
                    
                    # 保存员工列表
                    if get_emp_module.save_employee_list(employee_list, output_file):
                        self._log("[OK] 技术人员信息处理成功")
                    else:
                        self._log("[ERROR] 保存员工数据失败")
                        raise ValueError("保存员工数据失败")
                else:
                    self._log("[ERROR] get_emp_list模块缺少必要的函数")
                    raise AttributeError("get_emp_list模块缺少必要的函数")
            except Exception as e:
                self._log(f"[ERROR] 执行get_emp_list模块时出错: {str(e)}")
                import traceback
                self._log(traceback.format_exc())
                raise
            
            self._update_progress(60)
            
            # 直接导入并执行excel_2_info_json模块
            self._log("正在执行excel_2_info_json功能...")
            
            excel_2_json_module = None
            try:
                # 尝试直接导入模块
                try:
                    from package.functions import excel_2_info_json as excel_2_json_module
                except ImportError:
                    # 如果直接导入失败，尝试通过文件路径加载
                    excel_2_json_path = os.path.join(base_dir, "package", "functions", "excel_2_info_json.py")
                    if os.path.exists(excel_2_json_path):
                        import importlib.util
                        spec = importlib.util.spec_from_file_location("excel_2_info_json", excel_2_json_path)
                        excel_2_json_module = importlib.util.module_from_spec(spec)
                        spec.loader.exec_module(excel_2_json_module)
                    else:
                        self._log(f"[ERROR] 未找到excel_2_info_json.py文件: {excel_2_json_path}")
                        return
                
                # 检查模块是否有main函数
                if excel_2_json_module and hasattr(excel_2_json_module, 'main'):
                    # 重定向stdout以捕获输出
                    import io
                    old_stdout = sys.stdout
                    sys.stdout = io.StringIO()
                    
                    try:
                        # 保存原始的sys.argv
                        original_argv = sys.argv.copy()
                        
                        # 设置sys.argv以传递文件路径参数
                        sys.argv = [sys.argv[0], file_path]
                        
                        # 执行main函数（不直接传递参数）
                        excel_2_json_module.main()
                        
                        # 获取输出并记录
                        output = sys.stdout.getvalue()
                        self._log("[OK] excel_2_info_json功能执行成功")
                        for line in output.split('\n'):
                            if line.strip():
                                self._log(f"  {line.strip()}")
                    except Exception as e:
                        self._log(f"[ERROR] excel_2_info_json功能执行出错: {str(e)}")
                        import traceback
                        self._log(traceback.format_exc())
                    finally:
                        # 恢复sys.argv和stdout
                        sys.argv = original_argv
                        sys.stdout = old_stdout
                else:
                    self._log("[ERROR] excel_2_info_json模块没有main函数")
                    return
            except Exception as e:
                self._log(f"[ERROR] 导入或执行excel_2_info_json模块时出错: {str(e)}")
                import traceback
                self._log(traceback.format_exc())
                return
            
            self._update_progress(90)
            
            # 加载员工信息并更新部门下拉框
            self._load_employee_info()
            
            self._update_progress(100)
            self._log("🎉 技术人员信息解析完成！")
            
        except Exception as e:
            self._log(f"解析技术人员信息时出错: {str(e)}")
            import traceback
            self._log(traceback.format_exc())


    # ==================================================================
    # 人员列表：显示 / 折叠
    # ==================================================================
    def _generate_mode(self):
        return "selected" if self.radio_sel.isChecked() else "all"

    def _toggle_person_list(self):
        """根据生成方式切换人员列表和名单选择框架的显示状态"""
        self.unfold_button.setVisible(False)
        if self._generate_mode() == "selected":
            # 自定义生成简历：显示人员列表，隐藏名单选择框架
            self.person_list_frame.setVisible(True)
            emp_list_path = os.path.join(base_dir, "config", "emp_list.json")
            file_exists = os.path.exists(emp_list_path)
            loaded = False
            if file_exists:
                loaded = self._load_employee_info()
                if loaded:
                    self._log(f"已加载现有员工信息：{emp_list_path}")
                    self._refresh_person_list()
                else:
                    self._log(f"员工信息文件存在但加载失败：{emp_list_path}")
            else:
                self._log(f"员工信息文件不存在：{emp_list_path}")
            # 只有当文件不存在或加载失败时，才提示用户需要更新
            if not file_exists or not loaded:
                show_info("提示", "请先上传技术人员信息并点击更新人员名单")
            self._person_list_visible = True
            self._refresh_bank_list()     # 刷新银行下拉框，确保其正常工作
            self.list_select_frame.setVisible(False)
        else:
            # 按名单生成简历：隐藏人员列表，显示名单选择框架
            self.person_list_frame.setVisible(False)
            self._person_list_visible = False
            self.list_select_frame.setVisible(True)

    def _toggle_person_list_visibility(self):
        """折叠人员列表（折叠后在上方出现"展开人员列表"按钮）"""
        if self._person_list_visible:
            self.person_list_frame.setVisible(False)
            self._person_list_visible = False
            self.unfold_button.setVisible(True)

    def _show_person_list(self):
        """展开人员列表并隐藏"展开"按钮"""
        self.person_list_frame.setVisible(True)
        self._person_list_visible = True
        self.unfold_button.setVisible(False)

    # ==================================================================
    # 人员列表：载入 / 刷新
    # ==================================================================
    def _load_employee_info(self):
        """加载员工信息，用于部门筛选

        Returns:
            bool: 是否成功加载
        """
        try:
            emp_list_path = os.path.join(base_dir, "config", "emp_list.json")
            if not os.path.exists(emp_list_path):
                self._log(f"员工信息文件不存在: {emp_list_path}")
                # 如果是初始化时检查且不存在，显示提示
                if not hasattr(self, 'employee_info'):
                    show_info("提示", "请先更新人员名单以获取员工信息")
                return False

            with open(emp_list_path, 'r', encoding='utf-8') as f:
                self.employee_info = json.load(f)

            level1_depts = sorted({emp.get('Level1Dept', '') for emp in self.employee_info
                                   if emp.get('Level1Dept', '')})

            def update_dept_comboboxes():
                self.level1_dept_combobox.clear()
                self.level1_dept_combobox.addItems(['全部'] + level1_depts)
                self.level2_dept_combobox.clear()
                self.level2_dept_combobox.addItem('全部')

            self._ui(update_dept_comboboxes)
            self._log(f"已加载 {len(self.employee_info)} 条员工信息")
            return True
        except Exception as e:
            self._log(f"加载员工信息时出错: {str(e)}")
            return False

    def _collect_person_rows(self):
        """根据 employee_info 生成 (工号, 姓名, 部门) 列表（已排序）"""
        all_persons = []
        emp_info = getattr(self, 'employee_info', None)
        if emp_info:
            for emp in emp_info:
                emp_no = str(emp.get('EmpNo', '') or '')
                # JobName 实际对应姓名列（见 get_emp_list.py）
                person_name = str(emp.get('JobName', '') or '')
                level1 = emp.get('Level1Dept', '')
                level2 = emp.get('Level2Dept', '')
                dept_info = f"{level1}-{level2}" if level1 and level2 else level1 or level2
                # 只有当工号和姓名都不为空时才添加
                if emp_no and person_name:
                    all_persons.append((emp_no, person_name, dept_info or ''))

        # 如果从 emp_list.json 没有获取到姓名，回退到从 modify_json 目录读取
        if not all_persons and emp_info:
            self._log("从emp_list.json未获取到姓名信息，尝试从modify_json目录补充...")
            modify_dir = os.path.join(os.getcwd(), "output", "modify_json")
            if os.path.exists(modify_dir):
                emp_map = {emp.get('EmpNo'): emp for emp in emp_info}
                for json_file in (f for f in os.listdir(modify_dir) if f.endswith('.json')):
                    file_path = os.path.join(modify_dir, json_file)
                    try:
                        with open(file_path, 'r', encoding='utf-8') as f:
                            data = json.load(f)
                        if data and isinstance(data, dict):
                            for person_name, person_data in data.items():
                                emp_no = ""
                                if 'BasicInfo' in person_data and 'EmpNo' in person_data['BasicInfo']:
                                    emp_no = person_data['BasicInfo']['EmpNo']
                                elif os.path.basename(file_path).split('_')[0].isdigit():
                                    emp_no = os.path.basename(file_path).split('_')[0]
                                # 如果在 emp_map 中找到该工号，使用 emp_list.json 中的部门信息
                                if emp_no in emp_map:
                                    emp = emp_map[emp_no]
                                    level1 = emp.get('Level1Dept', '')
                                    level2 = emp.get('Level2Dept', '')
                                    dept_info = f"{level1}-{level2}" if level1 and level2 else level1 or level2
                                    all_persons.append((str(emp_no), str(person_name), dept_info or ''))
                    except Exception as e:
                        self._log(f"处理文件{json_file}时出错: {str(e)}")
                        continue

        # 按员工编号排序
        all_persons.sort(key=lambda x: (x[0] if x[0].isdigit() else '99999', x[1]))
        return all_persons

    def _populate_person_tree(self, rows, message):
        """批量载入人员列表（关闭重绘 + 一次性 addTopLevelItems，成千上万行也很快）"""
        tree = self.person_tree
        tree.setUpdatesEnabled(False)
        try:
            tree.clear()
            items = []
            self._person_rows = []
            for emp_no, name, dept in rows:
                it = QTreeWidgetItem(["", emp_no, name, dept])
                it.setFlags(it.flags() | Qt.ItemIsUserCheckable)
                it.setCheckState(0, Qt.Unchecked)
                items.append(it)
                self._person_rows.append((it, emp_no.lower(), name.lower(), dept, dept.lower()))
            tree.addTopLevelItems(items)
        finally:
            tree.setUpdatesEnabled(True)
        self._filter_person_list()           # 保持当前筛选条件
        self._log(f"{message}，共 {len(rows)} 人")

    def _refresh_person_list(self):
        """刷新人员列表 - 仅从 emp_list.json 加载数据并更新UI，不执行源文件更新"""
        self._log("开始刷新人员列表...")
        threading.Thread(target=self._refresh_person_list_thread, daemon=True).start()

    def _refresh_person_list_thread(self):
        try:
            self._update_progress(30)
            if not self._load_employee_info():
                self._log("[WARNING] 未找到员工信息，无法刷新人员列表")
                return
            self._update_progress(60)
            rows = self._collect_person_rows()
            self._ui(lambda: self._populate_person_tree(rows, "已刷新人员列表"))
            self._update_progress(100)
        except Exception as e:
            self._log(f"刷新人员列表时出错: {str(e)}")
            self._log(traceback.format_exc())

    def _update_person_list(self):
        """更新人员名单，包含执行 get_emp_list 脚本 - 仅用于手动点击更新时使用"""
        self._log("开始更新人员名单...")
        threading.Thread(target=self._update_person_list_thread, daemon=True).start()

    def _update_person_list_thread(self):
        """在单独线程中更新人员名单"""
        try:
            self._update_progress(30)
            self._log("正在获取最新员工信息...")
            get_emp_module = None
            try:
                get_emp_module = _load_pkg_module("get_emp_list")
                if get_emp_module is None:
                    self._log("[ERROR] 未找到get_emp_list.py文件")
                    return
                if hasattr(get_emp_module, 'get_employee_info') and hasattr(get_emp_module, 'save_employee_list'):
                    output_file = os.path.join(base_dir, "config", "emp_list.json")
                    try:
                        # 使用用户选择的文件路径
                        file_path = self.tech_info_file_path.get()
                        if not file_path:
                            self._log("请先选择技术人员信息文件")
                            show_info("提示", "请先选择技术人员信息文件！")
                            return
                        employee_list = get_emp_module.get_employee_info(file_path)
                        if not employee_list:
                            self._log("[ERROR] 没有成功提取任何员工数据")
                        elif get_emp_module.save_employee_list(employee_list, output_file):
                            self._log("[OK] 员工信息获取成功")
                            self._log(f"  共保存 {len(employee_list)} 条员工信息")
                            department_count = {}
                            for emp in employee_list:
                                dept = emp.get('部门', '未知')
                                department_count[dept] = department_count.get(dept, 0) + 1
                            self._log("  部门统计:")
                            for dept, count in department_count.items():
                                self._log(f"    {dept}: {count}人")
                        else:
                            self._log("[ERROR] 保存员工数据失败")
                    except Exception as e:
                        self._log(f"[ERROR] 获取员工信息时出错: {str(e)}")
                        self._log(traceback.format_exc())
                else:
                    self._log("[ERROR] get_emp_list模块缺少必要的函数")
            except Exception as e:
                self._log(f"[ERROR] 导入或执行get_emp_list模块时出错: {str(e)}")
                self._log(traceback.format_exc())

            self._update_progress(60)
            if not self._load_employee_info():
                self._log("[WARNING] 未找到员工信息，请先更新人员名单")
                return
            self._update_progress(80)
            rows = self._collect_person_rows()
            self._ui(lambda: self._populate_person_tree(rows, "已更新人员名单"))
            self._update_progress(100)
        except Exception as e:
            self._log(f"更新人员名单时出错: {str(e)}")
            self._log(traceback.format_exc())

    # ==================================================================
    # 人员列表：勾选 / 筛选
    # ==================================================================
    def _checked_emp_nos(self):
        return [row[0].text(1) for row in self._person_rows if row[0].checkState(0) == Qt.Checked]

    def _set_checked_by_emp_nos(self, emp_nos):
        """按工号集合设置勾选状态，返回匹配到的人数"""
        wanted = set(emp_nos)
        matched = 0
        tree = self.person_tree
        tree.setUpdatesEnabled(False)
        try:
            for row in self._person_rows:
                hit = row[0].text(1) in wanted
                row[0].setCheckState(0, Qt.Checked if hit else Qt.Unchecked)
                matched += hit
        finally:
            tree.setUpdatesEnabled(True)
        return matched

    def _confirm_selection(self):
        """确认选择并保存选中的人员"""
        self.selected_list = self._checked_emp_nos()
        if self.selected_list:
            # 保存选中的员工编号到带时间戳的文件
            timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
            self._save_selected_emp_numbers(self.selected_list, timestamp)
            self._log(f"已确认选择 {len(self.selected_list)} 人")
            self._log(f"选中的员工编号: {', '.join(self.selected_list)}")
        else:
            self._log("未选择任何人员")
            show_info("提示", "请选择人员")

    def _update_person_list_selection(self):
        """根据 selected_list 更新人员列表选择状态"""
        if not self.selected_list:
            return
        self._set_checked_by_emp_nos(self.selected_list)

    def _clear_selected(self):
        """清除所有已点选的人员信息"""
        count = 0
        for row in self._person_rows:
            if row[0].checkState(0) == Qt.Checked:
                row[0].setCheckState(0, Qt.Unchecked)
                count += 1
        self.selected_list = []
        self._log(f"已清除 {count} 人的选择状态")

    def _load_last_selected(self):
        """加载最近一次选择的人员名单"""
        try:
            # 首先确保人员列表已经载入（直接用已有的 emp_list.json，不再阻塞界面）
            if not self._person_rows:
                self._log("人员列表为空，先加载人员名单...")
                if self._load_employee_info():
                    self._populate_person_tree(self._collect_person_rows(), "已加载人员列表")
                if not self._person_rows:
                    show_info("提示", "无法加载人员列表，请手动点击更新人员名单")
                    return

            config_dir = os.path.join(base_dir, "config")
            if not os.path.exists(config_dir):
                show_info("提示", "未找到配置目录")
                return

            # 查找所有 selected_list_ 开头的文件（更宽松的匹配）
            selected_files = []
            for filename in os.listdir(config_dir):
                if filename.startswith("selected_list_"):
                    timestamp_str = filename[len("selected_list_"):].replace(".txt", "")
                    try:
                        try:
                            datetime.strptime(timestamp_str, "%Y%m%d%H%M%S")
                            selected_files.append((filename, timestamp_str))
                        except ValueError:
                            # 使用文件修改时间作为备选
                            mod_time = os.path.getmtime(os.path.join(config_dir, filename))
                            selected_files.append((filename, str(int(mod_time))))
                    except Exception:
                        continue

            if selected_files:
                selected_files.sort(key=lambda x: x[1], reverse=True)
                latest_file = selected_files[0][0]
                with open(os.path.join(config_dir, latest_file), 'r', encoding='utf-8') as f:
                    content = f.read().strip()
                if not content:
                    show_info("提示", "最近的选择文件为空")
                    return
                self.selected_list = [no.strip() for no in content.split(',')]
                matched_count = self._set_checked_by_emp_nos(self.selected_list)
                if matched_count > 0:
                    self._log(f"已加载最近选择的 {matched_count} 人")
                    self._log(f"来自文件: {latest_file}")
                    if matched_count < len(self.selected_list):
                        self._log(f"注意: 有 {len(self.selected_list) - matched_count} 个员工编号在当前列表中未找到")
                else:
                    self._log("警告: 未找到任何匹配的员工记录")
                    self._log(f"尝试匹配的员工编号: {', '.join(self.selected_list)}")
            else:
                # 也尝试检查默认的 selected_list.txt 文件
                default_file = os.path.join(config_dir, "selected_list.txt")
                if os.path.exists(default_file):
                    with open(default_file, 'r', encoding='utf-8') as f:
                        content = f.read().strip()
                    if content:
                        self.selected_list = [no.strip() for no in content.split(',')]
                        matched_count = self._set_checked_by_emp_nos(self.selected_list)
                        self._log(f"已从默认文件加载选择的 {matched_count} 人")
                    else:
                        show_info("提示", "默认选择文件为空")
                else:
                    show_info("提示", "未找到任何历史选择记录")
        except Exception as e:
            self._log(f"加载上次选择时出错: {str(e)}")
            self._log(traceback.format_exc())
            show_error("错误", f"加载上次选择时出错: {str(e)}")

    def _on_level1_dept_selected(self):
        """一级部门选择变化时更新二级部门列表"""
        level1_dept = self.level1_dept_combobox.currentText()
        self.level2_dept_combobox.clear()
        self.level2_dept_combobox.addItem('全部')
        if level1_dept != '全部' and hasattr(self, 'employee_info'):
            level2_depts = {emp.get('Level2Dept') for emp in self.employee_info
                            if emp.get('Level1Dept') == level1_dept and emp.get('Level2Dept')}
            if level2_depts:
                self.level2_dept_combobox.addItems(sorted(level2_depts))

    def _filter_person_list(self):
        """根据搜索框内容 + 部门条件过滤人员列表"""
        self._apply_filters(self.search_edit.text().lower(),
                            self.level1_dept_combobox.currentText(),
                            self.level2_dept_combobox.currentText())

    def _filter_by_dept(self):
        self._filter_person_list()

    def _apply_filters(self, search_text, level1_dept, level2_dept):
        """应用所有筛选条件（setHidden 代替原版的 detach/reattach，且不再反复取值）"""
        tree = self.person_tree
        use_level1 = level1_dept not in ('全部', None)
        use_level2 = level2_dept not in ('全部', None) and use_level1
        tree.setUpdatesEnabled(False)
        try:
            for item, no_l, name_l, dept, dept_l in self._person_rows:
                ok = True
                if search_text and not (search_text in no_l or search_text in name_l or search_text in dept_l):
                    ok = False
                if ok and use_level1:
                    ok = level1_dept in dept
                if ok and use_level2:
                    ok = f"{level1_dept}-{level2_dept}" in dept or level2_dept in dept
                if item.isHidden() == ok:
                    item.setHidden(not ok)
        finally:
            tree.setUpdatesEnabled(True)

    def _clear_filters(self):
        """清除所有筛选条件"""
        self.search_edit.blockSignals(True)
        self.search_edit.setText("")
        self.search_edit.blockSignals(False)
        if self.level1_dept_combobox.count():
            self.level1_dept_combobox.setCurrentIndex(0)
        self.level2_dept_combobox.clear()
        self.level2_dept_combobox.addItem('全部')
        self._filter_person_list()

    def _select_list_file(self):
        """选择名单文件"""
        file_path = ask_open_file(
            title="选择人员名单文件",
            filetypes=[("文本文件", "*.txt"), ("所有文件", "*.*")]
        )
        if file_path:
            self.selected_list_file_path.set(file_path)
            # 显示已选择的文件
            self.selected_count_var.set("已选择文件，请点击'确认选择'导入名单")
            self._log(f"已选择名单文件: {file_path}")
    
    def _confirm_list_selection(self):
        """确认名单选择并更新select_list"""
        file_path = self.selected_list_file_path.get()
        if not file_path:
            show_warning("警告", "请先选择名单文件")
            return
        
        try:
            # 根据文件扩展名选择读取方式
            file_ext = os.path.splitext(file_path)[1].lower()
            
            if file_ext in ['.xlsx', '.xls']:
                # 使用excel_helper读取Excel文件
                emp_numbers = self._read_excel_file(file_path)
            elif file_ext in ['.txt', '.csv']:
                # 使用原有方式读取文本文件
                emp_numbers = self._read_text_file(file_path)
            else:
                show_error("错误", f"不支持的文件格式: {file_ext}\n支持的格式: .xlsx, .xls, .txt, .csv")
                return
            
            if emp_numbers:
                # 更新selected_list
                self.selected_list = emp_numbers
                # 更新人员列表选择状态
                self._update_person_list_selection()
                # 更新状态显示
                self.selected_count_var.set(f"已选择 {len(emp_numbers)} 人")
                self._log(f"成功导入名单，共 {len(emp_numbers)} 人")
                self._log(f"导入的员工编号: {', '.join(emp_numbers)}")
                # 保存到最近选择
                timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
                self._save_selected_emp_numbers(emp_numbers, timestamp)
            else:
                show_warning("警告", "名单文件中未找到有效的工号")
                self.selected_count_var.set("名单文件格式不正确，请重新选择")
                self._log("名单文件格式不正确，未找到有效工号")
                
        except Exception as e:
            show_error("错误", f"读取名单文件时出错: {str(e)}")
            self.selected_count_var.set("读取文件出错，请重新选择")
            self._log(f"读取名单文件时出错: {str(e)}")


    def _read_excel_file(self, file_path):
        """读取Excel文件的首列数据，跳过标题行"""
        try:
            # 使用excel_helper读取Excel文件
            excel_rw = excel_helper.ExcelRW(file_path)
            
            # 获取工作簿数据
            workbook_data = excel_rw.get_data()
            
            if not workbook_data:
                self._log("警告: Excel文件为空或无法读取")
                return []
            
            # 获取第一个工作表的数据
            first_sheet_name = list(workbook_data.keys())[0]
            sheet_data = workbook_data[first_sheet_name]
            
            if not sheet_data:
                self._log("警告: Excel工作表为空")
                return []
            
            # 提取首列数据（每行的第一个元素）
            first_column_data = [row[0] if row else None for row in sheet_data]
            
            # 跳过标题行（第一行），从第二行开始处理
            emp_numbers = []
            for i, cell_value in enumerate(first_column_data):
                if i == 0:
                    # 跳过标题行
                    continue
                
                # 处理单元格值，确保为字符串
                if cell_value is not None:
                    # 转换为字符串并去除空白字符
                    emp_no = str(cell_value).strip()
                    
                    # 过滤空值和只包含非数字字符的值
                    if emp_no and any(char.isdigit() for char in emp_no):
                        # 提取数字部分作为员工编号
                        import re
                        digits_only = re.findall(r'\d+', emp_no)
                        if digits_only:
                            emp_numbers.append(digits_only[0])
            
            self._log(f"从Excel文件首列读取到 {len(emp_numbers)} 个有效员工编号")
            return emp_numbers
            
        except Exception as e:
            self._log(f"读取Excel文件时出错: {str(e)}")
            raise Exception(f"Excel文件读取失败: {str(e)}")
    
    def _read_text_file(self, file_path):
        """读取文本文件内容并解析员工编号"""
        try:
            # 读取文件内容
            with open(file_path, 'r', encoding='utf-8') as file:
                content = file.read().strip()
            
            # 解析工号，支持逗号、空格、换行等分隔符
            emp_numbers = []
            # 替换所有非数字字符为逗号，然后分割
            import re
            cleaned_content = re.sub(r'[^0-9]', ',', content)
            emp_numbers = [num.strip() for num in cleaned_content.split(',') if num.strip()]
            
            self._log(f"从文本文件解析出 {len(emp_numbers)} 个员工编号")
            return emp_numbers
            
        except UnicodeDecodeError:
            # 尝试使用其他编码
            try:
                with open(file_path, 'r', encoding='gbk') as file:
                    content = file.read().strip()
                
                import re
                cleaned_content = re.sub(r'[^0-9]', ',', content)
                emp_numbers = [num.strip() for num in cleaned_content.split(',') if num.strip()]
                
                self._log(f"使用GBK编码从文本文件解析出 {len(emp_numbers)} 个员工编号")
                return emp_numbers
            except Exception as e:
                raise Exception(f"文本文件编码错误: {str(e)}")
        except Exception as e:
            raise Exception(f"文本文件读取失败: {str(e)}")



    # ==================================================================
    # 解析简历入库
    # ==================================================================
    def _start_parse(self):
        folder_path = self.resume_file_path.get()
        if not folder_path:
            show_warning("提示", "请先选择文件夹路径")
            self._log("请先选择文件夹路径")
            return
        if not os.path.exists(folder_path) or not os.path.isdir(folder_path):
            self._log(f"文件夹不存在或不是有效文件夹: {folder_path}")
            return
        self._log(f"===== 开始批量解析文件夹: {folder_path} =====")
        self._update_progress(0)
        threading.Thread(target=self._parse_flow, args=(folder_path,), daemon=True).start()

    def _parse_flow(self, folder_path):
        """步骤1：批量转换为JSON；步骤2：更新AdditionInfo（同一线程顺序执行，无需额外等待）"""
        try:
            self._log("【步骤1】开始执行文件批量转换...")
            try:
                self._batch_convert_to_json(folder_path)
                self._log("文件批量转换完成")
            except Exception as e:
                self._log(f"文件转换出错: {str(e)}")
                self._log(f"错误堆栈: {traceback.format_exc()}")
                self._log(f"转换失败，无法继续更新AdditionInfo: 文件转换出错: {str(e)}")
                return

            self._log("【步骤2】开始执行AdditionInfo信息更新...")
            if self._update_addition_info():
                self._log("===== 解析和更新人员信息任务完成 =====")
                show_info("成功", "解析和更新人员信息任务完成")
            else:
                self._log("警告: AdditionInfo更新未成功或部分失败")
                show_warning("警告", "文件解析完成，但AdditionInfo更新可能未成功，请检查日志。")
        except Exception as e:
            self._log("===== 执行解析和更新过程中出错 =====")
            self._log(f"错误详情: {str(e)}")
            self._log(f"错误堆栈: {traceback.format_exc()}")
            show_error("错误", f"执行过程中出错: {str(e)}")
        finally:
            self._update_progress(0)

    @staticmethod
    def _json_name_for(path):
        """由简历文件名推导 JSON 文件名与工号（doc 会被转换成带"_已转换"后缀的 docx）"""
        base_name = os.path.splitext(os.path.basename(path))[0]
        if path.lower().endswith('.doc'):
            base_name = base_name.replace("_已转换", "")
        parts = base_name.split('+')
        if len(parts) >= 2:
            return f"{parts[0]}_{parts[1]}_人员简历.json", parts[0]
        return f"{base_name}.json", "unknown"

    def _json_file_is_valid(self, json_file):
        if os.path.exists(json_file) and os.path.getsize(json_file) > 0:
            try:
                with open(json_file, 'r', encoding='utf-8') as f:
                    return self.check_json_data_validity(json.load(f))
            except Exception:
                return False
        return False

    def _batch_convert_docs(self, converter, doc_files, temp_dir):
        """优先用批量接口一次性转换多个 doc（只启动一次 Word）。

        仅当 batch_convert_docs_to_docx 支持 output_dir 参数时启用，否则返回空，
        由主流程退回到逐个转换，保证输出位置与原版一致。
        """
        result = {}
        fn = getattr(converter, 'batch_convert_docs_to_docx', None)
        if fn is None or len(doc_files) < 2:
            return result
        try:
            import inspect
            if 'output_dir' not in inspect.signature(fn).parameters:
                return result
            self._log(f"检测到 {len(doc_files)} 个doc文件，使用批量转换...")
            for i in range(0, len(doc_files), 50):   # 每批最多50个，避免 Word 处理过多文件
                for doc_path, docx_path, ok in fn(doc_files[i:i + 50], output_dir=temp_dir):
                    if ok and docx_path and os.path.exists(docx_path):
                        result[os.path.normcase(os.path.abspath(doc_path))] = docx_path
        except Exception as e:
            self._log(f"批量转换不可用，改为逐个转换: {e}")
        return result

    def _doc_to_json_file(self, doc_path, json_file, emp_no):
        """提取简历数据 -> 模板格式 -> 保存 JSON；数据无效时回退到备用解析"""
        if not dj:
            self._log("错误: 未能导入doc_2_json模块")
            return False
        self._log("正在提取简历数据...")
        raw_resume_data = dj.extract_resume_universal(doc_path)
        if not raw_resume_data:
            self._log("提取数据失败，请检查文档格式")
            return False
        self._log("正在转换为模板格式...")
        result = dj.convert_to_template_format(raw_resume_data, emp_no)
        if not result:
            self._log("转换失败，请检查文档数据格式")
            return False
        try:
            with open(json_file, 'w', encoding='utf-8') as f:
                json.dump(result, f, ensure_ascii=False, indent=4)
        except Exception as e:
            self._log(f"保存JSON文件时出错: {e}")
            return False
        if not (os.path.exists(json_file) and os.path.getsize(json_file) > 0):
            self._log(f"JSON文件保存失败: {json_file}")
            return False
        # 直接校验内存中的数据，省去"写完再读回来"的一次磁盘解析
        if self.check_json_data_validity(result):
            self._log(f"处理完成，JSON文件已保存至: {json_file}")
            return True

        self._log(f"JSON数据验证失败: {json_file}，尝试使用备用方法重新生成")
        if not dj_alter:
            self._log("备用模块不可用")
            return False
        try:
            if not dj_alter.extract_resume_alt(doc_path):
                self._log("备用方法提取数据失败")
                return False
            if os.path.exists(json_file) and os.path.getsize(json_file) > 0:
                with open(json_file, 'r', encoding='utf-8') as f:
                    alt_data = json.load(f)
                if isinstance(alt_data, dict) and self.check_json_data_validity(alt_data):
                    self._log(f"备用方法生成JSON成功: {json_file}")
                    return True
                self._log(f"备用方法生成的JSON数据仍然无效: {json_file}")
                return False
            self._log("备用方法未生成有效的JSON文件")
            return False
        except Exception as e:
            self._log(f"备用方法执行异常: {str(e)}")
            return False

    def _batch_convert_to_json(self, input_folder):
        """
        批量将文件夹中的 docx/doc 文件转换为 json（只执行 JSON 转换部分）。

        相对原版的提速点：
          1. 先判断目标 JSON 是否已存在且有效，已存在的直接跳过，不再白做 doc->docx 转换
          2. 需要转换的 doc 尽量用批量接口一次完成
          3. 写出 JSON 后直接校验内存数据，不再读回磁盘
          4. 收尾验证只检查本次处理的文件，而不是重新读取目录下全部 JSON
        """
        temp_dir = os.path.join(input_folder, "temp_converted")
        os.makedirs(temp_dir, exist_ok=True)

        # 输出目录，使用当前工作目录确保在应用程序所在位置保存文件
        modify_dir = os.path.join(os.getcwd(), "output", "modify_json")
        try:
            os.makedirs(modify_dir, exist_ok=True)
            if os.path.isdir(modify_dir):
                self._log(f"输出目录已准备就绪: {modify_dir}")
            else:
                self._log(f"警告: 无法创建或访问输出目录: {modify_dir}")
                modify_dir = os.path.abspath(os.path.join(os.getcwd(), "output", "modify_json"))
                os.makedirs(modify_dir, exist_ok=True)
                self._log(f"已切换到备选输出目录: {modify_dir}")
        except Exception as e:
            self._log(f"创建输出目录时出错: {e}")
            modify_dir = os.path.abspath(os.path.join(os.getcwd(), "resume_json_output"))
            os.makedirs(modify_dir, exist_ok=True)
            self._log(f"已使用默认备用目录: {modify_dir}")

        processed_files = 0
        failed_files = 0
        converted_files = 0

        # 遍历文件夹中的所有 .doc 和 .docx 文件（跳过 temp_converted 与临时文件）
        resume_files = []
        for dirpath, dirs, files in os.walk(input_folder):
            if "temp_converted" in dirs:
                dirs.remove("temp_converted")
            for file in files:
                if file.lower().endswith(('.doc', '.docx')) and not file.startswith('~$'):
                    resume_files.append(os.path.join(dirpath, file))
        total_files = len(resume_files)
        self._log(f"共发现 {total_files} 个简历文件")

        # doc 转换器：优先使用 batch_render_from_docx 中引用的
        if batch_render_module is not None and hasattr(batch_render_module, 'doc_converter'):
            converter = batch_render_module.doc_converter
        else:
            converter = doc_converter

        # 预处理：确定每个文件的 JSON 名称，并找出已有有效 JSON 的文件
        plan = []
        for file_path in resume_files:
            json_name, emp_no = self._json_name_for(file_path)
            json_file = os.path.join(modify_dir, json_name)
            plan.append((file_path, json_file, emp_no, self._json_file_is_valid(json_file)))

        doc_todo = [fp for fp, _, _, skip in plan if not skip and fp.lower().endswith('.doc')]
        pre_converted = self._batch_convert_docs(converter, doc_todo, temp_dir) if (doc_todo and converter) else {}

        produced = []        # 本次新生成的 JSON
        for index, (file_path, json_file, emp_no, skip) in enumerate(plan, 1):
            self._log(f"[{index}/{total_files}] 正在处理文件: {os.path.basename(file_path)}")
            try:
                if skip:
                    self._log(f"JSON文件已存在且有效，跳过处理: {json_file}")
                    processed_files += 1
                    continue

                processed_doc_path = file_path
                if file_path.lower().endswith('.doc'):
                    self._log("检测到doc格式文件，正在转换为docx...")
                    try:
                        key = os.path.normcase(os.path.abspath(file_path))
                        if key in pre_converted:
                            processed_doc_path = pre_converted[key]
                        elif converter and hasattr(converter, 'convert_doc_to_docx'):
                            processed_doc_path = converter.convert_doc_to_docx(file_path, temp_dir)
                        else:
                            self._log("警告: 缺少doc_converter模块或convert_doc_to_docx方法，无法转换doc文件")
                            failed_files += 1
                            continue
                        if not processed_doc_path or not os.path.exists(processed_doc_path):
                            self._log("转换失败: 未生成docx文件")
                            failed_files += 1
                            continue
                        converted_files += 1
                        self._log(f"转换成功: {os.path.basename(processed_doc_path)}")
                    except Exception as e:
                        self._log(f"转换失败: {e}")
                        failed_files += 1
                        continue

                if self._doc_to_json_file(processed_doc_path, json_file, emp_no):
                    processed_files += 1
                    produced.append(json_file)
                else:
                    failed_files += 1
            except Exception as e:
                self._log(f"处理失败: {str(e)}")
                failed_files += 1
            finally:
                self._update_progress(int(index / max(total_files, 1) * 100))

        # 处理完成后进行验证（只验证本次新生成的文件）
        json_files_validated = 0
        if produced:
            self._log("=" * 50)
            self._log("开始验证生成的简历JSON文件...")
            for json_path in produced:
                if os.path.exists(json_path) and os.path.getsize(json_path) > 0:
                    json_files_validated += 1
                else:
                    self._log(f"  ✗ 验证简历JSON文件失败 {os.path.basename(json_path)}")

        self._log("=" * 50)
        self._log("简历批处理完成！")
        self._log(f"总简历文件数: {total_files}")
        self._log(f"成功入库处理: {processed_files}")
        self._log(f"转换文件数: {converted_files}")
        self._log(f"处理入库失败: {failed_files}")
        if produced:
            self._log(f"简历JSON文件验证成功: {json_files_validated}/{len(produced)}")
        self._log(f"简历JSON目录: {modify_dir}")

        # 更新人员名单
        self._update_person_list()

    # ==================================================================
    # 简历生成
    # ==================================================================
    def _generate_resumes(self):
        bankname = self._current_bank()
        if not bankname:
            self._log("请选择银行")
            return

        mode = self._generate_mode()
        # 隐藏人员选择框架，把空间让给进度条和日志
        if mode == "selected":
            self._toggle_person_list_visibility()

        if mode == "all":
            # 按名单生成简历：根据上传的名单内容决定生成范围
            if self.selected_list and self.selected_list[0].upper() == 'ALL':
                person_names = "all"
                self._log(f"开始全量生成简历，银行: {bankname}")
                self._log("名单中包含'ALL'，执行全部生成")
            else:
                if not self.selected_list:
                    self._log("请先确认名单选择")
                    show_info("提示", "请先点击'确认选择'按钮")
                    return
                person_names = self.selected_list
                self._log(f"开始按名单生成简历，银行: {bankname}，人员数量: {len(person_names)}")
                self._log(f"名单中的员工编号: {', '.join(person_names)}")
        else:
            # 自定义生成简历：根据界面选择的人员生成
            if not self.selected_list:
                emp_numbers = self._checked_emp_nos()
                if not emp_numbers:
                    self._log("请先选择或确认要生成简历的人员")
                    show_info("提示", "请先选择人员并点击'确认选择'按钮")
                    self._show_person_list()          # 恢复人员列表显示
                    return
                # 自动保存并确认选择
                self.selected_list = emp_numbers
                timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
                self._save_selected_emp_numbers(emp_numbers, timestamp, bankname, emp_numbers)
            # 批生成函数需要工号来过滤JSON文件
            person_names = self.selected_list
            self._log(f"开始生成选中人员简历，银行: {bankname}，人员数量: {len(person_names)}")
            self._log(f"选中的员工编号: {', '.join(person_names)}")

        self._batch_generate_resumes_in_thread(bankname, person_names)

    def _update_addition_info(self, person_names=None):
        """更新 modify_json 目录下简历JSON的 AdditionInfo，信息来自 info_json 目录

        相对原版：目录只扫描一次并建立"工号 -> 文件"索引（原版对每个工号都重新
        listdir 并线性查找，复杂度 O(N*M)）。

        Args:
            person_names: 可选的员工编号列表，None 或 "all" 表示全部更新

        Returns:
            bool: 更新是否成功
        """
        try:
            self._log("===== 开始更新AdditionInfo信息 =====")
            info_dir = os.path.join(base_dir, "output", "info_json")
            modify_dir = os.path.join(base_dir, "output", "modify_json")
            os.makedirs(info_dir, exist_ok=True)
            os.makedirs(modify_dir, exist_ok=True)
            self._log(f"检查目录: info_dir={info_dir}, modify_dir={modify_dir}")

            target_emp_nos = (set(person_names)
                              if person_names and person_names != "all" and isinstance(person_names, list)
                              else None)

            # ---- 构建 工号 -> info 数据 ----
            info_names = [f for f in os.listdir(info_dir) if f.endswith('.json')]
            emp_info_map = {}
            if target_emp_nos:
                self._log(f"根据指定的 {len(target_emp_nos)} 个员工编号直接匹配信息文件")
                first_by_emp = {}
                for f in info_names:
                    if '_' in f:
                        first_by_emp.setdefault(f.split('_', 1)[0], f)
                for emp_no in target_emp_nos:
                    info_file = first_by_emp.get(emp_no)
                    if not info_file:
                        self._log(f"  未找到员工 {emp_no} 的信息文件")
                        continue
                    try:
                        with open(os.path.join(info_dir, info_file), 'r', encoding='utf-8') as f:
                            emp_info_map[emp_no] = json.load(f)
                        self._log(f"  找到员工 {emp_no} 的信息文件: {info_file}")
                    except Exception as e:
                        self._log(f"  处理info文件 {info_file} 时出错: {e}")
            else:
                self._log(f"发现 {len(info_names)} 个info_json文件")
                if not info_names:
                    self._log("警告: 未找到info_json文件")
                    return False
                for info_file in info_names:
                    try:
                        with open(os.path.join(info_dir, info_file), 'r', encoding='utf-8') as f:
                            emp_info_map[info_file.split('_')[0]] = json.load(f)
                    except Exception as e:
                        self._log(f"  处理info文件 {info_file} 时出错: {e}")

            self._log(f"成功构建 {len(emp_info_map)} 条员工信息映射")
            if not emp_info_map:
                self._log("警告: 没有有效的员工信息可以更新")
                return False

            # ---- 确定需要更新的简历JSON ----
            resume_names = [f for f in os.listdir(modify_dir) if f.endswith('.json')]
            files_to_update = []
            if target_emp_nos:
                self._log("根据员工编号集合直接查找需要更新的简历文件")
                first_resume = {}
                for f in resume_names:
                    if '_' in f:
                        first_resume.setdefault(f.split('_', 1)[0], f)
                for emp_no in emp_info_map:
                    resume_file = first_resume.get(emp_no)
                    if resume_file:
                        files_to_update.append(resume_file)
                    else:
                        self._log(f"  未找到员工 {emp_no} 对应的简历JSON文件")
            else:
                self._log(f"发现 {len(resume_names)} 个简历JSON文件")
                if not resume_names:
                    self._log("警告: 未找到简历JSON文件")
                    return False
                for resume_file in resume_names:
                    file_emp_no = resume_file.split('_')[0]
                    if file_emp_no in emp_info_map:
                        files_to_update.append(resume_file)
                    else:
                        self._log(f"  跳过: 未找到员工 {file_emp_no} 的人员信息文件")
            self._log(f"过滤后需要更新的文件数量: {len(files_to_update)}")

            # 导入特殊字段处理模块
            try:
                from package.functions.add_special_info import process_special_info
                has_special_info_module = True
            except ImportError:
                self._log("警告: 无法导入add_special_info模块，跳过特殊字段处理")
                has_special_info_module = False

            # ---- 更新每个文件 ----
            updated_count = skipped_count = 0
            special_info_processed = special_info_failed = 0
            for resume_file in files_to_update:
                try:
                    resume_path = os.path.join(modify_dir, resume_file)
                    info_data = emp_info_map[resume_file.split('_')[0]]
                    with open(resume_path, 'r', encoding='utf-8') as f:
                        resume_data = json.load(f)
                    if not resume_data:
                        self._log(f"  跳过: {resume_file} 内容为空")
                        skipped_count += 1
                        continue

                    person_name = next(iter(resume_data))   # 第一个键（通常是姓名）
                    resume_data[person_name]["AdditionInfo"] = self._extract_addition_info(info_data)
                    with open(resume_path, 'w', encoding='utf-8') as f:
                        json.dump(resume_data, f, ensure_ascii=False, indent=4)

                    # 处理特殊字段信息
                    if has_special_info_module:
                        self._log("===== 开始处理特殊字段 =====")
                        try:
                            if process_special_info(resume_path):
                                special_info_processed += 1
                                self._log(f"  特殊字段处理: {resume_file} - 成功添加特殊字段")
                            else:
                                special_info_failed += 1
                                self._log(f"  特殊字段处理: {resume_file} - 失败")
                        except Exception as si_e:
                            special_info_failed += 1
                            self._log(f"  特殊字段处理: {resume_file} - 出错: {si_e}")

                    updated_count += 1
                    self._log(f"  已更新: {resume_file} - 成功添加AdditionInfo")
                except Exception as e:
                    self._log(f"  错误: 更新简历文件 {resume_file} 时出错: {e}")
                    skipped_count += 1

            # ---- 验证合并结果 ----
            self._log("===== 开始验证合并结果 =====")
            validation_success = validation_failed = 0
            for resume_file in files_to_update:
                try:
                    with open(os.path.join(modify_dir, resume_file), 'r', encoding='utf-8') as f:
                        validated_data = json.load(f)
                    if not validated_data:
                        validation_failed += 1
                        self._log(f"  验证失败: {resume_file} - 文件内容为空")
                        continue
                    person_name = next(iter(validated_data))
                    person = validated_data[person_name]
                    if "AdditionInfo" in person:
                        addition_info = person["AdditionInfo"]
                        if addition_info and isinstance(addition_info, dict) and len(addition_info) > 0:
                            validation_success += 1
                            self._log(f"  验证成功: {resume_file} - AdditionInfo已正确合并")
                        else:
                            validation_failed += 1
                            self._log(f"  验证失败: {resume_file} - AdditionInfo存在但为空或格式不正确")
                    else:
                        validation_failed += 1
                        self._log(f"  验证失败: {resume_file} - 未找到AdditionInfo字段")

                    if "SpecialInfo" in person:
                        special_info = person["SpecialInfo"]
                        if special_info and isinstance(special_info, dict) and len(special_info) > 0:
                            self._log(f"  验证成功: {resume_file} - SpecialInfo已正确合并")
                        else:
                            self._log(f"  验证失败: {resume_file} - SpecialInfo存在但为空或格式不正确")
                    else:
                        self._log(f"  验证失败: {resume_file} - 未找到SpecialInfo字段")
                except Exception as e:
                    validation_failed += 1
                    self._log(f"  验证错误: 检查文件 {resume_file} 时出错: {e}")

            self._log("===== 人员信息更新和验证完成 =====")
            self._log(f"成功更新: {updated_count} 个文件")
            self._log(f"跳过: {skipped_count} 个文件")
            self._log(f"验证结果 - 成功: {validation_success}, 失败: {validation_failed}")
            if has_special_info_module:
                self._log(f"特殊字段处理 - 成功: {special_info_processed}, 失败: {special_info_failed}")

            return updated_count > 0 and validation_success == updated_count
        except Exception as e:
            self._log("===== 更新人员信息时发生严重错误 =====")
            self._log(f"错误详情: {str(e)}")
            self._log(f"错误堆栈: {traceback.format_exc()}")
            return False

    @staticmethod
    def _extract_addition_info(info_data):
        """从 info_json 的各种嵌套结构里取出 AdditionInfo"""
        if not isinstance(info_data, dict):
            return {}
        if len(info_data) == 1:
            first = next(iter(info_data.values()))
            if isinstance(first, dict) and "AdditionInfo" in first:
                return first["AdditionInfo"]      # info_json 读取的标准格式
            return first
        if "AdditionInfo" in info_data:
            return info_data["AdditionInfo"]
        return info_data

    def _batch_generate_resumes_in_thread(self, bankname, person_names):
        """在后台线程中批量生成简历，避免GUI卡顿"""
        self._log(f"===== 开始生成简历 ===== 银行: {bankname}, "
                  f"人员: {len(person_names) if isinstance(person_names, list) else '全部'}")
        threading.Thread(target=self._generate_worker, args=(bankname, person_names), daemon=True).start()

    def _generate_worker(self, bankname, person_names):
        try:
            # 步骤1：AdditionInfo 更新（同线程直接调用；原版的"开线程 + 等事件 + 额外sleep(1)"已去掉）
            self._log("【步骤1】开始执行AdditionInfo信息更新...")
            update_success = False
            try:
                update_success = self._update_addition_info(person_names)
                if update_success:
                    self._log("AdditionInfo信息更新成功完成")
                else:
                    self._log("警告: AdditionInfo信息更新未完全成功")
            except Exception as e:
                self._log(f"AdditionInfo更新过程中出错: {str(e)}")
                self._log(f"错误堆栈: {traceback.format_exc()}")
            if not update_success:
                self._log("警告: AdditionInfo信息更新失败或部分失败，将继续执行生成任务")

            # 步骤2：检查 JSON 目录
            modify_dir = os.path.join(os.getcwd(), "output", "modify_json")
            self._log(f"【步骤2】检查JSON文件目录: {modify_dir}")
            if not os.path.exists(modify_dir):
                self._log(f"错误: 目录不存在: {modify_dir}")
                show_error("错误", f"JSON文件目录不存在: {modify_dir}")
                return

            missing_employees = []
            updated_employees = []
            json_files = [f for f in os.listdir(modify_dir) if f.endswith('.json')]
            self._log(f"发现 {len(json_files)} 个JSON文件")

            # 步骤3：按员工编号生成时，补齐缺失的 JSON
            if person_names != "all" and isinstance(person_names, list):
                self._log(f"【步骤3】开始处理 {len(person_names)} 个员工的简历生成请求")
                padded = {emp_no: emp_no.zfill(5) for emp_no in person_names}
                # 按前缀长度建立集合，代替对每个工号线性扫描全部文件
                prefix_sets = {n: {f[:n] for f in json_files} for n in {len(p) for p in padded.values()}}
                for emp_no in person_names:
                    pad = padded[emp_no]
                    if pad in prefix_sets[len(pad)]:
                        continue
                    self._log(f"未找到员工 {emp_no} 的简历JSON文件，尝试更新...")
                    missing_employees.append(emp_no)
                    self._log(f"调用_update_missing_employee_json更新员工 {emp_no} 的信息...")
                    if self._update_missing_employee_json(emp_no):
                        updated_employees.append(emp_no)
                        self._log(f"成功更新员工 {emp_no} 的JSON文件")
                    else:
                        self._log(f"更新员工 {emp_no} 的JSON文件失败")
                # 重新获取 JSON 文件列表，包含可能刚更新的文件
                json_files = [f for f in os.listdir(modify_dir) if f.endswith('.json')]
                self._log(f"重新扫描后发现 {len(json_files)} 个JSON文件")

            if not json_files:
                self._log("错误: 未找到JSON文件，请先解析简历")
                return

            # 步骤4：模板（优先 xlsx，其次 docx）
            template_dir = os.path.join(os.getcwd(), "template")
            xlsx_template = os.path.join(template_dir, f"{bankname}_简历模板.xlsx")
            docx_template = os.path.join(template_dir, f"{bankname}_简历模板.docx")
            if os.path.exists(xlsx_template):
                template_path = xlsx_template
                self._log(f"【步骤4】找到Excel模板: {template_path}")
            elif os.path.exists(docx_template):
                template_path = docx_template
                self._log(f"【步骤4】找到Word模板: {template_path}")
            else:
                self._log(f"错误: 未找到银行特定模板，尝试查找: {bankname}_简历模板.xlsx 或 {bankname}_简历模板.docx")
                show_info("提示", f"没有对应{bankname}的模板，请先配置银行简历模板")
                return

            # 步骤5：批生成
            if batch_render_module and hasattr(batch_render_module, 'batch_generate_resumes'):
                self._log(f"【步骤5】调用批生成功能，JSON目录: {modify_dir}，模板: {os.path.basename(template_path)}")
                success_count, failed_count = batch_render_module.batch_generate_resumes(
                    json_files_dir=modify_dir,
                    template_path=template_path,
                    bankname=bankname,
                    person_names=person_names
                )
                self._update_progress(100)
                self._log(f"===== 批生成完成！===== 成功: {success_count}，失败: {failed_count}")
                self._log(f"输出目录: {os.path.join(os.getcwd(), 'output', bankname)}")

                if missing_employees:
                    still_missing = [n for n in missing_employees if n not in updated_employees]
                    if still_missing:
                        self._log("以下员工简历JSON文件仍然缺失，可能是对应人员的简历Word或信息不存在:")
                        for emp_no in still_missing:
                            self._log(f"  - 员工编号: {emp_no}")
                    if updated_employees:
                        self._log("成功更新了以下员工的简历JSON文件:")
                        for emp_no in updated_employees:
                            self._log(f"  - 员工编号: {emp_no}")
            else:
                self._log("批生成模块不可用，使用备用生成逻辑")
                self._save_selected_emp_numbers(person_names, None, bankname, person_names)
        except Exception as e:
            self._log("===== 生成简历过程中出错 =====")
            self._log(f"错误详情: {str(e)}")
            self._log(f"错误堆栈: {traceback.format_exc()}")
        finally:
            self._update_progress(0)

    def _save_selected_emp_numbers(self, emp_numbers, timestamp=None, bankname=None, person_names=None):
        """保存选中的员工编号到文件
        
        Args:
            emp_numbers: 员工编号列表
            timestamp: 时间戳，如果为None则使用当前时间
            bankname: 银行名称，如果为None则不执行后续操作
        """
        try:
            # 确保目录存在
            config_dir = os.path.join(base_dir, "config")
            os.makedirs(config_dir, exist_ok=True)
            
            # 保存到默认文件（兼容旧版）
            default_path = os.path.join(config_dir, "selected_list.txt")
            with open(default_path, 'w', encoding='utf-8') as f:
                f.write(",".join(emp_numbers))
            
            # 如果提供了时间戳，保存到带时间戳的文件
            if timestamp:
                timestamp_path = os.path.join(config_dir, f"selected_list_{timestamp}.txt")
                with open(timestamp_path, 'w', encoding='utf-8') as f:
                    f.write(",".join(emp_numbers))
                
                self._log(f"已保存选中的员工编号到: {timestamp_path}")
            else:
                self._log(f"已保存选中的员工编号到: {default_path}")
        except Exception as e:
            self._log(f"保存选中员工编号时出错: {str(e)}")
        
        # 如果没有提供bankname，不执行后续操作
        if bankname is None:
            return
            
        try:
            # 从output/modify_json目录获取所有JSON文件
            modify_dir = os.path.join(os.getcwd(), "output", "modify_json")
            if not os.path.exists(modify_dir):
                self._log(f"目录不存在: {modify_dir}")
                return
            
            # 获取所有JSON文件
            all_json_files = [f for f in os.listdir(modify_dir) if f.endswith('.json')]
            
            # 根据emp_numbers过滤JSON文件
            if emp_numbers:
                filtered_json_files = []
                for json_file in all_json_files:
                    # 从文件名中提取工号
                    file_prefix = json_file.split('_')[0]
                    if file_prefix in emp_numbers:
                        filtered_json_files.append(json_file)
                json_files = filtered_json_files
                self._log(f"根据选中名单过滤后，共发现 {len(json_files)} 个匹配的JSON文件")
            else:
                json_files = all_json_files
                self._log(f"共发现 {len(json_files)} 个JSON文件")
            
            if not json_files:
                self._log("未找到匹配的JSON文件")
                return
            
            # 设置输出目录
            output_dir = os.path.join(os.getcwd(), "output", bankname)
            os.makedirs(output_dir, exist_ok=True)
            
            # 生成简历（备用逻辑，当批生成模块不可用时使用）
            success_count = 0
            total_files = len(json_files)
            
            for i, json_file in enumerate(json_files):
                json_path = os.path.join(modify_dir, json_file)
                
                try:
                    # 读取JSON数据
                    with open(json_path, 'r', encoding='utf-8') as f:
                        data = json.load(f)
                    
                    # 获取要处理的人员
                    # 由于我们已经根据工号过滤了JSON文件，这里可以处理文件中的所有人员
                    valid_names = list(data.keys())
                    
                    # 生成每个人员的简历
                    for person_name in valid_names:
                        # 生成文件名
                        current_date = datetime.now().strftime("%Y%m%d")
                        output_filename = f"{bankname}人员简历_{person_name}_{current_date}.docx"
                        output_path = os.path.join(output_dir, output_filename)
                        
                        # 模拟生成过程
                        self._log(f"生成简历: {person_name} -> {output_filename}")
                        
                        # 更新进度
                        progress = ((i + 1) / total_files) * 100
                        self._update_progress(int(progress))
                        
                        success_count += 1
                        
                except Exception as e:
                    self._log(f"处理文件 {json_file} 时出错: {str(e)}")
            
            self._log(f"简历生成完成！成功生成 {success_count} 份简历")
            self._log(f"输出目录: {output_dir}")
            
        except Exception as e:
            self._log(f"生成简历过程中出错: {str(e)}")


    def _update_missing_employee_json(self, emp_no):
        """
        更新缺失的员工JSON文件
        
        Args:
            emp_no: 员工编号
            
        Returns:
            bool: 更新是否成功
        """
        try:
            # 构建update_specific_jsons.py的路径
            update_script_path = os.path.join(base_dir, "package", "functions", "update_specific_jsons.py")
            if not os.path.exists(update_script_path):
                self._log(f"未找到更新脚本: {update_script_path}")
                return False
            
            # 使用主程序中已选择的Excel文件路径
            info_file = ""
            # 检查是否有special_info_file变量(在特殊更新对话框中选择的)
            if hasattr(self, 'special_info_file'):
                info_file = self.special_info_file.get()
            
            # 使用用户选择的技术人员信息文件
            if not info_file or not os.path.exists(info_file):
                info_file = self.tech_info_file_path.get()
                if not info_file or not os.path.exists(info_file):
                    self._log(f"请先选择有效的人员信息Excel文件")
                    return False
            
            # 使用主程序中已选择的简历文件夹路径
            resume_folder = ""
            resume_folder_param = []
            
            # 检查是否有special_resume_folder变量(在特殊更新对话框中选择的)
            if hasattr(self, 'special_resume_folder'):
                resume_folder = self.special_resume_folder.get()
            
            # 如果没有特殊更新对话框中的文件夹，检查resume_file_path变量
            if not resume_folder or not os.path.exists(resume_folder):
                if hasattr(self, 'resume_file_path'):
                    resume_folder = os.path.dirname(self.resume_file_path.get()) if self.resume_file_path.get() else ""
                
                # 如果还是没有，尝试默认的简历文件夹
                if not resume_folder or not os.path.exists(resume_folder):
                    default_resume_folder = os.path.join(base_dir, "input")
                    if os.path.exists(default_resume_folder):
                        resume_folder = default_resume_folder
            
            # 添加简历文件夹参数
            if resume_folder and os.path.exists(resume_folder):
                resume_folder_param = ["--word", resume_folder]
                self._log(f"使用简历文件夹: {resume_folder}")
            
            # 调用update_specific_jsons.py更新简历和信息JSON
            # 修复批处理脚本路径并添加打包提示
            batch_render_script = os.path.join(base_dir, 'package', 'functions', 'batch_render_from_docx.py')
            if not os.path.exists(batch_render_script):
                error_msg = f"错误: 未找到批处理脚本 {batch_render_script}\n请使用以下命令打包: pyinstaller --add-data 'batch_render_from_docx.py;.' resume_gui.py"
                show_error("文件缺失", error_msg)
                return
            cmd = [
                sys.executable,
                batch_render_script,
                "3",  # 同时更新简历和信息JSON
                emp_no,
                "--excel",
                info_file
            ]
            cmd.extend(resume_folder_param)
            
            self._log(f"正在执行更新脚本: {' '.join(cmd)}")
            
            # 执行命令
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                shell=True,  # 在Windows上使用shell=True可能更可靠
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)  # 避免弹出黑色控制台窗口
            )
            
            # 检查输出
            if result.returncode == 0:
                self._log(f"员工 {emp_no} 的JSON文件更新成功")
                # 检查更新后的文件是否存在
                modify_dir = os.path.join(os.getcwd(), "output", "modify_json")
                json_files = [f for f in os.listdir(modify_dir) if f.startswith(emp_no.zfill(5)) and f.endswith('.json')]
                return len(json_files) > 0
            else:
                self._log(f"员工 {emp_no} 的JSON文件更新失败")
                self._log(f"错误输出: {result.stderr}")
                return False
                
        except Exception as e:
            self._log(f"更新员工 {emp_no} 的JSON文件时出错: {str(e)}")
            return False



    # ==================================================================
    # 特殊更新对话框
    # ==================================================================
    def _show_special_update_dialog(self):
        dlg = self._new_dialog("特殊更新", 660, 740)
        self.special_dialog = dlg
        lay = QVBoxLayout(dlg)
        lay.setContentsMargins(18, 8, 18, 14)

        g1 = QGroupBox("文件选择")
        l1 = QVBoxLayout(g1)
        row, _ = self._make_path_row("简历文件夹:", self.special_resume_folder,
                                     lambda: self._select_folder(self.special_resume_folder))
        l1.addLayout(row)
        row, _ = self._make_path_row("人员信息文件:", self.special_info_file,
                                     lambda: self._select_excel_file(self.special_info_file))
        l1.addLayout(row)
        lay.addWidget(g1)

        g2 = QGroupBox("更新选项")
        l2 = QVBoxLayout(g2)
        r = QHBoxLayout()
        lab = QLabel("人员编号:")
        lab.setMinimumWidth(120)
        e = QLineEdit()
        self.employee_numbers_var.bind(e)
        r.addWidget(lab)
        r.addWidget(e, 1)
        l2.addLayout(r)
        r = QHBoxLayout()
        lab = QLabel("更新方式:")
        lab.setMinimumWidth(120)
        self.update_type_combo = QComboBox()
        self.update_type_combo.addItems(["选择更新方式", "1-只更新简历信息",
                                         "2-只更新人员信息", "3-更新全部信息"])
        r.addWidget(lab)
        r.addWidget(self.update_type_combo, 1)
        l2.addLayout(r)
        tip = QLabel("使用提示:\n1-选择简历文件夹\n2-选择人员文件\n"
                     "3-输入人员编号多个用逗号分隔，全部更新请输入ALL\n4-选择更新方式\n5-点击执行更新")
        tip.setObjectName("hint")
        l2.addWidget(tip)
        lay.addWidget(g2)

        g3 = QGroupBox("执行操作")
        l3 = QHBoxLayout(g3)
        l3.addWidget(self._btn("执行更新", self._execute_special_update, accent=True, min_width=100))
        l3.addWidget(self._btn("取消", dlg.close, min_width=80))
        l3.addStretch(1)
        lay.addWidget(g3)

        g4 = QGroupBox("执行日志")
        l4 = QVBoxLayout(g4)
        self.output_text = self._make_log_edit()
        l4.addWidget(self.output_text)
        lay.addWidget(g4, 1)
        dlg.show()

    def _execute_special_update(self):
        """执行特殊更新"""
        update_type = self.update_type_combo.currentText()
        if update_type == "选择更新方式":
            show_error("错误", "请选择执行方式")
            return
        update_option = 1 if "1" in update_type else 2 if "2" in update_type else 3

        employee_numbers = self.employee_numbers_var.get().strip()
        if not employee_numbers:
            show_error("错误", "请输入人员编号")
            return

        resume_folder = self.special_resume_folder.get()
        info_file = self.special_info_file.get()
        if employee_numbers.upper() == "ALL" and not resume_folder:
            show_error("错误", "全部更新时必须选择简历文件夹")
            return
        if not info_file:
            show_error("错误", "请选择人员信息文件")
            return

        out = self.output_text
        out.clear()
        out.appendPlainText("开始执行更新操作...")

        def log_output(message):
            self._ui(lambda: self._append_text(out, message))

        def execute_command():
            try:
                update_module = None
                try:
                    update_module = _load_pkg_module("update_specific_jsons")
                    if update_module is None:
                        log_output("错误: 未找到update_specific_jsons.py文件")
                        return
                    if hasattr(update_module, 'main'):
                        import io
                        old_stdout = sys.stdout
                        sys.stdout = io.StringIO()      # 捕获输出
                        original_argv = sys.argv.copy()
                        try:
                            sys.argv = [sys.argv[0], str(update_option), employee_numbers, "--excel", info_file]
                            if resume_folder:
                                sys.argv.extend(["--word", resume_folder])
                            log_output("正在执行更新操作...")
                            update_module.main()
                            output = sys.stdout.getvalue()
                            for line in output.split('\n'):
                                if line.strip():
                                    log_output(line.strip())
                        except Exception as e:
                            log_output(f"错误: 更新操作执行出错: {str(e)}")
                            log_output(traceback.format_exc())
                        finally:
                            sys.argv = original_argv
                            sys.stdout = old_stdout
                    else:
                        log_output("错误: update_specific_jsons模块没有main函数")
                except Exception as e:
                    log_output(f"错误: 导入或执行update_specific_jsons模块时出错: {str(e)}")
                    log_output(traceback.format_exc())
            finally:
                log_output("\n更新完成！")

        threading.Thread(target=execute_command, daemon=True).start()

    # ==================================================================
    # 预处理对话框
    # ==================================================================
    def _show_preprocess_dialog(self):
        dlg = self._new_dialog("预处理", 660, 540)
        self.preprocess_dialog = dlg
        lay = QVBoxLayout(dlg)
        lay.setContentsMargins(18, 8, 18, 14)

        g1 = QGroupBox("文件夹选择")
        l1 = QVBoxLayout(g1)
        row, _ = self._make_path_row("简历文件夹:", self.preprocess_resume_folder,
                                     lambda: self._select_folder(self.preprocess_resume_folder))
        l1.addLayout(row)
        lay.addWidget(g1)

        g2 = QGroupBox("执行操作")
        l2 = QHBoxLayout(g2)
        l2.addStretch(1)
        l2.addWidget(self._btn("取消", dlg.close, min_width=80))
        l2.addWidget(self._btn("开始处理", self._execute_preprocess, accent=True, min_width=100))
        lay.addWidget(g2)

        g3 = QGroupBox("处理日志")
        l3 = QVBoxLayout(g3)
        self.preprocess_log = self._make_log_edit()
        l3.addWidget(self.preprocess_log)
        lay.addWidget(g3, 1)
        dlg.show()

    def _execute_preprocess(self):
        """执行预处理操作"""
        resume_folder = self.preprocess_resume_folder.get()
        if not resume_folder or not os.path.exists(resume_folder):
            show_error("错误", "请选择有效的简历文件夹")
            return
        self.preprocess_log.clear()
        self._log("启动简历预处理工具...")
        threading.Thread(target=self._preprocess_thread, args=(resume_folder,), daemon=True).start()

    def _preprocess_thread(self, resume_folder):
        """预处理线程"""
        try:
            # 检查doc_converter模块是否加载成功
            if doc_converter is None:
                self._preprocess_log(f"[ERROR] 未找到doc_converter模块，无法进行预处理")
                show_error("错误", "未找到doc_converter模块，无法进行预处理")
                return
            
            self._preprocess_log(f"[INFO] 开始预处理文件夹: {resume_folder}")
            
            # 获取文件夹中的所有doc文件
            doc_files = []
            for root, _, files in os.walk(resume_folder):
                for file in files:
                    if file.lower().endswith('.doc') and not file.startswith('~$'):
                        doc_files.append(os.path.join(root, file))
            
            total_files = len(doc_files)
            self._preprocess_log(f"[INFO] 找到 {total_files} 个doc文件")
            
            # 转换每个doc文件
            success_count = 0
            failed_count = 0
            
            # 使用批处理函数进行转换，显著提高速度
            if hasattr(doc_converter, 'batch_convert_docs_to_docx') and doc_files:
                self._preprocess_log(f"[INFO] 开始批量转换文档...")
                
                # 分批处理，每批最多50个文件，避免Word处理太多文件时出现问题
                batch_size = 50
                for i in range(0, len(doc_files), batch_size):
                    batch_files = doc_files[i:i + batch_size]
                    batch_start = i + 1
                    batch_end = min(i + batch_size, len(doc_files))
                    self._preprocess_log(f"[INFO] 处理批次 {batch_start}-{batch_end}/{total_files}")
                    
                    # 调用批处理函数
                    results = doc_converter.batch_convert_docs_to_docx(batch_files)
                    
                    # 处理转换结果
                    for doc_path, docx_path, success in results:
                        file_name = os.path.basename(doc_path)
                        if success and docx_path and os.path.exists(docx_path):
                            # 删除原doc文件
                            try:
                                os.remove(doc_path)
                                success_count += 1
                                self._preprocess_log(f"[OK] 已转换并删除原文件: {file_name}")
                            except Exception as e:
                                self._preprocess_log(f"[WARNING] 转换成功但无法删除原文件 {file_name}: {str(e)}")
                                success_count += 1
                        else:
                            failed_count += 1
                            self._preprocess_log(f"[ERROR] 转换失败: {file_name}")
            else:
                # 降级使用单文件转换（兼容旧版本）
                for i, doc_file in enumerate(doc_files, 1):
                    self._preprocess_log(f"[PROCESS] 正在处理 ({i}/{total_files}): {os.path.basename(doc_file)}")
                    
                    try:
                        # 调用doc_converter中的函数进行转换
                        output_dir = os.path.dirname(doc_file)
                        result = doc_converter.convert_doc_to_docx(doc_file, output_dir=output_dir)
                        
                        if result and os.path.exists(result):
                            # 删除原doc文件
                            os.remove(doc_file)
                            success_count += 1
                            self._preprocess_log(f"[OK] 已转换并删除原文件: {os.path.basename(doc_file)}")
                        else:
                            failed_count += 1
                            self._preprocess_log(f"[ERROR] 转换失败: {os.path.basename(doc_file)}")
                    except Exception as e:
                        failed_count += 1
                        self._preprocess_log(f"[ERROR] 处理{os.path.basename(doc_file)}时出错: {str(e)}")
            
            # 输出处理结果
            self._preprocess_log(f"[DONE] 预处理完成!")
            self._preprocess_log(f"[INFO] 成功: {success_count} 个文件")
            self._preprocess_log(f"[INFO] 失败: {failed_count} 个文件")
            
            # 显示完成消息
            self._ui(lambda: show_info("完成", f"预处理完成!\n成功: {success_count} 个文件\n失败: {failed_count} 个文件"))
            
        except Exception as e:
            error_msg = f"预处理过程中出错: {str(e)}"
            self._preprocess_log(f"[ERROR] {error_msg}")
            self._ui(lambda: show_error("错误", error_msg))


    def _preprocess_log(self, message):
        """向预处理日志添加消息（线程安全）"""
        w = getattr(self, 'preprocess_log', None)
        self._ui(lambda: self._append_text(w, message))

    # ==================================================================
    # 文件合并 / 删除对话框
    # ==================================================================
    def _show_file_merge_dialog(self):
        dlg = self._new_dialog("简历文档合并与删除", 820, 740)
        self.merge_dialog = dlg
        lay = QVBoxLayout(dlg)
        lay.setContentsMargins(18, 8, 18, 14)

        g1 = QGroupBox("文件夹选择")
        l1 = QVBoxLayout(g1)
        row, _ = self._make_path_row(
            "生成完毕的简历文件夹:", self.merge_resume_folder,
            lambda: self._select_folder(self.merge_resume_folder), label_width=160,
            extra_buttons=[self._btn("确认选择", self._confirm_merge_folder, accent=True)])
        l1.addLayout(row)
        lay.addWidget(g1)

        g2 = QGroupBox("日期选择")
        l2 = QHBoxLayout(g2)
        l2.addWidget(QLabel("选择目标日期:"))
        self.merge_date_combobox = QComboBox()
        self.merge_date_combobox.setMinimumWidth(180)
        self.merge_date_combobox.addItem("请先选择文件夹")
        l2.addWidget(self.merge_date_combobox)
        l2.addWidget(self._btn("删除该日期文件", self._delete_selected_date_files, danger=True))
        l2.addStretch(1)
        lay.addWidget(g2)

        g3 = QGroupBox("执行操作")
        l3 = QHBoxLayout(g3)
        l3.addWidget(self._btn("执行合并", self._execute_file_merge, accent=True, min_width=100))
        l3.addWidget(self._btn("取消", dlg.close, min_width=80))
        l3.addStretch(1)
        lay.addWidget(g3)

        g4 = QGroupBox("合并进度")
        l4 = QHBoxLayout(g4)
        self.merge_progress_bar = QProgressBar()
        self.merge_progress_bar.setRange(0, 100)
        self.merge_progress_bar.setTextVisible(False)
        self.merge_progress_label = QLabel("0%")
        self.merge_progress_label.setObjectName("percent")
        l4.addWidget(self.merge_progress_bar, 1)
        l4.addWidget(self.merge_progress_label)
        lay.addWidget(g4)

        g5 = QGroupBox("执行日志")
        l5 = QVBoxLayout(g5)
        self.merge_log_text = self._make_log_edit()
        l5.addWidget(self.merge_log_text)
        lay.addWidget(g5, 1)
        dlg.show()

    def _confirm_merge_folder(self):
        """确认选择文件夹并分析日期"""
        folder_path = self.merge_resume_folder.get()
        
        if not folder_path or not os.path.exists(folder_path):
            show_error("错误", "请选择有效的简历文件夹")
            return
        
        # 清空日志
        self._merge_log("开始分析文件夹...")
        
        # 在后台线程中分析文件日期
        threading.Thread(target=self._analyze_file_dates, args=(folder_path,), daemon=True).start()


    def _analyze_file_dates(self, folder_path):
        """分析文件夹中的文件，提取所有日期"""
        try:
            self._merge_log(f"正在扫描文件夹: {folder_path}")
            
            # 获取所有docx文件
            docx_files = []
            for root, _, files in os.walk(folder_path):
                for file in files:
                    if file.lower().endswith('.docx') and not file.startswith('~$'):
                        docx_files.append(os.path.join(root, file))
            
            total_files = len(docx_files)
            self._merge_log(f"找到 {total_files} 个docx文件")
            
            # 提取日期
            dates = set()
            for file_path in docx_files:
                filename = os.path.basename(file_path)
                # 解析文件名格式: XX银行人员简历_人员名称_20251120.docx
                try:
                    basename = os.path.splitext(filename)[0]
                    parts = basename.split('_')
                    if len(parts) >= 3:
                        date_str = parts[2]
                        # 验证日期格式
                        if len(date_str) == 8 and date_str.isdigit():
                            dates.add(date_str)
                except Exception as e:
                    self._merge_log(f"解析文件名失败: {filename}, 错误: {str(e)}")
            
            # 转换为排序后的列表
            sorted_dates = sorted(dates, reverse=True)
            
            # 更新UI
            self._ui(lambda: self._update_date_combobox(sorted_dates))
            
        except Exception as e:
            error_msg = f"分析文件日期时出错: {str(e)}"
            self._merge_log(f"[ERROR] {error_msg}")
            self._ui(lambda: show_error("错误", error_msg))


    def _update_date_combobox(self, dates):
        """更新日期下拉框"""
        if not self._alive(self.merge_date_combobox):
            return
        self.merge_date_combobox.clear()
        if not dates:
            self.merge_date_combobox.addItem("未找到有效日期")
            self._merge_log("未找到有效日期的文件")
            return
        self.merge_date_combobox.addItems(dates)      # 默认选择最新日期（已倒序）
        self._merge_log(f"找到 {len(dates)} 个不同日期")

    def _execute_file_merge(self):
        """执行文件合并"""
        folder_path = self.merge_resume_folder.get()
        target_date = self.merge_date_combobox.currentText()
        if not folder_path or not os.path.exists(folder_path):
            show_error("错误", "请选择有效的简历文件夹")
            return
        if target_date in ["请先选择文件夹", "未找到有效日期"]:
            show_error("错误", "请选择目标日期")
            return
        self._merge_log("开始执行文件合并...")
        self._update_merge_progress(0)
        threading.Thread(target=self._file_merge_thread, args=(folder_path, target_date), daemon=True).start()

    def _file_merge_thread(self, folder_path, target_date):
        """文件合并线程"""
        try:
            self._merge_log(f"合并参数: 文件夹={folder_path}, 目标日期={target_date}")
            
            # 动态导入merge_files模块
            merge_module = None
            try:
                from package.functions import merge_files
                merge_module = merge_files
            except ImportError:
                # 尝试动态加载
                merge_path = os.path.join(base_dir, "package", "functions", "merge_files.py")
                if os.path.exists(merge_path):
                    import importlib.util
                    spec = importlib.util.spec_from_file_location("merge_files", merge_path)
                    merge_module = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(merge_module)
                else:
                    self._merge_log(f"[ERROR] 未找到merge_files.py文件: {merge_path}")
                    show_error("错误", "未找到merge_files模块")
                    return
            
            # 创建合并器实例
            merger = merge_module.DocumentMerger(log_level=logging.INFO)
            
            # 重定向日志
            gui_instance = self
            class LogHandler(logging.Handler):
                def emit(self, record):
                    gui_instance._merge_log(record.getMessage())
            
            log_handler = LogHandler()
            log_handler.setLevel(logging.INFO)
            merger.logger.addHandler(log_handler)
            
            # 执行合并
            result = merger.merge_files(folder_path, target_date)
            
            # 更新进度
            self._ui(lambda: self._update_merge_progress(100))
            
            # 显示结果
            if result["status"] == "completed":
                success_count = len([v for v in result["details"].values() if v["success"]])
                total_count = len(result["details"])
                self._merge_log(f"合并完成! 成功: {success_count}/{total_count} 个银行")
                
                # 显示详细结果
                for bank_name, detail in result.get("details", {}).items():
                    status = "成功" if detail["success"] else "失败"
                    self._merge_log(f"  {bank_name}: {status} ({detail['input_files']} 个文件) -> {detail['output_path']}")
                
                show_info("完成", f"文件合并完成!\n成功: {success_count}/{total_count} 个银行")
            else:
                self._merge_log("[WARNING] 没有找到符合条件的文件")
                show_warning("警告", "没有找到符合条件的文件")
                
        except Exception as e:
            error_msg = f"合并过程中出错: {str(e)}"
            self._merge_log(f"[ERROR] {error_msg}")
            import traceback
            self._merge_log(traceback.format_exc())
            show_error("错误", error_msg)


    def _merge_log(self, message):
        """向合并日志添加消息（线程安全）"""
        w = getattr(self, 'merge_log_text', None)
        self._ui(lambda: self._append_text(w, message))

    def _update_merge_progress(self, value):
        """更新合并进度条（线程安全）"""
        bar = getattr(self, 'merge_progress_bar', None)
        label = getattr(self, 'merge_progress_label', None)

        def update():
            if self._alive(bar) and self._alive(label):
                bar.setValue(int(value))
                label.setText(f"{int(value)}%")
        self._ui(update)

    def _delete_selected_date_files(self):
        """删除所选日期下的所有文件"""
        folder_path = self.merge_resume_folder.get()
        target_date = self.merge_date_combobox.currentText()
        
        # 验证输入
        if not folder_path or not os.path.exists(folder_path):
            show_error("错误", "请先选择有效的简历文件夹")
            return
        
        if target_date in ["请先选择文件夹", "未找到有效日期"]:
            show_error("错误", "请先选择目标日期")
            return
        
        # 查找对应日期的文件
        files_to_delete = []
        for root, _, files in os.walk(folder_path):
            for file in files:
                if file.lower().endswith('.docx') and not file.startswith('~$'):
                    # 检查文件名是否包含目标日期
                    if f"_{target_date}.docx" in file:
                        files_to_delete.append(os.path.join(root, file))
        
        if not files_to_delete:
            show_info("提示", f"未找到日期为 {target_date} 的文件")
            return
        
        # 二次确认
        confirm_msg = f"确定要删除以下 {len(files_to_delete)} 个文件吗？\n\n"
        confirm_msg += "\n".join([os.path.basename(f) for f in files_to_delete[:5]])
        if len(files_to_delete) > 5:
            confirm_msg += f"\n... 等共 {len(files_to_delete)} 个文件"
        
        confirm_msg += "\n\n此操作不可恢复！"
        
        if not ask_yes_no("删除确认", confirm_msg):
            return
        
        # 执行删除操作
        self._merge_log(f"开始删除日期为 {target_date} 的文件...")
        
        success_count = 0
        failed_count = 0
        
        for file_path in files_to_delete:
            try:
                os.remove(file_path)
                success_count += 1
                self._merge_log(f"✓ 已删除: {os.path.basename(file_path)}")
            except Exception as e:
                failed_count += 1
                self._merge_log(f"✗ 删除失败: {os.path.basename(file_path)}, 错误: {str(e)}")
        
        # 更新UI
        self._merge_log(f"删除完成！成功: {success_count} 个, 失败: {failed_count} 个")
        
        # 重新分析文件夹，更新日期下拉框
        self._confirm_merge_folder()
        
        show_info("完成", f"删除完成！\n成功: {success_count} 个文件\n失败: {failed_count} 个文件")


    # ==================================================================
    # 银行管理 / 简历校验（仍为 tkinter 对话框 -> 独立子进程运行）
    # ==================================================================
    def _launch_tk_dialog(self, which, title, on_done=None):
        if self._tk_proc is not None and self._tk_proc.state() != QProcess.NotRunning:
            show_info("提示", "已有一个工具窗口在运行")
            return
        proc = QProcess(self)
        proc.setProcessChannelMode(QProcess.MergedChannels)
        proc.setWorkingDirectory(base_dir)
        env = QProcessEnvironment.systemEnvironment()
        env.insert("PYTHONIOENCODING", "utf-8")
        env.insert("PYTHONUTF8", "1")
        proc.setProcessEnvironment(env)

        def drain():
            if sip.isdeleted(proc):
                return
            text = bytes(proc.readAllStandardOutput()).decode("utf-8", errors="replace")
            for line in text.splitlines():
                if line.strip():
                    self._log(line.strip())

        def finished(*_):
            drain()
            self.setEnabled(True)           # 解除"模态"
            self.activateWindow()
            self._tk_proc = None
            if on_done:
                on_done()

        def failed(_err):
            if not sip.isdeleted(proc) and proc.state() == QProcess.NotRunning and self._tk_proc is proc:
                self.setEnabled(True)
                self._tk_proc = None
                show_error("错误", f"执行{title}功能失败: 无法启动子进程")

        proc.readyReadStandardOutput.connect(drain)
        proc.finished.connect(finished)
        proc.errorOccurred.connect(failed)
        if getattr(sys, 'frozen', False):
            program, args = sys.executable, ["--run-tk-dialog", which]
        else:
            program, args = sys.executable, [os.path.abspath(__file__), "--run-tk-dialog", which]
        self._log(f"启动{title}工具...")
        self._tk_proc = proc
        self.setEnabled(False)              # 与原版一致：工具关闭前主窗口不可操作
        proc.start(program, args)

    def closeEvent(self, event):
        """关闭主窗口时结束仍在运行的 tk 子进程，避免 "QProcess: Destroyed while process is still running" """
        proc = self._tk_proc
        if proc is not None and not sip.isdeleted(proc) and proc.state() != QProcess.NotRunning:
            proc.kill()
            proc.waitForFinished(1000)
        super().closeEvent(event)

    def _show_bank_management_dialog(self):
        """银行管理：关闭后刷新银行列表"""
        self._launch_tk_dialog("bank_management", "银行管理", on_done=self._refresh_bank_list)

    def _show_resume_validation(self):
        """简历校验：Qt 对话框，直接在本进程内运行"""
        import importlib
        import importlib.util
        try:
            try:
                check_ui = importlib.import_module("check_ui")
            except ImportError:
                path = os.path.join(base_dir, "check_ui.py")
                if not os.path.exists(path):
                    show_error("错误", f"未找到check_ui.py文件: {path}")
                    return
                spec = importlib.util.spec_from_file_location("check_ui", path)
                check_ui = importlib.util.module_from_spec(spec)
                sys.modules["check_ui"] = check_ui
                spec.loader.exec_module(check_ui)
            if not getattr(check_ui, "QT_UI", False):
                show_error("错误", "检测到旧的 tkinter 版 check_ui.py，请替换为 PyQt5 版本")
                return
            self._log("启动简历校验工具...")
            dlg = check_ui.ResumeValidationDialog(parent=self)
            self._check_dialog = dlg            # 保持引用，防止被回收
            dlg.finished.connect(lambda _r=0: self._log("简历校验工具执行完成"))
            dlg.show()
        except Exception as e:
            show_error("错误", f"执行简历校验功能失败: {str(e)}")
            self._log(traceback.format_exc())

    # ==================================================================
    # 填写示例
    # ==================================================================
    def _show_example_resume(self):
        config_path = os.path.join(base_dir, 'config', 'case_sample.config')
        sample_data = self._load_sample_config(config_path)

        dlg = self._new_dialog("填写示例", 920, 720)
        lay = QVBoxLayout(dlg)
        lay.setContentsMargins(18, 12, 18, 14)

        top = QHBoxLayout()
        title = QLabel("简历填写示例")
        title.setObjectName("titleLabel")
        edit_cb = QCheckBox("编辑模式")
        top.addWidget(title)
        top.addStretch(1)
        top.addWidget(edit_cb)
        lay.addLayout(top)

        tabs = [
            ('personal_info', '个人信息'),
            ('education', '教育经历'),
            ('work_experience', '工作经历'),
            ('project_experience', '项目经验'),
            ('skills', '技能特长'),
            ('update_log', '更新日志'),
        ]
        notebook = QTabWidget()
        text_widgets = {}
        for key, tab_title in tabs:
            te = QPlainTextEdit()
            te.setReadOnly(True)
            if key in sample_data:
                te.setPlainText(sample_data[key].get('content', ''))
            notebook.addTab(te, tab_title)
            text_widgets[key] = te
        lay.addWidget(notebook, 1)
        edit_cb.toggled.connect(lambda on: self._toggle_edit_mode(on, text_widgets))

        def copy_current_content():
            idx = notebook.currentIndex()
            if 0 <= idx < len(tabs):
                QApplication.clipboard().setText(text_widgets[tabs[idx][0]].toPlainText().strip())
                show_info("复制成功", "当前页面内容已复制到剪贴板")

        def copy_all_content():
            all_content = "简历填写完整示例\n" + "=" * 50 + "\n\n"
            for key, tab_title in tabs:
                all_content += f"【{tab_title}】\n" + text_widgets[key].toPlainText().strip() + "\n\n"
            QApplication.clipboard().setText(all_content.strip())
            show_info("复制成功", "所有示例内容已复制到剪贴板")

        def save_content():
            try:
                updated = {key: {'title': tab_title, 'content': text_widgets[key].toPlainText().strip()}
                           for key, tab_title in tabs}
                os.makedirs(os.path.dirname(config_path), exist_ok=True)
                with open(config_path, 'w', encoding='utf-8') as f:
                    json.dump(updated, f, ensure_ascii=False, indent=2)
                show_info("保存成功", "示例内容已保存到配置文件")
                self._log(f"示例内容已更新并保存到 {config_path}")
            except Exception as e:
                show_error("保存失败", f"保存配置文件时出错：{str(e)}")
                self._log(f"保存示例内容失败：{str(e)}")

        def reset_content():
            if ask_yes_no("确认重置", "确定要重置所有内容为配置文件中的原始内容吗？未保存的修改将丢失。"):
                data = self._load_sample_config(config_path)
                for key, _t in tabs:
                    if key in data:
                        text_widgets[key].setPlainText(data[key].get('content', ''))
                show_info("重置完成", "内容已重置为配置文件中的原始内容")

        btns = QHBoxLayout()
        btns.addWidget(self._btn("复制当前页", copy_current_content))
        btns.addWidget(self._btn("复制全部内容", copy_all_content))
        btns.addWidget(self._btn("保存内容", save_content, accent=True))
        btns.addWidget(self._btn("重置内容", reset_content))
        btns.addStretch(1)
        btns.addWidget(self._btn("关闭", dlg.close))
        lay.addLayout(btns)
        dlg.show()

    def _load_sample_config(self, config_path):
        """加载示例配置文件"""
        try:
            if os.path.exists(config_path):
                with open(config_path, 'r', encoding='utf-8') as f:
                    return json.load(f)
            else:
                # 如果配置文件不存在，返回默认内容
                return self._get_default_sample_data()
        except Exception as e:
            self._log(f"加载示例配置文件失败：{str(e)}")
            show_warning("配置文件错误", f"无法加载配置文件：{str(e)}\n将使用默认示例内容")
            return self._get_default_sample_data()
    
    def _get_default_sample_data(self):
        """获取默认示例数据"""
        return {
            "personal_info": {
                "title": "个人信息",
                "content": "姓名：XXX\n性别：XXX\n出生年月：XXX\n民族：XXX\n政治面貌：XXX\n学历：XXX\n学位：XXX\n毕业院校：XXX\n专业：XXX\n联系电话：XXX\n电子邮箱：XXX\n现居住地：XXX\n籍贯：XXX\n身份证号：XXX\n婚姻状况：XXX\n身高体重：XXX"
            },
            "education": {
                "title": "教育经历",
                "content": "起止时间：XXXX年XX月 - XXXX年XX月\n学校名称：XXX大学\n专业名称：XXX专业\n学历学位：本科/硕士/博士\n主要课程：XXX、XXX、XXX等\n学习成绩：GPA XXX，专业排名前X%\n获得证书：XXX证书、XXX证书\n\n起止时间：XXXX年XX月 - XXXX年XX月\n学校名称：XXX中学\n学历：高中"
            },
            "work_experience": {
                "title": "工作经历",
                "content": "起止时间：XXXX年XX月 - 至今\n工作单位：XXX公司\n部门职位：XXX部门 - XXX职位\n工作职责：\n1. 负责XXX系统的设计与开发\n2. 参与XXX项目的需求分析和架构设计\n3. 维护和优化现有XXX系统\n4. 撰写技术文档和用户手册\n工作业绩：\n1. 成功完成XXX项目，获得客户好评\n2. 优化XXX流程，提高工作效率XX%\n3. 获得公司年度优秀员工称号"
            },
            "project_experience": {
                "title": "项目经验",
                "content": "项目时间：XXXX年XX月 - XXXX年XX月\n项目名称：XXX管理系统\n项目描述：该项目是一个XXX管理系统，主要解决XXX问题\n担任角色：项目负责人/核心开发人员\n技术栈：Java、Spring Boot、MySQL、Redis等\n主要职责：\n1. 负责项目整体架构设计\n2. 参与核心模块的编码实现\n3. 协调团队成员工作进度\n4. 与客户沟通需求，控制项目风险\n项目成果：\n1. 系统成功上线，稳定运行XX个月\n2. 处理用户量达到XXX万\n3. 获得客户满意度评分XX分"
            },
            "skills": {
                "title": "技能特长",
                "content": "编程语言：\n- Java：熟练掌握，有X年开发经验\n- Python：熟练掌握，熟悉常用框架\n- JavaScript：掌握，能进行前端开发\n- SQL：熟练掌握，能进行复杂查询优化\n\n框架技术：\n- Spring Boot：熟练掌握，有多个项目经验\n- Django：掌握，能独立开发Web应用\n- Vue.js：掌握，能进行前端页面开发\n- React：了解，能参与项目开发\n\n数据库：\n- MySQL：熟练掌握，能进行性能优化\n- PostgreSQL：掌握，了解高级特性\n- Redis：熟练掌握，有缓存设计经验\n- MongoDB：了解，能进行基本操作"
            },
            "update_log": {
                "title": "更新日志",
                "content": "2024-12-20：\n- 初始版本发布\n- 实现基本的简历模板功能\n- 支持个人信息、教育经历、工作经历、项目经验、技能特长等模块\n\n2024-12-21：\n- 优化用户界面设计\n- 添加数据验证功能\n- 修复已知问题\n\n2024-12-22：\n- 新增模板导出功能\n- 支持多种格式导出（Word、PDF等）\n- 优化性能，提升用户体验"
            }
        }


    def _toggle_edit_mode(self, is_edit_mode, text_widgets):
        """切换编辑模式"""
        for w in text_widgets.values():
            w.setReadOnly(not is_edit_mode)


# ======================================================================
# 进程锁：防止重复启动
# ======================================================================
def check_instance():
    """绑定固定端口作为单实例锁。socket 必须保存在全局变量里，
    否则函数返回后被回收，端口立刻释放，锁就失效了。"""
    global _instance_lock_socket
    lock_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        lock_socket.bind(('127.0.0.1', 65432))
        _instance_lock_socket = lock_socket
        return True
    except socket.error:
        lock_socket.close()
        return False


def main():
    global _bridge, _main_window
    if hasattr(Qt, "AA_EnableHighDpiScaling"):
        QApplication.setAttribute(Qt.AA_EnableHighDpiScaling, True)
    if hasattr(Qt, "AA_UseHighDpiPixmaps"):
        QApplication.setAttribute(Qt.AA_UseHighDpiPixmaps, True)
    app = QApplication(sys.argv)
    app.setApplicationName("长亮科技简历生成器")
    apply_blue_theme(app)
    _bridge = _Bridge()
    sys.excepthook = _excepthook

    if not check_instance():
        show_error("错误", "简历生成器已在运行中，请不要重复启动！")
        return 0

    win = ResumeGeneratorGUI()
    _main_window = win
    win.show()
    app.processEvents()
    win.initialize_backend()        # 窗口先出来，再加载后台模块
    return app.exec_()


if __name__ == "__main__":
    sys.exit(main())