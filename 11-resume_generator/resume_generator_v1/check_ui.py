#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
简历校验对话框（PyQt5 版）—— 校验简历 JSON 文件的有效性

用法：
  * 嵌入主程序：  dlg = ResumeValidationDialog(parent=main_window); dlg.show()
  * 独立运行：    python check_ui.py

相对 tkinter 版的变化：
  * 界面改为 PyQt5，线程通过 Qt 信号回到界面线程（不再有 "main thread is not in main loop" 问题）
  * 优先在进程内直接调用 check_resume_valid.main()，避免"每个文件启动一次 Python 解释器"；
    导入失败时自动退回到子进程方式（与原脚本模式一致）
  * 取消/关闭时线程安全退出；校验结果文件目录在对话框创建时才生成（不再有导入副作用）
"""
import os
import sys
import threading
import traceback
import json
import secrets
import tempfile
from datetime import datetime

from PyQt5.QtCore import Qt, pyqtSignal
from PyQt5.QtWidgets import (
    QApplication, QDialog, QVBoxLayout, QHBoxLayout, QGroupBox, QLabel,
    QLineEdit, QPushButton, QProgressBar, QPlainTextEdit, QFileDialog,
    QMessageBox,
)

QT_UI = True   # 供主程序识别：这是 Qt 版 check_ui（旧的 tkinter 版没有该常量）

# 获取程序所在目录作为基础目录
if getattr(sys, 'frozen', False):
    base_dir = os.path.dirname(sys.executable)      # 打包后的 exe 所在目录
else:
    base_dir = os.path.dirname(os.path.abspath(__file__))

check_dir = os.path.join(base_dir, "output", "checkExcel")

def _box(parent, icon, title, text, buttons):
    box = QMessageBox(icon, title, text, buttons, parent)
    for btn, label in ((QMessageBox.Ok, "确定"), (QMessageBox.Yes, "是"), (QMessageBox.No, "否")):
        b = box.button(btn)
        if b is not None:
            b.setText(label)
    return box


class ResumeValidationDialog(QDialog):
    """简历校验对话框"""

    # 工作线程 -> 界面线程（Qt 会自动排队到界面线程执行）
    sig_log = pyqtSignal(str)
    sig_progress = pyqtSignal(int, int)              # 已完成, 总数
    sig_done = pyqtSignal(bool, int, int, int)       # 是否被取消, 成功, 失败, 总数

    def __init__(self, parent=None):
        super().__init__(parent)
        self.root = self                              # 兼容旧接口（原版通过 dialog.root 访问窗口）
        self.setWindowTitle("简历校验工具")
        self.resize(820, 640)
        if parent is not None:
            self.setModal(True)                       # 与原版一致：模态，阻止父窗口交互
            self.setWindowIcon(parent.windowIcon())

        os.makedirs(check_dir, exist_ok=True)

        # 校验脚本路径（仅在需要退回子进程方式时使用）
        if getattr(sys, 'frozen', False):
            candidates = [os.path.join(base_dir, "package", "functions", "check_resume_valid.py"),
                          os.path.join(base_dir, "check_resume_valid.py")]
            self.check_script_path = next((p for p in candidates if os.path.exists(p)), candidates[0])
        else:
            self.check_script_path = os.path.join(base_dir, "package", "functions", "check_resume_valid.py")
        # 校验结果文件 - 生成在 exe 所在目录下的 output/checkExcel/
        self.check_result_file = os.path.join(check_dir, 'check_result.xlsx')

        self._stop_event = threading.Event()
        self._thread = None
        self._closing = False
        self._module = None
        self._module_tried = False

        self._init_ui()
        self.sig_log.connect(self._append_log)
        self.sig_progress.connect(self._on_progress)
        self.sig_done.connect(self._on_done)

    # ------------------------------------------------------------------
    # 界面
    # ------------------------------------------------------------------
    def _init_ui(self):
        lay = QVBoxLayout(self)
        lay.setContentsMargins(18, 8, 18, 14)

        g1 = QGroupBox("文件夹选择")
        l1 = QHBoxLayout(g1)
        self.folder_edit = QLineEdit()
        self.folder_edit.setPlaceholderText("请选择简历 JSON 文件所在文件夹")
        browse = QPushButton("浏览")
        browse.setCursor(Qt.PointingHandCursor)
        browse.clicked.connect(self._select_folder)
        l1.addWidget(self.folder_edit, 1)
        l1.addWidget(browse)
        lay.addWidget(g1)

        ctrl = QHBoxLayout()
        self.start_button = QPushButton("开始校验")
        self.start_button.setProperty("accent", True)
        self.start_button.setMinimumWidth(100)
        self.start_button.setCursor(Qt.PointingHandCursor)
        self.start_button.clicked.connect(self._start_validation)
        self.cancel_button = QPushButton("取消")
        self.cancel_button.setMinimumWidth(80)
        self.cancel_button.setEnabled(False)
        self.cancel_button.clicked.connect(self.close)
        ctrl.addWidget(self.start_button)
        ctrl.addWidget(self.cancel_button)
        ctrl.addStretch(1)
        lay.addLayout(ctrl)

        g2 = QGroupBox("校验进度")
        l2 = QVBoxLayout(g2)
        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setTextVisible(False)
        self.progress_label = QLabel("准备就绪")
        l2.addWidget(self.progress_bar)
        l2.addWidget(self.progress_label)
        lay.addWidget(g2)

        g3 = QGroupBox("校验日志")
        l3 = QVBoxLayout(g3)
        self.log_text = QPlainTextEdit()
        self.log_text.setObjectName("dlgLog")
        self.log_text.setReadOnly(True)
        self.log_text.setMaximumBlockCount(20000)
        l3.addWidget(self.log_text)
        lay.addWidget(g3, 1)

    # ------------------------------------------------------------------
    # 交互
    # ------------------------------------------------------------------
    def _select_folder(self):
        folder = QFileDialog.getExistingDirectory(self, "选择JSON文件所在文件夹", self.folder_edit.text())
        if folder:
            self.folder_edit.setText(os.path.normpath(folder))

    def _start_validation(self):
        if self._thread is not None and self._thread.is_alive():
            _box(self, QMessageBox.Information, "请稍候", "上一轮校验仍在进行中。", QMessageBox.Ok).exec_()
            return
        folder_path = self.folder_edit.text().strip()
        if not folder_path or not os.path.isdir(folder_path):
            _box(self, QMessageBox.Critical, "错误", "请先选择有效的文件夹", QMessageBox.Ok).exec_()
            return
        json_files = sorted(f for f in os.listdir(folder_path) if f.endswith('.json'))
        if not json_files:
            _box(self, QMessageBox.Information, "提示", "所选文件夹中没有JSON文件", QMessageBox.Ok).exec_()
            return

        self.log_text.clear()
        # 每轮独立结果文件，避免与旧任务/另一实例互相追加、删除或覆盖。
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.check_result_file = os.path.join(check_dir, f"check_result_{stamp}_{secrets.token_hex(3)}.xlsx")
        self._log(f"本轮结果文件: {self.check_result_file}")

        self.progress_bar.setValue(0)
        self.progress_label.setText("开始校验...")
        self.start_button.setEnabled(False)
        self.cancel_button.setEnabled(True)
        self.folder_edit.setEnabled(False)

        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._validation_thread,
                                        args=(folder_path, json_files, self._stop_event,
                                              self.check_result_file), daemon=True)
        self._thread.start()

    # ------------------------------------------------------------------
    # 校验线程
    # ------------------------------------------------------------------
    def _validation_thread(self, folder_path, json_files, stop_event, result_file):
        total = len(json_files)
        passed_count = invalid_count = processing_error_count = 0
        cancelled = False
        report_rows = []
        module = self._get_check_module()
        if module is None or not hasattr(module, 'validate_resume_data'):
            self._log("校验模块不可用或版本过旧（缺少 validate_resume_data）。")
            self._emit(self.sig_done, False, 0, total, total)
            return

        for index, json_file in enumerate(json_files):
            if stop_event.is_set():
                cancelled = True
                self._log("校验已取消")
                break
            self._log(f"正在校验: {json_file}")
            full_path = os.path.join(folder_path, json_file)
            try:
                with open(full_path, 'r', encoding='utf-8') as stream:
                    data = json.load(stream)
                # 直接调用纯函数校验，不改 sys.argv/stdout，不按 exit code 论“合格”。
                file_errors = module.validate_resume_data(data, stop_event)
                if file_errors:
                    invalid_count += 1
                    for row in file_errors:
                        item = dict(row)
                        item["来源文件"] = json_file
                        report_rows.append(item)
                    self._log(f"{json_file}: 有错误（{len(file_errors)} 人存在校验问题）")
                else:
                    passed_count += 1
                    self._log(f"{json_file}: 通过（无校验错误）")
            except InterruptedError:
                cancelled = True
                self._log("校验已取消")
                break
            except Exception as e:
                processing_error_count += 1
                report_rows.append({
                    "人员名称": "（文件读取/程序异常）",
                    "校验结果": f"{type(e).__name__}: {e}",
                    "来源文件": json_file,
                })
                self._log(f"{json_file}: 校验异常: {type(e).__name__}: {e}")
            self._emit(self.sig_progress, index + 1, total)

        # 即使中途取消也保存已得出的结果，便于用户查看已处理部分。
        report_ok = True
        try:
            self._save_report(report_rows, result_file)
            self._log(f"校验结果已保存至: {result_file}")
        except Exception as exc:
            report_ok = False
            self._log(f"保存校验结果失败: {exc}")

        if not cancelled:
            self._log("\n校验结束")
            self._log(f"通过: {passed_count}, 有校验错误文件: {invalid_count}, "
                      f"程序/读取异常文件: {processing_error_count}, 总计: {total}")
        problem_count = invalid_count + processing_error_count + (0 if report_ok else 1)
        self._emit(self.sig_done, cancelled, passed_count, problem_count, total)

    def _get_check_module(self):
        """导入校验模块（优先包导入，失败再按文件动态加载）。"""
        if self._module_tried:
            return self._module
        self._module_tried = True
        import importlib
        import importlib.util
        mod = None
        try:
            mod = importlib.import_module("package.functions.check_resume_valid")
        except Exception:
            if os.path.exists(self.check_script_path):
                try:
                    spec = importlib.util.spec_from_file_location("check_resume_valid", self.check_script_path)
                    mod = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(mod)
                except Exception:
                    mod = None
        self._module = mod if (mod is not None and hasattr(mod, 'validate_resume_data')) else None
        return self._module

    @staticmethod
    def _save_report(rows, result_file):
        """在内存聚合后用 openpyxl 写 xlsx：同目录临时文件成功再 os.replace。

        不依赖 pandas/numpy，窗口仅需校验/展示能力，打包体积更小启动更快。
        """
        from openpyxl import Workbook
        columns = ["校验序号", "人员名称", "校验结果", "来源文件"]
        output_dir = os.path.dirname(result_file)
        os.makedirs(output_dir, exist_ok=True)
        fd, temp_file = tempfile.mkstemp(prefix=".check_result_", suffix=".xlsx", dir=output_dir)
        os.close(fd)
        try:
            workbook = Workbook()
            worksheet = workbook.active
            worksheet.title = "校验结果"
            worksheet.append(columns)
            for serial, row in enumerate(rows or [], 1):
                worksheet.append([
                    serial,
                    str(row.get("人员名称", "")),
                    str(row.get("校验结果", "")),
                    str(row.get("来源文件", "")),
                ])
            workbook.save(temp_file)
            workbook.close()
            os.replace(temp_file, result_file)
        finally:
            if os.path.exists(temp_file):
                try:
                    os.remove(temp_file)
                except OSError:
                    pass

    # ------------------------------------------------------------------
    # 线程 -> 界面
    # ------------------------------------------------------------------
    def _emit(self, signal, *args):
        try:
            signal.emit(*args)
        except RuntimeError:      # 对话框已随父窗口销毁
            pass

    def _log(self, message):
        """添加日志（线程安全）"""
        self._emit(self.sig_log, f"[{datetime.now().strftime('%H:%M:%S')}] {message}")

    def _append_log(self, text):
        self.log_text.appendPlainText(text)

    def _on_progress(self, done, total):
        self.progress_bar.setValue(int(done / max(total, 1) * 100))
        self.progress_label.setText(f"已完成 {done}/{total} 文件")

    def _on_done(self, cancelled, passed, problem, total):
        self.start_button.setEnabled(True)
        self.cancel_button.setEnabled(False)
        self.folder_edit.setEnabled(True)
        self.progress_label.setText("校验已取消" if cancelled else f"校验完成：通过 {passed}，有问题 {problem}，共 {total}")
        if self._closing:                 # 用户在校验中关闭了窗口：线程收尾后释放对话框
            super().reject()
            self.deleteLater()
            return
        title = "校验已取消（已保存部分结果）" if cancelled else "校验完成"
        _box(self, QMessageBox.Information, title,
             f"通过 {passed} 个文件，有校验错误或异常 {problem} 个，共 {total} 个。\n"
             f"结果已保存至: {self.check_result_file}", QMessageBox.Ok).exec_()

    def reject(self):
        """所有关闭途径（取消按钮 / 窗口关闭 / Esc）都会经过 reject()：
        校验进行中需确认，并让线程在当前文件结束后安全退出"""
        if self._thread is not None and self._thread.is_alive():
            if _box(self, QMessageBox.Question, "确认", "校验正在进行中，确定要取消并关闭吗？",
                    QMessageBox.Yes | QMessageBox.No).exec_() != QMessageBox.Yes:
                return
            self._stop_event.set()
            self._closing = True
            self._log("正在取消校验...")
            self.start_button.setEnabled(False)
            self.cancel_button.setEnabled(False)
            self.folder_edit.setEnabled(False)
            return
        super().reject()


def main():
    """独立运行"""
    if hasattr(Qt, "AA_EnableHighDpiScaling"):
        QApplication.setAttribute(Qt.AA_EnableHighDpiScaling, True)
    app = QApplication.instance() or QApplication(sys.argv)
    try:                                  # 与主程序保持同一套蓝色主题
        from resume_gui_qt5 import apply_blue_theme
        apply_blue_theme(app)
    except Exception:
        app.setStyle("Fusion")
    dlg = ResumeValidationDialog()
    dlg.show()
    return app.exec_()


if __name__ == "__main__":
    sys.exit(main())
