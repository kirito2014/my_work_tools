# -*- coding: utf-8 -*-
"""
Word 表格行宽检测工具（PyQt5）
依赖：pip install PyQt5 python-docx
功能：选择文件夹 -> 扫描其中所有 .docx -> 以每个表格第一行总宽度为基准，
      输出总宽度不一致的文件名、表格序号、行号及差值。
"""
import os
import sys

from docx import Document
from docx.oxml.ns import qn
from PyQt5.QtCore import Qt, QThread, pyqtSignal
from PyQt5.QtWidgets import (
    QApplication, QCheckBox, QFileDialog, QHBoxLayout, QLabel, QLineEdit,
    QProgressBar, QPushButton, QSpinBox, QTextEdit, QVBoxLayout, QWidget,
)

STYLE = """
QWidget { font-family: "Microsoft YaHei", "PingFang SC", sans-serif; font-size: 13px; color: #2d3436; }
QWidget#root { background: #f5f7fb; }
QLabel#title { font-size: 20px; font-weight: bold; color: #2d3a8c; }
QLabel#hint { color: #8a93a6; }
QLabel#note {
    color: #b7791f; background: #fff7e0; border-radius: 8px; padding: 6px 10px;
}
QLineEdit {
    background: white; border: 1px solid #d5daea; border-radius: 10px; padding: 8px 12px;
}
QLineEdit:focus { border: 1px solid #5b6cf0; }
QSpinBox {
    background: white; border: 1px solid #d5daea; border-radius: 8px; padding: 4px 8px; min-width: 60px;
}
QSpinBox:focus { border: 1px solid #5b6cf0; }
QPushButton {
    background: #5b6cf0; color: white; border: none; border-radius: 12px;
    padding: 9px 22px; font-weight: bold;
}
QPushButton:hover { background: #4a5ae0; }
QPushButton:pressed { background: #3b49c4; }
QPushButton:disabled { background: #c3c8e6; color: #f0f1fa; }
QPushButton#ghost { background: white; color: #5b6cf0; border: 1px solid #5b6cf0; }
QPushButton#ghost:hover { background: #eef0ff; }
QPushButton#ghost:disabled { color: #c3c8e6; border: 1px solid #c3c8e6; background: white; }
QTextEdit {
    background: white; border: 1px solid #d5daea; border-radius: 12px; padding: 10px;
}
QProgressBar {
    background: #e3e7f5; border: none; border-radius: 6px; height: 12px;
    text-align: center; font-size: 10px; color: transparent;
}
QProgressBar::chunk { background: #5b6cf0; border-radius: 6px; }
QCheckBox { spacing: 6px; }
"""


def row_total(tr):
    """一行所有单元格 tcW 之和"""
    total = 0
    for tc in tr.findall(qn('w:tc')):
        tcPr = tc.tcPr
        w = tcPr.find(qn('w:tcW')) if tcPr is not None else None
        if w is not None and w.get(qn('w:w')) is not None:
            try:
                total += int(w.get(qn('w:w')))
            except ValueError:
                pass
    return total


def check_docx(path, tolerance=0):
    """返回问题列表：[(表格序号, 基准宽度, [(行号(1起始), 总宽度, 差值), ...]), ...]
    与基准宽度的差值绝对值 <= tolerance 的行会被忽略。"""
    doc = Document(path)
    issues = []
    for ti, tbl in enumerate(doc.tables):
        rows = tbl._tbl.findall(qn('w:tr'))
        if not rows:
            continue
        base = row_total(rows[0])
        bad = []
        for i, tr in enumerate(rows):
            t = row_total(tr)
            if abs(t - base) > tolerance:
                bad.append((i + 1, t, t - base))
        if bad:
            issues.append((ti + 1, base, bad))
    return issues


def collect_files(folder, recursive):
    files = []
    if recursive:
        for root, _, names in os.walk(folder):
            for n in names:
                files.append(os.path.join(root, n))
    else:
        files = [os.path.join(folder, n) for n in os.listdir(folder)]
    return sorted(
        f for f in files
        if f.lower().endswith('.docx') and not os.path.basename(f).startswith('~$')
        and os.path.isfile(f)
    )


class Worker(QThread):
    progress = pyqtSignal(int, int)          # 当前, 总数
    file_result = pyqtSignal(str, object, str)  # 路径, 问题列表, 错误信息
    finished_all = pyqtSignal(int, int, int)    # 总文件数, 问题文件数, 失败文件数

    def __init__(self, folder, recursive, tolerance=0):
        super().__init__()
        self.folder = folder
        self.recursive = recursive
        self.tolerance = tolerance
        self._stop = False

    def stop(self):
        self._stop = True

    def run(self):
        files = collect_files(self.folder, self.recursive)
        total, bad_files, failed = len(files), 0, 0
        for idx, f in enumerate(files, 1):
            if self._stop:
                break
            try:
                issues = check_docx(f, self.tolerance)
                if issues:
                    bad_files += 1
                self.file_result.emit(f, issues, "")
            except Exception as e:  # noqa
                failed += 1
                self.file_result.emit(f, [], str(e))
            self.progress.emit(idx, total)
        self.finished_all.emit(total, bad_files, failed)


class MainWindow(QWidget):
    def __init__(self):
        super().__init__()
        self.setObjectName("root")
        self.setWindowTitle("Word 表格行宽检测工具")
        self.resize(820, 640)
        self.worker = None
        self.report_lines = []
        self._build_ui()

    def _build_ui(self):
        layout = QVBoxLayout(self)
        layout.setContentsMargins(24, 20, 24, 20)
        layout.setSpacing(14)

        title = QLabel("Word 表格行宽检测")
        title.setObjectName("title")
        hint = QLabel("以每个表格第一行的总宽度为基准，找出总宽度不一致的行")
        hint.setObjectName("hint")
        note = QLabel("备注：仅显示可能有问题的文件，实际若正常解析则可以忽略")
        note.setObjectName("note")
        layout.addWidget(title)
        layout.addWidget(hint)
        layout.addWidget(note)

        row = QHBoxLayout()
        self.path_edit = QLineEdit()
        self.path_edit.setPlaceholderText("请选择包含 .docx 文件的文件夹…")
        self.btn_browse = QPushButton("选择文件夹")
        self.btn_browse.setObjectName("ghost")
        self.btn_browse.setCursor(Qt.PointingHandCursor)
        self.btn_browse.clicked.connect(self.choose_folder)
        row.addWidget(self.path_edit, 1)
        row.addWidget(self.btn_browse)
        layout.addLayout(row)

        opt = QHBoxLayout()
        self.chk_recursive = QCheckBox("包含子文件夹")
        self.chk_recursive.setChecked(True)
        self.chk_only_bad = QCheckBox("仅显示有问题的文件")
        self.chk_only_bad.setChecked(True)
        opt.addWidget(self.chk_recursive)
        opt.addWidget(self.chk_only_bad)
        opt.addStretch(1)
        opt.addWidget(QLabel("忽略差值在 ±"))
        self.spin_tol = QSpinBox()
        self.spin_tol.setRange(0, 5000)
        self.spin_tol.setValue(10)
        opt.addWidget(self.spin_tol)
        opt.addWidget(QLabel("以内的行"))
        layout.addLayout(opt)

        btns = QHBoxLayout()
        self.btn_start = QPushButton("开始检测")
        self.btn_stop = QPushButton("停止")
        self.btn_stop.setObjectName("ghost")
        self.btn_export = QPushButton("导出报告")
        self.btn_export.setObjectName("ghost")
        self.btn_clear = QPushButton("清空")
        self.btn_clear.setObjectName("ghost")
        for b in (self.btn_start, self.btn_stop, self.btn_export, self.btn_clear):
            b.setCursor(Qt.PointingHandCursor)
        self.btn_stop.setEnabled(False)
        self.btn_export.setEnabled(False)
        self.btn_start.clicked.connect(self.start)
        self.btn_stop.clicked.connect(self.stop)
        self.btn_export.clicked.connect(self.export_report)
        self.btn_clear.clicked.connect(self.clear)
        btns.addWidget(self.btn_start)
        btns.addWidget(self.btn_stop)
        btns.addStretch(1)
        btns.addWidget(self.btn_export)
        btns.addWidget(self.btn_clear)
        layout.addLayout(btns)

        self.progress = QProgressBar()
        self.progress.setTextVisible(False)
        layout.addWidget(self.progress)

        self.output = QTextEdit()
        self.output.setReadOnly(True)
        layout.addWidget(self.output, 1)

        self.status = QLabel("就绪")
        self.status.setObjectName("hint")
        layout.addWidget(self.status)

    # ---------- 操作 ----------
    def choose_folder(self):
        d = QFileDialog.getExistingDirectory(self, "选择文件夹", self.path_edit.text() or "")
        if d:
            self.path_edit.setText(d)

    def clear(self):
        self.output.clear()
        self.report_lines = []
        self.progress.setValue(0)
        self.btn_export.setEnabled(False)
        self.status.setText("就绪")

    def start(self):
        folder = self.path_edit.text().strip()
        if not folder or not os.path.isdir(folder):
            self.status.setText("请先选择有效的文件夹")
            return
        self.clear()
        self.worker = Worker(folder, self.chk_recursive.isChecked(), self.spin_tol.value())
        self.worker.progress.connect(self.on_progress)
        self.worker.file_result.connect(self.on_file_result)
        self.worker.finished_all.connect(self.on_finished)
        self.btn_start.setEnabled(False)
        self.btn_stop.setEnabled(True)
        self.status.setText("检测中…")
        self.worker.start()

    def stop(self):
        if self.worker:
            self.worker.stop()
            self.status.setText("正在停止…")

    def on_progress(self, cur, total):
        self.progress.setMaximum(max(total, 1))
        self.progress.setValue(cur)
        self.status.setText(f"检测中 {cur}/{total}")

    def on_file_result(self, path, issues, err):
        name = os.path.basename(path)
        if err:
            self.output.append(f'<p style="color:#e17055;">⚠ {name}：读取失败（{err}）</p>')
            self.report_lines.append(f"[读取失败] {path}: {err}")
            return
        if not issues:
            if not self.chk_only_bad.isChecked():
                self.output.append(f'<p style="color:#00b894;">✓ {name}：正常</p>')
            return
        html = f'<p><b style="color:#d63031;">✗ {name}</b> '
        html += f'<span style="color:#8a93a6;">({path})</span><br>'
        self.report_lines.append(f"[异常] {path}")
        for ti, base, bad in issues:
            rows_txt = "、".join(str(r) for r, _, _ in bad)
            html += (f'&nbsp;&nbsp;表格 {ti}：基准总宽度 {base}，'
                     f'异常 {len(bad)} 行 → 第 <b>{rows_txt}</b> 行<br>')
            self.report_lines.append(f"  表格{ti} 基准={base} 异常行: {rows_txt}")
            for r, t, d in bad:
                self.report_lines.append(f"    第{r}行 总宽度={t} 差值={d:+d}")
        html += '</p>'
        self.output.append(html)

    def on_finished(self, total, bad_files, failed):
        self.btn_start.setEnabled(True)
        self.btn_stop.setEnabled(False)
        self.btn_export.setEnabled(bool(self.report_lines))
        summary = f"完成：共 {total} 个文件，异常 {bad_files} 个，读取失败 {failed} 个"
        self.status.setText(summary)
        self.output.append(f'<hr><p><b>{summary}</b></p>')
        self.report_lines.append(summary)

    def export_report(self):
        path, _ = QFileDialog.getSaveFileName(self, "导出报告", "表格行宽检测报告.txt", "文本文件 (*.txt)")
        if path:
            with open(path, "w", encoding="utf-8") as f:
                f.write("备注：仅显示可能有问题的文件，实际若正常解析则可以忽略\n\n")
                f.write("\n".join(self.report_lines))
            self.status.setText(f"报告已导出：{path}")


if __name__ == "__main__":
    app = QApplication(sys.argv)
    app.setStyleSheet(STYLE)
    w = MainWindow()
    w.show()
    sys.exit(app.exec_())