#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
银行管理模块（PyQt5 版）—— 管理银行信息和图标转换

用法：
  * 嵌入主程序：  dlg = BankManagementDialog(parent=main_window); dlg.show()
  * 独立运行：    python bank_management.py

相对 tkinter 版的变化：
  * 界面改为 PyQt5，转换线程通过 Qt 信号回到界面线程
  * 图标转换优先在进程内调用 icon_converter.convert_png_to_ico（原脚本模式每次都起子进程）；
    模块不可用时依次退回：命令行脚本（仅脚本模式）-> PIL 直接转换
  * 转换期间禁用"添加/更新"按钮，避免重复点击；配置文件读写合并为统一函数
  * 新增 Logo 预览；银行名称含 \\ / : * ? " < > | 时给出提示（会被当作文件名使用）
"""
import os
import sys
import subprocess
import threading
import traceback
import uuid

from package.utils.safety import atomic_write_text
from package.utils.template_resolver import resolve_bank_template

from PyQt5.QtCore import Qt, pyqtSignal
from PyQt5.QtGui import QPixmap
from PyQt5.QtWidgets import (
    QApplication, QDialog, QVBoxLayout, QHBoxLayout, QGroupBox, QLabel,
    QLineEdit, QPushButton, QPlainTextEdit, QTreeWidget, QTreeWidgetItem,
    QAbstractItemView, QFileDialog, QMessageBox,
)

QT_UI = True   # 供主程序识别：这是 Qt 版 bank_management（旧的 tkinter 版没有该常量）

# 获取程序所在目录作为基础目录
if getattr(sys, 'frozen', False):
    base_dir = os.path.dirname(sys.executable)      # 打包后的 exe 所在目录
else:
    base_dir = os.path.dirname(os.path.abspath(__file__))

BANK_LIST_CONFIG = os.path.join(base_dir, 'config', 'bank_list.config')
BANK_PICS_DIR = os.path.join(base_dir, 'resources', 'bank_pics')
CONVERTER_PATH = os.path.join(base_dir, 'package', 'utils', 'icon_converter.py')
ILLEGAL_NAME_CHARS = '\\/:*?"<>|'
_BANKS_LOCK = threading.RLock()


def _box(parent, icon, title, text, buttons=QMessageBox.Ok):
    box = QMessageBox(icon, title, text, buttons, parent)
    for btn, label in ((QMessageBox.Ok, "确定"), (QMessageBox.Yes, "是"), (QMessageBox.No, "否")):
        b = box.button(btn)
        if b is not None:
            b.setText(label)
    if buttons & QMessageBox.No:
        box.setDefaultButton(QMessageBox.No)
    return box


class BankManagementDialog(QDialog):
    """银行管理对话框"""

    sig_log = pyqtSignal(str)
    sig_add_done = pyqtSignal(bool, str)     # 是否成功, 异常信息（无则为空）

    def __init__(self, parent=None):
        super().__init__(parent)
        self.root = self                      # 兼容旧接口（原版通过 dialog.root 访问窗口）
        self.setWindowTitle("银行管理")
        self.resize(720, 780)
        if parent is not None:
            self.setModal(True)               # 与原版一致：模态，阻止父窗口交互
            self.setWindowIcon(parent.windowIcon())

        self.selected_bank = ""               # 当前选中的银行
        self._converter = None
        self._converter_tried = False
        self._busy = False

        self._init_ui()
        self.sig_log.connect(self._append_log)
        self.sig_add_done.connect(self._on_add_done)
        self._load_bank_list()

    # ------------------------------------------------------------------
    # 界面
    # ------------------------------------------------------------------
    def _init_ui(self):
        lay = QVBoxLayout(self)
        lay.setContentsMargins(18, 8, 18, 14)

        # 1. 图像文件选择
        g1 = QGroupBox("图像文件选择")
        l1 = QHBoxLayout(g1)
        lab = QLabel("图像路径:")
        lab.setMinimumWidth(70)
        self.png_edit = QLineEdit()
        self.png_edit.setPlaceholderText("请选择 PNG / JPG 图标文件")
        browse = self._btn("浏览", self._select_png_file)
        l1.addWidget(lab)
        l1.addWidget(self.png_edit, 1)
        l1.addWidget(browse)
        lay.addWidget(g1)

        # 2. 银行信息
        g2 = QGroupBox("银行信息")
        l2 = QHBoxLayout(g2)
        lab = QLabel("银行名称:")
        lab.setMinimumWidth(70)
        self.name_edit = QLineEdit()
        hint = QLabel("(如: 恒丰银行)")
        hint.setObjectName("hint")
        self.preview_label = QLabel("无Logo")
        self.preview_label.setObjectName("logo")
        self.preview_label.setFixedSize(46, 46)
        self.preview_label.setAlignment(Qt.AlignCenter)
        l2.addWidget(lab)
        l2.addWidget(self.name_edit, 1)
        l2.addWidget(hint)
        l2.addWidget(self.preview_label)
        lay.addWidget(g2)

        # 3. 银行列表
        g3 = QGroupBox("银行列表")
        l3 = QVBoxLayout(g3)
        self.bank_tree = QTreeWidget()
        self.bank_tree.setHeaderLabels(["银行名称"])
        self.bank_tree.setRootIsDecorated(False)
        self.bank_tree.setUniformRowHeights(True)
        self.bank_tree.setAlternatingRowColors(True)
        self.bank_tree.setSelectionMode(QAbstractItemView.SingleSelection)
        self.bank_tree.itemSelectionChanged.connect(self._on_bank_select)
        l3.addWidget(self.bank_tree)
        lay.addWidget(g3, 2)

        # 4. 执行操作
        g4 = QGroupBox("执行操作")
        l4 = QHBoxLayout(g4)
        self.add_button = self._btn("添加/更新银行", self._add_bank, accent=True, min_width=120)
        l4.addWidget(self.add_button)
        self.modify_button = self._btn("修改选中银行", self._modify_bank, min_width=110)
        self.delete_button = self._btn("删除选中银行", self._delete_bank, danger=True, min_width=110)
        l4.addWidget(self.modify_button)
        l4.addWidget(self.delete_button)
        l4.addStretch(1)
        l4.addWidget(self._btn("关闭", self.close, min_width=80))
        lay.addWidget(g4)

        # 5. 日志
        g5 = QGroupBox("处理日志")
        l5 = QVBoxLayout(g5)
        self.log_text = QPlainTextEdit()
        self.log_text.setObjectName("dlgLog")
        self.log_text.setReadOnly(True)
        self.log_text.setMaximumBlockCount(5000)
        l5.addWidget(self.log_text)
        lay.addWidget(g5, 1)

    @staticmethod
    def _btn(text, slot, accent=False, danger=False, min_width=None):
        b = QPushButton(text)
        if accent:
            b.setProperty("accent", True)
        if danger:
            b.setProperty("danger", True)
        if min_width:
            b.setMinimumWidth(min_width)
        b.setCursor(Qt.PointingHandCursor)
        b.clicked.connect(lambda checked=False: slot())
        return b

    # ------------------------------------------------------------------
    # 日志（线程安全：信号自动排队到界面线程）
    # ------------------------------------------------------------------
    def _log(self, message):
        try:
            self.sig_log.emit(str(message))
        except RuntimeError:        # 对话框已随父窗口销毁
            pass

    def _append_log(self, text):
        self.log_text.appendPlainText(text)

    def _set_busy(self, busy):
        self._busy = bool(busy)
        self.add_button.setEnabled(not busy)
        self.modify_button.setEnabled(not busy)
        self.delete_button.setEnabled(not busy)

    # ------------------------------------------------------------------
    # 配置文件读写
    # ------------------------------------------------------------------
    @staticmethod
    def _read_banks():
        if not os.path.exists(BANK_LIST_CONFIG):
            return []
        with _BANKS_LOCK:
            with open(BANK_LIST_CONFIG, 'r', encoding='utf-8') as f:
                return [line.strip() for line in f if line.strip()]

    @staticmethod
    def _write_banks(banks):
        os.makedirs(os.path.dirname(BANK_LIST_CONFIG), exist_ok=True)
        with _BANKS_LOCK:
            atomic_write_text(BANK_LIST_CONFIG, '\n'.join(banks))

    @staticmethod
    def _ico_path(bank_name):
        return os.path.join(BANK_PICS_DIR, f"{bank_name}.ico")

    def _load_bank_list(self):
        """加载银行列表到列表视图"""
        self.bank_tree.clear()
        try:
            if os.path.exists(BANK_LIST_CONFIG):
                banks = self._read_banks()
                self.bank_tree.addTopLevelItems([QTreeWidgetItem([b]) for b in sorted(banks)])
                self._log(f"已加载 {len(banks)} 个银行")
            else:
                self._log("银行配置文件不存在，显示为空列表")
        except Exception as e:
            self._log(f"加载银行列表出错: {str(e)}")

    # ------------------------------------------------------------------
    # 选择图像 / 列表选择
    # ------------------------------------------------------------------
    def _set_preview(self, path):
        pm = QPixmap(path) if path and os.path.exists(path) else QPixmap()
        if pm.isNull():
            self.preview_label.setPixmap(QPixmap())
            self.preview_label.setText("无Logo")
        else:
            self.preview_label.setPixmap(pm.scaled(36, 36, Qt.KeepAspectRatio, Qt.SmoothTransformation))

    def _select_png_file(self):
        """选择图像文件（支持PNG和JPG格式）"""
        file_path, _ = QFileDialog.getOpenFileName(
            self, "选择银行图标", "",
            "图片文件 (*.png *.jpg *.jpeg);;PNG图片 (*.png);;JPG图片 (*.jpg *.jpeg)")
        if file_path:
            file_path = os.path.normpath(file_path)
            self.png_edit.setText(file_path)
            self._set_preview(file_path)

    def _on_bank_select(self):
        """银行列表选择事件处理"""
        items = self.bank_tree.selectedItems()
        if items:
            self.selected_bank = items[0].text(0)
            self.name_edit.setText(self.selected_bank)
            self.png_edit.setText("")      # 原版同样不回填图像路径
            self._set_preview(self._ico_path(self.selected_bank))

    # ------------------------------------------------------------------
    # 添加 / 更新
    # ------------------------------------------------------------------
    def _add_bank(self):
        """添加银行信息并转换图标"""
        if self._busy:
            _box(self, QMessageBox.Information, "请稍候", "图标正在转换，请等待完成。").exec_()
            return
        png_path = self.png_edit.text().strip()
        bank_name = self.name_edit.text().strip()

        if not png_path:
            _box(self, QMessageBox.Critical, "错误", "请选择图像文件").exec_()
            return
        if not bank_name:
            _box(self, QMessageBox.Critical, "错误", "请输入银行名称").exec_()
            return
        if not os.path.exists(png_path):
            _box(self, QMessageBox.Critical, "错误", "选择的图像文件不存在").exec_()
            return
        if os.path.splitext(png_path)[1].lower() not in ('.png', '.jpg', '.jpeg'):
            _box(self, QMessageBox.Critical, "错误", "请选择PNG或JPG格式的图像文件").exec_()
            return
        if any(c in bank_name for c in ILLEGAL_NAME_CHARS):
            _box(self, QMessageBox.Critical, "错误",
                 f"银行名称不能包含以下字符：{ILLEGAL_NAME_CHARS}").exec_()
            return

        self.log_text.clear()
        self.log_text.appendPlainText(f"开始处理银行信息: {bank_name}")
        self._set_busy(True)
        threading.Thread(target=self._add_bank_worker, args=(png_path, bank_name), daemon=True).start()

    def _add_bank_worker(self, png_path, bank_name):
        temp_ico = None
        try:
            os.makedirs(BANK_PICS_DIR, exist_ok=True)
            ico_path = self._ico_path(bank_name)
            self._log(f"输出路径: {ico_path}")
            # 先写唯一临时 ico；旧 ico 存在不能作为“本次转换成功”的证据。
            temp_ico = os.path.join(BANK_PICS_DIR, f".{bank_name}.{uuid.uuid4().hex}.tmp.ico")

            success, error_message = self._convert_icon(png_path, temp_ico)
            if not success:
                if error_message:
                    self._log(f"错误详情: {error_message}")
                self.sig_add_done.emit(False, "")
                return
            os.replace(temp_ico, ico_path)
            temp_ico = None

            # 更新银行列表配置（新银行才追加）
            with _BANKS_LOCK:
                bank_list = self._read_banks()
                if bank_name not in bank_list:
                    bank_list.append(bank_name)
                    self._write_banks(bank_list)
                    self._log(f"\n银行列表已更新，当前包含 {len(bank_list)} 个银行")
                else:
                    self._log("\n银行名称已存在于配置中，已更新图标")
            self.sig_add_done.emit(True, "")
        except Exception as e:
            self._log(f"\n[ERR] 处理出错: {str(e)}")
            self._log(f"异常栈: {traceback.format_exc()}")
            self.sig_add_done.emit(False, str(e))
        finally:
            if temp_ico and os.path.exists(temp_ico):
                try:
                    os.remove(temp_ico)
                except OSError:
                    pass

    def _load_converter(self):
        """尝试导入 icon_converter（只尝试一次）"""
        if self._converter_tried:
            return self._converter
        self._converter_tried = True
        import importlib
        import importlib.util
        mod = None
        try:
            mod = importlib.import_module("package.utils.icon_converter")
        except Exception:
            if os.path.exists(CONVERTER_PATH):
                try:
                    spec = importlib.util.spec_from_file_location("icon_converter", CONVERTER_PATH)
                    mod = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(mod)
                except Exception as e:
                    self._log(f"导入icon_converter模块失败: {str(e)}")
                    mod = None
        self._converter = mod if (mod is not None and hasattr(mod, 'convert_png_to_ico')) else None
        return self._converter

    def _convert_icon(self, png_path, ico_path):
        """把图片转成 32x32 的 ico，返回 (是否成功, 错误信息)

        顺序：icon_converter 模块（进程内）-> 命令行脚本（仅脚本模式）-> PIL 直接转换
        """
        error_message = ""

        module = self._load_converter()
        if module is not None:
            try:
                converted = module.convert_png_to_ico(png_path, ico_path, size=32)
                if converted and os.path.exists(ico_path) and os.path.getsize(ico_path) > 0:
                    return True, ""
                error_message = "转换模块返回失败或未生成有效ICO文件"
            except Exception as e:
                error_message = f"模块转换失败: {str(e)}"
                self._log(error_message)

        if not getattr(sys, 'frozen', False) and os.path.exists(CONVERTER_PATH):
            self._log("执行转换命令...")
            proc = subprocess.run([sys.executable, CONVERTER_PATH, png_path, ico_path, '--size', '32'],
                                  capture_output=True, text=True, errors='replace',
                                  creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            if proc.stdout:
                self._log(proc.stdout.rstrip())
            if proc.stderr:
                self._log(f"错误: {proc.stderr.rstrip()}")
                error_message = proc.stderr
            if proc.returncode == 0 and os.path.exists(ico_path):
                return True, ""

        try:
            from PIL import Image
            self._log(f"使用PIL直接转换: {png_path} -> {ico_path}")
            resample = getattr(Image, 'Resampling', Image).LANCZOS
            with Image.open(png_path) as img:
                img.resize((32, 32), resample).save(ico_path, format='ICO', sizes=[(32, 32)])
            if os.path.exists(ico_path):
                return True, ""
            error_message = "PIL转换后未生成ICO文件"
        except Exception as e:
            error_message = f"直接转换失败: {str(e)}"
        return False, error_message

    def _on_add_done(self, success, exc_message):
        self._set_busy(False)
        if success:
            self._log("\n✓ 银行添加/更新成功！")
            self._load_bank_list()
            self._set_preview(self._ico_path(self.name_edit.text().strip()))
            _box(self, QMessageBox.Information, "成功", "银行添加/更新成功！").exec_()
        elif exc_message:
            _box(self, QMessageBox.Critical, "错误", f"处理出错: {exc_message}").exec_()
        else:
            self._log("\n[ERR] 银行添加失败，请查看日志！")
            _box(self, QMessageBox.Critical, "失败", "银行添加失败，请查看日志").exec_()

    # ------------------------------------------------------------------
    # 修改 / 删除
    # ------------------------------------------------------------------
    def _modify_bank(self):
        """修改选中的银行名称"""
        if self._busy:
            _box(self, QMessageBox.Information, "请稍候", "图标正在转换，请等待完成。").exec_()
            return
        if not self.selected_bank:
            _box(self, QMessageBox.Critical, "错误", "请先从列表中选择要修改的银行").exec_()
            return
        new_name = self.name_edit.text().strip()
        if not new_name:
            _box(self, QMessageBox.Critical, "错误", "请输入新的银行名称").exec_()
            return
        if self.selected_bank == new_name:
            _box(self, QMessageBox.Information, "提示", "银行名称未更改").exec_()
            return
        if any(c in new_name for c in ILLEGAL_NAME_CHARS):
            _box(self, QMessageBox.Critical, "错误", f"银行名称不能包含以下字符：{ILLEGAL_NAME_CHARS}").exec_()
            return

        try:
            with _BANKS_LOCK:
                bank_list = self._read_banks()
                if new_name in bank_list:
                    _box(self, QMessageBox.Critical, "错误", f"银行名称 '{new_name}' 已存在").exec_()
                    return
                if self.selected_bank not in bank_list:
                    self._log(f"银行 '{self.selected_bank}' 不在配置文件中")
                    _box(self, QMessageBox.Critical, "错误", "银行不存在").exec_()
                    return
                bank_list[bank_list.index(self.selected_bank)] = new_name
                self._write_banks(bank_list)

            # 可确定的关联资源同步改名：ico/png Logo 与 template 根目录的标准模板。
            old_bank = self.selected_bank
            for ext in ('.ico', '.png'):
                old_asset = os.path.join(BANK_PICS_DIR, f"{old_bank}{ext}")
                new_asset = os.path.join(BANK_PICS_DIR, f"{new_name}{ext}")
                if os.path.exists(old_asset) and not os.path.exists(new_asset):
                    os.replace(old_asset, new_asset)
                    self._log(f"Logo文件已重命名: {old_bank}{ext} -> {new_name}{ext}")
            for ext in ('.docx', '.xlsx'):
                old_tpl = os.path.join(base_dir, 'template', f"{old_bank}_简历模板{ext}")
                new_tpl = os.path.join(base_dir, 'template', f"{new_name}_简历模板{ext}")
                if os.path.exists(old_tpl) and not os.path.exists(new_tpl):
                    os.replace(old_tpl, new_tpl)
                    self._log(f"模板文件已重命名: {old_bank}_简历模板{ext} -> {new_name}_简历模板{ext}")
            # 旧目录/别名模板：解析到实际路径后移动到新的标准命名，避免新名无模板。
            old_any = resolve_bank_template(os.path.join(base_dir, 'template'), old_bank)
            if old_any and os.path.exists(old_any):
                ext = os.path.splitext(old_any)[1]
                new_any = os.path.join(base_dir, 'template', f"{new_name}_简历模板{ext}")
                if not os.path.exists(new_any):
                    os.replace(old_any, new_any)
                    self._log(f"历史命名模板已移动: {os.path.basename(old_any)} -> {os.path.basename(new_any)}")
            self._log("提示: 若有未被解析到的其他别名模板，请手工同步。")

            self._log(f"银行 '{self.selected_bank}' 已成功修改为 '{new_name}'")
            _box(self, QMessageBox.Information, "成功", "银行名称修改成功").exec_()
            self._load_bank_list()
            self.selected_bank = ""
        except Exception as e:
            error_msg = f"修改银行名称时出错: {str(e)}"
            self._log(error_msg)
            _box(self, QMessageBox.Critical, "错误", error_msg).exec_()

    def _delete_bank(self):
        """删除选中的银行"""
        if self._busy:
            _box(self, QMessageBox.Information, "请稍候", "图标正在转换，请等待完成。").exec_()
            return
        if not self.selected_bank:
            _box(self, QMessageBox.Critical, "错误", "请先从列表中选择要删除的银行").exec_()
            return
        if _box(self, QMessageBox.Question, "确认删除",
                f"确定要删除银行 '{self.selected_bank}' 吗？\n删除后将无法恢复。",
                QMessageBox.Yes | QMessageBox.No).exec_() != QMessageBox.Yes:
            return

        try:
            with _BANKS_LOCK:
                bank_list = self._read_banks()
                if self.selected_bank not in bank_list:
                    self._log(f"银行 '{self.selected_bank}' 不在配置文件中")
                    _box(self, QMessageBox.Critical, "错误", "银行不存在").exec_()
                    return
                bank_list.remove(self.selected_bank)
                self._write_banks(bank_list)

            for ext in ('.ico', '.png'):
                asset_path = os.path.join(BANK_PICS_DIR, f"{self.selected_bank}{ext}")
                if os.path.exists(asset_path):
                    os.remove(asset_path)
                    self._log(f"Logo文件 {self.selected_bank}{ext} 已删除")
            self._log("提示: 模板文件不会随银行删除；如确认不再使用，请手工归档/删除对应模板。")

            self._log(f"银行 '{self.selected_bank}' 已成功从配置文件中删除")
            deleted = self.selected_bank
            self._load_bank_list()
            self.name_edit.setText("")
            self.png_edit.setText("")
            self._set_preview(None)
            self.selected_bank = ""
            _box(self, QMessageBox.Information, "成功", f"银行 '{deleted}' 删除成功").exec_()
        except Exception as e:
            error_msg = f"删除银行时出错: {str(e)}"
            self._log(error_msg)
            _box(self, QMessageBox.Critical, "错误", error_msg).exec_()

    # ------------------------------------------------------------------
    # 关闭：写刷新标志（与原版一致），无论按钮 / 窗口关闭 / Esc 都会经过 done()
    # ------------------------------------------------------------------
    def reject(self):
        if self._busy:
            _box(self, QMessageBox.Information, "请稍候", "图标正在转换，请等待完成后再关闭。").exec_()
            return
        super().reject()

    def done(self, result):
        if self._busy:
            return
        flag_path = os.path.join(base_dir, 'config', 'refresh_bank_list.flag')
        try:
            os.makedirs(os.path.dirname(flag_path), exist_ok=True)
            with open(flag_path, 'w', encoding='utf-8') as f:
                f.write('1')
        except Exception as e:
            print(f"创建刷新标志文件失败: {str(e)}")
        super().done(result)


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
    dlg = BankManagementDialog()
    dlg.show()
    return app.exec_()


if __name__ == "__main__":
    sys.exit(main())
