# -*- coding: utf-8 -*-
"""带输入联想、首字母导航和分页的银行选择下拉框（PyQt5）。

不依赖拼音第三方库：常见多音字/现有银行用显式首字母，未知中文按 GBK 编码段
回退到拼音首字母。
"""
from PyQt5.QtCore import Qt, QEvent, QPoint, QTimer, QRectF, pyqtSignal
from PyQt5.QtGui import QPainter, QPen, QColor, QBrush
from PyQt5.QtWidgets import (
    QApplication, QComboBox, QFrame, QWidget, QLabel, QPushButton,
    QVBoxLayout, QHBoxLayout, QGridLayout, QScrollArea,
)


# GBK 一级汉字拼音首字母编码区间（不含 I/U/V）。
_GBK_INITIAL_BOUNDS = (
    (45217, 45251, "A"), (45253, 45760, "B"), (45761, 46317, "C"),
    (46318, 46825, "D"), (46826, 47009, "E"), (47010, 47296, "F"),
    (47297, 47613, "G"), (47614, 48118, "H"), (48119, 49061, "J"),
    (49062, 49323, "K"), (49324, 49895, "L"), (49896, 50370, "M"),
    (50371, 50613, "N"), (50614, 50621, "O"), (50622, 50905, "P"),
    (50906, 51386, "Q"), (51387, 51445, "R"), (51446, 52217, "S"),
    (52218, 52697, "T"), (52698, 52979, "W"), (52980, 53688, "X"),
    (53689, 54480, "Y"), (54481, 55289, "Z"),
)

# 多音字在银行名称中的常用读音；显式列出当前配置银行避免 GBK 排序音误判。
_CHAR_INITIAL_OVERRIDES = {"长": "C", "重": "C", "厦": "X"}
_BANK_INITIAL_OVERRIDES = {
    "交通银行": "J", "恒丰银行": "H", "长亮科技": "C", "南京银行": "N",
    "光大银行": "G", "宁波银行": "N", "北京农商行": "B", "兴业数金": "X",
    "重庆银行": "C", "中国建设银行": "Z", "云南红塔银行": "Y", "烟台银行": "Y",
    "中信银行信用卡中心": "Z", "福建海峡银行": "F", "沧州银行": "C",
    "测试银行": "C", "模板银行": "M", "兴业银行": "X", "长安汽车金融": "C",
    "大连农商银行": "D", "东方电气集团财务有限公司": "D", "威海市商业银行": "W",
    "阜新银行": "F", "湖南省农村信用社": "H", "梅州客商银行": "M",
    "中广核财务": "Z", "长城资产": "C", "中化财务": "Z",
    "中国国际航空公司": "Z", "上海信托": "S",
}
_LETTER_ORDER = "ABCDEFGHIJKLMNOPQRSTUVWXYZ#"


def bank_initial(name):
    """返回银行名称排序/分组用首字母；非字母数字等归入 #。"""
    text = str(name or "").strip()
    if not text:
        return "#"
    if text in _BANK_INITIAL_OVERRIDES:
        return _BANK_INITIAL_OVERRIDES[text]
    first = text[0]
    if first in _CHAR_INITIAL_OVERRIDES:
        return _CHAR_INITIAL_OVERRIDES[first]
    if first.isascii():
        return first.upper() if first.isalpha() else "#"
    try:
        encoded = first.encode("gbk")
    except UnicodeEncodeError:
        return "#"
    if len(encoded) != 2:
        return "#"
    code = encoded[0] * 256 + encoded[1]
    for start, end, letter in _GBK_INITIAL_BOUNDS:
        if start <= code <= end:
            return letter
    return "#"


def bank_sort_key(name):
    initial = bank_initial(name)
    order = _LETTER_ORDER.index(initial) if initial in _LETTER_ORDER else len(_LETTER_ORDER)
    return order, initial, str(name)


def bank_matches(name, query):
    """输入联想匹配：名称子串（不区分大小写）；ASCII 单字母也匹配拼音首字母。"""
    text = str(query or "").strip().casefold()
    if not text:
        return True
    if text in str(name).casefold():
        return True
    return bool(text.isascii() and text.isalpha() and bank_initial(name).casefold().startswith(text))


class BankPopup(QFrame):
    """白底、1px 蓝边、圆角的银行选择面板。"""

    bankChosen = pyqtSignal(str)

    def __init__(self, owner):
        super().__init__(owner)
        self._owner = owner
        self.setObjectName("bankPopup")
        self.setWindowFlags(
            Qt.Tool | Qt.FramelessWindowHint | Qt.WindowDoesNotAcceptFocus
            | Qt.NoDropShadowWindowHint
        )
        self.setAttribute(Qt.WA_ShowWithoutActivating, True)
        self.setAttribute(Qt.WA_TranslucentBackground, True)
        self.setAttribute(Qt.WA_StyledBackground, True)
        self.setFixedWidth(370)

        self._all_banks = []
        self._filtered_banks = []
        self._selected_bank = ""
        self._query = ""
        self._page_size = 10          # 5 / 10 / "all"
        self._page = 1
        self._active_letter = ""
        self._letter_buttons = {}
        self._bank_buttons = {}
        self._scroll_target_index = None

        root = QVBoxLayout(self)
        root.setContentsMargins(8, 8, 8, 8)
        root.setSpacing(4)
        body = QHBoxLayout()
        body.setSpacing(6)

        self.letter_host = QWidget(self)
        self.letter_host.setObjectName("bankLetterHost")
        self.letter_host.setFixedWidth(62)
        self.letter_grid = QGridLayout(self.letter_host)
        self.letter_grid.setContentsMargins(0, 2, 0, 0)
        self.letter_grid.setHorizontalSpacing(2)
        self.letter_grid.setVerticalSpacing(2)
        body.addWidget(self.letter_host, 0, Qt.AlignTop)

        self.scroll = QScrollArea(self)
        self.scroll.setObjectName("bankScroll")
        self.scroll.setWidgetResizable(True)
        self.scroll.setFrameShape(QFrame.NoFrame)
        self.scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.scroll.setVerticalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.list_host = QWidget(self)
        self.list_host.setObjectName("bankListHost")
        self.list_layout = QVBoxLayout(self.list_host)
        self.list_layout.setContentsMargins(0, 0, 0, 0)
        self.list_layout.setSpacing(1)
        self.scroll.setWidget(self.list_host)
        body.addWidget(self.scroll, 1)
        root.addLayout(body, 1)

        footer = QHBoxLayout()
        footer.setSpacing(4)
        self.size_buttons = {}
        self._size_group = []
        for value, text, tip in (
            (5, "5 行", "每页显示 5 行银行"),
            (10, "10 行", "每页显示 10 行银行"),
            ("all", "全部", "一页内显示全部银行（可滚动）"),
        ):
            button = QPushButton(text)
            button.setObjectName("bankPageSize")
            button.setCheckable(True)
            button.setAutoExclusive(True)
            button.setToolTip(tip)
            button.setCursor(Qt.PointingHandCursor)
            button.clicked.connect(lambda _checked=False, v=value: self.set_page_size(v))
            self.size_buttons[value] = button
            self._size_group.append(button)
            footer.addWidget(button)
        footer.addStretch(1)
        self.prev_button = QPushButton("‹ 上页")
        self.prev_button.setObjectName("bankPageButton")
        self.prev_button.setCursor(Qt.PointingHandCursor)
        self.prev_button.clicked.connect(self.previous_page)
        footer.addWidget(self.prev_button)
        self.page_label = QLabel("第 1 / 1 页")
        self.page_label.setObjectName("bankPageLabel")
        self.page_label.setAlignment(Qt.AlignCenter)
        self.page_label.setMinimumWidth(72)
        footer.addWidget(self.page_label)
        self.next_button = QPushButton("下页 ›")
        self.next_button.setObjectName("bankPageButton")
        self.next_button.setCursor(Qt.PointingHandCursor)
        self.next_button.clicked.connect(self.next_page)
        footer.addWidget(self.next_button)
        root.addLayout(footer)

    def paintEvent(self, event):
        """自绘白底、1px 蓝边、10px 圆角；半透明顶层窗口下 QSS 背景不生效。"""
        painter = QPainter(self)
        painter.setRenderHint(QPainter.Antialiasing)
        painter.setBrush(QBrush(QColor("#FFFFFF")))
        painter.setPen(QPen(QColor("#2563EB"), 1))
        rect = QRectF(0.5, 0.5, max(0, self.width() - 1), max(0, self.height() - 1))
        painter.drawRoundedRect(rect, 10, 10)

    # ------------------------------------------------------------------
    # 数据与状态
    # ------------------------------------------------------------------
    def set_banks(self, banks, selected=""):
        self._all_banks = sorted({str(b).strip() for b in banks if str(b).strip()}, key=bank_sort_key)
        self._selected_bank = selected if selected in self._all_banks else ""
        self._filtered_banks = list(self._all_banks)
        self._query = ""
        self._page = 1
        self._active_letter = bank_initial(self._selected_bank or (self._all_banks[0] if self._all_banks else ""))
        self._rebuild_letters()
        self._update_view()

    def set_filter(self, query):
        self._query = str(query or "").strip()
        self._filtered_banks = [b for b in self._all_banks if bank_matches(b, self._query)]
        self._page = 1
        if self._selected_bank and self._selected_bank in self._filtered_banks:
            self._active_letter = bank_initial(self._selected_bank)
        elif self._filtered_banks:
            self._active_letter = bank_initial(self._filtered_banks[0])
        else:
            self._active_letter = ""
        self._update_letters()
        self._update_view()

    def page_count(self):
        if self._page_size == "all":
            return 1
        per_page = max(1, int(self._page_size))
        return max(1, (len(self._filtered_banks) + per_page - 1) // per_page)

    def visible_banks(self):
        if self._page_size == "all":
            return list(self._filtered_banks)
        per_page = max(1, int(self._page_size))
        start = (self._page - 1) * per_page
        return self._filtered_banks[start:start + per_page]

    def set_page_size(self, size):
        self._page_size = size if size == "all" else int(size)
        self._page = 1
        self._active_letter = bank_initial(self._filtered_banks[0]) if self._filtered_banks else ""
        self._update_view()

    def previous_page(self):
        if self._page_size != "all" and self._page > 1:
            self._page -= 1
            self._active_letter = bank_initial(self.visible_banks()[0]) if self.visible_banks() else ""
            self._update_view()

    def next_page(self):
        if self._page_size != "all" and self._page < self.page_count():
            self._page += 1
            self._active_letter = bank_initial(self.visible_banks()[0]) if self.visible_banks() else ""
            self._update_view()

    def jump_to_letter(self, letter):
        """点击字母导航：跳转到该首字母所在页；全部模式则滚动到首项。"""
        first_index = next((i for i, b in enumerate(self._filtered_banks) if bank_initial(b) == letter), None)
        if first_index is None:
            return
        self._active_letter = letter
        if self._page_size == "all":
            self._scroll_target_index = first_index
            self._update_view()
        else:
            per_page = max(1, int(self._page_size))
            self._page = first_index // per_page + 1
            self._update_view()

    # ------------------------------------------------------------------
    # 绘制
    # ------------------------------------------------------------------
    def _clear_layout(self, layout):
        while layout.count():
            item = layout.takeAt(0)
            widget = item.widget()
            if widget is not None:
                widget.deleteLater()

    def _rebuild_letters(self):
        self._clear_layout(self.letter_grid)
        self._letter_buttons = {}
        letters = []
        for bank in self._all_banks:
            letter = bank_initial(bank)
            if letter not in letters:
                letters.append(letter)
        letters.sort(key=lambda item: _LETTER_ORDER.index(item) if item in _LETTER_ORDER else len(_LETTER_ORDER))
        columns = 1 if len(letters) <= 6 else (2 if len(letters) <= 16 else 3)
        self.letter_host.setFixedWidth(columns * 24 + (columns - 1) * 2)
        for index, letter in enumerate(letters):
            button = QPushButton(letter)
            button.setObjectName("bankLetterButton")
            button.setToolTip(f"跳转到首字母 {letter}")
            button.setCursor(Qt.PointingHandCursor)
            button.setFixedSize(24, 22)
            button.clicked.connect(lambda _checked=False, l=letter: self.jump_to_letter(l))
            self.letter_grid.addWidget(button, index // columns, index % columns)
            self._letter_buttons[letter] = button
        self._update_letters()

    def _update_letters(self):
        for letter, button in self._letter_buttons.items():
            button.setProperty("active", "true" if letter == self._active_letter else "false")
            button.style().unpolish(button)
            button.style().polish(button)

    def _repolish(self, widget):
        widget.style().unpolish(widget)
        widget.style().polish(widget)

    def _update_view(self):
        self._page = max(1, min(self._page, self.page_count()))
        self._clear_layout(self.list_layout)
        self._bank_buttons = {}
        visible = self.visible_banks()
        for offset, bank in enumerate(visible):
            button = QPushButton(bank)
            button.setObjectName("bankOption")
            button.setCursor(Qt.PointingHandCursor)
            button.setToolTip(f"{bank} · 首字母 {bank_initial(bank)}")
            button.setProperty("selected", "true" if bank == self._selected_bank else "false")
            button.clicked.connect(lambda _checked=False, b=bank: self._choose(b))
            self.list_layout.addWidget(button)
            self._bank_buttons[bank] = button
        if not visible:
            empty = QLabel("未找到匹配的银行")
            empty.setObjectName("bankEmptyLabel")
            empty.setAlignment(Qt.AlignCenter)
            self.list_layout.addWidget(empty)
        self.list_layout.addStretch(1)

        rows = len(visible) if visible else 1
        visible_rows = min(rows, 12) if self._page_size == "all" else rows
        self.scroll.setFixedHeight(max(34, visible_rows * 35 + 2))

        for value, button in self.size_buttons.items():
            button.setChecked(value == self._page_size)
        if self._page_size == "all":
            self.prev_button.setEnabled(False)
            self.next_button.setEnabled(False)
            self.page_label.setText(f"共 {len(self._filtered_banks)} 家")
        else:
            pages = self.page_count()
            self.prev_button.setEnabled(self._page > 1)
            self.next_button.setEnabled(self._page < pages)
            self.page_label.setText(f"第 {self._page} / {pages} 页")
        self._update_letters()
        self.adjustSize()
        if self._scroll_target_index is not None:
            target_bank = self._filtered_banks[self._scroll_target_index]
            target = self._bank_buttons.get(target_bank)
            self._scroll_target_index = None
            if target is not None:
                self.list_layout.activate()
                QTimer.singleShot(0, lambda b=target: self.scroll.ensureWidgetVisible(b, 0, 6))

    def _choose(self, bank):
        self._selected_bank = bank
        self._active_letter = bank_initial(bank)
        self.bankChosen.emit(bank)
        self.hide()


# 供窗口 QSS 追加：白底、1px 蓝边、圆角矩形；选项/分页/字母导航均为蓝白配色。
BANK_SELECTOR_QSS = """
QComboBox#bankCombo { background: #FFFFFF; border: 1px solid #2563EB; border-radius: 7px; padding: 4px 8px; }
QFrame#bankPopup {
    background-color: #FFFFFF;
    border: 1px solid #2563EB;
    border-radius: 10px;
}
QWidget#bankLetterHost, QWidget#bankListHost, QScrollArea#bankScroll, QScrollArea#bankScroll > QWidget > QWidget {
    background: transparent; border: none;
}
QPushButton#bankOption {
    text-align: left; background: #FFFFFF; color: #1B2A41;
    border: 1px solid transparent; border-radius: 6px;
    padding: 5px 10px; min-height: 22px; font-weight: normal;
}
QPushButton#bankOption:hover { background: #EFF6FF; border-color: #BFD4FA; color: #1D4ED8; }
QPushButton#bankOption[selected="true"] { background: #DBEAFE; border-color: #60A5FA; color: #1D4ED8; font-weight: bold; }
QPushButton#bankLetterButton {
    background: transparent; border: none; border-radius: 4px;
    color: #2563EB; font-weight: bold; font-size: 9pt; padding: 0;
}
QPushButton#bankLetterButton:hover { background: #EFF6FF; }
QPushButton#bankLetterButton[active="true"] { background: #2563EB; color: #FFFFFF; }
QPushButton#bankPageSize, QPushButton#bankPageButton {
    background: #FFFFFF; color: #2563EB; border: 1px solid #B9CFF2;
    border-radius: 5px; padding: 2px 8px; min-height: 20px; font-weight: normal;
}
QPushButton#bankPageSize:hover, QPushButton#bankPageButton:hover { background: #EFF6FF; border-color: #2563EB; }
QPushButton#bankPageSize:checked { background: #2563EB; border-color: #2563EB; color: #FFFFFF; }
QPushButton#bankPageButton:disabled { color: #C3D0E5; background: #F6F9FF; border-color: #DCE7F7; }
QLabel#bankPageLabel { color: #5B6B84; font-size: 9pt; }
QLabel#bankEmptyLabel { color: #7A8BA5; padding: 18px 4px; }
"""


class BankComboBox(QComboBox):
    """可输入联想、分页选择、首字母导航的银行下拉框。"""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setObjectName("bankCombo")
        self._all_banks = []
        self.popup = BankPopup(self)
        self.popup.bankChosen.connect(self._accept_bank)
        self.setEditable(True)
        self.setInsertPolicy(QComboBox.NoInsert)
        self.setMaxVisibleItems(1)
        self.setCompleter(None)          # 关闭内置补全，避免覆盖自定义联想逻辑
        self.lineEdit().setPlaceholderText("输入或选择银行")
        self.lineEdit().setClearButtonEnabled(True)
        self.lineEdit().textEdited.connect(self._on_text_edited)
        self.lineEdit().returnPressed.connect(self._on_return_pressed)
        self.lineEdit().installEventFilter(self)
        app = QApplication.instance()
        if app is not None:
            app.installEventFilter(self)
            app.focusChanged.connect(self._on_focus_changed)

    # ---- 数据接口（兼容原有 clear/addItems/setCurrentText 调用） ----
    def clear(self):
        self.popup.hide()
        self._all_banks = []
        super().clear()

    def addItems(self, names):
        cleaned = sorted({str(name).strip() for name in names if str(name).strip()}, key=bank_sort_key)
        self._all_banks = cleaned
        super().clear()
        super().addItems(cleaned)
        if cleaned:
            super().setCurrentIndex(0)

    def set_banks(self, names, selected=None):
        self.addItems(names)
        if selected is not None:
            self.setCurrentText(selected)

    def find_bank_matches(self, text):
        return [b for b in self._all_banks if bank_matches(b, text)]

    def bank_names(self):
        return list(self._all_banks)

    def accept_bank(self, name):
        if name in self._all_banks:
            self._accept_bank(name)
            return True
        return False

    # ---- 弹出/定位 ----
    def showPopup(self):
        if self.popup.isVisible():
            return
        current = self.currentText().strip()
        if current in self._all_banks:
            self.popup.set_banks(self._all_banks, current)
            self.popup.set_filter("")
        else:
            self.popup.set_banks(self._all_banks, "")
            self.popup.set_filter(current)
        self._position_popup()
        self.popup.show()
        self.popup.raise_()

    def hidePopup(self):
        if hasattr(self, "popup"):
            self.popup.hide()

    def _position_popup(self):
        self.popup.setFixedWidth(max(self.width(), 370))
        self.popup.adjustSize()
        anchor = self.mapToGlobal(QPoint(0, self.height() + 4))
        screen = QApplication.screenAt(anchor) or QApplication.primaryScreen()
        if screen is None:
            self.popup.move(anchor)
            return
        avail = screen.availableGeometry()
        width = self.popup.width()
        height = min(self.popup.sizeHint().height(), avail.height() - 12)
        x = max(avail.left(), min(anchor.x(), avail.right() - width + 1))
        y = anchor.y()
        if y + height > avail.bottom():
            y = self.mapToGlobal(QPoint(0, 0)).y() - height - 4
        self.popup.resize(width, max(80, height))
        self.popup.move(x, max(avail.top(), y))

    # ---- 输入联想 ----
    def _on_text_edited(self, text):
        typed = text.strip()
        # 唯一“前缀匹配”时补全剩余字符并选中，直接回车/点击生成即可用完整银行名。
        if typed:
            starts = [b for b in self._all_banks if b.casefold().startswith(typed.casefold())]
            if len(starts) == 1 and len(typed) < len(starts[0]):
                completion = starts[0]
                self.lineEdit().setText(completion)
                self.lineEdit().setSelection(len(typed), len(completion) - len(typed))
                self.popup.set_banks(self._all_banks, "")
                self.popup.set_filter(typed)
                self._position_popup()
                self.popup.show()
                self.popup.raise_()
                index = self.findText(completion)
                if index >= 0:
                    self.activated[int].emit(index)   # 让主界面 Logo 随联想补全即时更新
                return
        self.popup.set_banks(self._all_banks, "")
        self.popup.set_filter(typed if typed not in self._all_banks else "")
        self._position_popup()
        self.popup.show()
        self.popup.raise_()
        if typed in self._all_banks:
            index = self.findText(typed)
            if index >= 0:
                self.activated[int].emit(index)

    def _on_return_pressed(self):
        current = self.currentText().strip()
        if current in self._all_banks:
            self._accept_bank(current)
            return
        visible = self.popup.visible_banks()
        if visible:
            self._accept_bank(visible[0])
        else:
            self.popup.hide()

    def _accept_bank(self, name):
        if name not in self._all_banks:
            return
        self.popup.hide()
        index = self.findText(name)
        if index >= 0:
            if self.currentIndex() == index and self.currentText() == name:
                self.setEditText(name)
            else:
                super().setCurrentIndex(index)
            self.activated[int].emit(index)

    # ---- 键盘/焦点 ----
    def _on_focus_changed(self, old, new):
        if self.popup.isVisible() and old is self.lineEdit() and new is not None:
            self.popup.hide()

    def eventFilter(self, watched, event):
        if watched is self.lineEdit():
            if event.type() == QEvent.KeyPress:
                key = event.key()
                if key in (Qt.Key_Down, Qt.Key_F4):
                    self.showPopup()
                    return True
                if key == Qt.Key_Escape and self.popup.isVisible():
                    self.popup.hide()
                    return True
                if key in (Qt.Key_Return, Qt.Key_Enter) and self.popup.isVisible():
                    self._on_return_pressed()
                    return True
        elif event.type() == QEvent.MouseButtonPress and self.popup.isVisible():
            global_pos = event.globalPos()
            in_combo = self.rect().contains(self.mapFromGlobal(global_pos))
            in_popup = self.popup.frameGeometry().contains(global_pos)
            if not in_combo and not in_popup:
                self.popup.hide()
        return super().eventFilter(watched, event)
