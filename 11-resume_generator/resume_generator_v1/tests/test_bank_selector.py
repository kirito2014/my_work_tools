# -*- coding: utf-8 -*-
"""主界面银行下拉：输入联想、首字母分组导航、分页和主题可见性回归。"""
import math
import os
from pathlib import Path
import sys
import unittest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

try:
    from PyQt5.QtWidgets import QApplication
    from PyQt5.QtGui import QColor
    import bank_selector as bs
    HAS_QT = True
except ImportError:
    HAS_QT = False


@unittest.skipUnless(HAS_QT, "当前解释器没有 PyQt5")
class BankSelectorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = QApplication.instance() or QApplication([])
        cls.banks = [line.strip() for line in (ROOT / "config" / "bank_list.config").read_text(encoding="utf-8").splitlines()
                     if line.strip()]
        cls._old_theme = bs.BANK_SELECTOR_QSS
        # 不依赖主程序的完整 QSS；这里只验证 selector 自带样式/绘制。

    def make_combo(self):
        combo = bs.BankComboBox()
        combo.resize(320, 32)
        combo.addItems(self.banks)
        combo.show()
        self.app.processEvents()
        combo.showPopup()
        self.app.processEvents()
        return combo

    def test_initials_polyphonic_and_sorted_groups(self):
        self.assertEqual(bs.bank_initial("交通银行"), "J")
        self.assertEqual(bs.bank_initial("重庆银行"), "C")
        self.assertEqual(bs.bank_initial("长亮科技"), "C")
        self.assertEqual(bs.bank_initial("长城资产"), "C")
        combo = bs.BankComboBox()
        combo.addItems(["重庆银行", "交通银行", "长亮科技", "北京农商行", "中国银行"])
        initials = [bs.bank_initial(name) for name in combo.bank_names()]
        self.assertEqual(initials, sorted(initials))
        self.assertEqual(initials.count("C"), 2)
        combo.deleteLater()

    def test_autocomplete_unique_prefix_selects_suffix(self):
        combo = self.make_combo()
        activated = []
        combo.activated[int].connect(activated.append)
        try:
            self.assertIn("交通银行", combo.find_bank_matches("交"))
            combo._on_text_edited("交")
            self.assertEqual(combo.currentText(), "交通银行")
            self.assertEqual(combo.lineEdit().selectedText(), "通银行")
            self.assertEqual(combo.popup.visible_banks(), ["交通银行"])
            # 联想补全即通知主界面刷新对应银行 Logo。
            self.assertEqual(len(activated), 1)
            # ASCII 单字母按首字母也能联想。
            self.assertIn("交通银行", combo.find_bank_matches("j"))
        finally:
            combo.popup.hide()
            combo.close()

    def test_autocomplete_ambiguous_prefix_does_not_overwrite(self):
        combo = self.make_combo()
        try:
            combo.setEditText("中")
            combo._on_text_edited("中")
            self.assertEqual(combo.currentText(), "中")
            self.assertGreater(len(combo.popup.visible_banks()), 1)
            self.assertTrue(all("中" in b for b in combo.popup.visible_banks()))
        finally:
            combo.popup.hide()
            combo.close()

    def test_page_sizes_and_navigation(self):
        combo = self.make_combo()
        try:
            popup = combo.popup
            total = len(self.banks)
            self.assertEqual(len(popup.visible_banks()), 10)
            self.assertEqual(popup.page_count(), math.ceil(total / 10))
            popup.set_page_size(5)
            self.assertEqual(len(popup.visible_banks()), 5)
            self.assertEqual(popup.page_count(), math.ceil(total / 5))
            self.assertTrue(popup.prev_button.isEnabled() is False)
            popup.next_page()
            self.assertEqual(popup._page, 2)
            self.assertTrue(popup.prev_button.isEnabled())
            popup.previous_page()
            self.assertEqual(popup._page, 1)
            popup.set_page_size("all")
            self.assertEqual(popup.page_count(), 1)
            self.assertEqual(len(popup.visible_banks()), total)
            self.assertFalse(popup.prev_button.isEnabled())
            self.assertFalse(popup.next_button.isEnabled())
            self.assertIn("共", popup.page_label.text())
        finally:
            combo.popup.hide()
            combo.close()

    def test_letter_navigation_jumps_to_group_page(self):
        combo = self.make_combo()
        try:
            popup = combo.popup
            popup.set_page_size(10)
            first_z = next(i for i, b in enumerate(popup._filtered_banks) if bs.bank_initial(b) == "Z")
            popup.jump_to_letter("Z")
            self.assertEqual(popup._page, first_z // 10 + 1)
            self.assertEqual(popup._active_letter, "Z")
            self.assertIn("Z", [bs.bank_initial(b) for b in popup.visible_banks()])
            self.assertEqual(popup._letter_buttons["Z"].property("active"), "true")
            popup.set_page_size("all")
            popup.jump_to_letter("Z")
            self.assertEqual(popup._page, 1)
            self.assertEqual(popup._active_letter, "Z")
        finally:
            combo.popup.hide()
            combo.close()

    def test_popup_is_white_with_one_pixel_blue_rounded_border(self):
        combo = self.make_combo()
        try:
            pixmap = combo.popup.grab()
            image = pixmap.toImage()
            self.assertGreater(image.width(), 300)
            # 左边界内部色为 #2563EB；顶部左角透明，形成圆角。
            border = QColor.fromRgba(image.pixel(0, 50))
            self.assertEqual((border.red(), border.green(), border.blue()), (37, 99, 235))
            self.assertEqual(QColor.fromRgba(image.pixel(3, 50)).name().upper(), "#FFFFFF")
            self.assertEqual(QColor.fromRgba(image.pixel(0, 0)).alpha(), 0)
            self.assertIn("border: 1px solid #2563EB", bs.BANK_SELECTOR_QSS)
            self.assertIn("border-radius: 10px", bs.BANK_SELECTOR_QSS)
        finally:
            combo.popup.hide()
            combo.close()

    def test_accept_bank_emits_activated_and_updates_text(self):
        combo = self.make_combo()
        selected = []
        try:
            combo.activated[int].connect(selected.append)
            self.assertTrue(combo.accept_bank("重庆银行"))
            self.assertEqual(combo.currentText(), "重庆银行")
            self.assertEqual(len(selected), 1)
            self.assertFalse(combo.accept_bank("不存在的银行"))
        finally:
            combo.popup.hide()
            combo.close()


if __name__ == "__main__":
    unittest.main()
