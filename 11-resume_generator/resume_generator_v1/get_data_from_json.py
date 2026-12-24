#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
简历 JSON 数据提取工具（PyQt5 版）

用法： python get_data_from_json.py
依赖： pip install PyQt5 openpyxl          （不再依赖 pandas / ttkthemes）

相对 tkinter 版的变化：
  * 界面改为 PyQt5（蓝色系主题；若同目录有 resume_gui_qt.py 则直接复用其主题）
  * 导出核心逻辑抽成与界面无关的函数（extract_rows / write_xlsx / write_csv / run_export）
  * 后台线程通过 Qt 信号回到界面线程，替代"队列 + after 轮询"
  * 提速：
      - 去掉 pandas，直接用 openpyxl / csv 写文件（启动更快、打包更小）
      - 读取 JSON 用线程池并行（磁盘/网络盘/杀毒扫描场景收益明显）
      - 每人只展开一次"键 -> 值"索引，代替每个字段都递归搜索一遍
      - 进度信号节流；Excel 样式一次遍历完成；名单解析用 openpyxl 只读模式
  * 小改进：Excel 中的非法控制字符（Word 里常见）会被清除，不再导致整个导出失败；
            列表/字典类型的值转成文本；补上了原脚本缺失的事件循环入口
"""
import os
import sys
import json
import time
import threading
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from PyQt5.QtCore import Qt, QUrl, QTimer, pyqtSignal, QPointF
from PyQt5.QtGui import (
    QDesktopServices, QColor, QPalette, QFont, QIcon, QPixmap,
    QPainter, QPen, QPolygonF,
)
from PyQt5.QtWidgets import (
    QApplication, QMainWindow, QWidget, QDialog, QFrame, QVBoxLayout, QHBoxLayout,
    QGridLayout, QGroupBox, QLabel, QPushButton, QCheckBox, QRadioButton,
    QProgressBar, QScrollArea, QPlainTextEdit, QFileDialog, QMessageBox,
)

QT_UI = True

# ======================================================================
# 配置数据（与原版一致）
# ======================================================================
# 界面显示的中文筛选结构（按此顺序导出）
STRUCTURE = {
    "基本信息": ["工作年限", "毕业时间", "毕业院校", "专业", "最高学历", "部门", "职位", "个人简介"],
    "工作能力": ["业务能力", "资质认证", "培训经历", "技能标签"],
    "附加信息": ["一级部门", "二级部门", "岗位", "职务类别", "专业职级", "公司邮箱", "在职状态",
                 "入职时间", "首次入职时间", "司龄", "发薪公司", "常驻地", "性别", "出生日期",
                 "年龄", "政治面貌", "身份证号", "联系电话", "合同法人", "籍贯"],
    "特殊信息": ["学位", "参加工作时间", "教育_学历类型", "教育_毕业时间", "教育_毕业院校", "教育_专业", "教育_最高学历"],
    "工作经历": ["工作_开始时间", "工作_结束时间", "工作_公司", "工作_职位", "工作_描述", "工作_时长"],
    "项目经历": ["项目_开始时间", "项目_结束时间", "项目_名称", "项目_角色", "项目_描述", "项目_时长"],
}

# 汇总/自定义合并列字段名（固定输出列名，不属于常规勾选字段）
WORK_SUMMARY_FIELD = "工作_汇总"
PROJ_SUMMARY_FIELD = "项目_汇总"

# 工作经历/项目经历 合并列的自定义可选字段（中文标签 -> JSON 字段名），
# 开始时间/结束时间/公司名称(项目名称) 为固定默认列，不在此列出
MERGE_CUSTOM_OPTIONS = {
    "工作经历": [("职位", "Position"), ("描述", "JobDescription")],
    "项目经历": [("角色", "ProjectRole"), ("描述", "JobDescription")],
}

# 分类对应的表头颜色映射 (HEX 颜色码)
CATEGORY_COLORS = {
    "主键": "607D8B",      # 蓝灰色 (人员名称、员工号)
    "基本信息": "4CAF50",  # 绿色
    "工作能力": "2196F3",  # 蓝色
    "附加信息": "9C27B0",  # 紫色
    "特殊信息": "FF9800",  # 橙色
    "工作经历": "009688",  # 蓝绿色 (Teal)
    "项目经历": "E91E63",  # 玫红色 (Pink)
}

# 标量字段映射
KEY_MAPPING = {
    "工作年限": "WorkYears", "毕业时间": "GraduationTime", "毕业院校": "GraduationSchool",
    "专业": "Major", "最高学历": "HighestEducation", "部门": "Department",
    "职位": "Title", "个人简介": "PersonalProfile",
    "业务能力": "BusinessAbility", "资质认证": "Certification",
    "培训经历": "Training", "技能标签": "SkillTag",
    "一级部门": "DepartmentLevel1", "二级部门": "DepartmentLevel2", "岗位": "Position",
    "职务类别": "JobCategory", "专业职级": "ProfessionalLevel", "公司邮箱": "CompanyEmail",
    "在职状态": "EmploymentStatus", "入职时间": "EntryDate", "首次入职时间": "FirstEntryDate",
    "司龄": "CompanyYears", "发薪公司": "PaymentCompany", "常驻地": "BaseLocation",
    "性别": "Gender", "出生日期": "BirthDate", "年龄": "Age",
    "政治面貌": "PoliticalStatus", "身份证号": "IDNumber", "联系电话": "PhoneNumber",
    "合同法人": "ContractLegalPerson", "学位": "Degree", "参加工作时间": "StartWorkDate",
    "籍贯": "NativePlace",
}

# 列表型字段映射
LIST_FIELDS_MAP = {
    "教育_学历类型": ("EducationList", "DegreeType"),
    "教育_毕业时间": ("EducationList", "GraduationTime"),
    "教育_毕业院校": ("EducationList", "GraduationSchool"),
    "教育_专业": ("EducationList", "Major"),
    "教育_最高学历": ("EducationList", "HighestEducation"),

    "工作_开始时间": ("WorkExperience", "StartTime"),
    "工作_结束时间": ("WorkExperience", "EndTime"),
    "工作_公司": ("WorkExperience", "CompanyName"),
    "工作_职位": ("WorkExperience", "Position"),
    "工作_描述": ("WorkExperience", "JobDescription"),
    "工作_时长": ("WorkExperience", "Duration"),

    "项目_开始时间": ("ProjectExperience", "StartTime"),
    "项目_结束时间": ("ProjectExperience", "EndTime"),
    "项目_名称": ("ProjectExperience", "ProjectName"),
    "项目_角色": ("ProjectExperience", "ProjectRole"),
    "项目_描述": ("ProjectExperience", "JobDescription"),
    "项目_时长": ("ProjectExperience", "Duration"),
}

EASTER_EGG_TEXT = """简历 JSON 数据提取工具

——————————————————
作者信息
——————————————————
作者：内部工具组
联系方式：内部支持
版本：v2.1.0

——————————————————
版权声明
——————————————————
本工具仅供内部使用，禁止未经授权对外分发、传播或用于商业用途。
如有问题或建议，请联系作者。

——————————————————
使用方法
——————————————————
1. 点击「选择文件夹」，选取包含简历 JSON 文件的目录。
2. （可选）在「人员名单筛选」区域上传 xlsx / txt 名单文件，
   上传成功后会自动识别并生效，仅导出名单内员工；不上传则默认导出全部人员。
3. 在「数据字段筛选」区域勾选需要导出的字段
   （工作经历/项目经历下方可勾选"启用自定义合并列"，额外导出拼接后的经历文本列）。
4. 选择导出格式（xlsx / csv），点击「保存提取数据」，
   生成的文件会保存在程序所在目录下的「数据下载」文件夹中，
   导出完成后可点击「打开文件夹」直接查看。

——————————————————
彩蛋
——————————————————
连续点击 5 次左上角的「JSON数量」文字，即可再次打开本页面 :)
"""

if getattr(sys, 'frozen', False):
    BASE_DIR = os.path.dirname(sys.executable)
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def find_app_icon_path():
    """定位 sunline.ico：打包后在 _MEIPASS/resources/icons，开发环境在项目 resources/icons。"""
    candidates = []
    meipass = getattr(sys, '_MEIPASS', None)
    if meipass:
        candidates.append(os.path.join(meipass, "resources", "icons", "sunline.ico"))
    candidates.append(os.path.join(BASE_DIR, "resources", "icons", "sunline.ico"))
    for path in candidates:
        if os.path.isfile(path):
            return path
    return candidates[-1]


def create_app_icon():
    """创建窗口/任务栏图标；资源未找到时回退到 exe 自身嵌入图标。"""
    icon_path = find_app_icon_path()
    icon = QIcon(icon_path) if os.path.isfile(icon_path) else QIcon()
    if icon.isNull() and getattr(sys, 'frozen', False):
        icon = QIcon(sys.executable)
    return icon


def set_windows_app_user_model_id():
    """让 Windows 任务栏按本程序单独分组并使用自己的图标，而不是归到 python.exe。"""
    if os.name != "nt":
        return
    try:
        import ctypes
        ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID(
            "Sunline.ResumeDataExtractor.GUI"
        )
    except Exception:
        pass


# ======================================================================
# 核心逻辑（与界面无关，便于测试）
# ======================================================================
def normalize_emp_id(raw):
    """将任意形式的员工号统一规范为 5 位数字字符串（不足前面补0），非数字内容返回 None"""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    # 处理 Excel 数值列被读成浮点数的情况，例如 "1234.0"
    if s.endswith(".0"):
        s = s[:-2]
    if not s.isdigit():
        return None
    return s.zfill(5)


def parse_emp_list_file(file_path):
    """解析上传的人员名单文件（xlsx 或 txt），返回规范化后的员工号集合"""
    ext = os.path.splitext(file_path)[1].lower()
    emp_ids = set()

    if ext == ".xlsx":
        from openpyxl import load_workbook
        # 只读模式逐行流式读取，不必像 pandas 那样整表载入；与原版一致只读第一个工作表
        wb = load_workbook(file_path, read_only=True, data_only=True)
        try:
            for row in wb.worksheets[0].iter_rows(values_only=True):
                for raw_val in row:
                    emp_id = normalize_emp_id(raw_val)
                    if emp_id:
                        emp_ids.add(emp_id)
        finally:
            wb.close()
    elif ext == ".txt":
        with open(file_path, 'r', encoding='utf-8-sig') as f:
            content = f.read()
        # 支持每行一个 或 逗号分隔（中英文逗号）两种格式
        content = content.replace('，', ',').replace('\r\n', '\n').replace('\r', '\n')
        for raw_val in content.replace('\n', ',').split(','):
            emp_id = normalize_emp_id(raw_val)
            if emp_id:
                emp_ids.add(emp_id)
    else:
        raise ValueError("仅支持 .xlsx 或 .txt 格式的人员名单文件")
    return emp_ids


def scan_json_files(folder):
    """列出文件夹下的 .json 文件（不递归）"""
    if not os.path.isdir(folder):
        return []
    with os.scandir(folder) as it:
        return [e.path for e in it if e.is_file() and e.name.lower().endswith(".json")]


def build_summary_text(items, start_key, end_key, name_key, extra_keys=None):
    """
    将工作经历/项目经历列表拼接为一列完整文本，格式如下：
    1. 开始时间-结束时间 公司/项目名 [附加字段1] [附加字段2] ...
    每条记录一行，条目之间用换行符分隔。
    extra_keys: 按顺序排列的附加字段 JSON key 列表（如 ["Position","JobDescription"]）
    """
    extra_keys = extra_keys or []
    lines = []
    for idx, item in enumerate(items, 1):
        if not isinstance(item, dict):
            continue
        start = item.get(start_key, "") or ""
        end = item.get(end_key, "") or ""
        name = item.get(name_key, "") or ""
        period = f"{start}-{end}" if (start or end) else ""
        parts = [p for p in [period, name] if p]
        for key in extra_keys:
            val = item.get(key, "") or ""
            if val:
                parts.append(val)
        lines.append(f"{idx}. " + " ".join(parts))
    return "\n".join(lines)


def flatten_first_value(data):
    """把嵌套 dict 展开成 {键: 值}，等价于对每个键执行原版的递归查找：
    当前层的键优先（即使值为 None）；否则取按顺序遇到的第一个非 None 的子层值。
    每人只展开一次，之后每个字段都是 O(1) 查询。"""
    flat = dict(data)
    for v in data.values():
        if isinstance(v, dict):
            for k, cv in flatten_first_value(v).items():
                if k not in data and cv is not None and flat.get(k) is None:
                    flat[k] = cv
    return flat


def _load_json(path):
    try:
        with open(path, 'r', encoding='utf-8') as f:
            return json.load(f), None
    except Exception as e:
        return None, str(e)


def extract_rows(files, ordered_fields, *, need_work, need_proj, need_edu,
                 need_work_detail, need_proj_detail, need_work_summary, need_proj_summary,
                 work_extra_keys, proj_extra_keys, progress=None):
    """读取并解析所有 JSON，返回 (columns, rows, failed_files)

    单个文件解析失败不影响其他文件，失败信息记录在 failed_files: [(文件名, 错误信息), ...]
    """
    columns = ["人员名称", "员工号"] + list(ordered_fields)

    # 预先确定每一列的取值方式，避免在行循环里反复查表
    specs = []          # (0, field, None) 标量/汇总列；(1, 列表类型, 键) 列表型列
    scalar_cols = []    # (列名, 英文键)
    for field in ordered_fields:
        if field in LIST_FIELDS_MAP:
            list_type, en_key = LIST_FIELDS_MAP[field]
            specs.append((1, list_type, en_key))
        else:
            specs.append((0, field, None))
            if field not in (WORK_SUMMARY_FIELD, PROJ_SUMMARY_FIELD):
                scalar_cols.append((field, KEY_MAPPING.get(field, field)))

    rows = []
    failed_files = []
    total = len(files)
    last_emit = [0.0]

    def report(idx, force=False):
        if progress is None:
            return
        now = time.monotonic()
        if force or now - last_emit[0] >= 0.05:      # 节流：最多 20 次/秒
            last_emit[0] = now
            progress(idx, total)

    def parse_one(filename, raw_content):
        name_from_filename = ""
        parts = filename.split('_')
        if len(parts) >= 2:
            name_from_filename = parts[1]

        for root_key, person_data in raw_content.items():
            if not isinstance(person_data, dict):
                continue

            basic_info = person_data.get("BasicInfo", {})
            add_info = person_data.get("AdditionInfo", {})

            raw_name = name_from_filename if name_from_filename else basic_info.get(
                "Name", add_info.get("Name", root_key))
            raw_emp_no = basic_info.get("EmpNo", add_info.get("EmpNo", ""))

            works = person_data.get("WorkExperience", []) if need_work else []
            projs = person_data.get("ProjectExperience", []) if need_proj else []
            edus = person_data.get("SpecialInfo", {}).get("EducationList", []) if need_edu else []
            seqs = {"WorkExperience": works, "ProjectExperience": projs, "EducationList": edus}

            # 只有勾选了逐条明细字段才需要按条目数展开多行；只启用汇总/自定义合并时仅导出一行
            max_rows = max(1, len(works) if (need_work_detail and isinstance(works, list)) else 0,
                           len(projs) if (need_proj_detail and isinstance(projs, list)) else 0,
                           len(edus) if isinstance(edus, list) else 0)

            scalars = {}
            if scalar_cols:
                flat = flatten_first_value(person_data)
                for field, en_key in scalar_cols:
                    val = flat.get(en_key)
                    scalars[field] = val if val is not None else ""
            if need_work_summary:
                scalars[WORK_SUMMARY_FIELD] = (
                    build_summary_text(works, "StartTime", "EndTime", "CompanyName", work_extra_keys)
                    if isinstance(works, list) and works else "")
            if need_proj_summary:
                scalars[PROJ_SUMMARY_FIELD] = (
                    build_summary_text(projs, "StartTime", "EndTime", "ProjectName", proj_extra_keys)
                    if isinstance(projs, list) and projs else "")

            for i in range(max_rows):
                row = [raw_name if i == 0 else "", raw_emp_no if i == 0 else ""]
                for kind, a, b in specs:
                    if kind == 0:
                        row.append(scalars[a] if i == 0 else "")
                    else:
                        seq = seqs[a]
                        row.append(seq[i].get(b, "") if i < len(seq) else "")
                rows.append(row)

    # 并行读取+解析 JSON（按批提交，限制内存占用），再按原顺序逐个处理
    workers = min(8, (os.cpu_count() or 4) + 4) if total > 8 else 1
    idx = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for start in range(0, total, 64):
            batch = files[start:start + 64]
            loaded = pool.map(_load_json, batch) if workers > 1 else map(_load_json, batch)
            for file_path, (content, err) in zip(batch, loaded):
                idx += 1
                filename = os.path.basename(file_path)
                try:
                    if err is not None:
                        raise ValueError(err)
                    parse_one(filename, content)
                except Exception as e:
                    # 单个文件解析失败：记录下来，不中断整体流程，继续处理下一个文件
                    failed_files.append((filename, str(e)))
                report(idx, force=(idx == total))
    return columns, rows, failed_files


def _cell_value(v):
    """写入 Excel 前的值清洗：列表/字典转文本；清除 openpyxl 不允许的控制字符"""
    if isinstance(v, str):
        return _ILLEGAL_RE.sub("", v) if _ILLEGAL_RE is not None else v
    if isinstance(v, (list, dict, tuple, set)):
        return _cell_value(str(v))
    return v


try:
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE as _ILLEGAL_RE
except Exception:                      # openpyxl 版本差异：缺失时不做清洗
    _ILLEGAL_RE = None


def write_xlsx(save_path, columns, rows, field_to_category):
    from openpyxl import Workbook
    from openpyxl.styles import PatternFill, Font, Alignment

    wb = Workbook()
    ws = wb.active
    ws.title = "Sheet1"
    ws.append(columns)
    for r in rows:
        ws.append([_cell_value(v) for v in r])

    white_bold_font = Font(color="FFFFFF", bold=True)
    default_alignment = Alignment(horizontal="left", vertical="center", wrap_text=False)
    summary_alignment = Alignment(horizontal="left", vertical="center", wrap_text=True)

    body_alignments = []
    fills = {}
    for col_idx, col_name in enumerate(columns, 1):
        category = field_to_category.get(col_name, "主键")
        hex_color = CATEGORY_COLORS.get(category, "000000")
        fill = fills.get(hex_color)
        if fill is None:
            fill = fills[hex_color] = PatternFill(start_color=hex_color, end_color=hex_color, fill_type="solid")
        header_cell = ws.cell(row=1, column=col_idx)
        header_cell.fill = fill
        header_cell.font = white_bold_font
        header_cell.alignment = default_alignment

        is_summary_col = col_name in (WORK_SUMMARY_FIELD, PROJ_SUMMARY_FIELD)
        if is_summary_col:
            ws.column_dimensions[header_cell.column_letter].width = 60
        body_alignments.append(summary_alignment if is_summary_col else default_alignment)

    # 数据区样式：整表只遍历一次
    for row in ws.iter_rows(min_row=2, max_col=len(columns)):
        for cell, align in zip(row, body_alignments):
            cell.alignment = align
    wb.save(save_path)


def write_csv(save_path, columns, rows):
    import csv
    # utf-8-sig 带 BOM，避免用 Excel 直接打开 csv 时中文乱码
    with open(save_path, 'w', encoding='utf-8-sig', newline='') as f:
        w = csv.writer(f, lineterminator=os.linesep)
        w.writerow(columns)
        w.writerows(rows)


def run_export(base_dir, files, ordered_fields, field_to_category, export_format, progress=None, **flags):
    """完整导出流程。返回 ("empty", failed_files) 或 ("done", save_path, failed_files)；写文件出错时抛异常"""
    columns, rows, failed_files = extract_rows(files, ordered_fields, progress=progress, **flags)
    if not rows:
        return ("empty", failed_files)

    save_dir = os.path.join(base_dir, "数据下载")
    os.makedirs(save_dir, exist_ok=True)
    timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
    if export_format == "csv":
        save_path = os.path.join(save_dir, f"已下载_{timestamp}.csv")
        write_csv(save_path, columns, rows)
    else:
        save_path = os.path.join(save_dir, f"已下载_{timestamp}.xlsx")
        write_xlsx(save_path, columns, rows, field_to_category)
    return ("done", save_path, failed_files)


# ======================================================================
# 界面辅助
# ======================================================================
def _box(parent, icon, title, text):
    box = QMessageBox(icon, title, text, QMessageBox.Ok, parent)
    box.button(QMessageBox.Ok).setText("确定")
    return box


def info(parent, title, text):
    _box(parent, QMessageBox.Information, title, text).exec_()


def warn(parent, title, text):
    _box(parent, QMessageBox.Warning, title, text).exec_()


def error(parent, title, text):
    _box(parent, QMessageBox.Critical, title, text).exec_()


class ClickLabel(QLabel):
    clicked = pyqtSignal()

    def mousePressEvent(self, event):
        if event.button() == Qt.LeftButton:
            self.clicked.emit()
        super().mousePressEvent(event)


FALLBACK_QSS = """
* { font-family: "Microsoft YaHei UI", "Microsoft YaHei", "PingFang SC", "Noto Sans CJK SC", sans-serif;
    font-size: 10pt; color: #1B2A41; }
QMainWindow, QDialog { background: #EEF4FF; }
QGroupBox { background: white; border: 1px solid #C7DAF7; border-radius: 8px;
            margin-top: 20px; padding: 10px 10px 8px 10px; font-weight: bold; }
QGroupBox::title { subcontrol-origin: margin; subcontrol-position: top left; left: 6px;
                   padding: 0 4px; color: #1D4ED8; }
QGroupBox QGroupBox { background: #F6FAFF; }
QPushButton { background: white; border: 1px solid #9DBBF0; border-radius: 6px; padding: 5px 16px;
              color: #1E3A8A; min-height: 20px; }
QPushButton:hover { background: #E3EEFF; border-color: #2563EB; }
QPushButton:pressed { background: #CFE0FF; }
QPushButton:disabled { color: #9AA8BF; background: #EEF3FB; border-color: #D5E1F5; }
QPushButton[accent="true"] { background: #2563EB; border: 1px solid #2563EB; color: white; font-weight: bold; }
QPushButton[accent="true"]:hover { background: #3B82F6; border-color: #3B82F6; }
QPushButton[accent="true"]:pressed { background: #1D4ED8; }
QPushButton[accent="true"]:disabled { background: #A9C4F2; border-color: #A9C4F2; color: white; }
QPlainTextEdit { background: white; border: 1px solid #B9CFF2; border-radius: 6px; padding: 4px 8px; }
QCheckBox, QRadioButton { spacing: 8px; background: transparent; }
QLabel { background: transparent; }
QLabel#hint { color: #5B6B84; }
QLabel#status { color: #1D4ED8; font-weight: bold; }
QProgressBar { background: #DCE8FB; border: none; border-radius: 6px; min-height: 12px; max-height: 12px; }
QProgressBar::chunk { border-radius: 6px; background: #2563EB; }
QScrollBar:vertical { background: transparent; width: 10px; margin: 2px; }
QScrollBar::handle:vertical { background: #A9C4F2; border-radius: 4px; min-height: 30px; }
QScrollBar::handle:vertical:hover { background: #2563EB; }
QScrollBar::add-line, QScrollBar::sub-line { width: 0; height: 0; }
"""

CHECKBOX_QSS = """
QCheckBox, QRadioButton { spacing: 8px; background: transparent; color: #1B2A41; }
QCheckBox { padding: 2px; }
QCheckBox::indicator {
    width: 18px; height: 18px;
    border: 2px solid #7B9CDB; border-radius: 4px; background-color: #FFFFFF;
}
QCheckBox::indicator:hover { border-color: #2563EB; background-color: #EFF6FF; }
QCheckBox::indicator:checked {
    border: 2px solid #2563EB; border-radius: 4px;
    background-color: #2563EB; image: url(@CHECK@);
}
QCheckBox::indicator:checked:hover { border-color: #1D4ED8; background-color: #1D4ED8; }
QCheckBox::indicator:disabled { background-color: #E7EEF9; border-color: #C3D3EC; }
QRadioButton { padding: 2px; }
QRadioButton::indicator {
    width: 18px; height: 18px;
    border: 2px solid #7B9CDB; border-radius: 10px; background-color: #FFFFFF;
}
QRadioButton::indicator:hover { border-color: #2563EB; background-color: #EFF6FF; }
QRadioButton::indicator:checked {
    border: 2px solid #2563EB; background-color: #FFFFFF;
    background: qradialgradient(cx:0.5, cy:0.5, radius:0.5, fx:0.5, fy:0.5,
                                stop:0 #2563EB, stop:0.52 #2563EB,
                                stop:0.62 #FFFFFF, stop:1 #FFFFFF);
}
QRadioButton::indicator:disabled { background-color: #E7EEF9; border-color: #C3D3EC; }
"""


def make_check_icon():
    """生成白勾透明 PNG，配合 QSS 让选中复选框呈现“蓝底白勾”。"""
    icon_dir = os.path.join(tempfile.gettempdir(), "resume_data_tool_icons")
    os.makedirs(icon_dir, exist_ok=True)
    path = os.path.join(icon_dir, "check_white.png")
    pixmap = QPixmap(16, 18)
    pixmap.fill(Qt.transparent)
    painter = QPainter(pixmap)
    try:
        painter.setRenderHint(QPainter.Antialiasing)
        pen = QPen(QColor("#FFFFFF"), 2.6)
        pen.setCapStyle(Qt.RoundCap)
        pen.setJoinStyle(Qt.RoundJoin)
        painter.setPen(pen)
        painter.drawPolyline(QPolygonF([
            QPointF(2.8, 9.2), QPointF(6.4, 12.8), QPointF(13.2, 4.8),
        ]))
    finally:
        painter.end()
    pixmap.save(path, "PNG")
    return path.replace("\\", "/")


def apply_theme(app):
    """应用主题 + 高对比度复选框/单选框指示器（蓝色选中底 + 白勾）。"""
    base_applied = False
    try:
        from resume_gui_qt import apply_blue_theme
        apply_blue_theme(app)
        base_applied = True
    except Exception:
        pass
    if not base_applied:
        app.setStyle("Fusion")
        pal = QPalette()
        pal.setColor(QPalette.Window, QColor("#EEF4FF"))
        pal.setColor(QPalette.Highlight, QColor("#2563EB"))
        pal.setColor(QPalette.HighlightedText, QColor("#FFFFFF"))
        app.setPalette(pal)
        app.setFont(QFont("Microsoft YaHei UI", 10))
        app.setStyleSheet(FALLBACK_QSS)
    try:
        check_path = make_check_icon()
        indicator_qss = CHECKBOX_QSS.replace("@CHECK@", check_path)
    except Exception:
        indicator_qss = CHECKBOX_QSS.replace(" image:url(@CHECK@);", "")
    app.setStyleSheet(app.styleSheet() + "\n" + indicator_qss)


# ======================================================================
# 主窗口
# ======================================================================
class JsonExtractorApp(QMainWindow):
    sig_progress = pyqtSignal(int, int)
    sig_finished = pyqtSignal(object, list)       # 导出结果元组, 未匹配员工号

    def __init__(self):
        super().__init__()
        self.setWindowTitle("简历 JSON 数据提取工具")
        self._app_icon = create_app_icon()
        if not self._app_icon.isNull():
            self.setWindowIcon(self._app_icon)
        self.resize(980, 820)
        self.setMinimumSize(860, 620)

        self.base_dir = BASE_DIR
        self.current_folder = os.path.join(self.base_dir, "output", "modify_json")
        self.json_files = []

        # 控件引用
        self.cat_checks = {}        # category -> QCheckBox
        self.item_checks = {}       # category -> {item: QCheckBox}
        self.merge_mode = {}        # category -> QCheckBox（启用自定义合并列）
        self.merge_custom = {}      # category -> {json_key: QCheckBox}

        # 人员名单筛选相关状态
        self.emp_list_file_path = None
        self.confirmed_emp_ids = set()       # 当前生效的员工号集合（上传后立即生效）
        self.emp_list_confirmed = False

        # 彩蛋：连续点击 "JSON数量" 标签
        self.egg_click_count = 0
        self.egg_last_click_time = 0.0

        # 记住上次选择：配置文件路径（格式与原版相同）
        self.settings_path = os.path.join(self.base_dir, "app_settings.json")

        self.last_export_dir = None
        self.export_thread = None

        self.init_ui()
        self.sig_progress.connect(self._on_progress)
        self.sig_finished.connect(self._on_finished)
        self._load_settings()
        self.update_folder(self.current_folder)

    # ------------------------------------------------------------------
    # 界面
    # ------------------------------------------------------------------
    @staticmethod
    def _btn(text, slot, accent=False, min_width=None):
        b = QPushButton(text)
        if accent:
            b.setProperty("accent", True)
        if min_width:
            b.setMinimumWidth(min_width)
        b.setCursor(Qt.PointingHandCursor)
        b.clicked.connect(lambda checked=False: slot())
        return b

    def init_ui(self):
        central = QWidget()
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.setContentsMargins(18, 10, 18, 12)
        root.setSpacing(0)

        # --- 目录选择与状态 ---
        g1 = QGroupBox("目录选择与状态")
        h1 = QHBoxLayout(g1)
        self.path_label = QLabel("当前路径: 未选择")
        self.path_label.setWordWrap(True)
        self.path_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        self.count_label = ClickLabel("JSON数量: 0")
        self.count_label.setStyleSheet("color: #1D4ED8; font-weight: bold;")
        self.count_label.setCursor(Qt.PointingHandCursor)
        self.count_label.clicked.connect(self.on_count_label_click)
        h1.addWidget(self.path_label, 1)
        h1.addSpacing(16)
        h1.addWidget(self.count_label)
        h1.addSpacing(16)
        h1.addWidget(self._btn("选择文件夹", self.select_folder, accent=True, min_width=100))
        root.addWidget(g1)

        # --- 人员名单筛选 ---
        g2 = QGroupBox("人员名单筛选（可选，支持 xlsx/txt，上传后自动识别员工号；不上传则默认导出全部人员）")
        v2 = QVBoxLayout(g2)
        r2 = QHBoxLayout()
        r2.addWidget(self._btn("上传人员名单", self.upload_emp_list))
        r2.addWidget(self._btn("取消选择", self.cancel_emp_list))
        self.emp_file_label = QLabel("未上传文件")
        self.emp_file_label.setObjectName("hint")
        r2.addSpacing(8)
        r2.addWidget(self.emp_file_label, 1)
        v2.addLayout(r2)
        self.emp_status_label = QLabel("")
        self.emp_status_label.setObjectName("status")
        v2.addWidget(self.emp_status_label)
        root.addWidget(g2)

        # --- 数据字段筛选（可滚动）---
        g3 = QGroupBox("数据字段筛选 (按分类顺序导出，人员名称和员工号默认居首)")
        v3 = QVBoxLayout(g3)
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.NoFrame)
        scroll.setStyleSheet("QScrollArea, #fieldsPanel { background: transparent; border: none; }")
        panel = QWidget()
        panel.setObjectName("fieldsPanel")
        pv = QVBoxLayout(panel)
        pv.setContentsMargins(6, 0, 6, 0)

        for category, items in STRUCTURE.items():
            cat_cb = QCheckBox(category)
            cat_cb.setStyleSheet("font-weight: bold;")
            cat_cb.clicked.connect(lambda checked, c=category: self.on_category_toggle(c))
            self.cat_checks[category] = cat_cb
            pv.addWidget(cat_cb)

            grid = QGridLayout()
            grid.setContentsMargins(28, 0, 0, 0)
            grid.setHorizontalSpacing(18)
            self.item_checks[category] = {}
            for n, item in enumerate(items):
                cb = QCheckBox(item)
                cb.clicked.connect(lambda checked, c=category: self.on_item_toggle(c))
                self.item_checks[category][item] = cb
                grid.addWidget(cb, n // 5, n % 5)       # 每行 5 列
            grid.setColumnStretch(5, 1)
            pv.addLayout(grid)

            if category in ("工作经历", "项目经历"):
                pv.addWidget(self._build_merge_section(category))
            pv.addSpacing(8)
        pv.addStretch(1)
        scroll.setWidget(panel)
        v3.addWidget(scroll)
        root.addWidget(g3, 1)

        # --- 导出格式 / 操作 / 进度 ---
        fmt = QHBoxLayout()
        fmt.setContentsMargins(0, 10, 0, 0)
        fmt.addStretch(1)
        fmt.addWidget(QLabel("导出格式："))
        self.radio_xlsx = QRadioButton("Excel (.xlsx)")
        self.radio_xlsx.setChecked(True)
        self.radio_csv = QRadioButton("CSV (.csv)")
        fmt.addWidget(self.radio_xlsx)
        fmt.addSpacing(12)
        fmt.addWidget(self.radio_csv)
        fmt.addStretch(1)
        root.addLayout(fmt)

        act = QHBoxLayout()
        act.setContentsMargins(0, 8, 0, 0)
        act.addStretch(1)
        self.btn_save = self._btn("保存提取数据", self.save_data, accent=True, min_width=180)
        self.btn_save.setMinimumHeight(36)
        self.btn_open_folder = self._btn("打开文件夹", self.open_export_folder, min_width=110)
        self.btn_open_folder.setMinimumHeight(36)
        self.btn_open_folder.setEnabled(False)
        act.addWidget(self.btn_save)
        act.addSpacing(10)
        act.addWidget(self.btn_open_folder)
        act.addStretch(1)
        root.addLayout(act)

        self.progress_bar = QProgressBar()
        self.progress_bar.setTextVisible(False)
        self.progress_bar.setRange(0, 1)
        self.progress_bar.setValue(0)
        pb = QHBoxLayout()
        pb.setContentsMargins(40, 10, 40, 0)
        pb.addWidget(self.progress_bar)
        root.addLayout(pb)
        self.progress_label = QLabel("")
        self.progress_label.setObjectName("hint")
        self.progress_label.setAlignment(Qt.AlignCenter)
        root.addWidget(self.progress_label)

    def _build_merge_section(self, category):
        """在工作经历/项目经历下方构建"汇总 / 自定义合并"设置区块"""
        is_work = category == "工作经历"
        default_desc = (
            "默认包含：开始时间、结束时间、公司名称（自动包含，无需勾选）" if is_work
            else "默认包含：开始时间、结束时间、项目名称（自动包含，无需勾选）")

        box = QGroupBox(f"{category}合并列（导出为单独一列）")
        v = QVBoxLayout(box)
        v.setContentsMargins(10, 8, 10, 6)
        v.setSpacing(3)

        mode_cb = QCheckBox("启用自定义合并列")
        mode_cb.clicked.connect(lambda checked, c=category: self.on_merge_mode_change(c))
        self.merge_mode[category] = mode_cb
        v.addWidget(mode_cb)

        desc = QLabel(default_desc)
        desc.setObjectName("hint")
        v.addWidget(desc)

        row = QHBoxLayout()
        row.addWidget(QLabel("补充列："))
        self.merge_custom[category] = {}
        for label, json_key in MERGE_CUSTOM_OPTIONS[category]:
            cb = QCheckBox(label)
            self.merge_custom[category][json_key] = cb
            row.addWidget(cb)
        row.addStretch(1)
        v.addLayout(row)

        self.on_merge_mode_change(category)    # 初始化补充列的启用/禁用状态
        # 与原版缩进一致
        wrapper = QWidget()
        wl = QHBoxLayout(wrapper)
        wl.setContentsMargins(28, 0, 0, 0)
        wl.addWidget(box)
        return wrapper

    # ------------------------------------------------------------------
    # 勾选联动
    # ------------------------------------------------------------------
    def on_category_toggle(self, category):
        state = self.cat_checks[category].isChecked()
        for cb in self.item_checks[category].values():
            cb.setChecked(state)

    def on_item_toggle(self, category):
        self.cat_checks[category].setChecked(all(cb.isChecked() for cb in self.item_checks[category].values()))

    def on_merge_mode_change(self, category):
        """启用自定义合并列时，激活补充列勾选框；未启用时禁用"""
        enabled = self.merge_mode[category].isChecked()
        for cb in self.merge_custom[category].values():
            cb.setEnabled(enabled)

    # ------------------------------------------------------------------
    # 目录 / 名单
    # ------------------------------------------------------------------
    def select_folder(self):
        folder = QFileDialog.getExistingDirectory(self, "选择包含 JSON 的文件夹", self.current_folder)
        if folder:
            self.update_folder(os.path.normpath(folder))

    def update_folder(self, folder_path):
        self.current_folder = folder_path
        self.path_label.setText(f"当前路径: {self.current_folder}")
        self.json_files = scan_json_files(self.current_folder)
        self.count_label.setText(f"JSON数量: {len(self.json_files)}")

    def upload_emp_list(self):
        file_path, _ = QFileDialog.getOpenFileName(
            self, "选择人员名单文件", "",
            "支持的名单文件 (*.xlsx *.txt);;Excel 文件 (*.xlsx);;文本文件 (*.txt)")
        if not file_path:
            return
        try:
            emp_ids = parse_emp_list_file(file_path)
        except Exception as e:
            error(self, "解析失败", f"读取人员名单文件时发生错误:\n{e}")
            return
        if not emp_ids:
            warn(self, "未识别到员工号", "未能从该文件中解析出任何有效的员工号，请检查文件内容。")
            return

        self.emp_list_file_path = file_path
        # 上传成功后自动识别并直接生效，无需再点击"确定"按钮
        self.confirmed_emp_ids = emp_ids
        self.emp_list_confirmed = True
        self.emp_file_label.setText(os.path.basename(file_path))
        self.emp_file_label.setStyleSheet("color: #2563EB; font-weight: bold;")
        self.emp_status_label.setText(f"已选择 {len(self.confirmed_emp_ids)} 位员工")

    def cancel_emp_list(self):
        self.emp_list_file_path = None
        self.confirmed_emp_ids = set()
        self.emp_list_confirmed = False
        self.emp_file_label.setText("未上传文件")
        self.emp_file_label.setStyleSheet("")
        self.emp_status_label.setText("已清除所选名单")

    # ------------------------------------------------------------------
    # 设置的保存 / 恢复（app_settings.json 格式与原版一致）
    # ------------------------------------------------------------------
    def _load_settings(self):
        """启动时恢复上次的文件夹路径、字段勾选、合并列设置、导出格式"""
        if not os.path.exists(self.settings_path):
            return
        try:
            with open(self.settings_path, 'r', encoding='utf-8') as f:
                settings = json.load(f)
        except Exception:
            return  # 配置文件损坏或无法读取，忽略，使用默认值

        folder = settings.get("folder")
        if folder and os.path.exists(folder):
            self.current_folder = folder

        fmt = settings.get("export_format")
        if fmt == "csv":
            self.radio_csv.setChecked(True)
        elif fmt == "xlsx":
            self.radio_xlsx.setChecked(True)

        for category, items in settings.get("fields", {}).items():
            if category not in self.item_checks:
                continue
            for item, checked in items.items():
                cb = self.item_checks[category].get(item)
                if cb is not None:
                    cb.setChecked(bool(checked))
            self.on_item_toggle(category)        # 同步分类总开关的勾选状态

        for category, checked in settings.get("merge_mode", {}).items():
            if category in self.merge_mode:
                self.merge_mode[category].setChecked(bool(checked))
                self.on_merge_mode_change(category)

        for category, keys in settings.get("merge_custom", {}).items():
            if category in self.merge_custom:
                for json_key, checked in keys.items():
                    if json_key in self.merge_custom[category]:
                        self.merge_custom[category][json_key].setChecked(bool(checked))

    def _save_settings(self):
        settings = {
            "folder": self.current_folder,
            "export_format": self._export_format(),
            "fields": {c: {i: cb.isChecked() for i, cb in d.items()} for c, d in self.item_checks.items()},
            "merge_mode": {c: cb.isChecked() for c, cb in self.merge_mode.items()},
            "merge_custom": {c: {k: cb.isChecked() for k, cb in d.items()} for c, d in self.merge_custom.items()},
        }
        try:
            with open(self.settings_path, 'w', encoding='utf-8') as f:
                json.dump(settings, f, ensure_ascii=False, indent=2)
        except Exception:
            pass  # 保存失败静默忽略，不影响关闭流程

    def closeEvent(self, event):
        self._save_settings()
        super().closeEvent(event)

    def _export_format(self):
        return "csv" if self.radio_csv.isChecked() else "xlsx"

    # ------------------------------------------------------------------
    # 彩蛋
    # ------------------------------------------------------------------
    def on_count_label_click(self):
        """彩蛋：连续点击「JSON数量」标签 5 次，弹出信息展示页面。
        若两次点击间隔超过 1.5 秒，视为重新计数（避免误触发）。"""
        now = time.time()
        if now - self.egg_last_click_time > 1.5:
            self.egg_click_count = 0
        self.egg_click_count += 1
        self.egg_last_click_time = now
        if self.egg_click_count >= 5:
            self.egg_click_count = 0
            self.show_easter_egg()

    def show_easter_egg(self):
        dlg = QDialog(self)
        dlg.setWindowTitle("关于本工具")
        dlg.resize(580, 500)
        lay = QVBoxLayout(dlg)
        text = QPlainTextEdit()
        text.setReadOnly(True)
        text.setPlainText(EASTER_EGG_TEXT)
        lay.addWidget(text)
        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(self._btn("关闭", dlg.close, min_width=80))
        row.addStretch(1)
        lay.addLayout(row)
        dlg.exec_()

    # ------------------------------------------------------------------
    # 导出
    # ------------------------------------------------------------------
    def get_selected_fields(self):
        return [item for items in self.item_checks.values() for item, cb in items.items() if cb.isChecked()]

    def open_export_folder(self):
        if not self.last_export_dir or not os.path.exists(self.last_export_dir):
            info(self, "提示", "还没有可打开的导出文件夹，请先完成一次导出。")
            return
        if not QDesktopServices.openUrl(QUrl.fromLocalFile(self.last_export_dir)):
            error(self, "打开失败", f"无法打开文件夹:\n{self.last_export_dir}")

    def save_data(self):
        if not self.json_files:
            warn(self, "无数据", "当前目录下没有 JSON 文件可供处理。")
            return

        fields_to_extract = set(self.get_selected_fields())
        need_work_summary = self.merge_mode["工作经历"].isChecked()
        need_proj_summary = self.merge_mode["项目经历"].isChecked()

        if not fields_to_extract and not need_work_summary and not need_proj_summary:
            warn(self, "未选择数据", "请至少选择一个需要提取的数据字段。")
            return

        ordered_fields = []
        # 构建字段到分类的反向映射字典，用于后续渲染表头颜色
        field_to_category = {"人员名称": "主键", "员工号": "主键"}
        for category, items in STRUCTURE.items():
            for item in items:
                field_to_category[item] = category
                if item in fields_to_extract:
                    ordered_fields.append(item)

        # 逐条明细字段：勾选了具体字段才需要按条目数展开多行
        need_work_detail = any(f.startswith("工作_") for f in ordered_fields)
        need_proj_detail = any(f.startswith("项目_") for f in ordered_fields)
        need_edu = any(f.startswith("教育_") for f in ordered_fields)
        # 汇总/自定义合并列由专门的开关控制，与逐条明细字段是否勾选无关
        need_work = need_work_detail or need_work_summary
        need_proj = need_proj_detail or need_proj_summary

        if need_work_summary:
            ordered_fields.append(WORK_SUMMARY_FIELD)
            field_to_category[WORK_SUMMARY_FIELD] = "工作经历"
        if need_proj_summary:
            ordered_fields.append(PROJ_SUMMARY_FIELD)
            field_to_category[PROJ_SUMMARY_FIELD] = "项目经历"

        work_extra_keys = [k for _, k in MERGE_CUSTOM_OPTIONS["工作经历"]
                           if self.merge_custom["工作经历"][k].isChecked()] if need_work_summary else []
        proj_extra_keys = [k for _, k in MERGE_CUSTOM_OPTIONS["项目经历"]
                           if self.merge_custom["项目经历"][k].isChecked()] if need_proj_summary else []

        # 根据人员名单筛选待处理的 json 文件：未上传名单时，默认处理全部文件
        files_to_process = self.json_files
        unmatched_emp_ids = []
        if self.emp_list_confirmed and self.confirmed_emp_ids:
            filtered_files = []
            matched_emp_ids = set()
            for fp in self.json_files:
                norm_emp_id = normalize_emp_id(os.path.basename(fp).split('_')[0])
                if norm_emp_id in self.confirmed_emp_ids:
                    filtered_files.append(fp)
                    matched_emp_ids.add(norm_emp_id)
            files_to_process = filtered_files
            # 名单中没有对应上 json 文件的员工号，记录下来，不中断流程
            unmatched_emp_ids = sorted(self.confirmed_emp_ids - matched_emp_ids)

        export_format = self._export_format()

        # 进入后台线程处理前，先锁定按钮、重置进度条
        self.btn_save.setEnabled(False)
        self.btn_open_folder.setEnabled(False)
        total = len(files_to_process)
        self.progress_bar.setRange(0, max(total, 1))
        self.progress_bar.setValue(0)
        self.progress_label.setText(f"正在处理... 0/{total}")

        flags = dict(need_work=need_work, need_proj=need_proj, need_edu=need_edu,
                     need_work_detail=need_work_detail, need_proj_detail=need_proj_detail,
                     need_work_summary=need_work_summary, need_proj_summary=need_proj_summary,
                     work_extra_keys=work_extra_keys, proj_extra_keys=proj_extra_keys)
        self.export_thread = threading.Thread(
            target=self._export_worker,
            args=(files_to_process, ordered_fields, field_to_category, export_format, unmatched_emp_ids, flags),
            daemon=True)
        self.export_thread.start()

    def _emit(self, signal, *args):
        try:
            signal.emit(*args)
        except RuntimeError:       # 窗口已关闭
            pass

    def _export_worker(self, files, ordered_fields, field_to_category, export_format, unmatched, flags):
        """后台线程：仅通过信号与界面线程通信"""
        try:
            result = run_export(self.base_dir, files, ordered_fields, field_to_category, export_format,
                                progress=lambda done, total: self._emit(self.sig_progress, done, total),
                                **flags)
        except Exception as e:
            result = ("error", str(e))
        self._emit(self.sig_finished, result, unmatched)

    # ------------------------------------------------------------------
    # 结果回到界面线程
    # ------------------------------------------------------------------
    def _on_progress(self, done, total):
        self.progress_bar.setValue(done)
        self.progress_label.setText(f"正在处理... {done}/{total}")

    def _on_finished(self, result, unmatched_emp_ids):
        kind = result[0]
        self.btn_save.setEnabled(True)
        if kind == "empty":
            warn(self, "提示", "未能成功提取到任何有效数据。")
            self._show_unmatched_emp_warning(unmatched_emp_ids)
            self._show_failed_files_warning(result[1])
        elif kind == "done":
            _, save_path, failed_files = result
            self.last_export_dir = os.path.dirname(save_path)
            self.btn_open_folder.setEnabled(True)
            self.progress_label.setText(f"导出完成：{os.path.basename(save_path)}")
            info(self, "保存成功", f"数据已成功保存至:\n{save_path}")
            self._show_unmatched_emp_warning(unmatched_emp_ids)
            self._show_failed_files_warning(failed_files)
        else:
            error(self, "保存失败", f"导出时发生错误:\n{result[1]}")

    def _show_failed_files_warning(self, failed_files):
        """若有 json 文件解析失败（不影响其他文件的处理），弹窗提示清单"""
        if not failed_files:
            return
        n = len(failed_files)
        detail = "\n".join(f"{name}：{err}" for name, err in failed_files[:20])
        if n > 20:
            detail += f"\n...（其余 {n - 20} 个省略）"
        warn(self, "存在解析失败的文件",
             f"本次共有{n}个 JSON 文件解析失败，已跳过并继续处理其余文件，以下为清单:\n{detail}\n请检查文件格式是否正确。")

    def _show_unmatched_emp_warning(self, unmatched_emp_ids):
        """若已确认的人员名单中存在未能匹配到任何 json 文件的员工号，弹窗提示清单"""
        if not unmatched_emp_ids:
            return
        warn(self, "存在未匹配员工",
             f"本次共有{len(unmatched_emp_ids)}名员工没有匹配到，以下为清单:\n"
             f"{','.join(unmatched_emp_ids)}\n请检查员工编号或重新生成简历json重新尝试")


def _run_packaging_smoke(marker_path):
    """打包后的离屏自检：用临时合成 JSON 真正走一遍 xlsx/csv 导出，不读真实数据。

    通过环境变量 RESUME_DATA_TOOL_SMOKE_FILE 触发（无需控制台，适合 windowed exe）。
    成功/失败写入 marker 文件，失败时进程非零退出。
    """
    import tempfile
    ok = False
    message = ""
    try:
        with tempfile.TemporaryDirectory() as tmp:
            modify_dir = os.path.join(tmp, "output", "modify_json")
            os.makedirs(modify_dir, exist_ok=True)
            sample = {"测试甲": {
                "BasicInfo": {"EmpNo": "07003", "Name": "测试甲", "WorkYears": "3", "HighestEducation": "本科"},
                "AdditionInfo": {"Name": "测试甲", "EmpNo": "07003"},
                "WorkExperience": [{"StartTime": "2020/01", "EndTime": "2021/01",
                                    "CompanyName": "测试公司", "Position": "开发", "JobDescription": "测试职责"}],
                "ProjectExperience": [], "SpecialInfo": {"EducationList": []},
            }}
            sample_path = os.path.join(modify_dir, "07003_测试甲_人员简历.json")
            with open(sample_path, "w", encoding="utf-8") as f:
                json.dump(sample, f, ensure_ascii=False)
            ordered_fields = ["最高学历", "工作_公司", "工作_职位"]
            flags = dict(need_work=True, need_proj=False, need_edu=False,
                         need_work_detail=True, need_proj_detail=False,
                         need_work_summary=False, need_proj_summary=False,
                         work_extra_keys=[], proj_extra_keys=[])
            sizes = {}
            for fmt in ("xlsx", "csv"):
                result = run_export(tmp, [sample_path], ordered_fields, {}, fmt, **flags)
                if result[0] != "done" or not os.path.isfile(result[1]) or os.path.getsize(result[1]) <= 0:
                    raise RuntimeError(f"{fmt} 导出未产出有效文件: {result}")
                sizes[fmt] = os.path.getsize(result[1])
            ok = True
            message = f"RESUME_DATA_GUI_SMOKE_OK xlsx={sizes['xlsx']} csv={sizes['csv']}"
    except Exception as exc:
        message = f"RESUME_DATA_GUI_SMOKE_FAIL {type(exc).__name__}: {exc}"
    try:
        with open(marker_path, "w", encoding="utf-8") as f:
            f.write(message)
    except Exception:
        pass
    return ok


def main():
    set_windows_app_user_model_id()
    if hasattr(Qt, "AA_EnableHighDpiScaling"):
        QApplication.setAttribute(Qt.AA_EnableHighDpiScaling, True)
    app = QApplication.instance() or QApplication(sys.argv)
    app_icon = create_app_icon()
    if not app_icon.isNull():
        app.setWindowIcon(app_icon)
    apply_theme(app)
    win = JsonExtractorApp()
    smoke_marker = os.environ.get("RESUME_DATA_TOOL_SMOKE_FILE")
    if smoke_marker:
        ok = _run_packaging_smoke(smoke_marker)
        icon_ok = (not win.windowIcon().isNull()) and (not app.windowIcon().isNull())
        style_text = app.styleSheet()
        indicator_ok = ("QCheckBox::indicator:checked" in style_text
                        and "border: 2px solid #2563EB" in style_text
                        and "image: url(" in style_text)
        try:
            with open(smoke_marker, "a", encoding="utf-8") as marker_file:
                marker_file.write(f" icon={int(icon_ok)} indicator={int(indicator_ok)}")
        except Exception:
            pass
        ok = bool(ok and icon_ok and indicator_ok)
        win.show()
        app.processEvents()
        QTimer.singleShot(150, app.quit)
        code = app.exec_()
        return code if ok else 1
    win.show()
    return app.exec_()


if __name__ == "__main__":
    sys.exit(main())
