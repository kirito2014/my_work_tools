"""小范围、无业务状态的可靠性工具。

这个模块刻意不依赖 PyQt 或 Word/Excel，便于单元测试，也便于 GUI 与命令行
脚本共用同一套工号规范化和原子写盘逻辑。
"""
from __future__ import annotations

import json
import os
import re
import tempfile
import zipfile
from typing import Any, Iterable, List


def normalize_emp_no(value: Any, width: int = 5) -> str:
    """把员工编号规范成稳定的字符串。

    仅处理“纯数字 / 数字.000”形态：pandas 读数字单元格后常见的 ``7003.0``
    会被还原为 ``7003``，再左补零到 ``07003``。字母编号原样保留（去首尾空白），
    空值或 NaN 返回空字符串，由调用方显式报告缺失。
    """
    if value is None:
        return ""
    if isinstance(value, float) and value != value:  # NaN
        return ""
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none"}:
        return ""
    # 浮点工号：只接受整数部分后面全为 0 的形态，避免把 7003.5 静默截断。
    match = re.fullmatch(r"(\d+)\.0+", text)
    if match:
        text = match.group(1)
    if text.isdigit():
        return text.zfill(width)
    return text


def normalize_emp_nos(values: Iterable[Any], width: int = 5) -> List[str]:
    """规范化并去重，保留首次出现顺序；忽略空值。"""
    result: List[str] = []
    seen = set()
    for value in values or []:
        number = normalize_emp_no(value, width=width)
        if number and number not in seen:
            result.append(number)
            seen.add(number)
    return result


def parse_employee_text(content: str, width: int = 5) -> List[str]:
    """从 TXT/CSV 文本解析工号，保留 ``ALL`` 全量标记。

    与旧实现不同，不再把整段文本里的任意数字串都当工号：只接受由空白、逗号、
    分号或换行分隔的纯工号 token，且纯数字位数不能超过 ``width``。这样日期、
    电话号码、含数字姓名不会误导入。CSV 的姓名等非工号列会被忽略。
    """
    if not content:
        return []
    stripped = content.lstrip("\ufeff").strip()
    if stripped.upper() == "ALL":
        return ["ALL"]
    result: List[str] = []
    seen = set()
    for token in re.split(r"[\s,，;；]+", stripped):
        token = token.strip().strip('"\'')
        if not token:
            continue
        if token.upper() == "ALL":
            # ALL 只能作为独立整体选择，不和其他工号混在一起。
            return ["ALL"]
        number = normalize_emp_no(token, width=width)
        # 只接收规范后的纯数字；位数超过 width 的日期/手机号不当作工号。
        if number.isdigit() and len(number) <= width:
            if number not in seen:
                result.append(number)
                seen.add(number)
    return result


def atomic_write_text(path: str, text: str, encoding: str = "utf-8") -> None:
    """同目录临时文件写入并 ``os.replace``，失败时保留原文件。"""
    absolute = os.path.abspath(path)
    directory = os.path.dirname(absolute)
    os.makedirs(directory, exist_ok=True)
    fd, temp_path = tempfile.mkstemp(
        prefix=f".{os.path.basename(absolute)}.", suffix=".tmp", dir=directory
    )
    try:
        with os.fdopen(fd, "w", encoding=encoding, newline="\n") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_path, absolute)
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
        except OSError:
            pass
        raise


def atomic_write_json(path: str, data: Any, indent: int = 4) -> None:
    """序列化成功后才替换目标 JSON；序列化失败不会截断旧文件。"""
    payload = json.dumps(data, ensure_ascii=False, indent=indent)
    atomic_write_text(path, payload, encoding="utf-8")


def is_valid_docx(path: str) -> bool:
    """做不依赖 Word 的最小完整性校验：存在、非空、zip 完整且有主文档。"""
    try:
        if not path or not os.path.isfile(path) or os.path.getsize(path) <= 0:
            return False
        with zipfile.ZipFile(path, "r") as archive:
            names = set(archive.namelist())
            if "word/document.xml" not in names:
                return False
            return archive.testzip() is None
    except (OSError, zipfile.BadZipFile):
        return False
