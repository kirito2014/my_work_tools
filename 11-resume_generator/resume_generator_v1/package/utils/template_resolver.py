# -*- coding: utf-8 -*-
"""银行显示名到简历模板文件的单一口径。

历史模板有的放在 template/ 根目录，有的放在 template/简历模板/ 下，
且命名混用“简历模板/简历格式”、有无连字符。生成与预览都通过这里解析，
避免“银行列表里有、生成却报无模板”或预览静默换银行。
"""
from __future__ import annotations

import os
from typing import Optional


# 仅收录能从现有模板确认的显示名差异；新增银行优先按原名匹配，或直接
# 使用 template/{银行名}_简历模板.docx/xlsx。
BANK_TEMPLATE_ALIASES = {
    "威海市商业银行": ("威海商行",),
}


def _candidate_names(bank_name: str):
    names = [bank_name]
    names.extend(BANK_TEMPLATE_ALIASES.get(bank_name, ()))
    return names


def resolve_bank_template(template_root: str, bank_name: str) -> Optional[str]:
    """返回 xlsx 优先、docx 其次的模板绝对路径；不存在返回 None。"""
    if not bank_name or any(ch in bank_name for ch in '\\/:*?"<>|'):
        return None

    # 1) 新的标准命名：template/{银行名}_简历模板.xlsx/.docx（xlsx 优先）
    for ext in (".xlsx", ".docx"):
        path = os.path.join(template_root, f"{bank_name}_简历模板{ext}")
        if os.path.isfile(path):
            return path

    # 2) 历史命名的别名模板：template/简历模板/...
    legacy_dir = os.path.join(template_root, "简历模板")
    if not os.path.isdir(legacy_dir):
        return None
    for name in _candidate_names(bank_name):
        for ext in (".xlsx", ".docx"):
            for pattern in (f"{name}-简历模板{ext}", f"{name}简历模板{ext}",
                            f"{name}-简历格式{ext}", f"{name}简历格式{ext}"):
                path = os.path.join(legacy_dir, pattern)
                if os.path.isfile(path):
                    return path
    return None


def list_configured_banks_with_templates(config_file: str, template_root: str):
    """供预览服务枚举：只返回本机确实能解析到模板的已配置银行。"""
    if not os.path.isfile(config_file):
        return []
    try:
        with open(config_file, "r", encoding="utf-8") as stream:
            banks = [line.strip() for line in stream if line.strip()]
    except OSError:
        return []
    return sorted({b for b in banks if resolve_bank_template(template_root, b)})
