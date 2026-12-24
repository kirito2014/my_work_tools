#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
在执行additionInfo更新动作之后，对modify_json数据进行特殊字段处理
功能：
1. 在modify_json中新增SpecialInfo对象
2. 实现学位(Degree)字段的转码逻辑
3. 实现参加工作时间字段的提取与格式化
"""

import os
import json
import re
import sys
from datetime import datetime
from typing import Dict, Optional

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from package.utils.safety import atomic_write_json

GENERATED_SPECIAL_KEYS = ("Degree", "StartWorkDate", "EducationList")


def _parse_education_field(field_value):
    """解析“最高学历:本科|第一学历:大专”或单值，返回 {学历类型: 值}。"""
    if not field_value or field_value == '/':
        return {}
    value = str(field_value).strip()
    if not value or value == '/':
        return {}
    result = {}
    if '最高学历:' in value and '|' in value:
        for part in value.split('|'):
            if ':' in part:
                edu_type, edu_value = part.split(':', 1)
                if edu_value.strip() not in ('', '/'):
                    result[edu_type.strip()] = edu_value.strip()
        return result
    # “最高学历:本科”这种带前缀但无 | 的新格式也应解析为最高学历。
    if value.startswith('最高学历:'):
        value = value.split(':', 1)[1].strip()
    return {"最高学历": value} if value and value != '/' else {}


def _compute_person_special_info(person_data):
    """按当前 AdditionInfo/BasicInfo/WorkExperience 重算 SpecialInfo。

    每次先移除本模块生成的旧键，再按当前源字段生成，避免字段变空/不可解析时
    仍保留上一次的 Degree/StartWorkDate/EducationList。未知的自定义 SpecialInfo
    键保留。返回是否至少生成了一项当前有效特殊字段。
    """
    if not isinstance(person_data, dict):
        return False
    existing = person_data.get("SpecialInfo")
    special_info = dict(existing) if isinstance(existing, dict) else {}
    for key in GENERATED_SPECIAL_KEYS:
        special_info.pop(key, None)

    addition = person_data.get("AdditionInfo") if isinstance(person_data.get("AdditionInfo"), dict) else {}
    basic = person_data.get("BasicInfo") if isinstance(person_data.get("BasicInfo"), dict) else {}

    highest_education = str(addition.get("HighestEducation", "") or basic.get("HighestEducation", "") or "").strip()
    if highest_education:
        degree_map = {"大专": "/", "专科": "/", "本科": "学士", "研究生": "硕士"}
        special_info["Degree"] = degree_map.get(highest_education, highest_education)

    work_experiences = person_data.get("WorkExperience")
    if isinstance(work_experiences, list):
        # 从最近一段往前找，第一条可解析开始时间；旧数据字段为空时不能留旧值。
        for exp in reversed(work_experiences):
            if isinstance(exp, dict):
                formatted_date = format_work_date(str(exp.get("StartTime", "") or "").strip())
                if formatted_date:
                    special_info["StartWorkDate"] = formatted_date
                    break

    education_entries = []
    if basic:
        time_map = _parse_education_field(basic.get("GraduationTime", ""))
        school_map = _parse_education_field(basic.get("GraduationSchool", ""))
        major_map = _parse_education_field(basic.get("Major", ""))
        highest_map = _parse_education_field(basic.get("HighestEducation", ""))
        preferred_order = ["最高学历", "第一学历", "第二学历", "第三学历"]
        found_types = set(time_map) | set(school_map) | set(major_map) | set(highest_map)
        ordered_types = [t for t in preferred_order if t in found_types]
        ordered_types += sorted(t for t in found_types if t not in preferred_order)
        for edu_type in ordered_types:
            entry = {
                "DegreeType": edu_type,
                "GraduationTime": time_map.get(edu_type, ""),
                "GraduationSchool": school_map.get(edu_type, ""),
                "Major": major_map.get(edu_type, ""),
                "HighestEducation": highest_map.get(edu_type, ""),
            }
            if any(str(v).strip() for k, v in entry.items() if k != "DegreeType"):
                education_entries.append(entry)
    if education_entries:
        special_info["EducationList"] = education_entries

    if special_info:
        person_data["SpecialInfo"] = special_info
    else:
        person_data.pop("SpecialInfo", None)
    return any(key in special_info for key in GENERATED_SPECIAL_KEYS)


def process_special_info(json_file_path: str) -> bool:
    """按当前源字段重算 JSON 中所有人员对象的 SpecialInfo 并原子写回。

    返回 True 表示文件已正常处理且每个人员都生成了至少一项有效特殊字段。
    """
    try:
        with open(json_file_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict) or not data:
            return False

        processed_any = False
        all_ok = True
        for _person_name, person_data in data.items():
            if not isinstance(person_data, dict):
                continue
            processed_any = True
            if not _compute_person_special_info(person_data):
                all_ok = False

        if not processed_any:
            return False
        atomic_write_json(json_file_path, data, indent=4)
        return all_ok and validate_special_info(json_file_path)
    except Exception as e:
        print(f"处理特殊字段时出错: {str(e)}")
        return False


def format_work_date(date_str: str) -> Optional[str]:
    """
    格式化工作时间为"YYYY年MM月"格式
    
    参数:
        date_str: 原始日期字符串
    
    返回:
        Optional[str]: 格式化后的日期字符串，失败返回None
    """
    # 尝试多种日期格式解析
    formats = [
        "%Y-%m-%d",
        "%Y/%m/%d",
        "%Y.%m.%d",
        "%Y年%m月%d日",
        "%Y-%m",
        "%Y/%m",
        "%Y.%m",
        "%Y年%m月",
        "%Y"
    ]
    
    for fmt in formats:
        try:
            date_obj = datetime.strptime(date_str, fmt)
            # 格式化为"YYYY年MM月"
            return f"{date_obj.year}年{date_obj.month:02d}月" if fmt != "%Y" else f"{date_obj.year}年01月"
        except ValueError:
            continue
    
    # 尝试正则表达式提取年份和月份
    year_pattern = r'(19|20)\d{2}'
    month_pattern = r'(0[1-9]|1[0-2])'
    
    year_match = re.search(year_pattern, date_str)
    month_match = re.search(month_pattern, date_str)
    
    if year_match:
        year = year_match.group(0)
        month = month_match.group(0) if month_match else "01"
        return f"{year}年{month}月"
    
    return None

def validate_special_info(json_file_path: str) -> bool:
    """验证每个人员都有非空、类型正确且来源可解释的 SpecialInfo。"""
    try:
        with open(json_file_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if not data or not isinstance(data, dict):
            return False
        checked = 0
        for _name, person_data in data.items():
            if not isinstance(person_data, dict):
                continue
            checked += 1
            special = person_data.get("SpecialInfo")
            if not isinstance(special, dict) or not special:
                return False
            if not any(key in special for key in GENERATED_SPECIAL_KEYS):
                return False
            if "Degree" in special and (not isinstance(special["Degree"], str) or not special["Degree"].strip()):
                return False
            if "StartWorkDate" in special and (not isinstance(special["StartWorkDate"], str) or not special["StartWorkDate"].strip()):
                return False
            if "EducationList" in special:
                edu_list = special["EducationList"]
                if not isinstance(edu_list, list) or not edu_list or not all(isinstance(e, dict) for e in edu_list):
                    return False
        return checked > 0
    except Exception:
        return False


def process_directory(json_dir: str, log_func=None) -> Dict:
    """
    批量处理目录中的所有JSON文件
    
    参数:
        json_dir: JSON文件所在目录
        log_func: 可选的日志函数
    
    返回:
        Dict: 处理结果统计
    """
    # 初始化统计信息
    stats = {
        "total_files": 0,
        "processed_count": 0,
        "failed_count": 0,
        "success_count": 0
    }
    
    # 默认日志函数
    def log(msg):
        if log_func:
            log_func(msg)
        else:
            print(msg)
    
    # 检查目录是否存在
    if not os.path.exists(json_dir):
        log(f"错误: 目录不存在: {json_dir}")
        return stats
    
    # 获取JSON文件列表
    json_files = [f for f in os.listdir(json_dir) if f.endswith(".json")]
    stats["total_files"] = len(json_files)
    log(f"找到 {len(json_files)} 个JSON文件需要处理")
    
    # 处理每个文件
    for json_file in json_files:
        file_path = os.path.join(json_dir, json_file)
        stats["processed_count"] += 1
        
        if process_special_info(file_path):
            stats["success_count"] += 1
            log(f"  成功: {json_file}")
        else:
            stats["failed_count"] += 1
            log(f"  失败: {json_file}")
    
    log(f"===== 特殊字段处理完成 =====")
    log(f"总计: {stats['total_files']} 个文件")
    log(f"成功: {stats['success_count']} 个文件")
    log(f"失败: {stats['failed_count']} 个文件")
    
    return stats

if __name__ == "__main__":
    # 示例用法
    import sys
    if len(sys.argv) >= 2:
        json_dir = sys.argv[1]
        process_directory(json_dir)
    else:
        print("用法: python add_special_info.py <json_directory>")
