# check_resume_valid.py
# 首先导入核心模块，确保sys始终可用
import sys
import os
import re
import json
from datetime import datetime,timedelta
import argparse
from dateutil.relativedelta import relativedelta

# 确保sys模块在整个模块中可用
sys = sys  # 这行确保sys变量在函数内部也能正确访问

# 设置项目根目录
try:
    # 确定是否在打包环境中运行
    frozen = getattr(sys, 'frozen', False)
    if frozen:
        # 打包环境
        base_dir = os.path.dirname(sys.executable)
    else:
        # 开发环境
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    
    sys.path.append(base_dir)
    #print(f"check_resume_valid.py - 项目根目录: {base_dir}")
except Exception as e:
    print(f"设置项目根目录时出错: {e}")
    # 提供默认值以确保程序继续运行
    try:
        # 即使出错也尝试获取更可靠的目录路径
        if 'sys' in globals() and hasattr(sys, 'executable'):
            base_dir = os.path.dirname(sys.executable)
        elif 'sys' in globals() and hasattr(sys, '_getframe'):
            # 尝试获取当前执行文件的目录
            current_frame = sys._getframe()
            filename = current_frame.f_code.co_filename
            base_dir = os.path.dirname(os.path.abspath(filename))
        else:
            # 最后才使用当前工作目录
            base_dir = os.getcwd()
        sys.path.append(base_dir)
    except:
        # 如果所有尝试都失败，使用当前工作目录
        base_dir = os.getcwd()
        if 'sys' in globals():
            sys.path.append(base_dir)

# 尝试多种方式导入excel_2_json模块
try:
    # 尝试直接导入
    import excel_2_json as ej
except ImportError:
    try:
        # 尝试从package.functions导入
        from package.functions import excel_2_json as ej
    except ImportError:
        # 尝试动态导入
        try:
            excel_2_json_path = os.path.join(base_dir, 'package', 'functions', 'excel_2_json.py')
            if os.path.exists(excel_2_json_path):
                import importlib.util
                spec = importlib.util.spec_from_file_location("excel_2_json", excel_2_json_path)
                ej = importlib.util.module_from_spec(spec)
                sys.modules["excel_2_json"] = ej
                spec.loader.exec_module(ej)
                print(f"成功动态导入excel_2_json模块: {excel_2_json_path}")
            else:
                print(f"警告: 未找到excel_2_json.py文件在路径: {excel_2_json_path}")
                # 如果找不到，可以创建一个空的ej对象以避免完全失败
                class EmptyExcel2Json:
                    pass
                ej = EmptyExcel2Json()
        except Exception as e:
            print(f"导入excel_2_json模块失败: {e}")
            # 创建一个空的ej对象以避免完全失败
            class EmptyExcel2Json:
                pass
            ej = EmptyExcel2Json()

#print(base_dir)
def parse_date(date_str, is_graduation=False):
    """解析日期字符串为datetime对象，处理特殊格式"""
    if date_str is None:
        return None
    # 保留原始字符串用于后续校验
    cleaned_str = str(date_str).strip() if date_str else ""
    
    # 处理结束时间为"至今"的情况
    if cleaned_str == "至今":
        return datetime.now()
    try:
        # 解析为当月第一天
        #date_obj = datetime.strptime(date_str, "%Y/%m")
        # 计算当月最后一天
        #next_month = date_obj.replace(day=28) + timedelta(days=4)
        #return next_month - timedelta(days=next_month.day)

        if is_graduation:
            return datetime.strptime(cleaned_str, "%Y年%m月")
        return datetime.strptime(cleaned_str, "%Y/%m")
    except:
        return None


def parse_end_date(date_str):
    """解析结束时间：只有字面“至今”才是进行中；空值/非法值返回 None。

    旧代码用 ``parse_date(end) or datetime.now()``，会把缺失/写错的结束
    时间也当成“至今”，既漏报脏数据又容易误报重叠。
    """
    text = str(date_str or "").strip()
    if text == "至今":
        return datetime.now()
    return parse_date(text)


def validate_work_experience(work_exp):
    """校验工作经历"""
    errors = []
    prev_date = None
    for idx, exp in enumerate(work_exp, 1):
        # 校验开始时间不能为"至今"
        if str(exp["StartTime"]).strip() == "至今":
            errors.append(f"【重要】工作经历第{idx}段开始时间不能为'至今'")
        
        # 日期格式校验（仅当不是"至今"时）
        start = parse_date(exp["StartTime"])
        end = parse_date(exp["EndTime"])
        
        # 开始必须存在且可解析；结束必须为可解析日期或明确“至今”。
        start_text = str(exp.get("StartTime", "")).strip()
        end_text = str(exp.get("EndTime", "")).strip()
        if not start and start_text != "至今":
            errors.append(f"【重要】工作经历第{idx}段开始时间缺失或格式错误：{exp.get('StartTime', '')}")
        if not end_text:
            errors.append(f"【重要】工作经历第{idx}段结束时间缺失")
        elif end_text != "至今" and not parse_date(end_text):
            errors.append(f"【重要】工作经历第{idx}段结束时间格式错误：{exp.get('EndTime', '')}")
        
        # 时间顺序校验（当两个日期都有效时）
        if start and end and start > end:
            errors.append(f"【重要】工作经历第{idx}段开始时间晚于结束时间")

    # 工作经历日期重叠校验
    errors += validate_work_period_overlap(work_exp)
    return errors

def validate_project_experience(proj_exp, work_exp):
    """校验项目经历"""
    errors = []
    project_map = {}
    
    for idx, proj in enumerate(proj_exp, 1):
        # 校验开始时间不能为"至今"
        if str(proj["StartTime"]).strip() == "至今":
            errors.append(f"【重要】项目经历第{idx}段开始时间不能为'至今'")
        
        # 日期格式校验
        start = parse_date(proj["StartTime"])
        end = parse_date(proj["EndTime"])
        
        start_text = str(proj.get("StartTime", "")).strip()
        end_text = str(proj.get("EndTime", "")).strip()
        if not start and start_text != "至今":
            errors.append(f"【重要】项目经历第{idx}段开始时间缺失或格式错误：{proj.get('StartTime', '')}")
        if not end_text:
            errors.append(f"【重要】项目经历第{idx}段结束时间缺失")
        elif end_text != "至今" and not parse_date(end_text):
            errors.append(f"【重要】项目经历第{idx}段结束时间格式错误：{proj.get('EndTime', '')}")
        
        # 时间顺序校验
        if start and end and start > end:
            errors.append(f"【重要】项目经历第{idx}段开始时间晚于结束时间")
        
        # 精确化时间处理
        start = parse_date(proj["StartTime"])
        end = parse_end_date(proj["EndTime"])
        # 开始非法无法比较时应跳过，不能让 None <= datetime 抛 TypeError。
        if not start or not end:
            continue
        current_company = proj.get("CompanyName", "未知公司").strip()
        
        # 标准化项目名称（去除空格和特殊字符）
        project_name = re.sub(r'\W+', '', proj["ProjectName"].lower().strip())
        
        if project_name in project_map:
            for record in project_map[project_name]:
                company, s, e = record[:3]
                
                # 精确时间重叠判断（包含边界）
                overlap_condition = (
                    (start <= e) and  # 当前开始 <= 历史结束
                    (end >= s)       # 当前结束 >= 历史开始
                ) and current_company != company.strip()
                
                if overlap_condition:
                    # 格式化时间显示（精确到月）
                    fmt = lambda d: d.strftime("%Y/%m") if isinstance(d, datetime) else str(d)
                    error_details = (
                        f"【重要】跨公司项目时间冲突检测：\n"
                        f"项目名称：{proj['ProjectName']}\n"
                        f"当前记录：{current_company} ({fmt(start)} ~ {fmt(end)})\n"
                        f"冲突记录：{company} ({fmt(s)} ~ {fmt(e)})\n"
                        f"重叠时段：{max(start, s).strftime('%Y/%m')} ~ {min(end, e).strftime('%Y/%m')}"
                    )
                    errors.append(error_details)

        # 存储标准化后的项目信息
        project_map.setdefault(project_name, []).append((
            current_company,
            start,
            end
        ))
        # 新增跨工作经历校验
    errors += validate_cross_work_projects(work_exp, proj_exp)
    errors += validate_proj_period_overlap(proj_exp)

    return errors
def validate_cross_work_projects(work_exp, proj_exp):
    """改进的跨工作时间校验（精确边界判断及跨公司检测）"""
    errors = []
    
    # 构建工作时间轴并排序
    work_periods = []
    for work in work_exp:
        start = parse_date(work["StartTime"])
        end_text = str(work.get("EndTime", "")).strip()
        end = parse_end_date(end_text)
        if not start or not end:
            continue
        work_periods.append({
            "company": work["CompanyName"].strip(),
            "start": (start.year, start.month),
            "end": (9999, 12) if end_text == "至今" else (end.year, end.month)
        })
    
    # 按开始时间升序排列工作经历
    work_periods.sort(key=lambda x: x['start'])
    
    # 校验每个项目
    for proj in proj_exp:
        proj_start = parse_date(proj["StartTime"])
        proj_end_text = str(proj.get("EndTime", "")).strip()
        proj_end = parse_end_date(proj_end_text)
        company = proj.get("CompanyName", "").strip()
        if not proj_start or not proj_end:
            continue
        
        proj_start_tuple = (proj_start.year, proj_start.month)
        proj_end_tuple = (9999, 12) if proj_end_text == "至今" else (proj_end.year, proj_end.month)
        
        # 工作经历结束月仍属于该段任职，因此使用闭区间（含最后一个月）。
        matched_work = None
        for work in work_periods:
            if work['start'] <= proj_start_tuple <= work['end']:
                matched_work = work
                break
        
        if not matched_work:
            errors.append(f"【警告】游离项目：{proj['ProjectName']} 未匹配任何工作经历")
            continue
        if company and company != matched_work['company']:
            errors.append(
                f"【警告】项目所属公司与工作经历不一致：{proj['ProjectName']} "
                f"填写为“{company}”，匹配到的工作经历为“{matched_work['company']}”"
            )
        
        # 检查时间越界或跨公司
        error_parts = []
        if proj_start_tuple < matched_work['start']:
            error_parts.append(f"开始时间早于工作经历 {matched_work['company']} 的开始")
        
        # 结束时间越界判断
        if proj_end_tuple > matched_work['end']:
            # 查找是否有其他公司包含结束时间
            cross_work = None
            for work in work_periods:
                if work is matched_work:
                    continue
                if work['start'] <= proj_end_tuple <= work['end']:
                    cross_work = work
                    break
            if cross_work:
                error_msg = (
                    f"【重要】项目跨公司：{proj['ProjectName']}\n"
                    f"项目时间：{format_date_tuple(proj_start_tuple)}~{format_date_tuple(proj_end_tuple)}\n"
                    f"开始于：{matched_work['company']} ({format_date_tuple(matched_work['start'])}~{format_date_tuple(matched_work['end'])})\n"
                    f"结束于：{cross_work['company']} ({format_date_tuple(cross_work['start'])}~{format_date_tuple(cross_work['end'])})"
                )
                errors.append(error_msg)
            else:
                error_msg = (
                    f"【重要】项目时间越界：{proj['ProjectName']}\n"
                    f"项目时间：{format_date_tuple(proj_start_tuple)}~{format_date_tuple(proj_end_tuple)}\n"
                    f"所属工作：{matched_work['company']} ({format_date_tuple(matched_work['start'])}~{format_date_tuple(matched_work['end'])})\n"
                    f"违规类型：结束时间晚于工作经历 {matched_work['company']} 的结束且无后续工作经历"
                )
                errors.append(error_msg)
        elif proj_end_tuple < matched_work['start']:
            error_parts.append(f"结束时间早于工作经历 {matched_work['company']} 的开始")
        
        if error_parts:
            error_msg = (
                f"【重要】项目时间异常：{proj['ProjectName']}\n"
                f"项目时间：{format_date_tuple(proj_start_tuple)}~{format_date_tuple(proj_end_tuple)}\n"
                f"所属工作：{matched_work['company']} ({format_date_tuple(matched_work['start'])}~{format_date_tuple(matched_work['end'])})\n"
                f"异常原因：{'，'.join(error_parts)}"
            )
            errors.append(error_msg)
    
    return errors

def format_date_tuple(date_tuple):
    """格式化月份元组"""
    if date_tuple[0] == 9999:
        return "至今"
    return f"{date_tuple[0]}/{date_tuple[1]:02d}"

# '//////////////////////////项目日期时间校验是否有跨公司日期/////////////////////////////////////////////////////////////'
# '示例：如A公司任职时间为 2020/10-2021/06 项目时间应该在此时间段中出现如2020/10-2021/09 这样的数据即为跨公司
# '逻辑实现在每段公司任职时间判断循环中，判断每个项目的开始和结尾是否有交叉

# ' 公司任职时间       |___________|________________________________________|_____________|
# '                2020/10 A  2021/09                   B              2022/06    C    2022/09
# '项目实施时间        |___________|___________________________________________|__________|
# '                2020/10 A1 2021/09                  B1                    2022/07  C1 2022/09

def validate_work_period_overlap(work_exp):
    """改进的工作经历时间段重叠校验（排除衔接情况）"""
    errors = []
    periods = []
    
    # 转换时间段为日期对象
    for idx, exp in enumerate(work_exp, 1):
        start = parse_date(exp["StartTime"])
        ongoing = str(exp.get("EndTime", "")).strip() == "至今"
        end = parse_end_date(exp.get("EndTime", ""))
        
        if not start or not end:
            continue
        
        periods.append((
            idx,
            start,
            end,
            exp["CompanyName"],
            ongoing
        ))
    
    # 双重循环检测实际重叠
    for i in range(len(periods)):
        for j in range(i+1, len(periods)):
            idx_a, s_a, e_a, name_a, ongoing_a = periods[i]
            idx_b, s_b, e_b, name_b, ongoing_b = periods[j]
            
            # 排除边界衔接的情况（前一段的结束=后一段的开始）
            if e_a == s_b or e_b == s_a:
                continue
                
            # 判断核心重叠逻辑（直接使用日期对象）
            if has_overlap(s_a, e_a, s_b, e_b):
                # 转换回可读格式
                overlap_start = max(s_a, s_b)
                overlap_end = min(e_a, e_b)
                
                error_msg = (
                    f"【重要】工作经历时间段冲突：\n"
                    f"➤ 第{idx_a}段 {name_a} ({s_a.strftime('%Y/%m')}~{'至今' if ongoing_a else e_a.strftime('%Y/%m')})\n"
                    f"➤ 第{idx_b}段 {name_b} ({s_b.strftime('%Y/%m')}~{'至今' if ongoing_b else e_b.strftime('%Y/%m')})\n"
                    f"重叠时段：{overlap_start.strftime('%Y/%m')}～{overlap_end.strftime('%Y/%m')}"
                )
                errors.append(error_msg)
    
    return errors

def validate_proj_period_overlap(prj_exp):
    """项目经历时间段重叠校验（排除衔接情况）"""
    errors = []
    periods = []
    
    # 转换时间段为日期对象
    for idx, exp in enumerate(prj_exp, 1):
        start = parse_date(exp["StartTime"])
        ongoing = str(exp.get("EndTime", "")).strip() == "至今"
        end = parse_end_date(exp.get("EndTime", ""))
        
        if not start or not end:
            continue
        
        periods.append((
            idx,
            start,
            end,
            exp["ProjectName"],
            ongoing
        ))
    
    # 双重循环检测实际重叠
    for i in range(len(periods)):
        for j in range(i+1, len(periods)):
            idx_a, s_a, e_a, name_a, ongoing_a = periods[i]
            idx_b, s_b, e_b, name_b, ongoing_b = periods[j]
            
            # 排除边界衔接的情况（前一段的结束=后一段的开始）
            if e_a == s_b or e_b == s_a:
                continue
                
            # 判断核心重叠逻辑（直接使用日期对象）
            if has_overlap(s_a, e_a, s_b, e_b):
                # 转换回可读格式
                overlap_start = max(s_a, s_b)
                overlap_end = min(e_a, e_b)
                
                error_msg = (
                    f"【重要】项目经历时间段冲突：\n"
                    f"➤ 第{idx_a}段 {name_a} ({s_a.strftime('%Y/%m')}~{'至今' if ongoing_a else e_a.strftime('%Y/%m')})\n"
                    f"➤ 第{idx_b}段 {name_b} ({s_b.strftime('%Y/%m')}~{'至今' if ongoing_b else e_b.strftime('%Y/%m')})\n"
                    f"重叠时段：{overlap_start.strftime('%Y/%m')}～{overlap_end.strftime('%Y/%m')}"
                )
                errors.append(error_msg)
    
    return errors

def has_overlap(start1, end1, start2, end2):
    """判断两个时间段是否重叠（精确到天）"""
    return (start1 < end2) and (start2 < end1)

def validate_education(person_data):
    """学历信息校验"""
    errors = []
    edu_levels = ["最高学历", "第一学历", "第二学历", "第三学历"]
    
    # 检查BasicInfo是否存在
    if "BasicInfo" not in person_data:
        errors.append("【重要】个人基本信息缺失")
        return errors
    
    # 提取毕业时间、学校和专业字段
    grad_time = person_data["BasicInfo"].get("GraduationTime", "")
    grad_school = person_data["BasicInfo"].get("GraduationSchool", "")
    major = person_data["BasicInfo"].get("Major", "")

    # 检查每个学历层级的完整性
    for level in edu_levels:
        # 提取当前学历的毕业时间、学校和专业
        level_grad_time = extract_field_by_level(grad_time, level)
        level_grad_school = extract_field_by_level(grad_school, level)
        level_major = extract_field_by_level(major, level)

        # 如果当前学历存在（即毕业时间、学校或专业有值），则检查是否未填写
        if level_grad_time is not None or level_grad_school is not None or level_major is not None:
            if level_grad_time == "未填写":
                errors.append(f"【重要】{level}未填写毕业时间")
            if level_grad_school == "未填写":
                errors.append(f"【重要】{level}未填写学校")
            if level_major == "未填写":
                errors.append(f"【重要】{level}未填写专业")

    return errors

def extract_field_by_level(field, level):
    """从字段中提取指定学历层级的值"""
    if not field:
        return None
    # 按行分割字段
    lines = field.split("\n")
    for line in lines:
        if f"【{level}】" in line:
            return line.replace(f"【{level}】", "").strip()
    return None
    
    return errors
def validate_work_years(person_data, work_exp, proj_exp):
    """工作年限校验（改进版）"""
    def extract_earliest_graduation_date(grad_time_str):
        """提取最早毕业日期"""
        if not grad_time_str:
            return None, "【重要】毕业日期为空"
        
        dates = []
        for entry in grad_time_str.split("\n"):
            #print(entry)
            if entry.startswith("【"):
                date_str = entry.split("】")[1].strip()
                #print(date_str)
                # 检查日期格式是否为 yyyy年mm月
                if not re.match(r"\d{4}年\d{1,2}月", date_str):
                    return None, f"【重要】毕业日期格式错误：{date_str}"
                date = parse_date(date_str, is_graduation=True)
                #print(date)
                if date:
                    dates.append(date)
        
        if not dates:
            return None, "【重要】未找到有效毕业日期"
        return min(dates), None

    try:
        # 工作年限转换
        work_years_str = person_data["BasicInfo"]["WorkYears"]
        # 检查工作年限字段是否包含 "年"
        if "年" in work_years_str:
            return ["【重要】工作年限字段中存在 '年' 字样，请使用纯数字"]
        work_years = float(re.search(r"\d+\.?\d*", work_years_str).group())
    except (KeyError, AttributeError, ValueError):
        return ["【重要】工作年限格式错误"]

    # 获取当前日期
    current_date = datetime.now()

    # 获取最早毕业日期
    grad_date, grad_error = extract_earliest_graduation_date(person_data["BasicInfo"].get("GraduationTime", ""))
    #print(grad_date)
    if grad_error:
        return [grad_error]

    # 获取有效工作开始日期
    valid_work_dates = [parse_date(exp["StartTime"]) for exp in work_exp]
    valid_work_dates = [d for d in valid_work_dates if d is not None]
    if not valid_work_dates:
        return ["【重要】缺少有效工作开始日期"]
    earliest_work = min(valid_work_dates)

    # 获取有效项目开始日期
    valid_proj_dates = [parse_date(exp["StartTime"]) for exp in proj_exp]
    valid_proj_dates = [d for d in valid_proj_dates if d is not None]
    if not valid_proj_dates:
        return ["【重要】缺少有效项目开始日期"]
    earliest_proj = min(valid_proj_dates)

    # 逻辑校验
    errors = []

    # 工作日期早于毕业时间
    if grad_date > earliest_work:
        errors.append("【重要】最早工作日期早于毕业时间")

    # 项目开始日期早于最早工作开始日期
    if earliest_proj < earliest_work:
        errors.append("【重要】最早项目开始日期早于最早工作开始日期")

    # 年限不符
    # 计算年限差 当前-最早工作日期
    delta = relativedelta(current_date, earliest_work).years + \
           relativedelta(current_date, earliest_work).months / 12
    if abs(work_years - delta) > 1:
        errors.append(f"【重要】工作年限({work_years:.0f}年)与最早工作日期推算({delta:.0f}年)不符")

    return errors


def validate_resume_data(data_source, cancel_event=None):
    """纯函数校验：返回有错误的 [{"人员名称", "校验结果"}]，不读写文件/不退出进程。

    cancel_event（threading.Event 接口）在每个人开始前检查；取消时抛
    InterruptedError，让 GUI 可停止正在校验的多人大 JSON。CLI/旧调用不传即可。
    """
    results = []
    if not isinstance(data_source, dict):
        raise TypeError("简历数据顶层必须是 {姓名: 人员数据} 字典")
    for person_name, person_data in data_source.items():
        if cancel_event is not None and cancel_event.is_set():
            raise InterruptedError("校验已取消")
        errors = []
        try:
            if not isinstance(person_data, dict):
                raise TypeError("人员数据不是字典")
            errors += validate_education(person_data)
            # 缺少经历字段时给出明确校验项，而不是整个校验进程崩溃。
            work_exp = person_data.get("WorkExperience")
            proj_exp = person_data.get("ProjectExperience")
            if not isinstance(work_exp, list):
                errors.append("【重要】缺少工作经历列表 WorkExperience 或格式错误")
                work_exp = []
            if not isinstance(proj_exp, list):
                errors.append("【重要】缺少项目经历列表 ProjectExperience 或格式错误")
                proj_exp = []
            errors += validate_work_years(person_data, work_exp, proj_exp)
            errors += validate_work_experience(work_exp)
            errors += validate_project_experience(proj_exp, work_exp)
        except InterruptedError:
            raise
        except Exception as exc:
            errors.append(f"【严重】校验过程异常：{type(exc).__name__}: {exc}")
        if errors:
            # dict.fromkeys 保序去重，避免 set 让错误日志顺序不稳定。
            results.append({
                "人员名称": person_name,
                "校验结果": "\n".join(dict.fromkeys(str(e) for e in errors if e)),
            })
    return results


def generate_check_results(data_source):
    """生成校验结果行列表（不依赖 pandas，GUI/CLI 用 openpyxl 写 xlsx）。"""
    return validate_resume_data(data_source)

def main():
    """命令行校验入口：JSON/Excel 输入，openpyxl 写结果，无 pandas 依赖。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", help="输入的JSON文件路径")
    parser.add_argument("--excel", help="输入的Excel文件路径")
    parser.add_argument("--output", help="输出的Excel文件路径")
    parser.add_argument("--append", action="store_true", help="是否以追加模式写入Excel文件")
    args = parser.parse_args()

    if args.json:
        with open(args.json, 'r', encoding='utf-8') as f:
            data = json.load(f)
    elif args.excel:
        if not hasattr(ej, "process_excel_to_json"):
            print("当前打包/环境未启用 Excel 校验输入（缺少旧 pandas 转换模块），请改用 --json。")
            return 1
        data = ej.process_excel_to_json(args.excel)
    else:
        print("必须指定--json或--excel参数")
        return 1

    rows = generate_check_results(data)
    if args.output:
        output_file = args.output
        output_dir = os.path.dirname(output_file)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir)
    else:
        output_dir = os.path.join(os.getcwd(), "output", "checkExcel")
        os.makedirs(output_dir, exist_ok=True)
        output_file = os.path.join(output_dir, "check_result.xlsx")

    headers = ["校验序号", "人员名称", "校验结果"]
    existing_rows = []
    if args.append and os.path.exists(output_file):
        try:
            from openpyxl import load_workbook
            wb = load_workbook(output_file, read_only=True, data_only=True)
            try:
                ws = wb.active
                values = [list(row) for row in ws.iter_rows(values_only=True)]
            finally:
                wb.close()
            if values and values[0][:3] == headers:
                existing_rows = values[1:]
        except Exception as exc:
            print(f"读取已有校验结果失败，将不追加旧数据: {exc}")

    try:
        from openpyxl import Workbook
        wb = Workbook()
        ws = wb.active
        ws.title = "校验结果"
        ws.append(headers)
        serial = 1
        for old in existing_rows:
            if any(cell is not None for cell in old[:3]):
                ws.append([serial, old[1] if len(old) > 1 else "", old[2] if len(old) > 2 else ""])
                serial += 1
        for row in rows:
            ws.append([serial, row.get("人员名称", ""), row.get("校验结果", "")])
            serial += 1
        wb.save(output_file)
        wb.close()
    except Exception as exc:
        print(f"保存校验结果失败: {exc}")
        return 1
    print(f"校验结果已保存至 {output_file}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
