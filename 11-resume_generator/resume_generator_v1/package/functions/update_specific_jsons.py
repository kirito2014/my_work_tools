import os
import json
import sys
import argparse
import contextvars
import shutil
import tempfile


_LOG_HANDLER = contextvars.ContextVar("resume_update_log_handler", default=None)


def _emit_log(*parts, sep=" ", end="\n"):
    """按当前调用上下文输出日志；GUI 传入回调时不再接管进程全局 stdout。"""
    line = sep.join(str(part) for part in parts)
    handler = _LOG_HANDLER.get()
    if handler is not None:
        handler(line)
    else:
        print(line, end=end, file=sys.stdout)

# 添加项目根目录到Python路径
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))) 

# 导入必要的模块
try:
    # 导入现有的Excel转JSON功能
    from package.functions.excel_2_info_json import convert_excel_to_json, create_modify_json_format, save_json_files
    from package.utils.file_helper import read_file, write_file
    from package.utils.safety import normalize_emp_no, normalize_emp_nos, atomic_write_json
    # 尝试导入特殊字段处理模块
    try:
        from package.functions.add_special_info import process_directory, process_special_info
        has_special_info_module = True
    except ImportError:
        print("警告: 无法导入add_special_info模块，跳过特殊字段处理")
        process_special_info = None
        has_special_info_module = False
    dj_alter = None
    try:
        from package.functions import doc_2_json_alter as dj_alter
    except ImportError:
        try:
            import package.functions.doc_2_json_alter as dj_alter
        except ImportError:
            dj_alter_file_path = os.path.join(base_dir, 'package', 'functions', 'doc_2_json_alter.py')
            if os.path.exists(dj_alter_file_path):
                import importlib.util
                spec = importlib.util.spec_from_file_location("doc_2_json_alter", dj_alter_file_path)
                dj_alter = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(dj_alter)
            else:
                print(f"警告: 未找到 doc_2_json_alter.py 文件在路径: {dj_alter_file_path}")
except ImportError as e:
    print(f"导入模块失败: {e}")
    sys.exit(1)

def parse_employee_numbers(employee_arg):
    """
    解析员工参数，返回工号列表
    """
    if employee_arg.upper() == "ALL":
        return "ALL"
    
    # 处理列表格式，支持 ['07003','02794'] 或 07003,02794 格式
    try:
        # 尝试作为JSON列表解析
        if employee_arg.startswith('[') and employee_arg.endswith(']'):
            employee_list = json.loads(employee_arg)
            return normalize_emp_nos(employee_list)
        # 尝试作为逗号分隔字符串解析
        else:
            employee_list = [emp.strip() for emp in employee_arg.split(',') if emp.strip()]
            return normalize_emp_nos(employee_list)
    except Exception:
        _emit_log(f"无效的员工参数格式: {employee_arg}")
        _emit_log("请使用以下格式之一:")
        _emit_log("1. ALL - 更新所有员工")
        _emit_log("2. ['工号1', '工号2'] - JSON格式列表")
        _emit_log("3. 工号1,工号2 - 逗号分隔的字符串")
        raise ValueError(f"无效的员工参数格式: {employee_arg}")

def update_resume_jsons(employee_numbers, excel_data, base_dir="output", word_dir=""):
    """更新或补齐简历 JSON 的 AdditionInfo，并重算 SpecialInfo。

    返回本次实际新增/更新过的不同 JSON 文件数量。日志通过上下文回调输出，
    不修改全局 stdout；失败不覆盖旧有效文件，所有写盘使用原子替换。
    """
    resume_dir = os.path.join(base_dir, "modify_json")
    if not os.path.isdir(resume_dir):
        if word_dir:
            os.makedirs(resume_dir, exist_ok=True)
        else:
            _emit_log(f"简历JSON目录不存在: {resume_dir}")
            return 0

    emp_map = {}
    for emp in excel_data:
        key = normalize_emp_no(emp.get("EmpNo", ""))
        if key:
            normalized_emp = dict(emp)
            normalized_emp["EmpNo"] = key
            emp_map[key] = normalized_emp

    if employee_numbers == "ALL":
        target_emp_numbers = list(emp_map.keys())
    elif isinstance(employee_numbers, str):
        target_emp_numbers = normalize_emp_nos([employee_numbers])
    else:
        target_emp_numbers = normalize_emp_nos(employee_numbers)
    updated_files = set()

    # 1) 可选：从 Word 源文件重新解析指定人员，生成/刷新简历 JSON。
    if word_dir and os.path.isdir(word_dir):
        from package.functions import doc_2_json as dj
        from package.functions import doc_2_json_alter as dj_alt
        from package.functions import doc_converter as dc
        _emit_log(f"\n  - [INFO] 正在从Word文档更新简历JSON...")
        for root, dirs, files in os.walk(word_dir):
            dirs[:] = [d for d in dirs if d != "temp_converted" and not d.startswith("update_convert_")]
            for filename in files:
                if not filename.lower().endswith(('.doc', '.docx')) or filename.startswith('~$'):
                    continue
                stem = os.path.splitext(filename)[0]
                if '+' in stem:
                    file_emp = stem.split('+', 1)[0].strip()
                elif '_' in stem:
                    file_emp = stem.split('_', 1)[0].strip()
                else:
                    continue
                file_emp = normalize_emp_no(file_emp)
                if file_emp not in target_emp_numbers:
                    continue
                file_path = os.path.join(root, filename)
                _emit_log(f"  - 处理文件: {filename}")
                temp_root = None
                try:
                    processed_doc_path = file_path
                    if file_path.lower().endswith('.doc'):
                        _emit_log("  - 检测到doc格式文件，正在转换为docx...")
                        temp_root = tempfile.mkdtemp(prefix="update_convert_")
                        processed_doc_path = dc.convert_doc_to_docx(file_path, temp_root)
                        if not processed_doc_path or not os.path.isfile(processed_doc_path):
                            _emit_log(f"  - [ERROR] doc转换失败，跳过: {filename}")
                            continue
                    result = None
                    try:
                        raw = dj.extract_resume_universal(processed_doc_path)
                        if raw:
                            result = dj.convert_to_template_format(raw, file_emp)
                    except Exception as exc:
                        _emit_log(f"  - 主解析异常 {filename}: {type(exc).__name__}: {exc}")
                    if not isinstance(result, dict) or not check_json_data_validity(result):
                        if dj_alt:
                            try:
                                alt = dj_alt.extract_resume_alt(processed_doc_path, write_file=False)
                                if isinstance(alt, dict) and check_json_data_validity(alt):
                                    result = alt
                                    _emit_log(f"  - 备用解析生成有效数据: {filename}")
                            except Exception as exc:
                                _emit_log(f"  - 备用解析异常 {filename}: {exc}")
                    if not isinstance(result, dict) or not check_json_data_validity(result):
                        _emit_log(f"  - [ERROR] 解析结果无效，保留旧JSON: {filename}")
                        continue
                    person_name = next(iter(result.keys()), "未知人员")
                    json_filename = f"{file_emp}_{person_name}_人员简历.json"
                    json_file = os.path.join(resume_dir, json_filename)
                    atomic_write_json(json_file, result, indent=4)
                    updated_files.add(os.path.normcase(os.path.abspath(json_file)))
                    _emit_log(f"  - [OK] 已保存简历JSON: {json_filename}")
                except Exception as exc:
                    _emit_log(f"  - [ERROR] 处理文件 {filename} 时出错: {exc}")
                finally:
                    if temp_root:
                        shutil.rmtree(temp_root, ignore_errors=True)
    elif word_dir:
        _emit_log(f"  - [WARNING] 简历文件夹不存在: {word_dir}")

    # 2) 用 Excel 数据刷新所有匹配简历 JSON 的 AdditionInfo，并重算 SpecialInfo。
    _emit_log(f"\n  - [INFO] 正在更新简历JSON的AdditionInfo信息...")
    try:
        resume_names = [f for f in os.listdir(resume_dir) if f.endswith('.json')]
    except OSError as exc:
        _emit_log(f"  - [ERROR] 无法读取简历JSON目录: {exc}")
        return len(updated_files)
    for emp_no in target_emp_numbers:
        emp_data = emp_map.get(emp_no)
        if not emp_data:
            _emit_log(f"警告: 工号 {emp_no} 在Excel数据中未找到")
            continue
        matched = False
        for filename in resume_names:
            prefix = normalize_emp_no(filename.split('_', 1)[0])
            if prefix != emp_no:
                continue
            matched = True
            file_path = os.path.join(resume_dir, filename)
            try:
                with open(file_path, 'r', encoding='utf-8') as stream:
                    resume_data = json.load(stream)
                if not isinstance(resume_data, dict) or not resume_data:
                    _emit_log(f"  - [WARNING] 简历JSON为空或不是对象: {filename}")
                    continue
                changed = False
                for _person_name, person_data in resume_data.items():
                    if isinstance(person_data, dict):
                        person_data["AdditionInfo"] = dict(emp_data)
                        changed = True
                if not changed:
                    _emit_log(f"  - [WARNING] 未找到可更新的人员对象: {filename}")
                    continue
                atomic_write_json(file_path, resume_data, indent=2)
                updated_files.add(os.path.normcase(os.path.abspath(file_path)))
                _emit_log(f"  - [OK] 已更新简历JSON的AdditionInfo信息: {filename}")
                if has_special_info_module and process_special_info:
                    try:
                        if process_special_info(file_path):
                            _emit_log(f"  - [OK] 已更新简历JSON的特殊信息: {filename}")
                        else:
                            _emit_log(f"  - [WARNING] 特殊字段未生成或校验失败: {filename}")
                    except Exception as si_e:
                        _emit_log(f"  - [ERROR] 特殊字段处理出错: {filename} - {si_e}")
            except Exception as exc:
                _emit_log(f"  - [ERROR] 更新简历文件 {filename} 时出错: {exc}")
        if not matched:
            _emit_log(f"  - [WARNING] 未找到工号 {emp_no} 对应的简历JSON文件")

    return len(updated_files)


def check_json_data_validity(json_data):
        """验证JSON数据的有效性"""
        if not isinstance(json_data, dict) or len(json_data) == 0:
            return False
            
        person_key = next(iter(json_data.keys()))
        person_data = json_data.get(person_key, {})
        
        # 检查基本信息关键字段。旧版只检查“已经存在的字段”，缺字段会漏过。
        basic_info = person_data.get('BasicInfo', {}) if isinstance(person_data, dict) else {}
        required_basic_fields = ['Name', 'EmpNo', 'WorkYears',"GraduationTime","GraduationSchool","Major","HighestEducation","Department","Title","PersonalProfile"]
        if not isinstance(basic_info, dict) or not all(
                str(basic_info.get(field, "") or "").strip() for field in required_basic_fields):
            return False
        
        # 检查工作经历和项目经历是否有有效条目
        work_experience = person_data.get('WorkExperience', [])
        project_experience = person_data.get('ProjectExperience', [])
        
        # 检查工作经历是否有非空条目
        if not isinstance(work_experience, list) or not isinstance(project_experience, list):
            return False
        valid_work_exp = any(isinstance(exp, dict) and (exp.get('CompanyName') or exp.get('Position') or exp.get('JobDescription'))
                          for exp in work_experience)
        
        # 检查项目经历是否有有效条目
        valid_project_exp = any(isinstance(proj, dict) and (proj.get('ProjectName') or proj.get('ProjectRole') or proj.get('JobDescription'))
                            for proj in project_experience)
        
        # 至少需要有工作经历或项目经历的有效条目
        return valid_work_exp or valid_project_exp

def update_info_jsons(employee_numbers, excel_data, base_dir="output"):
    """
    更新信息JSON文件
    """
    info_dir = os.path.join(base_dir, "info_json")
    
    # 创建符合modify_json格式的数据
    modify_data = create_modify_json_format(excel_data)
    
    # 如果只更新特定员工，过滤modify_data
    if employee_numbers != "ALL":
        filtered_data = {}
        target_emp_numbers = normalize_emp_nos(employee_numbers)
        
        # 从modify_data中过滤出目标员工
        for name, data in modify_data.items():
            emp_no = data["AdditionInfo"].get("EmpNo", "").zfill(5)
            if emp_no in target_emp_numbers:
                filtered_data[name] = data
        
        modify_data = filtered_data
    
    # 保存更新后的信息JSON文件
    if modify_data:
        return save_json_files(modify_data, info_dir)
    return 0

def run_update(update_option, employee_arg, excel_file, word_dir="", base_dir="output", log_func=None):
    """执行特殊更新并返回结构化结果；GUI 与服务调用方使用此函数。

    log_func 通过 ContextVar 在本次调用上下文内接收日志，不会替换全局 stdout。
    抛出异常表示参数/环境等前置失败；单文件解析/写回错误按现有约定记录日志并继续。
    """
    token = _LOG_HANDLER.set(log_func) if log_func is not None else None
    try:
        if update_option not in (1, 2, 3):
            raise ValueError("更新方式必须是 1、2 或 3")
        if not excel_file or not os.path.isfile(excel_file):
            raise FileNotFoundError(f"Excel文件不存在: {excel_file}")
        employee_numbers = parse_employee_numbers(str(employee_arg))
        _emit_log(f"开始更新，选项: {update_option}, 员工: {employee_numbers}")
        _emit_log("读取Excel数据中...")
        excel_data = convert_excel_to_json(excel_file)
        if not excel_data:
            raise RuntimeError("没有成功读取Excel数据，请检查工作表名、表头和数据")
        resume_updated = info_updated = 0
        if update_option in (1, 3):
            _emit_log("更新简历JSON文件...")
            resume_updated = update_resume_jsons(
                employee_numbers, excel_data, base_dir=base_dir, word_dir=word_dir or "",
            )
            _emit_log(f"简历JSON更新数量: {resume_updated}")
        if update_option in (2, 3):
            _emit_log("更新信息JSON文件...")
            info_updated = update_info_jsons(employee_numbers, excel_data, base_dir=base_dir)
            _emit_log(f"人员信息JSON更新数量: {info_updated}")
        total_updated = resume_updated + info_updated
        _emit_log(f"\n更新完成！共更新 {total_updated} 个文件")
        return {
            "success": total_updated > 0,
            "updated_total": total_updated,
            "resume_updated": resume_updated,
            "info_updated": info_updated,
            "update_option": update_option,
        }
    finally:
        if token is not None:
            _LOG_HANDLER.reset(token)


def main(argv=None):
    # 解析命令行参数
    parser = argparse.ArgumentParser(description="更新特定人员的JSON文件")
    parser.add_argument("update_option", type=int, choices=[1, 2, 3],
                       help="更新选项: 1-只更新简历json, 2-只更新信息json, 3-两者都更新")
    parser.add_argument("employee_numbers",
                       help="更新人员工号，支持ALL或列表格式如['07003','02794']或逗号分隔如07003,02794")
    parser.add_argument("--excel", default=os.path.join("input", "技术人员名单-11月.xlsx"),
                       help="人员基本信息文件路径")
    parser.add_argument("--word", default="", help="简历文件夹路径")
    args = parser.parse_args(argv)
    try:
        result = run_update(
            args.update_option, args.employee_numbers, args.excel,
            word_dir=args.word, base_dir=os.path.join(os.getcwd(), "output"),
        )
        return 0 if result["success"] else 1
    except Exception as exc:
        _emit_log(f"错误: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
