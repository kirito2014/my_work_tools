import os,sys
import json
from datetime import datetime
from docxtpl import DocxTemplate, InlineImage
from docx.shared import Mm

# 处理PyInstaller打包后的路径问题
if getattr(sys, 'frozen', False):
    # 打包后的环境
    base_dir = os.path.dirname(sys.executable)
    # 确保工作目录设置为当前目录（exe所在目录）
    os.chdir(base_dir)
else:
    # 开发环境
    current_file = os.path.abspath(__file__)
    current_dir = os.path.dirname(current_file)
    parent_dir = os.path.dirname(current_dir)
    base_dir = os.path.dirname(parent_dir)
    sys.path.append(base_dir)
if base_dir not in sys.path:
    sys.path.append(base_dir)
from package.utils.safety import atomic_write_json
# print(f"当前文件路径: {current_file}")
# print(f"当前目录: {current_dir}")
# print(f"父级目录: {parent_dir}")
# print(f"项目根目录: {project_root}")
# print(f"Python搜索路径: {sys.path}")

# 导入 Doc 转 JSON 的模块
dj = None
try:
    # 尝试直接导入
    import doc_2_json as dj
except ImportError:
    try:
        # 尝试相对导入
        from . import doc_2_json as dj
    except ImportError:
        try:
            # 尝试绝对导入
            import package.functions.doc_2_json as dj
        except ImportError:
                # 最后的尝试：动态加载文件
                import importlib.util
                import sys
                dj_file_path = os.path.join(current_dir, "doc_2_json.py")
                if os.path.exists(dj_file_path):
                    spec = importlib.util.spec_from_file_location("doc_2_json", dj_file_path)
                    dj = importlib.util.module_from_spec(spec)
                    sys.modules["doc_2_json"] = dj
                    spec.loader.exec_module(dj)
                    print(f"通过动态加载成功导入 doc_2_json.py 文件: {dj_file_path}")
                else:
                    print(f"错误: 未找到 doc_2_json.py 文件在路径: {dj_file_path}")
                    sys.exit(1)

if dj is None:
    print("错误: 未能导入 doc_2_json 模块")
    sys.exit(1)

# 导入备用的 Doc 转 JSON 模块（改进版）
dj_alter = None
try:
    # 尝试直接导入
    import doc_2_json_alter as dj_alter
except ImportError:
    try:
        # 尝试相对导入
        from . import doc_2_json_alter as dj_alter
    except ImportError:
        try:
            # 尝试绝对导入
            import package.functions.doc_2_json_alter as dj_alter
        except ImportError:
                # 最后的尝试：动态加载文件
                import importlib.util
                import sys
                dj_alter_file_path = os.path.join(current_dir, "doc_2_json_alter.py")
                if os.path.exists(dj_alter_file_path):
                    spec = importlib.util.spec_from_file_location("doc_2_json_alter", dj_alter_file_path)
                    dj_alter = importlib.util.module_from_spec(spec)
                    sys.modules["doc_2_json_alter"] = dj_alter
                    spec.loader.exec_module(dj_alter)
                    print(f"通过动态加载成功导入 doc_2_json_alter.py 文件: {dj_alter_file_path}")
                else:
                    print(f"警告: 未找到 doc_2_json_alter.py 文件在路径: {dj_alter_file_path}")

if dj_alter is None:
    print("警告: 未能导入 doc_2_json_alter 模块，将无法使用备用提取功能")


import re


# 只有这些模板上下文键会参与 |round / |int 数值过滤器或项目时长除法。
# 工号、证件号、手机号、日期、编号等不在其中，必须保留字符串及前导零。
NUMERIC_TEMPLATE_FIELDS = {
    "age", "work", "years", "dur",              # key_map_convert 后的短键
    "Age", "WorkYears", "CompanyYears", "Duration",  # 兼容直接传长键上下文
}


def _coerce_numeric_field(value):
    """把模板需要数值运算的字段转为 int/float；解析失败保持原值。"""
    if isinstance(value, bool) or isinstance(value, (int, float)):
        return value
    if not isinstance(value, str):
        return value
    text = value.strip()
    # 兼容“35岁 / 10年 / 8.5年”等仅带常见中文单位的纯数字值。
    match = re.fullmatch(r"([+-]?\d+(?:\.\d+)?)\s*(?:岁|年|月)?", text)
    if not match:
        return value
    number_text = match.group(1)
    try:
        if "." in number_text:
            return float(number_text)
        return int(number_text)
    except ValueError:
        return value


def sanitize_template_data(data, parent_key=None):
    """深拷贝模板上下文，仅对数值过滤器字段做受控类型转换。

    普通字符串保持原样，尤其 ``07003`` 员工号、证件号、手机号、日期不得被
    自动 int 化；``age/work/years/dur`` 是模板里实际用了 round/int/除法的字段，
    需为 int/float，否则 Jinja 会报 ``type str doesn't define __round__``。
    """
    if isinstance(data, dict):
        return {key: sanitize_template_data(value, key) for key, value in data.items()}
    if isinstance(data, list):
        return [sanitize_template_data(item, parent_key) for item in data]
    if parent_key in NUMERIC_TEMPLATE_FIELDS:
        return _coerce_numeric_field(data)
    return data


def generate_resume_from_json(person_data, template_path, output_folder, person_name, bankname=None, merge_to_single_file=False, photo=None):
    """
    根据JSON数据和Word模板生成简历文档。

    :param person_data: 单个人员的数据（字典格式）。
    :param template_path: Word模板文件路径。
    :param output_folder: 输出文件夹路径。
    :param person_name: 人员姓名。
    :param bankname: 银行名称，用于文件名前缀。
    :param merge_to_single_file: 是否合并到单个Excel文件（仅对Excel模板有效）。
    :param photo: 可选的 PreparedPhoto（package.utils.resume_photo）；仅 Word 模板使用。
    :return: 生成的简历文件路径。
    """

 
    #todo:添加对xlsx文件的支持,并渲染到模板中，需要判断传入的文件格式
    try:
        # 检查模板文件格式
        if template_path.lower().endswith('.xlsx'):
            # 使用Excel模板批量处理功能（合并到同一文件）
            try:
                from . import render_2_excel as r2e
            except ImportError:
                try:
                    import render_2_excel as r2e
                except ImportError:
                    print("错误: 未找到 render_2_excel.py 文件")
                    return None
            
            # 创建临时目录存放单个JSON文件
            import tempfile
            temp_dir = tempfile.mkdtemp()
            temp_json_file = os.path.join(temp_dir, f"{person_name}_temp.json")
            
            # 将person_data保存为JSON文件
            try:
                with open(temp_json_file, 'w', encoding='utf-8') as f:
                    json.dump({person_name: person_data}, f, ensure_ascii=False, indent=4)
            except Exception as e:
                print(f"创建临时JSON文件失败: {str(e)}")
                import shutil
                shutil.rmtree(temp_dir, ignore_errors=True)
                return None
            
            # 使用批量生成功能，合并到同一文件
            try:
                success_count, failed_count = r2e.batch_generate_resumes_excel(
                    temp_dir, template_path, bankname, 
                    person_names=[person_name], 
                    merge_to_single_file=merge_to_single_file
                )
                
                # 清理临时目录
                import shutil
                shutil.rmtree(temp_dir, ignore_errors=True)
                
                if success_count > 0:
                    # 返回输出目录路径（实际文件由batch_generate_resumes_excel生成）
                    output_folder = os.path.join(os.getcwd(), "output", bankname)
                    print(f"{person_name} 简历已批量生成 (Excel格式)，保存到: {output_folder}")
                    return output_folder
                else:
                    print(f"{person_name} 简历生成失败")
                    return None
                    
            except Exception as e:
                # 清理临时目录
                import shutil
                shutil.rmtree(temp_dir, ignore_errors=True)
                print(f"{person_name} 批量生成Excel简历时出错: {str(e)}")
                return None
        
        sanitized_data = sanitize_template_data(person_data)

        # 加载Word模板
        doc = DocxTemplate(template_path)

        render_context = sanitized_data
        if photo is not None:
            # 不裁切、不拉伸；宽高由照片模块按原比例限制在模板照片位最大范围内。
            render_context["photo"] = InlineImage(
                doc,
                str(photo.prepared_path),
                width=Mm(photo.width_mm),
                height=Mm(photo.height_mm),
            )

        # 渲染模板
        doc.render(render_context)

        # 生成文件名
        current_date = datetime.now().strftime("%Y%m%d")
        output_filename = f"{bankname}人员简历_{person_name}_{current_date}.docx"
        output_path = os.path.join(output_folder, output_filename)

        # 如果文件已存在，则删除
        if os.path.exists(output_path):
            os.remove(output_path)

        # 保存生成的文档
        doc.save(output_path)
        print(f"{person_name} 简历已生成,保存到: {os.path.abspath(output_path)}")
        
        # 特殊处理：如果在PyInstaller临时目录中，提示用户文件实际位置
        if getattr(sys, 'frozen', False) and 'TEMP' in output_path.upper():
            actual_output_path = os.path.join(os.getcwd(), 'output', bankname, os.path.basename(output_path))
            print(f"[注意] 实际输出位置: {actual_output_path}")
            
        return output_path

    except Exception as e:
        # 使用更安全的方式打印错误信息，避免f-string格式化问题
        print(f"{person_name} 生成简历时出错: {str(e)}")
        return None


def create_output_folder(output_folder):
    """
    创建输出文件夹。

    :param output_folder: 输出文件夹路径。
    :return: None
    """
    # 确保使用绝对路径
    if not os.path.isabs(output_folder):
        output_folder = os.path.join(os.getcwd(), output_folder)
        
    if not os.path.exists(output_folder):
        os.makedirs(output_folder)
        print(f"输出文件夹已创建: {os.path.abspath(output_folder)}")
    else:
        print(f"输出文件夹已存在: {os.path.abspath(output_folder)}")

def check_json_data_validity(json_data):
    """
    检查JSON数据是否有效，确保重要字段不为空
    
    :param json_data: JSON数据字典
    :return: tuple (is_valid, missing_info) - (是否有效, 缺失信息描述)
    """
    if not json_data or not isinstance(json_data, dict):
        return False, "JSON数据为空或格式错误"
    
    person_name = list(json_data.keys())[0] if json_data else None
    if not person_name:
        return False, "未找到人员姓名"
    
    person_data = json_data.get(person_name, {})
    
    # 检查基本信息中的重要字段
    basic_info = person_data.get("BasicInfo", {})
    critical_basic_fields = ["Name", "EmpNo", "WorkYears"]
    missing_basic_fields = [field for field in critical_basic_fields if not basic_info.get(field, "").strip()]
    
    # 检查工作经历
    work_experience = person_data.get("WorkExperience", [])
    if work_experience:
        # 检查是否所有工作经历条目都为空
        all_empty_work_exp = True
        for exp in work_experience:
            if any(exp.get(field, "").strip() for field in ["Company", "StartTime", "EndTime", "Position"]):
                all_empty_work_exp = False
                break
        if all_empty_work_exp:
            return False, "工作经历存在但所有条目为空"
    
    # 检查项目经历
    project_experience = person_data.get("ProjectExperience", [])
    if project_experience:
        # 检查是否所有项目经历条目都为空
        all_empty_project_exp = True
        for exp in project_experience:
            if any(exp.get(field, "").strip() for field in ["ProjectName", "StartTime", "EndTime", "Description"]):
                all_empty_project_exp = False
                break
        if all_empty_project_exp:
            return False, "项目经历存在但所有条目为空"
    
    # 如果有缺失的基本信息字段，返回无效
    if missing_basic_fields:
        return False, f"基本信息缺失关键字段: {', '.join(missing_basic_fields)}"
    
    return True, "数据有效"


def process_json_data(json_data, template_path, input_file, output_folder, person_names="all", bankname=None, photo_library=None):
    """
    修改后的处理函数：
    1. 强制更新机制：始终删除已存在的JSON并重新生成
    2. 前置文件检查：先验证Doc/Docx和模板文件存在性
    3. 增强错误处理链
    4. 支持input_file为None的情况（批量生成场景）
    """
    try:
        # 确保JSON文件所在目录存在
        json_dir = os.path.dirname(json_data)
        if not os.path.exists(json_dir):
            os.makedirs(json_dir)
            print(f"[INFO] 已创建JSON目录：{json_dir}")
        
        # ========== 前置检查阶段 ========== 
        # 验证模板文件存在性
        if not os.path.isfile(template_path):
            print(f"[ERROR] 关键错误：模板文件不存在 {os.path.abspath(template_path)}")
            return False
        
        # 检查模板文件格式
        template_ext = os.path.splitext(template_path)[1].lower()
        if template_ext not in ['.docx', '.xlsx']:
            print(f"[ERROR] 不支持的模板格式: {template_ext}。仅支持.docx和.xlsx格式。")
            return False
            
        # 验证Doc/Docx文件存在性（仅在input_file不为None时检查）
        if input_file is not None and not os.path.isfile(input_file):
            print(f"[ERROR] 关键错误：Doc/Docx源文件不存在 {os.path.abspath(input_file)}")
            return False

        # 验证模板文件存在性
        if not os.path.isfile(template_path):
            print(f"[ERROR] 关键错误：模板文件不存在 {os.path.abspath(template_path)}")
            return False

        # ========== 数据准备阶段 ========== 
        # 只有当input_file不为None时，才执行JSON生成逻辑
        if input_file is not None:
            # 强制删除已存在的JSON文件
            if os.path.exists(json_data):
                try:
                    os.remove(json_data)
                    print(f"[DELETE] 已清除旧版JSON文件：{json_data}")
                except Exception as e:
                    print(f"[ERROR] 删除旧JSON文件失败：{str(e)}")
                    return False

            # 处理Doc/Docx生成新JSON
            print("\n[INFO] 正在转换Doc/Docx数据...")
            
            # 检查文件类型，如果是doc格式则先转换为docx
            processed_doc_path = input_file
            if input_file.lower().endswith('.doc'):
                print(f"检测到doc格式文件: {input_file}")
                # 创建临时目录存储转换后的文件
                temp_dir = os.path.join(os.path.dirname(input_file), "temp_converted")
                os.makedirs(temp_dir, exist_ok=True)
                # 转换doc到docx
                try:
                    from . import doc_converter as dc
                except ImportError:
                    try:
                        import doc_converter as dc
                    except ImportError:
                        print("错误: 未找到 doc_converter.py 文件")
                        return False
                processed_doc_path = dc.convert_doc_to_docx(input_file, temp_dir)
            elif not input_file.lower().endswith('.docx'):
                print(f"[ERROR] 不支持的文件格式: {input_file}。仅支持.doc和.docx格式。")
                return False

            # 提取原始数据
            raw_resume_data = dj.extract_resume_universal(processed_doc_path)
            if not raw_resume_data:
                print("[ERROR] Doc/Docx提取数据失败，请检查文档格式")
                return False

            # 从文件名中提取工号
            emp_no = dj.extract_emp_no_from_filename(input_file)
            
            # 转换为模板格式
            result = dj.convert_to_template_format(raw_resume_data, emp_no)
            if not result:
                print("[ERROR] Doc/Docx转换JSON失败，请检查文档数据格式")
                return False

            # 检查生成的JSON数据是否有效
            is_valid, missing_info = check_json_data_validity(result)
            if not is_valid and dj_alter:
                print(f"[WARNING] JSON数据验证失败：{missing_info}")
                print("[INFO] 尝试使用备用提取方式(doc_2_json_alter)重新生成...")
                
                try:
                    # 内存模式：备用只返回数据，验证通过后统一写 GUI/调用方目标。
                    alt_result = dj_alter.extract_resume_alt(processed_doc_path, write_file=False)
                    if isinstance(alt_result, dict) and alt_result:
                        is_alt_valid, alt_missing_info = check_json_data_validity(alt_result)
                        if is_alt_valid:
                            result = alt_result
                            is_valid = True
                            print("[OK] 备用方式生成了有效数据")
                        else:
                            print(f"[WARNING] 备用提取方式生成的数据仍然存在问题：{alt_missing_info}")
                    else:
                        print("[ERROR] 备用提取方式失败")
                except Exception as e:
                    print(f"[ERROR] 使用备用提取方式时出错：{str(e)}")
            if not is_valid:
                print(f"[ERROR] JSON数据验证失败：{missing_info}")
                return False
            try:
                atomic_write_json(json_data, result, indent=4)
                print(f"[OK] 已生成新版JSON文件：{json_data}")
            except Exception as e:
                print(f"[ERROR] JSON文件保存失败：{str(e)}")
                return False
        else:
            # 如果input_file为None，说明是批量生成模式，直接使用已有JSON文件
            print(f"\n[INFO] 批量生成模式：使用现有JSON文件 {os.path.basename(json_data)}")
            if not os.path.exists(json_data):
                print(f"[ERROR] JSON文件不存在：{json_data}")
                return False

        # ========== 简历生成阶段 ========== 
        print("\n[INFO] 开始生成简历文档...")
        with open(json_data, 'r', encoding='utf-8') as f:
            data = json.load(f)
            
            if not data:
                print("[ERROR] JSON数据为空，终止流程")
                return False
            
            # 从文件名中提取工号，用于匹配info_json中的信息
            json_filename = os.path.basename(json_data)
            # 假设文件名格式为"工号_姓名_人员简历.json"，提取工号
            emp_no = json_filename.split('_')[0]
            
            # 尝试从info_json目录加载对应工号的额外信息
            # 直接使用项目根目录路径
            info_json_dir = os.path.join(os.getcwd(), "output", "info_json")
            # 从json_filename中提取姓名
            name_part = json_filename.split('_')[1]
            # 构建正确格式的info_json文件路径：工号_姓名_人员信息.json
            info_json_file = os.path.join(info_json_dir, f"{emp_no}_{name_part}_人员信息.json")
            additional_info = None

            # 动态获取处理人员名单
            valid_names = []
            if person_names == "all":
                valid_names = list(data.keys())
                print(f"[INFO] 检测到需处理全部 {len(valid_names)} 位人员")
            else:
                valid_names = [name for name in person_names if name in data]
                print(f"[INFO] 指定处理 {len(valid_names)} 位人员，过滤无效名称 {len(person_names)-len(valid_names)} 个")

            # 构建"数据key -> 导出文件用姓名"的映射：
            # JSON最外层键有时会丢失姓名中的数字（例如来自docx文档内容提取时被清理过），
            # 但按约定这类JSON是"一人一文件"，文件名里的姓名（name_part）才是准确、
            # 和json文件保持一致的来源，因此单人文件时优先用文件名里的姓名导出；
            # 若一个文件里有多个人员（无法从单一文件名区分），则回退用字典key，行为不变
            if len(valid_names) == 1 and name_part:
                export_name_map = {valid_names[0]: name_part}
            else:
                export_name_map = {name: name for name in valid_names}

            # 确保输出文件夹使用绝对路径
            if not os.path.isabs(output_folder):
                output_folder = os.path.join(base_dir, output_folder)
            
            # 创建输出目录（自动处理已存在情况）
            create_output_folder(output_folder)

            # 批量生成文档
            success_count = 0
            
            # 检查模板文件格式，如果是Excel则使用批量合并功能
            if template_path.lower().endswith('.xlsx') and len(valid_names) > 1:
                print(f"[INFO] 检测到Excel模板和多个人员，使用批量合并功能")
                
                # 创建临时目录存放JSON文件
                import tempfile
                temp_dir = tempfile.mkdtemp()
                
                try:
                    # 为每个人员创建单独的JSON文件
                    for person_name in valid_names:
                        person_data = {person_name: data[person_name]}
                        temp_json_file = os.path.join(temp_dir, f"{person_name}.json")
                        
                        with open(temp_json_file, 'w', encoding='utf-8') as f:
                            json.dump(person_data, f, ensure_ascii=False, indent=4)
                    
                    # 使用批量生成功能
                    try:
                        from . import render_2_excel as r2e
                    except ImportError:
                        try:
                            import render_2_excel as r2e
                        except ImportError:
                            print("错误: 未找到 render_2_excel.py 文件")
                            success_count = 0
                            return False

                    # 调用批量生成函数
                    batch_success, batch_failed = r2e.batch_generate_resumes_excel(
                        temp_dir, template_path, bankname, 
                        person_names=valid_names, 
                        merge_to_single_file=True
                    )
                    
                    success_count = batch_success
                    
                    # 清理临时目录
                    import shutil
                    shutil.rmtree(temp_dir, ignore_errors=True)
                    
                except Exception as e:
                    print(f"[ERROR] 批量生成Excel简历时出错: {str(e)}")
                    # 清理临时目录
                    import shutil
                    shutil.rmtree(temp_dir, ignore_errors=True)
                    success_count = 0
            else:
                # Word模板或单个人员，使用原有逻辑
                for person_name in valid_names:
                    export_name = export_name_map.get(person_name, person_name)
                    prepared_photo = None
                    if photo_library is not None:
                        # 照片是渲染期附件：只使用已转换在内存中的数据，不写入简历 JSON。
                        prepared_photo = photo_library.prepare_for_person(emp_no, export_name)
                    output_path = generate_resume_from_json(
                        data[person_name],
                        template_path,
                        output_folder,
                        export_name,
                        bankname,
                        photo=prepared_photo,
                    )
                    if output_path: 
                        success_count += 1

            # 生成统计报告
            print("\n" + "="*40)
            print(f"[OK] 处理完成！成功率 {success_count}/{len(valid_names)}")
            print(f"[INFO] 输出路径：{os.path.abspath(output_folder)}")
            if len(valid_names) > success_count:
                print("[WARNING] 失败详情请查看上方错误提示")
            return bool(valid_names) and success_count == len(valid_names)

    except Exception as e:
        print(f"\n[ERROR] 全局异常：{str(e)}")
        import traceback
        traceback.print_exc()
        return False


# 配置文件（示例）
if __name__ == "__main__":
    # 检查命令行参数
    if len(sys.argv) < 4:
        print("用法: python render_from_docx.py <docx文件路径> <模板文件路径> <银行名称>")
        sys.exit(1)
        
    docx_file = sys.argv[1]
    template_file = sys.argv[2]
    bankname = sys.argv[3]
    
    # 根据bankname设置输出目录，使用base_dir确保在打包环境中正确
    output_dir = os.path.join(base_dir, "output", bankname)
    
    # 从文件名提取工号和姓名，生成不带temp标识的JSON文件名
    base_name = os.path.splitext(os.path.basename(docx_file))[0]
    # 假设文件名格式为"工号+姓名+工作简历"，提取工号和姓名
    parts = base_name.split('+')
    if len(parts) >= 2:
        emp_no = parts[0]
        name = parts[1]
        # 生成不带temp标识的JSON文件名，格式为"工号_姓名_人员简历.json"
        json_filename = f"{emp_no}_{name}_人员简历.json"
    else:
        # 如果文件名格式不符合预期，则使用原文件名但移除temp标识
        json_filename = f"{base_name}.json"
    # 设置JSON文件路径为output/modify_json目录，使用base_dir确保在打包环境中正确
    json_file = os.path.join(base_dir, "output", "modify_json", json_filename)

    process_json_data(
        json_data=json_file,
        template_path=template_file,
        input_file=docx_file,
        output_folder=output_dir,
        person_names="all",  # 可改为["张三", "李四"]指定人员
        bankname=bankname,
    )
