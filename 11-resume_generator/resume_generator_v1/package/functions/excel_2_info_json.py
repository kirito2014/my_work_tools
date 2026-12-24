import os
import json
import sys
import math

# 添加项目根目录到Python路径
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

# 导入ExcelReader类
from package.utils.excel_reader import ExcelReader
from package.utils.safety import atomic_write_json, normalize_emp_no


def _is_blank_cell(value):
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return isinstance(value, str) and value.strip().lower() in ("nan", "nat")

def translate_headers(excel_headers):
    """
    将Excel表头翻译为标准键名
    """
    # 定义表头映射关系
    header_mapping = {
        "员工编号": "EmpNo",
        "工作名": "Name",
        "管理关系一级部门": "DepartmentLevel1",
        "管理关系二级部门": "DepartmentLevel2",
        "岗位": "Position",
        "专业职类": "JobCategory",
        "职类": "JobCategory",
        "专业级别": "ProfessionalLevel",
        "公司邮箱": "CompanyEmail",
        "入职日期": "EntryDate",
        "初次入职日期": "FirstEntryDate",
        "司龄": "CompanyYears",
        "工龄": "WorkYears",
        "缴纳公司": "PaymentCompany",
        "base地": "BaseLocation",
        "性别": "Gender",
        "出生日期": "BirthDate",
        "年龄": "Age",
        "政治面貌": "PoliticalStatus",
        "证件号码": "IDNumber",
        "籍贯": "NativePlace",
        "联系方式": "PhoneNumber",
        "手机号码": "PhoneNumber",
        "毕业日期": "GraduationTime",
        "毕业院校": "GraduationSchool",
        "学历": "HighestEducation",
        "专业": "Major",
        "合同签订法人": "ContractLegalPerson",
        "任职状态": "EmploymentStatus"
    }
    
    # 返回翻译后的键名列表
    return [header_mapping.get(header, header) for header in excel_headers]

def convert_excel_to_json(excel_file_path, sheet_name="数据-人事花名册导出"):
    """
    读取Excel文件并转换为JSON格式
    """
    try:
        # 创建ExcelReader实例
        reader = ExcelReader(excel_file_path)
        
        # 读取Excel数据
        data = reader.read_excel(sheet_name)
        headers = data["headers"]
        rows = data["data"]
        
        # 翻译表头为标准键名
        translated_headers = translate_headers(headers)
        
        # 转换每行数据为字典
        result_list = []
        for row in rows:
            row_dict = {}
            for i, value in enumerate(row):
                if i < len(translated_headers):
                    # 处理空值
                    if _is_blank_cell(value):
                        value = ""
                    elif isinstance(value, str):
                        value = value.strip()
                    value_str = str(value)
                    # 如果是EmpNo字段且是数字，格式化为5位数
                    if translated_headers[i] == "EmpNo" and value_str.strip().isdigit():
                        value_str = value_str.strip().zfill(5)
                    # 保留原始Name值（包含数字）用于文件名
                    row_dict[translated_headers[i]] = value_str
            result_list.append(row_dict)
        
        return result_list
    
    except Exception as e:
        print(f"读取Excel文件并转换为JSON时出错: {e}")
        import traceback
        traceback.print_exc()
        return []

def create_modify_json_format(employee_data):
    """
    创建符合modify_json格式的数据
    """
    modify_data = {}
    
    for emp in employee_data:
        emp_no = emp.get("EmpNo", "")
        # 使用原始姓名作为键名（包含数字）
        original_name = emp.get("Name", "未知")
        
        # 构建AdditionInfo字典，确保其中的Name字段不包含数字
        addition_info = {}
        for key, value in emp.items():
            if key == "Name":
                # 去除Name字段中的数字
                value = ''.join([char for char in str(value) if not char.isdigit()])
            elif key == "EmpNo":
                value = normalize_emp_no(value)
            addition_info[key] = value
        
        # 按照modify_json格式组织数据
        modify_data[original_name] = {
            "AdditionInfo": addition_info
        }
    
    return modify_data

def save_json_files(modify_data, output_dir):
    """原子保存 JSON 文件，返回实际写盘成功的数量。"""
    os.makedirs(output_dir, exist_ok=True)
    saved = 0
    for name, data in modify_data.items():
        # 从AdditionInfo中获取工号和姓名，并将工号格式化为5位数（补齐前导零）
        emp_no = data["AdditionInfo"].get("EmpNo", "未知工号")
        if emp_no != "未知工号" and emp_no.isdigit():
            emp_no = emp_no.zfill(5)
        filename = os.path.join(output_dir, f"{emp_no}_{name}_人员信息.json")
        try:
            atomic_write_json(filename, data, indent=2)
            saved += 1
            print(f"[OK] 已保存信息JSON: {emp_no}_{name}_人员信息.json")
        except Exception as e:
            print(f"[ERROR] 保存 {emp_no}_{name}_人员信息.json 时出错: {e}")
    return saved


def main(excel_file_path=None):
    """读取人员 Excel 并写 info_json，返回成功写盘数量。

    可由 GUI 直接传路径调用，不依赖修改全局 sys.argv；失败通过异常向上传播，
    由命令行入口转换成退出码、由 GUI 显示为失败而不是“完成”。
    """
    if not excel_file_path:
        excel_file_path = (sys.argv[1] if len(sys.argv) > 1
                           else os.path.join("input", "技术人员名单-11月.xlsx"))
        if len(sys.argv) <= 1:
            print(f"未指定Excel文件路径，使用默认路径: {excel_file_path}")
    if not os.path.exists(excel_file_path):
        raise FileNotFoundError(f"Excel文件不存在: {excel_file_path}")

    output_dir = os.path.join(os.getcwd(), "output", "info_json")
    print("开始处理Excel文件...")
    employee_data = convert_excel_to_json(excel_file_path)
    if not employee_data:
        raise ValueError("Excel中没有成功转换任何人员数据，请检查工作表名、表头和数据")
    print(f"成功转换 {len(employee_data)} 条员工数据")
    modify_data = create_modify_json_format(employee_data)
    saved_count = save_json_files(modify_data, output_dir)
    if saved_count == 0:
        raise RuntimeError("人员信息JSON全部保存失败，请检查输出目录权限")
    print(f"\n处理完成！所有JSON文件已保存到: {output_dir}")
    return saved_count


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"错误: {exc}")
        sys.exit(1)
