import os
import json
import sys
import traceback
import math

# 添加项目根目录到Python路径
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

# 导入ExcelReader类
from package.utils.excel_reader import ExcelReader
from package.utils.file_helper import create_dirs, write_file
from package.utils.safety import normalize_emp_no

def get_employee_info(excel_file_path, sheet_name=None):
    """从首个/指定工作表读取员工编号、姓名、一二级部门。

    使用 openpyxl/xlrd，不再引入 pandas/numpy，降低打包体积和启动内存。
    """
    print(f"正在处理Excel文件: {excel_file_path}")
    try:
        reader = ExcelReader(excel_file_path)
        sheet = reader.read_excel(sheet_name) if sheet_name else reader.read_first_sheet()
        headers = ["" if value is None else str(value).strip() for value in sheet["headers"]]
        rows = sheet["data"]
        print(f"成功读取Excel文件，共 {len(rows)} 行数据，列数: {len(headers)}")
        print("Excel文件中的列名:")
        for i, col in enumerate(headers):
            print(f"  {i}. '{col}'")

        keyword_mappings = {
            'EmpNo': ['员工编号', '工号', 'EmpNo', '编号', 'NO', 'no'],
            'JobName': ['工作名', '姓名', 'Name', 'name', '员工姓名'],
            'Level1Dept': ['管理关系一级部门', '一级部门', 'Level1Dept', '部门1'],
            'Level2Dept': ['管理关系二级部门', '二级部门', 'Level2Dept', '部门2'],
        }
        columns = {field: None for field in keyword_mappings}
        for column_index, column_name in enumerate(headers):
            for field, keywords in keyword_mappings.items():
                if columns[field] is not None:
                    continue
                if any(keyword in column_name for keyword in keywords):
                    columns[field] = column_index
                    print(f"  列 '{column_name}' 匹配字段 '{field}'")
        if columns['EmpNo'] is None:
            print("警告: 未找到员工编号列，尝试使用第一列")
            columns['EmpNo'] = 0
        if columns['JobName'] is None and len(headers) > 1:
            print("警告: 未找到工作名列，尝试使用第二列")
            columns['JobName'] = 1

        def cell_text(row, index):
            if index is None or index >= len(row):
                return ""
            value = row[index]
            if value is None:
                return ""
            if isinstance(value, float) and math.isnan(value):
                return ""
            text = str(value).strip()
            return "" if text.lower() in ("nan", "nat") else text

        employee_list = []
        for row in rows:
            raw_emp_no = row[columns['EmpNo']] if columns['EmpNo'] < len(row) else None
            emp_no = normalize_emp_no(raw_emp_no)
            if not emp_no:
                continue
            employee_list.append({
                "EmpNo": emp_no,
                "JobName": cell_text(row, columns['JobName']),
                "Level1Dept": cell_text(row, columns['Level1Dept']),
                "Level2Dept": cell_text(row, columns['Level2Dept']),
            })

        unique_employees = {}
        for emp in employee_list:
            emp_no = emp.get("EmpNo", "")
            if emp_no and emp_no not in unique_employees:
                unique_employees[emp_no] = emp
        employee_list = list(unique_employees.values())
        print(f"成功提取 {len(employee_list)} 条有效员工信息")
        return employee_list
    except Exception as e:
        print(f"读取Excel文件并提取员工信息时出错: {str(e)}")
        traceback.print_exc()
        return []


def save_employee_list(employee_list, output_file):
    """
    保存员工列表到文件
    
    Args:
        employee_list: 员工信息列表
        output_file: 输出文件路径
    
    Returns:
        是否保存成功
    """
    try:
        # 确保输出目录存在
        output_dir = os.path.dirname(output_file)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir)
            print(f"创建目录: {output_dir}")
        
        # 保存为JSON格式
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(employee_list, f, ensure_ascii=False, indent=2)
        
        print(f"成功保存员工列表到: {output_file}")
        print(f"共保存 {len(employee_list)} 条员工信息")
        
        # 输出部门统计信息
        if employee_list:
            level1_depts = {}
            for emp in employee_list:
                level1 = emp.get("Level1Dept", "")
                if level1:
                    if level1 not in level1_depts:
                        level1_depts[level1] = set()
                    level2 = emp.get("Level2Dept", "")
                    if level2:
                        level1_depts[level1].add(level2)
            
            print(f"\n部门统计:")
            for dept in sorted(level1_depts.keys()):
                level2_count = len(level1_depts[dept])
                dept_emps = [emp for emp in employee_list if emp.get("Level1Dept") == dept]
                print(f"  {dept}: {len(dept_emps)} 人, {level2_count} 个二级部门")
        
        return True
    except Exception as e:
        print(f"[ERROR] 保存员工列表时出错: {str(e)}")
        traceback.print_exc()
        return False

def main():
    print("\n===== 员工信息提取工具 =====")
    
    # 获取当前脚本的绝对路径
    script_dir = os.path.dirname(os.path.abspath(__file__))
    
    # 处理PyInstaller打包后的路径
    if getattr(sys, 'frozen', False):
        base_dir = os.path.dirname(sys.executable)
        # 切换工作目录到EXE所在目录
        os.chdir(base_dir)
    else:
        base_dir = script_dir
    
    # 允许用户通过命令行参数指定Excel文件路径
    if len(sys.argv) > 1:
        excel_file_path = sys.argv[1]
        # 如果是相对路径，相对于当前工作目录
        if not os.path.isabs(excel_file_path):
            excel_file_path = os.path.abspath(excel_file_path)
    else:
        # 没有命令行参数，直接打开文件选择对话框
        print("未指定Excel文件路径，打开文件选择对话框...")
        try:
            import tkinter as tk
            from tkinter import filedialog
            
            # 创建一个隐藏的Tk窗口
            root = tk.Tk()
            root.withdraw()  # 隐藏主窗口
            
            # 打开文件选择对话框
            excel_file_path = filedialog.askopenfilename(
                title="选择技术人员名单Excel文件",
                filetypes=[("Excel files", "*.xlsx;*.xls")]
            )
            
            # 检查用户是否选择了文件
            if not excel_file_path:
                print("未选择文件，程序退出")
                sys.exit(1)
            
            # 转换为绝对路径
            excel_file_path = os.path.abspath(excel_file_path)
                
        except ImportError:
            print("无法打开文件选择对话框，请手动指定文件路径")
            sys.exit(1)
    
    # 验证文件是否存在
    if not os.path.exists(excel_file_path):
        print(f"错误: 所选Excel文件不存在: {excel_file_path}")
        sys.exit(1)
    
    # 设置输出文件路径，使用base_dir确保在打包环境中正确
    if getattr(sys, 'frozen', False):
        base_dir = os.path.dirname(sys.executable)
    else:
        base_dir = script_dir
    output_file = os.path.join(base_dir, "config", "emp_list.json")
    
    print(f"\n开始处理Excel文件，提取员工信息...")
    print(f"输入文件: {excel_file_path}")
    print(f"输出文件: {output_file}")
    
    # 获取员工信息
    employee_list = get_employee_info(excel_file_path)
    
    if not employee_list:
        print("[ERROR] 没有成功提取任何员工数据，程序退出")
        sys.exit(1)
    
    # 保存员工列表
    if save_employee_list(employee_list, output_file):
        print("\n处理完成！")
        sys.exit(0)
    else:
        print("\n处理失败！")
        sys.exit(1)

if __name__ == "__main__":
    main()
