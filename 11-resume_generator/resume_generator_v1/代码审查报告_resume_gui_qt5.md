# resume_gui_qt5.py 功能链路、问题与优化审查

> 说明：本文件保留优化前的审查基线。已实施修改、验证结果和仍未处理项见 [优化实施记录_第一轮.md](优化实施记录_第一轮.md)、[优化实施记录_第二轮.md](优化实施记录_第二轮.md) 与 [优化实施记录_第三轮.md](优化实施记录_第三轮.md)。

审查日期：2026-12-23  
范围：以 [resume_gui_qt5.py](resume_gui_qt5.py) 为入口，追踪其实际调用或间接依赖的脚本；只读静态审查，未修改源码、未对真实 Word/Excel/JSON 数据执行写操作。

## 一、结论摘要

主路径是清晰的：**人员 Excel → 人员名单/信息 JSON；简历 Word → 简历 JSON；简历 JSON + 银行模板 → 简历 Word/Excel**。问题不在“缺少功能”，而在**跨模块契约不一致、失败被当成成功、破坏性操作缺乏保护、路径/工号/字段有三四套口径**。

建议先处理以下 6 项，再谈性能优化：

1. **缺失简历 JSON 的自动补齐当前基本必败**：检查的是 `update_specific_jsons.py`，实际启动的却是参数契约完全不同的 `batch_render_from_docx.py`。
2. **合并文件会强杀本机全部 Word 进程**，可能连带关闭用户未保存的文档；这是数据丢失级风险。
3. **预处理在只确认目标路径存在后就删除原始 `.doc`**，没有确认新文件可打开、非空或内容正确。
4. **“备用生成”不写任何简历，却报告成功 N 份**；多处“成功”也只表示函数返回或进程退出码为 0。
5. **同一流程混用应用目录与当前工作目录**：非项目根目录启动、或按单文件方式打包后，读写可能落在不同目录。
6. **所有任务无防重入/忙锁且线程是 daemon**：双击生成、边解析边生成、运行中退出，都可能产生半写 JSON/Word 或残留 Word/COM。

## 二、实际调用链

```text
resume_gui_qt5.py
├─ 启动：_load_backend → _safe_load/_load_pkg_module（延迟导入）
│   ├─ doc_2_json.py、doc_2_json_alter.py、render_from_docx.py、doc_converter.py
│   ├─ check_resume_valid.py、batch_render_from_docx.py、preview_server.py
│   └─ utils.excel_reader.py、utils.excel_helper.py
│
├─ F02 技术人员信息
│   ├─ get_emp_list.py → config/emp_list.json（仅工号、姓名、部门）
│   └─ excel_2_info_json.py → ExcelReader → output/info_json/工号_姓名_人员信息.json
│
├─ F03/F04 简历入库与信息回填
│   ├─ doc_converter.py：.doc → .docx
│   ├─ doc_2_json.py 为主解析；校验失败时调用 doc_2_json_alter.py
│   ├─ output/modify_json/工号_姓名_人员简历.json
│   └─ 用 info_json 覆盖 AdditionInfo → add_special_info.py 生成 SpecialInfo
│
├─ F06 简历生成
│   ├─ batch_render_from_docx.batch_generate_resumes()
│   ├─ Word 模板 → render_from_docx.py；Excel 模板 → render_2_excel.py
│   ├─ key_map_convert.py：长键转短键
│   └─ F07 缺 JSON 时 _update_missing_employee_json()（实际调用契约错误）
│
├─ F08 预处理：doc_converter.py
├─ F09 合并/删除：merge_files.py（DocumentMerger、COM、docxcompose）
├─ F10 特殊更新：update_specific_jsons.py（sys.argv 方式调用）
├─ F11 银行管理：bank_management.py + utils/icon_converter.py
├─ F12 简历校验：check_ui.py → check_resume_valid.py
├─ F13 预览：preview_server.py（本地 HTTP）→ render_from_docx.py → Word PDF
└─ F14 填写示例：GUI 内嵌逻辑 + config/case_sample.config
```

未进入活动主链的旧实现/工具包括 `package/functions/render_from_excel.py`、`package/render_resumes.py`、`package/functions/excel_2_json.py` 和 `package/functions/update/addition_info_update.py`（其中最后一个甚至导入即 `NameError`）；排查问题时不要误改这些“看起来相关”的旧文件。

## 三、分功能映射、功能、问题与优化

### F01 启动、界面、后端加载与单实例

**入口与模块**：`main()`、`check_instance()`、`_load_backend()`、`_create_widgets()`、`_create_menu()`；无独立后端脚本。

**功能**：PyQt5 蓝色主题、单实例 UDP 锁、窗口先显示再加载后端、批量日志刷新、搜索防抖、预览服务自启动。

**问题**

- [requirements.txt](requirements.txt) 没有 `PyQt5`，却有旧 `ttkthemes`，并同时列 `docx==0.2.4` 与 `python_docx==1.2.0`；当前 Python 环境实测 `PyQt5` 不存在，照清单建新环境无法直接运行 Qt 入口。
- 单文件打包时资源按 [简历生成器.spec](简历生成器.spec#L8) 打入包内，运行时通常解压到 `sys._MEIPASS`；GUI 却从 `dirname(sys.executable)` 读 config/template/logo。若只分发一个 exe 到空目录，会出现无模板、无 Logo、回退银行列表。
- 每项耗时操作都直接起 `daemon=True` 线程且按钮不禁用；无运行中任务表或锁。退出只 `QApplication.quit()`，未拦截活动写盘/Word 任务。
- 技术信息解析、特殊更新在校验/更新工作线程里直接替换进程级 `sys.stdout/sys.argv`；多个任务交错会互抢输出流，甚至让 stdout 永久指向已丢弃的 `StringIO`。

**优化**

1. 依赖清单加匹配版本的 PyQt5/PyQt5-Qt5/PyQt5-sip，移除旧 `docx` 包；更新 README/使用文档到 `resume_gui_qt5.py` 与当前 spec。
2. 明确只读资源根（`_MEIPASS`）与可写数据根（exe 目录的 `output/config/temp` 或用户目录），用统一 `paths.py` 注入，禁止后端自行 `chdir`/猜目录。
3. 增加 `TaskManager`：同类任务单飞，互斥任务排队；执行中禁用相关按钮；`closeEvent` 提示并等待/取消正在写盘和占用 COM 的任务。
4. 后端只接收参数、返回结构化结果，不在线程内改 `sys.argv/stdout`。日志用同一线程安全队列；必要时用 `contextlib.redirect_stdout` 只作临时兼容，不能跨任务共享全局流。

### F02 解析技术人员信息 Excel

**入口与模块**：[resume_gui_qt5.py:1013](resume_gui_qt5.py#L1013) `_parse_tech_info/_parse_tech_info_thread`；
[get_emp_list.py](package/functions/get_emp_list.py) 的 `get_employee_info/save_employee_list`；
[excel_2_info_json.py](package/functions/excel_2_info_json.py) 的 `main`；
[excel_reader.py](package/utils/excel_reader.py)。

**功能**：`get_emp_list` 用 pandas 读首个工作表，按列名关键词取 `EmpNo/JobName/Level1Dept/Level2Dept`，写 `config/emp_list.json` 供人员树和筛选使用；`excel_2_info_json` 按固定工作表“数据-人事花名册导出”和精确表头读取，写 `output/info_json/工号_姓名_人员信息.json`，供 `AdditionInfo/SpecialInfo` 使用。

**问题**

- **成功提示不真实**：`excel_2_info_json.main()` 在无数据/文件不存在时 `sys.exit(1)`，`SystemExit` 不是 `Exception`，GUI 两层 `except Exception` 都接不到；线程直接退出，进度常停在 60%。保存单个 JSON 失败只在 `save_json_files()` 打印，`main()` 仍正常返回，GUI 随后记录“执行成功”“解析完成”。
- **两套读表口径**：`get_emp_list` 关键词宽松读首个表，`excel_2_info_json` 精确工作表名+精确表头；同一份表可能前一步成功、后一步空。部门统计用 `emp.get('部门')`，而实际键是 `Level1Dept/Level2Dept`，必然统计成“未知”。
- `get_emp_list` 仅当工号 `isdigit()` 才补零：pandas 给出 `7003.0` 会保留为浮点字符串；超 5 位也不校验。`excel_2_info_json` 的字典以原始姓名作键，同名不同工号会相互覆盖。
- 人员名单/信息 JSON 只在 `base_dir/config` 和 cwd 的 `output/info_json` 间来回读；非项目根启动时会一边写一边读不到。

**优化**：先用一个 schema/表头映射做前置校验并返回必需列错误；两个步骤都返回 `{success, count, skipped, errors, files}` 而非只 print/exit；工号在入口统一规范为 5 位字符串并对重复工号/浮点工号报告；主流程以实际文件数、可解析 JSON 和关键字段判断成功；统计改用真实部门键。

### F03 简历 Word 解析入库

**入口与模块**：[resume_gui_qt5.py:1714](resume_gui_qt5.py#L1714) `_start_parse/_parse_flow/_batch_convert_to_json/_doc_to_json_file`；
[doc_converter.py](package/functions/doc_converter.py)；
[doc_2_json.py](package/functions/doc_2_json.py)；
[doc_2_json_alter.py](package/functions/doc_2_json_alter.py)。

**功能**：递归扫描 `.doc/.docx` → `.doc` 用 Word COM 转 `.docx` → `extract_resume_universal` 提取 → `convert_to_template_format` 得到 `BasicInfo/WorkExperience/ProjectExperience/WorkAbility` 等 → 写 `output/modify_json/工号_姓名_人员简历.json`；校验失败调用备用解析。

**问题**

- **备用解析写/读契约不一致**：主结果先直接覆盖 `json_file`，校验失败后调用 `extract_resume_alt(doc_path)`；备用函数自己写盘且只返回 bool，写出的名字基于“带 `_已转换` 的临时 docx”或来源路径；GUI 随后却回读自己原来的 `json_file`。对于 `.doc` 经临时转换的情况常见为“备用成功但 GUI 读旧无效结果”。另外备用模块在内部已写盘，调用方却把它的返回值再当模板字典，`batch_render_from_docx` 和 `update_specific_jsons` 也有同样误用。
- **主解析抛异常不触发备用**：`extract_resume_universal`/`convert_to_template_format` 没有局部 try，只有“返回无效数据”才进备用；缺姓名/无表格等直接抛异常，最终在批处理外层被计为失败。
- **已有 JSON 永远优先于源文件**：`skip = _json_file_is_valid(json_file)` 只检查旧 JSON 有效就跳过，不比较源 Word 的 mtime/size/hash 或生成器版本。源文件改名、修订后重导不会刷新，却计入“成功入库”。
- **递归 + 固定临时名/JSON 名重名**：所有子目录 `.doc` 都转换到同一个 `input_folder/temp_converted`，输出名只有 `原名_已转换.docx`；不同子目录同名 `.doc` 串档。JSON 目标也扁平放在 modify_json，同工号/同姓名会静默覆盖。临时转换后的 docx 长期留在用户输入目录。
- **有效性校验宽松且不一致**：GUI 只检查 `next(iter(keys))` 第一个人员；`str(None)=="None"`、备用补的 `'/'` 都算非空；经历任一条 work 或 project 即可，WorkAbility 不查。备用只识别带“（由近至远）”标题的子集，比主解析窄。`convert_to_template_format` 外层键与 `Name`/内部索引键也可能不一致（GUI 还漏传 `file_path`）。
- **非原子直写**：JSON 先 `open('w')` 覆盖再检验内存数据；批末只查存在和大小，不重新 `json.load`。崩盘/并发下会留下截断文件，旧可解析 JSON 也可能先被无效结果覆盖。
- `.doc` 单文件处理异常时 COM 文档可能未 `Close(SaveChanges=False)`；每次新建隐藏 Word，出错后残留进程/保存提示的风险。

**优化**

1. 统一解析契约：`extract(doc) -> data` 只返回对象，不写盘；主/备用在同一内存数据模型上转换，统一校验后由调用方一次原子替换写入。调用备用前先捕获主解析异常。
2. JSON 名/工号只用一套 `parse_resume_filename`，并明确无 `+`/非数字首段的策略；临时目录改用 `tempfile.mkdtemp` 每任务唯一目录并按相对路径/哈希分流，finally 清理。
3. 把源路径、源大小、mtime 或哈希、解析器版本写入 JSON/manifest；仅当源指纹一致且目标有效才跳过；冲突目标显式报错不覆盖。
4. 写临时文件→回读 `json.load`+schema 校验→`os.replace`；COM 统一 `try/finally` 关闭文档、退出自己创建的 Word、释放引用。

### F04 AdditionInfo 回填与 SpecialInfo

**入口与模块**：[resume_gui_qt5.py:2026](resume_gui_qt5.py#L2026) `_update_addition_info/_extract_addition_info`；
[add_special_info.py](package/functions/add_special_info.py)。

**功能**：从 info_json 按工号取人，写入 modify_json 每个人员对象的 `AdditionInfo`，再调用 `process_special_info` 生成 `SpecialInfo`（学位、参加工作日期、教育列表等）。

**问题**

- 空/异常来源会**先覆盖再验证**：`_extract_addition_info` 对 `{}` 或空 AdditionInfo 返回空 dict，直接写回，之后验证才失败；旧的有效数据已经丢失。
- `add_special_info` 只处理文件第一个人员，且 `SpecialInfo` 只增不清：来源字段变空或不可解析时旧值保留/留下空壳；`validate_special_info` 只检查“存在且为 dict”，与 GUI 的“非空 dict”口径不同。GUI 主流程只按 `updated_count` 和 AdditionInfo 验证判定成功，SpecialInfo 失败计数未纳入最终结果。
- 重复工号信息文件取首个，简历 JSON 取目录遇到的第一个；`resume_file.split('_')[0]` 与 `startswith(emp_no)` 混用，前者对同前缀/异常工号不够稳，后者会把更长工号当目标。
- 所有写入仍是直接覆盖、格式缩进 2/4 混用。

**优化**：更新前验证来源必填字段并检测空源；先在副本或内存构造并校验完整结果，再原子替换；以规范工号+确切文件名索引为主键；逐人员更新 SpecialInfo 并实施“覆盖/删除”明确语义，把其失败计入整批成功条件。

### F05 生成范围选择：名单、自定义勾选、上次选择

**入口与模块**：[resume_gui_qt5.py:1248](resume_gui_qt5.py#L1248) `_collect_person_rows/_populate_person_tree`；`_confirm_selection/_load_last_selected`；[resume_gui_qt5.py:1568](resume_gui_qt5.py#L1568) `_select_list_file/_confirm_list_selection/_read_excel_file/_read_text_file`；[get_emp_list.py](package/functions/get_emp_list.py)、[excel_helper.py](package/utils/excel_helper.py)。

**功能**：从 `emp_list.json` 构造可勾选人员树，可按搜索/一二级部门筛选、加载历史选择；也可导入 txt/csv/xlsx 首列/文本中的工号；按“按名单生成/自定义生成”切换显示。

**问题**

- **状态会过期/串模式**：`selected_list` 只在确认、清除、导入时改；复选框 `itemChanged` 未同步。名单模式确认 A 后切自定义，列表全不勾选仍会生成 A；自定义确认 A 后改勾 B 但不点确认，仍生成 A。刷新/切换也不清理旧状态。
- **`ALL` 不可达**：生成逻辑检查 `selected_list[0].upper() == 'ALL'`，但文本导入把所有非数字删/替成逗号，`ALL` 直接变空；Excel 导入只接收包含数字的单元格，也进不了 `ALL`。文档承诺的全量方式通过界面无法触发。
- **工号被任意抽数字**：文本 `re.sub(r'[^0-9]', ',', content)` 把日期、电话号码、含数字姓名都当工号；不补零、不去重、不检查是否在 employee_info。Excel 单元格 `7003` 取出 `"7003"`，而人员树是 `"07003"`；确认时仍显示“已选择 N 人”，生成时却匹配 0 份。
- `_load_last_selected` 用字符串排序混合 14 位时间戳和 epoch 秒，合法的旧文件名总排在 fallback 前；匹配 0 人时仍保留不存在的工号进入 `selected_list`。`_clear_selected` 也不清除历史文件。
- 部门筛选一级用子串 `level1_dept in dept`，一级“技术中心”会误命中“信息技术中心”；二级还会在全部门中 `or level2_dept in dept`。刷新列表/加载员工信息时在 UI 线程直接读大 JSON，或工作线程与 UI 抢 `employee_info/_person_rows`。
- 技术名单和完整人员信息是两套 JSON：`emp_list.json` 只有 `JobName/Level1Dept/Level2Dept`；`info_json` 才是 `Name/DepartmentLevel1/...`。后续任何按错字段读都会空，维护时容易混。

**优化**：统一 `normalize_emp_no()`（去空白、数字/浮点规范为 zfill(5)、保留非数字但显式报告），导入入口只接受明确列/文件约定，过滤到当前有效工号并报告缺失/重复；`ALL` 单独用布尔或明确标记，不要走抽数字解析。给两种生成模式各自维护选择或每次生成前从当前控件重新取数；切换/刷新时校验旧状态。部门用原始 `Level1Dept/Level2Dept` 精确比较，搜索框才保留子串。把读员工文件/构建大列表统一放后台并一次性投递到 UI。

### F06 简历生成（Word / Excel）

**入口与模块**：[resume_gui_qt5.py:1981](resume_gui_qt5.py#L1981) `_generate_resumes/_batch_generate_resumes_in_thread/_generate_worker`；
[batch_render_from_docx.py](package/functions/batch_render_from_docx.py) `batch_generate_resumes`；
[render_from_docx.py](package/functions/render_from_docx.py) `process_json_data/generate_resume_from_json`；
[render_2_excel.py](package/functions/render_2_excel.py)；
[key_map_convert.py](package/functions/key_map_convert.py)。

**功能**：先更新 AdditionInfo，再按工号过滤 JSON；模板按 `template/{bank}_简历模板.xlsx` 优先、`.docx` 其次查找；Word 走 `DocxTemplate.render`，Excel 走 `render_2_excel.batch_generate_resumes_excel` 生成含摘要/明细 sheet 的工作簿；输出到 `output/{银行}/`。

**问题**

- **工号只给查重补零，实际过滤没补**：`_generate_worker` 用局部 `padded` 判断 `02264` 文件存在，但传原 `["2264"]` 给 `batch_generate_resumes`，该函数用 `file_prefix in person_names` 精确比较 → 查重命中、过滤为 0；`_update_addition_info` 同样可能匹配不到。
- **批模块不可用时是“假生成”**：`_save_selected_emp_numbers` 只构造输出名、打印日志、`success_count += 1`，没有任何渲染/写文件；若 `person_names == "all"` 还会 `",".join("all")` 把历史名单写成 `a,l,l`。界面仍报“成功生成 N 份简历”。正常分支也把任何 `(0,N)` 之后设进度 100 并打“批生成完成”，随后 finally 立刻归零。
- **普遍数字字符串被转成数值**：[render_from_docx.py:161-178](package/functions/render_from_docx.py#L161-L178) `sanitize_data` 递归把任意纯数字/带点数字字符串转 int/float。`EmpNo="07003"` 会在渲染上下文变成 `7003`，生日/证件/手机等也可能丢前导零或变成科学计数/浮点格式；不是只对需要计算的字段做转换。
- **Word 成功数不可信**：批处理在 `process_json_data` 返回后无条件 `success_count += 1`，而后者捕获所有异常并只打印；库内多处 `sys.exit(1)` 是 `SystemExit`，外层 `except Exception` 接不住，整批/GUI 任务线程可能无声结束。空 JSON、缺表头等仍可能报成功 0 失败。
- **Excel/长键短键口径冲突**：Word 批处理先用 `key_map_convert` 转成 `bi/we/pe/ai...` 短键；Excel 分支部分路径却把原始长键数据交 `render_2_excel`，而它多处硬编码短键 → 工作/项目/摘要可能全空。README 示例给的是长键占位符，与批量实际上下文也不一致；现有实际模板究竟用哪套键必须逐模板验证。
- **Excel 单人分支调用了不存在的函数**：`render_2_excel.py` 单文件/CLI 分支调用 `generate_resume_from_excel(...)`，只有 `generate_resume_from_excel_original`；被 `except Exception` 吞掉后返回失败/空，GUI 只显示泛化结果。`render_from_docx` 单人 xlsx 默认 `merge_to_single_file=False`，会落入该路径。
- **静默覆盖/漏人**：Excel 合并文件名只有 `{银行}_合并简历_{YYYYMMDD}.xlsx`，同一天生成第二批次会先删旧文件再只写本批。批处理 Excel 临时文件以 `{person_name}.json` 命名，同名不同工号互相覆盖；文件级过滤后处理该 JSON 内所有人员，不能精确到人。人员较多时无增量进度/取消，只有开始和结束。
- **银行/模板不匹配**：当前 `config/bank_list.config` 的 30 家中有 9 家按 `template/{银行}_简历模板.docx/xlsx` 找不到（例如模板放在 `template/简历模板/` 或以别名存在）；银行管理也可添加无模板项，选中后只能报“无模板”。预览只认 docx，生成却 xlsx 优先，xlsx-only 银行（如当前目录下的兴业数金/兴业银行）正确生成与预览不一致。
- **路径**：模板/输出/JSON 部分用 `os.getcwd()`，部分用 `base_dir/self.template_dir`；非项目根启动会找不到模板或写到另一目录。

**优化**

1. 入口先规范化名单为 5 位字符串并全链路复用；生成前校验每人是否存在 JSON/模板/关键字段，输出 `requested/matched/succeeded/failed/skipped` 与每人失败原因。
2. 删除假生成回退，模块不可用直接明确失败；把渲染后端改为返回值/异常，不吞错、不 `sys.exit`。GUI 以实际生成的输出文件清单为准更新进度/成功提示。
3. 把 `sanitize_data` 限制到模板确实需要的数值型字段，或保持原始字符串并用模板过滤器/格式化；对工号、证件、手机、日期绝不自动数值化。
4. 渲染前只做一次字段规范化，最好同时提供长/短别名或模板声明所用 schema，并用仓库所有模板各做一份冒烟渲染校验占位符无遗漏。
5. 输出采用唯一批次后缀或明确覆盖确认；临时文件用 UUID/工号；精确按人员键过滤。
6. 模板由银行配置解析（支持别名/子目录/显式路径），银行管理与模板存在性校验；预览复用同一模板解析逻辑，至少覆盖 xlsx-only 银行或明确禁用提示。

### F07 缺失简历 JSON 自动补齐

**入口**：[resume_gui_qt5.py:2445](resume_gui_qt5.py#L2445) `_update_missing_employee_json`；期望 [update_specific_jsons.py](package/functions/update_specific_jsons.py)，实际却启动 [batch_render_from_docx.py:723](package/functions/batch_render_from_docx.py#L723)。

**问题**：检查了 `update_specific_jsons.py` 路径却未使用，命令传 `"3" emp --excel xlsx [--word dir]` 是更新脚本的 argparse 语法；批渲染脚本 `__main__` 把前三项解释为文件夹、模板、银行，且直接运行还因 `project_root` 算成 `package/functions` 导致 `doc_converter` 导入失败。实测直接执行该 CLI 退出码 1、报找不到 `doc_converter.py`。冻结版 `sys.executable` 是 GUI exe 更不可能当 Python 跑 `.py`。另外没有 `--word` 时 `os.path.dirname(已选文件夹)` 把父目录传入。即使脚本偶然返回 0，也只看“目录中有同前缀 JSON”，不验证本次新生成/内容有效。

**优化**：进程内调用真正的更新服务（统一参数、异常/结果对象），不通过 `sys.executable`/`shell=True` 启脚本；工号和文件匹配用规范键；成功后检查本次生成的输出内容/mtime；清理此函数中的试错式多脚本命名。

### F08 文档预处理（`.doc → .docx`）

**入口与模块**：[resume_gui_qt5.py:2701](resume_gui_qt5.py#L2701) `_execute_preprocess/_preprocess_thread`；[doc_converter.py](package/functions/doc_converter.py) `batch_convert_docs_to_docx/convert_doc_to_docx`（Word COM/comtypes）。

**功能**：递归找 `.doc`，每 50 个一批交给 Word 转 `.docx`，成功后删除原 `.doc`；失败显示统计。

**问题**：仅凭 `exists(docx_path)` 且 `success=True` 就 `os.remove(原.doc)`，不打开验证/不查大小/不备份；批量函数初始化 COM 失败时常打印并返回 `[]`，GUI 把 0 条当失败 0，弹“完成 成功0 失败0”。`temp_converted` 或旧同名 `_已转换.docx` 可能覆盖/误认。递归整个目录、无确认和 dry-run，且任务可并发/中途退出。单文件转换每次新建 Word，异常分支释放不可靠。

**优化**：转换写入唯一临时名→用 `Document` 打开/校验非空并可解析→原子替换目标→最后才移动/删原件（或移到备份区，保留撤销路径）；批量接口返回每一输入的计划/实际结果；整批失败必须显示失败；同名冲突、已有目标、无 doc 都区分；同一时间只允许一个 Word 任务并负责 COM 清理。

### F09 合并文件与按日期删除

**入口与模块**：[resume_gui_qt5.py:2810](resume_gui_qt5.py#L2810) `_show_file_merge_dialog/_analyze_file_dates/_file_merge_thread/_delete_selected_date_files`；[merge_files.py](package/functions/merge_files.py) `DocumentMerger`（win32com + docxcompose + psutil）。

**功能**：扫描生成简历文件名中的日期（第三段），按银行分组把同一日期文件合并为一份；`docxcompose` 作为 COM 降级；可删除所选日期的 `.docx`。

**问题**

- **强杀全部 Word**：`safe_cleanup_word` 和预处理/健康检查路径会调用 `cleanup_word_processes`，对 `winword.exe` 执行 `taskkill /f /im`，不是只退出自己创建的 Word；会杀掉用户未保存的文档以及预览服务共用 Word。这是本报告最严重的数据丢失风险之一。
- **并发与覆盖**：合并无锁、按钮不禁用，多次点击同时写同一输出；合并前先删旧输出，失败即失去旧成果。COM 部分文件失败只要有一个成功就返回 True；`use_win32com` 被先转 bool 后又判断 `is None` 导致智能选择死分支，降级后仍记 `win32com`。等待里的 `time.sleep` 若 `time` 未在模块顶层导入会 NameError 被吞。
- **日期/目录口径不一**：界面递归 walk 提取日期，`classify_files` 只 glob 根目录，子目录日期可选却合并不到；双方都取 `split('_')[2]`，银行名或人名含 `_` 就错位。删除用任意 `.docx` 文件名包含 `_{日期}.docx`，会匹配合并结果及无关文件，递归全目录；删除和扫描在 UI 线程同步执行，可能卡界面。

**优化**：只释放自己创建的 `Word.Application` COM 实例（按 PID/句柄），绝不杀用户已有 Word；合并前用唯一临时文件，成功后原子替换；返回实际方法、成功/失败文件清单和部分成功状态；分析/合并/删除统一同一扫描范围与从末尾解析日期的规则，只处理程序命名约定的源简历；删除移到后台并先确认可恢复（回收站/备份）。同一 Excel/Word 操作全局串行。

### F10 特殊更新

**入口与模块**：[resume_gui_qt5.py:2548](resume_gui_qt5.py#L2548) `_show_special_update_dialog/_execute_special_update`；[update_specific_jsons.py](package/functions/update_specific_jsons.py) `main/update_resume_jsons/update_info_jsons`、`batch_render_from_docx.batch_modify_json`、`add_special_info.process_directory`。

**功能**：选择简历文件夹、人员 Excel、工号（或 ALL）与方式 1/2/3：只更新简历 JSON、只更新人员信息 JSON、全部更新；按 `--excel/--word` 解析 Excel、必要时重解析 Word、回填 AdditionInfo、更新 info_json。

**问题**

- GUI 用工作线程改 `sys.argv` 再调用 `main()`；`argparse` 遇错/后端数据为空会 `SystemExit`，GUI 不捕获，finally 仍打印“更新完成！”，用户看不到失败。返回值完全未用，更新数量 0 也结束为成功样式。
- 包导入模式下，`update_specific_jsons.update_resume_jsons` 写回 AdditionInfo 后执行 `from add_special_info import process_special_info`；本环境实测包外无此顶层模块，抛 `ModuleNotFoundError` 被外层捕获，文件其实已写回但 `updated_count` 未加，结果日志“更新失败”与实际落盘不一致。
- 写入前不校验 Excel 行的必需字段，空字段可覆盖旧 AdditionInfo；更新 Word 内容时先覆盖旧 JSON 再验证，备用分支又把布尔/已写文件误当模板数据。`ALL + Word` 的 `batch_modify_json` 不返回统计，外围无论失败都 `total_updated += 1`。当前更新脚本 `base_dir="output"` 相对 cwd，与 GUI 主目录口径不一致。
- “只更新简历信息”在未给 `--word` 时实际只是刷新已有 JSON 的 AdditionInfo，并非从 Word 重提内容；界面文案容易让用户误解。

**优化**：将特殊更新改为包内服务函数（`update_resume(emp_nos, excel, word_dir=None) -> Result`），不传 argv；成功必须由实际写入+校验结果决定；先在内存/临时文件合并再验证、后替换；用规范工号匹配并处理 `ALL`；调用 `add_special_info` 走统一导入；缺失/空数据立即失败，JSON 更新脚本与 GUI 使用同一路径配置。

### F11 银行管理与 Logo

**入口与模块**：[bank_management.py](bank_management.py) `BankManagementDialog`、`_read_banks/_write_banks/_add_bank_worker/_modify_bank/_delete_bank`；[icon_converter.py](package/utils/icon_converter.py)；GUI `_get_bank_list/_refresh_bank_list/_update_bank_logo`。

**功能**：读写 `config/bank_list.config`，选 PNG 转 `.ico` 保存到 `resources/bank_pics`，预览 logo；主界面刷新银行下拉框、显示 logo。

**问题**：`_write_banks` 直接覆盖、无线程锁/原子写；添加后台线程与改名/删除可并发覆盖配置；关闭对话框后任务可能还没写完，主界面已刷新。更新银行时调用 `convert_png_to_ico` 不检查 bool，只查 ico 存在，旧文件存在就误报成功；删除/改名只处理 `.ico` 不处理 `.png` 和对应模板，模板成为孤儿或新名无模板。GUI logo 缓存只按路径，不失效，改图后仍显示旧图。删到空时 `_get_bank_list` 回退硬编码 6 家，已删除银行会“复活”。

**优化**：配置用锁+临时文件原子替换，变更操作禁用冲突按钮并等待完成后刷新；检查转换器返回值并写唯一临时路径验证；改名/删除同时给出模板与 png/ico 的处理策略（同步或明确提示）；缓存按路径+修改时间；空银行列表应保留空并提示，不要硬编码复活。

### F12 简历校验

**入口与模块**：[check_ui.py](check_ui.py) `ResumeValidationDialog/_validation_thread/_run_check`；[check_resume_valid.py](package/functions/check_resume_valid.py) `validate_work_experience/validate_project_experience/validate_work_years/generate_check_results/main`。

**功能**：文件夹里选 JSON，逐个调用校验器检查日期格式/顺序/重叠、学历、工作年限、跨公司项目等，结果通过 openpyxl 写入 `output/checkExcel/check_result.xlsx`。

**问题**

- **规则反向**：`validate_work_years` 在 `earliest_proj > earliest_work`（项目晚于最早入职，通常正常）时报告“最早项目开始日期早于最早工作开始日期”；真正项目早于入职反而不报。应改为 `<` 并补正反例。
- **缺失/非法日期被当“至今”**：开始只校验格式不校验必填，结束时间完全不校验格式；后续多处 `parse_date(end) or datetime.now()` 把缺失/非法当进行中。项目开始非法且存在同名项目时，`start <= e` 对 `None` 比较抛 `TypeError`。
- **公司匹配漏掉**：项目有 `CompanyName` 却从未与工作经历公司比较，只按开始月；项目在任职最后一个月开始会被判“游离项目”，月份边界用半开区间而其他重叠加等号，口径不一致。“至今”比较两次 `datetime.now()` 是否相等几乎不会命中。
- **验证成功≠简历合格**：校验器“有错误项”时仍正常返回 0；GUI 按子进程 rc==0 计成功，所以只说明没崩溃。固定的 `check_result.xlsx` 共享，删除旧文件失败仍 `--append`，多实例/重复运行互相读写；取消只在文件之间检查，关闭对话框后线程仍跑完当前文件。进程内适配在全局 `_ARGV_LOCK` 下改 `sys.argv/stdout/stderr`，与其它线程的 print 竞争。

**优化**：把校验器改成纯函数 `check(person_json) -> CheckReport`，一次接收参数/返回结构化错误，不替换全局流、不靠 exit code；逐条校验必填与格式并显式标记“至今”；所有日期比较判空，统一月粒度/边界；补“项目早于/晚于入职、最后一个月、缺失结束、跨公司同名”等单测。每次校验用唯一临时结果文件或内存汇总，取消支持当前文件中断；GUI 展示“合格/有错误/程序失败”三类而不是 rc。对真实姓名/证件等敏感字段的校验报告避免外泄到日志。

### F13 预览效果（HTTP 预览服务）

**入口与模块**：[resume_gui_qt5.py:579](resume_gui_qt5.py#L579) `_start_preview_server/_open_preview`；[preview_server.py](package/functions/preview_server.py) `PreviewContext.render_preview_pdf/_convert_docx_to_pdf/_make_handler/start_server_background/get_preview_url`；依赖 [render_from_docx.py](package/functions/render_from_docx.py)。

**功能**：主程序显示后自动在 `127.0.0.1` 首选 8899 起守护 HTTP 服务；网页按银行下拉选择，随机选 modify_json 中一人，用对应 docx 模板渲染 Word，再 Word COM 转 PDF 返回显示；显示真实姓名。

**问题**

- **目录穿越/隐私**：`/render_pdf?bank=` 的值未经白名单就拼入 `template_dir/{bank}_简历模板.docx`，可用 `../` 或绝对路径读取名称以 `_简历模板.docx` 结尾的其他文件；`/render_pdf` 无会话令牌/Origin 校验，绑定回环仍可被本机其他网页/进程触发并返回完整简历 PDF（含 X-Person-Name）。这是敏感个人信息泄露面。
- **反射型 XSS**：异常消息 `str(e)` 原样插入 `_ERROR_PAGE` HTML，恶意 bank 名可注入脚本；同源页面还能读 PDF 响应/姓名。建议 `html.escape`、通用错误文案、CSP。
- **渲染失败 HTTP 200**：异常时返回 200 HTML，浏览器端只查 `resp.ok` 会误认成功。预热/渲染固定输出名（`预览_姓名`/银行），并发生成/刷新同一人可能先删后写竞争；锁只覆盖 PDF 转换，没覆盖 docx 生成和预热。临时 docx/pdf 累积在 temp，含真实信息，清理不完整。自动预热 Word 与合并的 `taskkill` 会相互伤害。
- 只支持 docx，与主生成 xlsx 优先不一致；xlsx-only 银行在预览里被静默替换为别的银行。

**优化**：服务入口强制 `bank in get_available_banks()` 并做 realpath commonpath 前缀；对异常文本全部 HTML 转义/不返回绝对路径，错误返回非 2xx；随机令牌+严格 Host/Origin/Referer 校验、CSP、`Cache-Control: no-store`；每次请求独立临时目录并 finally 清理，全部 Word 操作共用同一锁，绝不外部杀进程；缩略/抽样数据或用户明确触发，避免自动提供完整简历。预览与生成统一模板选择逻辑。

### F14 填写示例与帮助

**入口**：[resume_gui_qt5.py:3134](resume_gui_qt5.py#L3134) `_show_example_resume/_load_sample_config/_toggle_edit_mode` + `config/case_sample.config`。

**功能**：只读/可编辑六个示例标签页，复制当前/全部到剪贴板，保存/重置配置；无外部业务后端。

**问题**：独立功能风险低。保存直接覆盖配置无备份；无“未保存关闭确认”；与其它任务共用全局弹窗/剪贴板但影响小。文档（README/使用文档）仍描述旧 tkinter 入口、旧菜单和不存在脚本，维护价值低但会误导使用者与后续开发。

**优化**：低优先级，保存前备份/原子写与关闭确认；更新文档到 Qt5 实际菜单、入口、字段契约、依赖和打包方式。

## 四、按优先级修复路线

### P0：先保数据与主流程正确

1. **F09 去掉 `taskkill /f /im winword.exe`**：只关闭自己的 COM 对象。任何清理不得误伤用户 Word/预览。
2. **F08 取消“存在即删原件”**：临时转换→可打开校验→备份/替换→才清理源。同时 F03 转换也遵守唯一临时名/原子写。
3. **F07 修复缺失 JSON 补齐调用**；补一条“只有 info_json、没有 modify_json，选中该人能否生成”的集成测试。
4. **F06 删除假生成回退**，渲染失败/0 成功明确失败；GUI 成功计数按真实文件与后端结构化结果；修正数字字符串强制转数值。
5. **F01/F03/F04 所有写盘原子化并加任务互斥/退出保护**，避免并发半写。

### P1：统一契约与状态

6. 用单一 `Paths`（只读资源/可写数据/输出/临时）替换 `os.getcwd()` 与 `base_dir` 混用，修正 onefile `_MEIPASS`。
7. 用单一工号规范化（5 位、去重、浮点、空值）贯穿 F02/F05/F06/F07/F10；修复 `ALL`、文本乱抽数字、自定义选择过期。
8. 统一字段 schema 与校验：人员信息 `Name/DepartmentLevel1` vs 人员树 `JobName/Level1Dept`；渲染短键与模板占位符；主/备解析与更新脚本的返回结构。
9. F03/F04：解析/更新失败不覆盖旧有效数据；跳过需源指纹；备用只返回数据、统一写盘；逐人员验证 SpecialInfo。
10. F06：统一 xlsx/docx 生成与预览；修单人 xlsx 函数名；处理同名/同日前覆盖；后端返回每份结果而非 print。
11. F10：撤掉 argv/stdout 注入，改为返回结果的服务调用，算对 `updated_count` 与失败。
12. F12/F13：先修校验反向条件、缺失日期误判和预览白名单/转义/令牌，这是正确性与隐私底线。

### P2：健壮性、性能与工程化

13. 把读 Excel/人员列表、批量筛选、日期扫描/删除移到后台；UI 更新统一切回主线程；进度按已处理文件/人员增量汇报并支持取消。
14. 合并采用临时输出+原子替换，返回实际方法/失败清单；统一日期解析（从末尾/明确元数据而非按 `_` 第三段）与范围。
15. 银行配置锁/原子写，清理 logo 缓存，联动模板/png/ico；空列表不硬编码复活。
16. 清理未接入/重复旧脚本与死代码，给每一条活动链路加最小回归样例（工号前导零、缺字段、同名、非法日期、取消、失败注入、只读空目录、onefile 独立目录）。
17. 文档/依赖同步：requirements 加 PyQt5、去冲突 docx 包；README/使用文档改 Qt5 入口与真实依赖/菜单。

## 五、本次验证边界

- 已对 8 个核心 Python 文件做 AST 语法解析，均通过；未改动任何源码或真实业务文件。
- 只读执行 `batch_render_from_docx.py` CLI 的最小无写测试：退出码 1，输出找不到 `doc_converter.py`，与静态路径分析一致。
- 新解释器从包路径导入 `update_specific_jsons` 后，`has_special_info_module=True`，但顶层 `add_special_info` 不在 `sys.modules`；直接 `import add_special_info` 报 `ModuleNotFoundError`，验证了特殊更新的导入路径问题。
- 当前 PowerShell 使用的 Python 环境 `PyQt5` 不可导入；没有启动 GUI、Word COM、预览服务器，也没有实际生成/删除任何简历。真实 Word COM 行为、模板占位符完整性和实际 Excel 工号单元格类型仍需在隔离副本上运行验证。
