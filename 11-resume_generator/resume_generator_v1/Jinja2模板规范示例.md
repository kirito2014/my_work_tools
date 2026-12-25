# Jinja2 模板规范与案例

> 适用当前长亮科技简历生成器：`docxtpl 0.20.1`、`Jinja2 3.1.6`，Word `.docx` 模板。  
> 本文所有案例已在当前版本实际渲染或逐项核对；最后核对日期：2026-12-25。

## 零、先记住这些规则

1. **模板只能使用短键。**  
   正式批生成和预览在渲染前会把 JSON 的 `BasicInfo`、`WorkExperience` 等长键递归转换为 `bi`、`we` 等短键。`{{ BasicInfo.Name }}`、`{{ work.CompanyName }}` 这类长键写法在默认流程中取不到值，应写成 `{{ bi.name }}`、`{{ exp.comp }}`。
2. **短键大小写敏感。** 一律按本文对照表填写，例如工号是 `bi.emp` 而不是 `bi.EmpNo`。
3. **每段经历使用列表循环。** 工作经历是 `we`，项目经历是 `pe`；循环变量可自行命名，例如 `exp`、`prj`。
4. **数字字段已在渲染前做过受控转换。** `work`、`years`、`age`、`dur` 及对应长键会尽量转为数值，因此可使用 `round`、`int`、除法；其他文本字段不要随便 `|int`，工号 `bi.emp` 必须保持字符串，避免前导零丢失。
5. **模板引号使用英文直引号。** Word 的自动更正可能把 `"` 变成中文弯引号，导致 Jinja 语法错误；建议统一使用单引号 `'男'`。
6. **占位符尽量在同一段、同一种字体中完整输入。** 若 Word 把 `{{ ... }}` 拆到多个格式片段里，可能解析失败或产生多余空格；遇到异常时删掉整段重新输入。
7. **换行用真正的换行字符 `\n`，不要写 `<br>`。** `docxtpl` 会把变量值里的换行变成 Word 换行；HTML 的 `<br>` 不是 Word 换行。
8. **照片只用于 `.docx`。** 在模板固定照片位放 `{{ photo }}`；没有匹配照片时渲染为空，不阻断生成。`.xlsx` 模板不支持照片。

---

## 一、默认渲染上下文（短键）

### 1.1 基本信息：`bi`（原始 `BasicInfo`）

| 原始 JSON 字段 | 模板短键 | 含义 | 示例值 |
|---|---|---|---|
| EmpNo | `bi.emp` | 员工编号（字符串，保留前导零） | `07003` |
| Name | `bi.name` | 姓名 | `示例甲1` |
| WorkYears | `bi.work` | 工作年限 | `12` |
| GraduationTime | `bi.grad` | 毕业时间 | `2012年6月` |
| GraduationSchool | `bi.school` | 毕业院校 | `示例大学` |
| Major | `bi.major` | 专业 | `电子商务` |
| HighestEducation | `bi.edu` | 最高学历 | `本科` |
| Department | `bi.dept` | 部门 | `金融业务六部` |
| Title | `bi.title` | 职位 | `主任工程师` |
| PersonalProfile | `bi.profile` | 个人简介，可能为多行文本 | `第一行\n第二行` |

基本用法：

```jinja2
姓名：{{ bi.name }}　工号：{{ bi.emp }}
最高学历：{{ bi.edu }}　毕业院校：{{ bi.school }}　专业：{{ bi.major }}
个人简介：{{ bi.profile }}
```

> `bi.emp` 不要使用 `|int`，否则 `07003` 可能变成 `7003` 或 `7003.0`。

### 1.2 工作经历：`we` 列表（原始 `WorkExperience`）

| 原始 JSON 字段 | 模板短键 | 含义 |
|---|---|---|
| StartTime | `exp.start` | 开始时间 |
| EndTime | `exp.end` | 结束时间 |
| CompanyName | `exp.comp` | 公司名称 |
| Position | `exp.pos` | 岗位 |
| JobDescription | `exp.desc` | 工作描述 |
| Duration | `exp.dur` | 经历时长，数值，单位为**个月** |

### 1.3 项目经历：`pe` 列表（原始 `ProjectExperience`）

| 原始 JSON 字段 | 模板短键 | 含义 |
|---|---|---|
| StartTime | `prj.start` | 开始时间 |
| EndTime | `prj.end` | 结束时间 |
| ProjectName | `prj.proj` | 项目名称 |
| ProjectRole | `prj.role` | 项目角色 |
| JobDescription | `prj.desc` | 工作描述 |
| Duration | `prj.dur` | 经历时长，数值，单位为**个月** |

### 1.4 工作能力：`wa`（原始 `WorkAbility`）

| 原始 JSON 字段 | 模板短键 | 含义 |
|---|---|---|
| BusinessAbility | `wa.skill` | 业务能力 |
| Certification | `wa.cert` | 证书 |
| Training | `wa.train` | 培训经历 |
| SkillTag | `wa.tags` | 技能标签 |

### 1.5 附加信息：`ai`（原始 `AdditionInfo`）

| 原始 JSON 字段 | 模板短键 | 含义 |
|---|---|---|
| Name | `ai.name` | 姓名 |
| EmpNo | `ai.emp` | 员工编号 |
| DepartmentLevel1 | `ai.dept1` | 一级部门 |
| DepartmentLevel2 | `ai.dept2` | 二级部门 |
| Position | `ai.pos` | 职位 |
| JobCategory | `ai.job` | 岗位类别 |
| ProfessionalLevel | `ai.level` | 专业级别 |
| CompanyEmail | `ai.email` | 公司邮箱 |
| EmploymentStatus | `ai.status` | 在职状态 |
| EntryDate | `ai.entry` | 入职日期 |
| FirstEntryDate | `ai.first` | 首次入职日期 |
| CompanyYears | `ai.years` | 司龄 |
| WorkYears | `ai.work` | 总工作年限 |
| PaymentCompany | `ai.pay` | 薪资发放公司 |
| BaseLocation | `ai.loc` | 工作地点 |
| Gender | `ai.gender` | 性别 |
| BirthDate | `ai.birth` | 出生日期 |
| Age | `ai.age` | 年龄 |
| PoliticalStatus | `ai.pol` | 政治面貌 |
| IDNumber | `ai.id` | 身份证号（敏感） |
| NativePlace | `ai.plc` | 籍贯 |
| PhoneNumber | `ai.phone` | 联系电话（敏感） |
| GraduationTime | `ai.grad` | 毕业时间 |
| GraduationSchool | `ai.school` | 毕业院校 |
| HighestEducation | `ai.edu` | 最高学历 |
| Major | `ai.major` | 专业 |
| ContractLegalPerson | `ai.legal` | 合同法人 |

> `ai` 来自技术人员信息表，可能有个别人员或字段为空。不要只依赖 `ai`；姓名、工号也可从 `bi.name`、`bi.emp` 取。

### 1.6 特殊信息：`si`（原始 `SpecialInfo`）

| 原始 JSON 字段 | 模板短键 | 含义 |
|---|---|---|
| Degree | `si.degree` | 学位 |
| StartWorkDate | `si.workdt` | 参加工作日期 |
| EducationList | `si.edu` | 教育经历列表（注意：这是**列表**） |

`SpecialInfo.EducationList` 每一项的原始字段与短键：

| 原始字段 | 模板短键 | 含义 |
|---|---|---|
| DegreeType | `edu_item.type` | 学历类别 |
| GraduationTime | `edu_item.grad` | 毕业时间 |
| GraduationSchool | `edu_item.school` | 毕业院校 |
| Major | `edu_item.major` | 专业 |
| HighestEducation | `edu_item.edu` | 学历 |

> `ai.edu` 是字符串「最高学历」，`si.edu` 是教育经历列表，两者含义不同。访问教育经历需循环：`{% for edu_item in si.edu %}...{% endfor %}`。

---

## 二、基础插值与缺省值

### 2.1 直接取值

```jinja2
姓名：{{ bi.name }}
邮箱：{{ ai.email }}
岗位类别：{{ ai.job }}
```

### 2.2 缺失或空值

Jinja 对不存在的字段渲染为空；`default` 只处理“未定义”，若还可能为 `None`/空字符串，第二参数传 `true`：

```jinja2
邮箱：{{ ai.email | default('—', true) }}
个人简介：{{ bi.profile | default('暂无', true) }}
姓名：{{ bi.name or ai.name or '未填写' }}
```

### 2.3 保持字符串类型的敏感/编号字段

```jinja2
工号：{{ bi.emp }}
身份证号：{{ ai.id }}
手机号：{{ ai.phone }}
```

不要对它们使用 `|int`、`|float` 或 `|round`。

---

## 三、条件判断

### 3.1 学历与学位

`SpecialInfo.Degree` 已是提取/计算好的学位，优先直接使用，不要仅凭学历强行推断：

```jinja2
学位：{{ si.degree | default('—', true) }}
学历：{{ bi.edu | default('未填写', true) }}
```

若只是按学历显示不同文字，可用：

```jinja2
{% if bi.edu == '本科' %}本科{% elif bi.edu == '硕士' %}硕士{% elif bi.edu == '大专' %}大专{% else %}其他{% endif %}
```

### 3.2 自动勾选方框（性别）

当前数据中 `ai.gender` 的取值是 `男` / `女`。以下写法直接输出已勾选/未勾选符号，不需要 Word 控件：

```jinja2
性别：{{ '☑ 男　☐ 女' if ai.gender == '男' else '☑ 女　☐ 男' if ai.gender == '女' else '☐ 男　☐ 女' }}
```

或拆成两个独立判断：

```jinja2
性别：{% if ai.gender == '男' %}☑{% else %}☐{% endif %} 男　{% if ai.gender == '女' %}☑{% else %}☐{% endif %} 女
```

其他类别字段同理，例如政治面貌实际值包括 `中国共产党党员`、`中国共产主义青年团团员`、`群众`：

```jinja2
政治面貌：{{ '☑ 中国共产党党员　☐ 中国共产主义青年团团员　☐ 群众' if ai.pol == '中国共产党党员' else '☐ 中国共产党党员　☑ 中国共产主义青年团团员　☐ 群众' if ai.pol == '中国共产主义青年团团员' else '☐ 中国共产党党员　☐ 中国共产主义青年团团员　☑ 群众' if ai.pol == '群众' else '☐ 中国共产党党员　☐ 中国共产主义青年团团员　☐ 群众' }}
```

> 如果方框是 Word 的复选框内容控件/旧式表单域，Jinja 不能直接改变其勾选状态；应把整组替换成普通文字加上述表达式。  
> 建议使用 `☐`（U+2610）和 `☑`（U+2611），并确认所用字体能正常显示。

---

## 四、循环与列表

### 4.1 段落中循环（带序号）

```jinja2
{% for exp in we %}{{ loop.index }}. {{ exp.comp }}｜{{ exp.pos }}｜{{ exp.start }} 至 {{ exp.end }}
{% endfor %}
```

`loop.index` 从 1 开始，常用变量：`loop.index0`（从 0 开始）、`loop.first`、`loop.last`、`loop.length`。

### 4.2 同一段落/单元格内输出多段经历

```jinja2
{% for exp in we %}{{ exp.comp }}｜{{ exp.pos }}｜{{ exp.start }}—{{ exp.end }}{% if not loop.last %}；{% endif %}{% endfor %}
```

例如输出为：

```text
甲公司｜工程师｜2020-01—2021-06；乙公司｜高级工程师｜2021-06—至今
```

### 4.3 表格中按经历自动增加行（推荐 `{%tr`）

在 Word 表格中**单独使用三行**：

- 第 1 个控制行任意单元格写：`{%tr for exp in we %}`
- 第 2 行写普通字段：`{{ exp.comp }}`、`{{ exp.pos }}`、`{{ exp.start }}`、`{{ exp.end }}`
- 第 3 个控制行任意单元格写：`{%tr endfor %}`

渲染后第 1、3 控制行会消失，中间内容行按 `we` 条数复制。项目经历同样写 `{%tr for prj in pe %}` … `{%tr endfor %}`。

> 只有普通 `{% for %}` 时，Word 表格的行不会自动复制成多条经历；增行必须用 `{%tr ... %}`。

### 4.4 遍历教育经历列表

```jinja2
{% for edu_item in si.edu %}
{{ edu_item.grad }}　{{ edu_item.school }}　{{ edu_item.major }}　{{ edu_item.edu }}　{{ edu_item.type }}
{% endfor %}
```

### 4.5 判断列表是否为空

```jinja2
{% if we %}有工作经历{% else %}暂无工作经历{% endif %}
```

### 4.6 用过滤表达式快速拼接部分字段

```jinja2
工作公司列表：{{ we | map(attribute='comp') | join('、') }}
项目名称列表：{{ pe | map(attribute='proj') | join('、') }}
经历数量：{{ pe | length }}
```

---

## 五、字符串处理

### 5.1 去除首尾空白

```jinja2
{{ bi.profile | trim }}
```

### 5.2 去掉最后一个字符

```jinja2
{{ bi.profile[:-1] }}
```

### 5.3 只删除末尾的连字符 `-`

`rstrip` 是 Python 字符串方法，**不是 Jinja 过滤器**；不能写 `| rstrip('-')`。应调用方法：

```jinja2
{{ bi.profile.rstrip('-') }}
```

> 它会删除末尾所有连续的 `-`，不是“只删最后一个字符”。只删最后一个字符请用 `[:-1]`。

### 5.4 截取前 N 个字符

```jinja2
{{ bi.profile[:20] }}
```

Jinja 的 `truncate` 会在末尾追加省略号，并且默认有 5 个字符的容差；要严格截到总长度 20（含省略号）可以写：

```jinja2
{{ bi.profile | truncate(20, true, '…', 0) }}
```

### 5.5 换行：直接使用真实换行

如果 `bi.profile` 里已包含真实换行符（`第一行\n第二行`），直接写：

```jinja2
{{ bi.profile }}
```

`docxtpl` 会把变量值中的换行转为 Word 的换行符。

把空格替换成 Word 换行：

```jinja2
{{ bi.profile | replace(' ', '\n') }}
```

> 不要使用 `replace('\n', '<br>')`。`<br>` 不是 Word 换行；当前 docxtpl 默认不启用 HTML 自动转义，输出 `<br>` 不会得到换行，可能被 Word 当作未知标签，导致内容显示异常。

### 5.6 替换文本

```jinja2
{{ bi.profile | replace('旧文字', '新文字') }}
{{ ai.status | replace('在职', '正式在职') }}
```

---

## 六、数字与时长格式化

Jinja 的 `round` 返回浮点数（可能显示 `11.0`）；要显示整数，再串联 `| int`。`| int` 是截断，不等同四舍五入。

```jinja2
司龄：{{ ai.years | float | round | int }} 年
总工作年限：{{ ai.work | float | round | int }} 年
年龄：{{ ai.age | float | round | int }} 岁
毕业院校工作年限：{{ bi.work | round | int }} 年
```

保留小数：

```jinja2
司龄：{{ ai.years | float | round(1) }} 年
总工作年限：{{ ai.work | float | round(1) }} 年
```

时长字段 `dur` 是数值、单位为月：

```jinja2
工作经历时长：{{ exp.dur }} 个月
工作经历时长：{{ (exp.dur / 12) | round(1) }} 年
项目时长：{{ prj.dur }} 个月
```

> `round`、`int`、`float` 只适合数值字段。年龄/工龄等输入若含异常单位或文本，`float` 可能得到 0；模板里可先 `{{ ai.age | default(0, true) }}`，或在源数据阶段修正。

---

## 七、简历照片（第一轮，仅 Word）

在 Word 模板固定照片区域内放置单独的普通段落或单元格：

```jinja2
{{ photo }}
```

规则：

- 照片在**渲染阶段**按简历 JSON 文件名里的 `工号_姓名` 匹配，不写入 JSON，无需为此重新生成 JSON。
- 优先级：`07003_张三1_个人证件照.jpg` 等**完整姓名（含末尾数字）**优先；没有时才找 `07003_张三_*.jpg` 等无数字基础姓名。
- 描述后缀任意，例如 `_个人证件照`、`_一寸证件照`、`_证件照_版本2`；扩展名支持 `.jpg/.jpeg/.png/.bmp/.tif/.tiff`，以及单页证件照 `.pdf`。
- 不裁切、不拉伸，只按 EXIF 摆正并等比适配；默认最大显示范围 **25×35 mm**，高分辨率照片最长边缩小到约 **1200 px**。
- 缺照片或坏图时 `photo` 不插入，模板中的占位符渲染为空，不影响其他字段。
- 仅第一轮 Word `.docx` 正式生成和预览支持；`.xlsx` 模板不支持照片。

照片位建议：

```text
┌──────────────┐
│   {{ photo }}  │  ← 单独一段，水平/垂直居中
└──────────────┘
```

---

## 八、组合案例

### 8.1 基本信息头

```jinja2
姓名：{{ bi.name }}　工号：{{ bi.emp }}　性别：{{ ai.gender or '—' }}
年龄：{{ ai.age | float | round | int }}　工作年限：{{ ai.work | float | round | int }} 年
毕业院校：{{ bi.school | default('—', true) }}　专业：{{ bi.major | default('—', true) }}
```

### 8.2 工作经历段落

```jinja2
{% for exp in we %}
{{ exp.start }}—{{ exp.end }}　{{ exp.comp }}　{{ exp.pos }}（{{ exp.dur }} 个月）
工作内容：{{ exp.desc }}
{% endfor %}
```

### 8.3 项目经历表格行

Word 表格中建立三行：

```text
{%tr for prj in pe %}                 ← 独立控制行，渲染后删除
{{ prj.proj }}｜{{ prj.role }}｜{{ prj.start }}—{{ prj.end }}｜{{ (prj.dur / 12) | round(1) }} 年
{%tr endfor %}                        ← 独立控制行，渲染后删除
```

### 8.4 综合判断

```jinja2
{% if si.degree %}学位：{{ si.degree }}{% else %}学位：—{% endif %}
政治面貌：{{ ai.pol | default('—', true) }}
{% if pe %}项目数量：{{ pe | length }} 个{% else %}暂无项目经历{% endif %}
```

---

## 九、常见错误排查

| 错误写法 | 问题 | 正确做法 |
|---|---|---|
| `{{ BasicInfo.Name }}` | 默认流程已转换成短键，取不到值 | `{{ bi.name }}` |
| `{{ work.CompanyName }}` 放在 `{% for exp in we %}` 外/内 | `work` 不是上下文顶层键，且字段已转短键 | `{% for exp in we %}{{ exp.comp }}{% endfor %}` |
| `{{ bi.profile \| rstrip('-') }}` | Jinja 没有 `rstrip` 过滤器，会报 TemplateAssertionError | `{{ bi.profile[:-1] }}` 或 `{{ bi.profile.rstrip('-') }}` |
| `{{ bi.profile \| replace('\n', '<br>') }}` | `<br>` 不是 Word 换行 | 直接 `{{ bi.profile }}`，或把分隔符替换成 `'\n'` |
| `{{ bi.emp \| int }}` | 工号前导零丢失 | 保持 `{{ bi.emp }}` 字符串 |
| `{{ ai.years \| round \| int }}` 得到 `11.0` | `round` 返回浮点 | `{{ ai.years \| float \| round \| int }}` |
| `{{ we }}` 希望自动分行 | 输出的是列表对象的字符串形式 | 用 `{% for exp in we %}` |
| 在 Word 表格里用普通 `{% for %}` 想新增多行 | 行不会自动复制 | 使用 `{%tr for exp in we %}` / `{%tr endfor %}` |
| `{{ se|default('') }}` 等拼写错误 | 键名大小写/拼写不对时得到空值 | 对照短键表；工号、邮箱、特殊信息分别注意 `bi`/`ai`/`si` |
| Word 自动改成中文引号 `’` | Jinja 语法错误或条件永远不成立 | 使用英文直引号 `'男'` |

### 建议的模板改动流程

1. 在模板中只写短键占位符，先保留原模板副本。
2. 用一小批数据点击「预览效果」，核对字段和照片显示。
3. 再点击「生成简历」，检查最终 Word 的换行、表格增行、数值和照片比例。
4. 若某个字段为空，先查 JSON 的实际字段名和是否由该模板上下文提供；不要先怀疑 Jinja 语法。
