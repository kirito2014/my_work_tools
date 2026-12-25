#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
简历预览服务模块（独立模块，不依赖/不修改 resume_gui.py 的内部实现）

功能：
  在本地启动一个只监听 127.0.0.1 的HTTP服务，用于在浏览器中预览
  "选定的简历模板 + 随机一位人员" 的真实渲染效果（docx -> PDF -> 网页内嵌）。

设计说明：
  - 完全复用 render_from_docx.generate_resume_from_json() 做真实渲染，
    保证预览效果和正式生成的简历完全一致（包括 key_map_convert 长短键转换步骤）。
  - docx -> pdf 转换使用 Word COM（与项目里 doc_converter.py 相同的技术方案），
    不引入任何新的第三方依赖。仅在实际转换时才 import comtypes，
    因此即使当前环境没有装 comtypes / Word，本模块本身也可以正常被导入，
    只有在真正预览时才会报错提示。
  - 只依赖 Python 标准库（http.server）作为服务器，无需安装 Flask 等额外包，
    打包 exe 时不需要处理额外依赖。
"""

import os
import sys
import json
import html
import secrets
import shutil
import tempfile
import random
import threading
import traceback
import importlib.util
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, urlencode

from package.utils.template_resolver import (
    resolve_bank_template,
    list_configured_banks_with_templates,
)
from package.utils.resume_photo import PhotoLibrary


# 每次进程启动生成一次性访问令牌，阻止其他本地网页/进程直接调用预览接口。
_ACCESS_TOKEN = secrets.token_urlsafe(24)
# “预览效果”与主界面当前照片目录联动：GUI 每次打开预览前调用 set_photo_dir()。
# None 表示未选择，此时 Word 预览默认使用简历 JSON 所在目录。
_preview_photo_dir = None


def set_photo_dir(photo_dir):
    """更新下一次/后续预览请求使用的照片目录（仅 Word .docx 模板生效）。"""
    global _preview_photo_dir
    value = os.fspath(photo_dir).strip() if photo_dir is not None else ""
    _preview_photo_dir = value or None
    return _preview_photo_dir


# ============================================================
# 动态模块加载（与主项目现有的三级导入方式保持一致，保证独立可用）
# ============================================================
def _load_module(module_name, filename, base_dir):
    """依次尝试：包路径导入 -> 直接导入 -> 从文件动态加载"""
    try:
        return __import__(f"package.functions.{module_name}", fromlist=[module_name])
    except ImportError:
        pass
    try:
        return __import__(module_name)
    except ImportError:
        pass
    try:
        file_path = os.path.join(base_dir, 'package', 'functions', filename)
        if os.path.exists(file_path):
            spec = importlib.util.spec_from_file_location(module_name, file_path)
            module = importlib.util.module_from_spec(spec)
            sys.modules[module_name] = module
            spec.loader.exec_module(module)
            return module
    except Exception as e:
        print(f"[preview_server] 动态加载模块 {module_name} 失败: {e}")
    return None


# ============================================================
# 预览上下文：路径、已加载模块、核心业务逻辑
# ============================================================
class PreviewContext:
    def __init__(self, base_dir):
        self.base_dir = base_dir
        self.template_dir = os.path.join(base_dir, "template")
        self.modify_json_dir = os.path.join(base_dir, "output", "modify_json")
        self.temp_dir = os.path.join(base_dir, "temp", "preview")
        os.makedirs(self.temp_dir, exist_ok=True)

        # 复用主项目已有的渲染模块和键值转换模块
        self.render_module = _load_module("render_from_docx", "render_from_docx.py", base_dir)
        self.excel_render_module = _load_module("render_2_excel", "render_2_excel.py", base_dir)
        self.key_map_convert = _load_module("key_map_convert", "key_map_convert.py", base_dir)

    # ---------------- 数据相关 ----------------
    def get_available_banks(self):
        """返回已配置且能解析到 docx/xlsx 模板的银行；历史目录/别名同样支持。"""
        config_file = os.path.join(getattr(self, "base_dir", ""), "config", "bank_list.config")
        if os.path.isfile(config_file):
            return list_configured_banks_with_templates(config_file, self.template_dir)
        # 配置不存在时保留扫描回退，便于独立测试或恢复旧目录。
        banks = set()
        suffixes = ("_简历模板.docx", "_简历模板.xlsx")
        if os.path.isdir(self.template_dir):
            for f in os.listdir(self.template_dir):
                for suffix in suffixes:
                    if f.endswith(suffix):
                        banks.add(f[: -len(suffix)])
        return sorted(banks)

    def pick_random_person(self):
        """从 output/modify_json 目录中随机挑选一位人员，并返回文件名中的身份。

        返回 ``(显示名, 原始人员数据, (工号, 文件名姓名))``。简历文件名里的姓名
        才保留重复姓名数字后缀，预览照片匹配必须使用它，不能用 JSON 内部可能
        丢了数字的姓名。
        """
        if not os.path.isdir(self.modify_json_dir):
            raise FileNotFoundError(f"JSON目录不存在: {self.modify_json_dir}，请先解析简历入库")

        json_files = [f for f in os.listdir(self.modify_json_dir) if f.endswith(".json")]
        if not json_files:
            raise FileNotFoundError("output/modify_json 目录下没有任何JSON文件，请先解析简历入库")

        random.shuffle(json_files)
        for fname in json_files:
            try:
                with open(os.path.join(self.modify_json_dir, fname), "r", encoding="utf-8") as f:
                    data = json.load(f)
                if data:
                    person_name = random.choice(list(data.keys()))
                    stem = os.path.splitext(fname)[0]
                    parts = stem.split("_", 2)
                    if len(parts) >= 2 and parts[0].strip() and parts[1].strip():
                        identity = (parts[0].strip(), parts[1].strip())
                    else:
                        identity = None
                    return person_name, data[person_name], identity
            except Exception:
                continue
        raise ValueError("modify_json 目录下的JSON文件均为空或无法解析")

    # ---------------- 渲染相关 ----------------
    def render_preview_pdf(self, bank_name):
        """
        渲染 "指定模板 + 随机一位人员" 的简历，返回 (pdf_path, person_name)
        支持 docx 与 xlsx 模板；每次请求使用独立临时目录，由调用方读取 PDF 后清理。
        """
        # 白名单校验必须在拼接路径之前，不能接受 ../ 或绝对路径。
        available = self.get_available_banks()
        if bank_name not in available:
            raise ValueError("无效或不可用的银行模板")
        template_path = resolve_bank_template(self.template_dir, bank_name)
        if not template_path or not os.path.isfile(template_path):
            raise FileNotFoundError("未找到该银行可用的简历模板")
        use_xlsx = template_path.lower().endswith(".xlsx")
        if use_xlsx:
            if self.excel_render_module is None or not hasattr(self.excel_render_module, "generate_resume_from_excel_original"):
                raise RuntimeError("未能加载 render_2_excel 模块，无法预览该 Excel 模板")
        elif self.render_module is None or not hasattr(self.render_module, "generate_resume_from_json"):
            raise RuntimeError("未能加载 render_from_docx 模块，无法渲染预览")

        picked = self.pick_random_person()
        if len(picked) == 3:
            person_name, person_data, file_identity = picked
        else:
            # 兼容旧测试/旧调用方仍返回二元组的随机选人回调。
            person_name, person_data = picked
            file_identity = None
        if file_identity is None:
            basic = person_data.get("BasicInfo") or {}
            addition = person_data.get("AdditionInfo") or {}
            emp_no = basic.get("EmpNo") or addition.get("EmpNo") or ""
            display_name = basic.get("Name") or addition.get("Name") or person_name
            file_identity = (str(emp_no).strip() if emp_no else "",
                             str(display_name).strip() if display_name else "")
        request_dir = tempfile.mkdtemp(prefix="preview_", dir=self.temp_dir)
        try:
            # 统一转成短键，与正式批渲染保持一致；已是短键的数据保持不变。
            render_data = person_data
            if self.key_map_convert and hasattr(self.key_map_convert, "convert_resume_data"):
                try:
                    converted = self.key_map_convert.convert_resume_data({person_name: person_data})
                    render_data = converted.get(person_name, person_data)
                except Exception as e:
                    print(f"[preview_server] key_map_convert转换失败，使用原始数据渲染: {e}")

            if use_xlsx:
                xlsx_path = self.excel_render_module.generate_resume_from_excel_original(
                    render_data, template_path, request_dir,
                    f"预览_{person_name}", bank_name,
                )
                if not xlsx_path or not os.path.isfile(xlsx_path):
                    raise RuntimeError("Excel 模板渲染失败，详情请查看后台控制台日志")
                with _RENDER_LOCK:
                    pdf_path = _convert_xlsx_to_pdf(xlsx_path, request_dir)
            else:
                photo_library = None
                prepared_photo = None
                try:
                    effective_photo_dir = (
                        getattr(self, "photo_dir", None) or _preview_photo_dir
                        or getattr(self, "modify_json_dir", None)
                        or os.path.join(self.base_dir, "output", "modify_json")
                    )
                    try:
                        photo_library = PhotoLibrary(effective_photo_dir)
                    except Exception as photo_exc:
                        print(f"[preview_server] 照片目录不可用，预览按无照片方式: {photo_exc}")
                    if photo_library is not None:
                        emp_no, photo_name = file_identity
                        prepared_photo = photo_library.prepare_for_person(emp_no, photo_name)
                        for photo_message in photo_library.messages:
                            print(f"[preview_server] {photo_message}")
                    docx_path = self.render_module.generate_resume_from_json(
                        render_data, template_path, request_dir,
                        f"预览_{person_name}", bank_name,
                        photo=prepared_photo,
                    )
                finally:
                    if photo_library is not None:
                        photo_library.close()
                if not docx_path or not os.path.isfile(docx_path):
                    raise RuntimeError("docx渲染失败，详情请查看后台控制台日志")
                # Word COM 不支持并发调用，转换串行；每个请求目录独立避免输出竞争。
                with _RENDER_LOCK:
                    pdf_path = _convert_docx_to_pdf(docx_path, request_dir)
            return pdf_path, person_name
        except BaseException:
            shutil.rmtree(request_dir, ignore_errors=True)
            raise


_RENDER_LOCK = threading.Lock()


def _convert_docx_to_pdf(docx_path, output_dir):
    """
    使用 Word COM 将 docx 转换为 pdf。
    与 doc_converter.py 使用同一套技术方案（comtypes + Word.Application），
    但独立实现，不 import/依赖 doc_converter.py，避免任何交叉影响。

    注意：Word COM 不支持多线程并发调用，本函数调用方必须持有 _RENDER_LOCK。
    """
    import comtypes
    import comtypes.client  # 延迟导入：仅在真正需要转换时才要求环境已安装Word/comtypes

    pdf_path = os.path.join(output_dir, os.path.splitext(os.path.basename(docx_path))[0] + ".pdf")
    if os.path.exists(pdf_path):
        try:
            os.remove(pdf_path)
        except Exception:
            pass

    # ThreadingHTTPServer每个请求都在新线程里执行，COM单元状态不会自动继承，
    # 必须在当前线程显式初始化COM，否则CreateObject可能报错或行为异常
    comtypes.CoInitialize()
    word = None
    doc = None
    try:
        word = comtypes.client.CreateObject("Word.Application")
        word.Visible = False
        doc = word.Documents.Open(os.path.abspath(docx_path))
        doc.SaveAs(os.path.abspath(pdf_path), FileFormat=17)  # 17 = wdFormatPDF
    except Exception as e:
        raise RuntimeError(f"docx转PDF失败（请确认本机已安装Word）: {e}")
    finally:
        if doc is not None:
            try:
                doc.Close(SaveChanges=False)
            except Exception:
                pass
        if word is not None:
            try:
                word.Quit(SaveChanges=False)
            except Exception:
                pass
        comtypes.CoUninitialize()

    if not os.path.exists(pdf_path):
        raise RuntimeError("PDF文件未生成，转换可能失败")
    return pdf_path


def _convert_xlsx_to_pdf(xlsx_path, output_dir):
    """用 Excel COM 把预览 xlsx 导出为 PDF；调用方必须持有 _RENDER_LOCK。"""
    import comtypes
    import comtypes.client

    pdf_path = os.path.join(output_dir, os.path.splitext(os.path.basename(xlsx_path))[0] + ".pdf")
    comtypes.CoInitialize()
    excel = None
    workbook = None
    try:
        excel = comtypes.client.CreateObject("Excel.Application")
        excel.Visible = False
        excel.DisplayAlerts = False
        workbook = excel.Workbooks.Open(os.path.abspath(xlsx_path), ReadOnly=True)
        # 0 = xlTypePDF, 0 = xlQualityStandard
        workbook.ExportAsFixedFormat(0, os.path.abspath(pdf_path))
    except Exception as e:
        raise RuntimeError(f"xlsx转PDF失败（请确认本机已安装Excel）: {e}")
    finally:
        if workbook is not None:
            try:
                workbook.Close(SaveChanges=False)
            except Exception:
                pass
        if excel is not None:
            try:
                excel.Quit()
            except Exception:
                pass
        comtypes.CoUninitialize()
    if not os.path.exists(pdf_path):
        raise RuntimeError("PDF文件未生成，Excel 转换可能失败")
    return pdf_path


def _warmup_word_com():
    """
    服务启动后在后台线程预热一次Word COM，提前触发comtypes typelib生成，
    避免用户第一次点预览时卡在这个一次性的耗时初始化上。失败静默忽略。
    """
    def _run():
        try:
            import comtypes
            import comtypes.client
            # 预热也使用同一把 Word COM 串行锁，避免与用户首次预览同时创建实例。
            with _RENDER_LOCK:
                comtypes.CoInitialize()
                word = None
                try:
                    word = comtypes.client.CreateObject("Word.Application")
                    word.Visible = False
                    print("[preview_server] Word COM 预热完成")
                finally:
                    try:
                        if word is not None:
                            word.Quit(SaveChanges=False)
                    finally:
                        comtypes.CoUninitialize()
        except Exception as e:
            print(f"[preview_server] Word COM 预热失败（不影响后续正常使用，仅首次预览会稍慢）: {e}")

    threading.Thread(target=_run, daemon=True).start()


# ============================================================
# 网页模板
# ============================================================
_PAGE_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<title>简历模板预览</title>
<style>
  body {{ font-family: "Microsoft YaHei", "微软雅黑", sans-serif; margin: 0; padding: 16px; background:#f5f6fa; }}
  h2 {{ margin: 0 0 12px 0; color: #333; font-size: 18px; }}
  .toolbar {{ display:flex; align-items:center; gap:12px; margin-bottom:12px; flex-wrap: wrap; }}
  select, button {{ padding:6px 12px; font-size:14px; border-radius:4px; border:1px solid #ccc; }}
  button {{ cursor:pointer; background:#4a90e2; color:#fff; border:none; }}
  button:hover {{ background:#357abd; }}
  iframe {{ width:100%; height:82vh; border:1px solid #ddd; background:#fff; border-radius:4px; }}
  #status {{ color:#888; margin-left:4px; }}
  #personName {{ color: #4a90e2; font-weight: bold; }}
</style>
</head>
<body>
  <h2>简历模板预览（随机人员渲染效果）</h2>
  <div class="toolbar">
    <label>选择简历模板：</label>
    <select id="bankSelect">{options}</select>
    <button id="reloadBtn" onclick="reload()">换一个人预览</button>
    <span id="status"></span>
    <span id="personName"></span>
  </div>
  <iframe id="previewFrame" src="about:blank"></iframe>
  <script>
    var currentController = null;
    var currentBlobUrl = null;
    var previewToken = {preview_token_literal};

    function reload() {{
      var bank = document.getElementById('bankSelect').value;
      if (!bank) {{ return; }}

      // 主动取消上一个还没完成的请求，避免并发触发多个Word COM调用
      if (currentController) {{
        currentController.abort();
      }}
      currentController = new AbortController();

      var btn = document.getElementById('reloadBtn');
      btn.disabled = true;
      document.getElementById('status').innerText = '正在渲染，请稍候（首次预览可能需要几十秒）...';
      document.getElementById('personName').innerText = '';

      var url = '/render_pdf?bank=' + encodeURIComponent(bank) + '&token=' + encodeURIComponent(previewToken) + '&r=' + Date.now();
      fetch(url, {{ signal: currentController.signal }})
        .then(function(resp) {{
          if (!resp.ok) {{ throw new Error('服务器返回状态码 ' + resp.status); }}
          var nameHex = resp.headers.get('X-Person-Name');
          if (nameHex) {{
            try {{
              var bytes = nameHex.match(/.{{2}}/g).map(function(h) {{ return parseInt(h, 16); }});
              var name = new TextDecoder('utf-8').decode(new Uint8Array(bytes));
              document.getElementById('personName').innerText = '当前预览人员：' + name;
            }} catch (e) {{}}
          }}
          return resp.blob();
        }})
        .then(function(blob) {{
          if (currentBlobUrl) {{ URL.revokeObjectURL(currentBlobUrl); }}
          currentBlobUrl = URL.createObjectURL(blob);
          document.getElementById('previewFrame').src = currentBlobUrl;
          document.getElementById('status').innerText = '';
          btn.disabled = false;
        }})
        .catch(function(err) {{
          if (err.name === 'AbortError') {{ return; }} // 被新请求取消，无需提示
          document.getElementById('status').innerText = '渲染失败: ' + err.message;
          btn.disabled = false;
        }});
    }}
    document.getElementById('bankSelect').addEventListener('change', reload);
    window.onload = function() {{
      if (document.getElementById('bankSelect').value) {{ reload(); }}
    }};
  </script>
</body>
</html>
"""

_ERROR_PAGE = """<html><body style="font-family:sans-serif;color:#c0392b;padding:24px;">
<h3>预览渲染失败</h3><p>{message}</p></body></html>"""

_EMPTY_PAGE = """<html><body style="font-family:sans-serif;color:#888;padding:24px;">
<p>未在 template 目录下找到任何 "xxx_简历模板.docx" 文件，请先配置模板。</p></body></html>"""


# ============================================================
# HTTP服务
# ============================================================
def _make_handler(ctx: "PreviewContext"):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass  # 静音默认访问日志，避免刷屏主程序控制台

        def do_GET(self):
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            supplied = (qs.get("token") or [""])[0]
            if not supplied or not secrets.compare_digest(supplied, _ACCESS_TOKEN):
                self._send_html(403, _ERROR_PAGE.format(message="访问令牌无效，请从简历生成器重新打开预览。"))
                return
            try:
                if parsed.path == "/":
                    self._serve_index(qs)
                elif parsed.path == "/render_pdf":
                    self._serve_pdf(qs)
                else:
                    self.send_error(404, "Not Found")
            except Exception as e:
                traceback.print_exc()
                self._send_html(500, _ERROR_PAGE.format(message="预览失败，请查看桌面程序日志。"))

        def _serve_index(self, qs):
            banks = ctx.get_available_banks()
            if not banks:
                self._send_html(200, _EMPTY_PAGE)
                return
            default_bank = qs.get("bank", [banks[0]])[0]
            if default_bank not in banks:
                default_bank = banks[0]
            options_html = "".join(
                '<option value="{b}"{sel}>{b}</option>'.format(
                    b=html.escape(b, quote=True), sel=' selected' if b == default_bank else ''
                )
                for b in banks
            )
            page = _PAGE_TEMPLATE.format(
                options=options_html,
                preview_token_literal=json.dumps(_ACCESS_TOKEN),
            )
            self._send_html(200, page)

        def _serve_pdf(self, qs):
            bank_name = qs.get("bank", [""])[0]
            if not bank_name:
                self._send_html(400, _ERROR_PAGE.format(message="缺少 bank 参数"))
                return
            request_dir = None
            try:
                pdf_path, person_name = ctx.render_preview_pdf(bank_name)
                request_dir = os.path.dirname(pdf_path)
                with open(pdf_path, "rb") as f:
                    body = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "application/pdf")
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Content-Disposition", 'inline; filename="preview.pdf"')
                self.send_header("Content-Length", str(len(body)))
                # 姓名可能含中文，HTTP header需要用latin-1安全的编码方式传递
                self.send_header("X-Person-Name", person_name.encode("utf-8").hex())
                self.end_headers()
                self.wfile.write(body)
            except (ConnectionAbortedError, BrokenPipeError, ConnectionResetError):
                # 客户端中途取消了请求（比如又点了一次"换一个人"或刷新了页面），属正常现象，无需报错
                print("[preview_server] 客户端提前断开了连接（通常是重复请求导致，可忽略）")
            except Exception as e:
                traceback.print_exc()
                try:
                    self._send_html(500, _ERROR_PAGE.format(message="预览渲染失败，请检查模板和本机 Office；详情见程序日志。"))
                except Exception:
                    pass
            finally:
                # 响应正文读取/发送完毕后不再保留含真实简历的 docx/xlsx/pdf。
                if request_dir:
                    shutil.rmtree(request_dir, ignore_errors=True)

        def _send_html(self, status, html):
            body = html.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; script-src 'self' 'unsafe-inline'; "
                             "style-src 'self' 'unsafe-inline'; frame-src blob:; object-src 'none'")
            self.end_headers()
            self.wfile.write(body)

    return Handler


_server_instance = None
_server_thread = None
_server_port = None


def start_server_background(base_dir, preferred_port=8899, max_attempts=10):
    """
    在后台守护线程中启动预览服务器。
    幂等：重复调用不会重复启动，直接返回已启动的端口。
    自动处理端口占用：从 preferred_port 开始，最多尝试 max_attempts 次递增端口。
    """
    global _server_instance, _server_thread, _server_port
    if _server_instance is not None:
        return _server_port

    ctx = PreviewContext(base_dir)
    handler_cls = _make_handler(ctx)

    last_err = None
    for i in range(max_attempts):
        port = preferred_port + i
        try:
            _server_instance = ThreadingHTTPServer(("127.0.0.1", port), handler_cls)
            _server_port = port
            break
        except OSError as e:
            last_err = e
            continue
    else:
        print(f"[preview_server] 启动失败，端口 {preferred_port}-{preferred_port + max_attempts - 1} 均被占用: {last_err}")
        return None

    _server_thread = threading.Thread(target=_server_instance.serve_forever, daemon=True)
    _server_thread.start()
    print(f"[preview_server] 预览服务已在后台启动: http://127.0.0.1:{_server_port}/")

    return _server_port


def get_server_port():
    return _server_port


def get_preview_url(bank_name=None):
    if _server_port is None:
        return None
    query = {"token": _ACCESS_TOKEN}
    if bank_name:
        query["bank"] = bank_name
    return f"http://127.0.0.1:{_server_port}/?{urlencode(query)}"
