# -*- mode: python ; coding: utf-8 -*-


a = Analysis(
    ['resume_gui_qt5.py'],
    pathex=[],
    binaries=[],
    datas=[('resources/icons/sunline.ico', 'resources/icons'), ('resources/bank_pics', 'resources/bank_pics'), ('template', 'template'), ('config', 'config'), ('check_ui.py', '.'), ('package/functions/batch_render_from_docx.py', '.'), ('package/functions/batch_render_from_docx.py', 'package/functions'), ('package/functions/get_emp_list.py', '.'), ('package/functions/get_emp_list.py', 'package/functions'), ('package/functions/check_resume_valid.py', '.'), ('package/functions/check_resume_valid.py', 'package/functions'),('package/functions/preview_server.py', 'package/functions'), ('package/functions/add_special_info.py', 'package/functions'), ('package/functions/key_map_convert.py', 'package/functions'),('package/functions/render_from_docx.py', 'package/functions'), ('package/functions/render_2_excel.py', 'package/functions'), ('package/functions/merge_files.py', 'package/functions'), ('package/functions/doc_2_json_alter.py', 'package/functions'), ('package/utils/icon_converter.py', 'package/utils')],
    hiddenimports=['package.functions.doc_2_json', 'package.functions.add_special_info', 'package.functions.render_from_docx', 'package.functions.key_map_convert', 'package.functions.batch_render_from_docx', 'package.functions.get_emp_list', 'package.functions.check_resume_valid', 'package.functions.excel_2_json', 'package.utils.excel_reader', 'package.functions.render_2_excel', 'package.functions.doc_2_json_alter', 'package.functions.merge_files','package.functions.preview_server','package.functions.doc_converter', 'package.functions.update_specific_jsons','package.utils.excel_helper', 'package.utils.icon_converter','PIL.Image', 'PyQt5.sip','check_ui', 'bank_management'],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=['matplotlib', 'scipy', 'IPython', 'jupyter', 'notebook', 'pytest', 'numba', 'numexpr', 'bottleneck', 'tables', 'pyarrow', 'fastparquet', 'sqlalchemy', 's3fs', 'gcsfs', 'fsspec',  'odf',  'bs4', 'html5lib', 'PySide2', 'PySide6', 'PyQt6', 'tkinter.test', 'unittest', 'test'],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name='简历生成器',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    runtime_tmpdir=None,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    version='version_info.txt',
    icon=['resources\\icons\\sunline.ico'],
)
