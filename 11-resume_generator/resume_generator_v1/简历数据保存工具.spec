# -*- mode: python ; coding: utf-8 -*-


a = Analysis(
    ['get_data_from_json.py'],
    pathex=[],
    binaries=[],
    datas=[('resources/icons/sunline.ico', 'resources/icons')],
    hiddenimports=['ttkthemes'],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=['matplotlib', 'scipy', 'IPython', 'jupyter', 'notebook', 'pytest', 'numba', 'numexpr', 'bottleneck', 'tables', 'pyarrow', 'fastparquet', 'sqlalchemy', 's3fs', 'gcsfs', 'fsspec',  'odf',  'bs4', 'html5lib', 'PySide2', 'PySide6', 'PyQt6', 'tkinter.test', 'unittest', 'test',
        # --- 打包/开发工具，运行时绝对用不到 ---
        'setuptools', 'pkg_resources', 'pip', 'wheel',
        # --- 标准库里用不到的大块 ---
        'pydoc', 'doctest', 'lib2to3', 'curses', 'turtle', 'idlelib', 'xmlrpc',
        # --- 以下几项【先运行 find_used_imports.py 确认项目没用到再取消注释】---
        # 'tkinter', 'PIL.ImageTk',                       # 项目里没有任何 tkinter 代码时可去掉（约 10MB）
        # 'cv2',                                          # opencv-python，体积最大（约 50MB+）
        # 'xlrd', 'xlwt', 'xlutils',                      # 只处理 .xlsx 时可去掉
        # 'psutil', 'tqdm', 'colorama',
        # 'numpy', 'pandas', 'dateutil', 'pytz', 'tzdata' # 业务模块完全不用 pandas 时整组去掉（约 60MB）
    ],    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name='简历数据保存工具',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    runtime_tmpdir=None,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    version='version_info.txt',
    icon=['resources\\icons\\sunline.ico'],
)
