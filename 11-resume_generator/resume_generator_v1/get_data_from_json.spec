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
    excludes=[],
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
    name='get_data_from_json',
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
    icon=['resources\\icons\\sunline.ico'],
)
