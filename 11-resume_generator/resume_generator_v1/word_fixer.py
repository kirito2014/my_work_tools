from docx import Document
from docx.oxml.ns import qn

def row_total(tr):
    """一行所有单元格 tcW 之和"""
    total = 0
    for tc in tr.findall(qn('w:tc')):
        tcPr = tc.tcPr
        w = tcPr.find(qn('w:tcW')) if tcPr is not None else None
        if w is not None:
            total += int(w.get(qn('w:w')))
    return total

def find_bad_rows(path):
    doc = Document(path)
    for ti, tbl in enumerate(doc.tables):
        rows = tbl._tbl.findall(qn('w:tr'))
        base = row_total(rows[0])
        bad = [(i, row_total(tr)) for i, tr in enumerate(rows) if row_total(tr) != base]
        print(f"表格 {ti}: 基准总宽度={base}，共 {len(rows)} 行，异常 {len(bad)} 行")
        for i, t in bad:
            print(f"  第 {i+1} 行（0起始为 {i}）: 总宽度={t}，差值={t-base:+d}")
    return doc

find_bad_rows("D:/github/11-resume_generator/resume_generator_v1/input/16315+秦剑兵+工作简历.docx")
#find_bad_rows("D:\\github\\11-resume_generator\\output.docx")