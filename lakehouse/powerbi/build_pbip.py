"""
build_pbip.py — Sinh dự án Power BI (định dạng .pbip, dạng văn bản) cho báo cáo TLCN Lakehouse: 18 trang.

    python powerbi/build_pbip.py                 # ghi powerbi/TLCN_Lakehouse.pbip + 2 thư mục .Report / .SemanticModel
    python powerbi/build_pbip.py --folder "E:\\khac\\exports\\gold\\"   # đổi thư mục Parquet mặc định

Mở bằng Power BI Desktop (bản 2023-06 trở lên, File → Open → TLCN_Lakehouse.pbip) rồi bấm Refresh.
  - TLCN_Lakehouse.SemanticModel/model.bim : mô hình dữ liệu (TMSL) — bảng, quan hệ, measure (pbip_model.py)
  - TLCN_Lakehouse.Report/definition/       : 10 trang báo cáo định dạng PBIR (mỗi trang / visual 1 file JSON,
                                              đúng schema công khai của Microsoft) — định nghĩa ở build_pages()
Vì cả dự án là văn bản nên commit được vào git, xem được thay đổi, và sinh lại bất cứ lúc nào bằng lệnh trên.
Nếu sửa báo cáo trực tiếp trong Power BI Desktop rồi lưu, Desktop ghi đè các file này — khi đó đừng chạy lại
script (sẽ mất phần sửa tay), hoặc chuyển phần sửa vào script.
Tài liệu: docs/POWERBI.md
"""
from __future__ import annotations

import argparse
import json
import shutil
import uuid
from pathlib import Path

from pbip_model import CALC_COLUMNS, M_TABLES, MEASURES, MONEY_MEASURES, RELATIONSHIPS, TABLES, TR

NAME = "TLCN_Lakehouse"
MEASURE_TABLE = "Đo lường"
NS = uuid.UUID("6f1c2a77-0b8e-4d0f-9d55-6f6c1b7a1e01")        # sinh GUID cố định → sinh lại không đổi file


def gid(*parts) -> str:
    return str(uuid.uuid5(NS, "|".join(map(str, parts))))


# =================================================================================================== MÔ HÌNH
DT = {"s": ("string", "type text"), "i": ("int64", "Int64.Type"), "d": ("double", "type number"),
      "b": ("boolean", "type logical"), "date": ("dateTime", "type date"), "ts": ("dateTime", "type datetime")}


def parse_cols(spec: str) -> list[tuple[str, str]]:
    return [tuple(c.split(":")) for c in spec.split(",")]


def column_json(table: str, name: str, typ: str) -> dict:
    data_type = DT[typ][0]
    col = {"name": name, "dataType": data_type, "sourceColumn": name, "lineageTag": gid(table, name),
           "summarizeBy": "none"}
    if typ == "date":
        col["formatString"] = "dd/MM/yyyy"
    elif typ == "ts":
        col["formatString"] = "dd/MM/yyyy HH:mm"
    elif typ == "d":
        col["formatString"] = "#,0.##"
    elif typ == "i":
        col["formatString"] = "0"
    return col


def parquet_m(file: str, cols: list[tuple[str, str]]) -> str:
    names = ", ".join(f'"{c}"' for c, _ in cols)
    types = ", ".join(f'{{"{c}", {DT[t][1]}}}' for c, t in cols)
    return ("let\n"
            f'    Source = Parquet.Document(File.Contents(ExportFolder & "{file}.parquet")),\n'
            f"    Picked = Table.SelectColumns(Source, {{{names}}}, MissingField.UseNull),\n"
            f"    Typed = Table.TransformColumnTypes(Picked, {{{types}}})\n"
            "in\n"
            "    Typed")


def card_only_measures(pages) -> set[str]:
    """Measure chỉ xuất hiện trong thẻ số (card / multiRowCard) → trả 0 thay vì (Blank).
    Không áp cho measure dùng trong bảng / biểu đồ: ở đó 0 sẽ làm hiện cả những dòng không có số liệu."""
    in_cards, elsewhere = set(), set()
    for p in pages:
        for v in p.visuals:
            vis = v["visual"]
            for role in vis.get("query", {}).get("queryState", {}).values():
                for pr in role["projections"]:
                    m = pr["field"].get("Measure")
                    if m:
                        (in_cards if vis["visualType"] in ("card", "multiRowCard") else elsewhere).add(m["Property"])
    # measure được measure khác gọi tới (vd [TB 10 ngày (K03)] trong [Số ngày còn bán (K04)]) cũng không đổi,
    # vì 0 sẽ lan sang measure kia
    referenced = {m for m in in_cards if any(f"[{m}]" in e for n, e, _, _ in MEASURES if n != m)}
    return in_cards - elsewhere - referenced


def build_model(folder: str, zero_if_blank: set[str] = frozenset()) -> dict:
    tables = []
    for name, (file, spec) in TABLES.items():
        cols = parse_cols(spec)
        tables.append({"name": name, "lineageTag": gid("t", name), "columns": [column_json(name, c, t) for c, t in cols],
                       "partitions": [{"name": name, "mode": "import",
                                       "source": {"type": "m", "expression": parquet_m(file, cols).split("\n")}}]})
    for name, (spec, m) in M_TABLES.items():
        cols = parse_cols(spec)
        tables.append({"name": name, "lineageTag": gid("t", name), "columns": [column_json(name, c, t) for c, t in cols],
                       "partitions": [{"name": name, "mode": "import", "source": {"type": "m", "expression": m.split("\n")}}]})
    by_name = {t["name"]: t for t in tables}

    # bảng ngày: đánh dấu Date table
    by_name["dim_date"]["dataCategory"] = "Time"
    for c in by_name["dim_date"]["columns"]:
        if c["name"] == "date_day":
            c["isKey"] = True
    for table, col, expr, dtype, sort_by in CALC_COLUMNS:
        cc = {"type": "calculated", "name": col, "dataType": dtype, "isDataTypeInferred": True, "expression": expr,
              "lineageTag": gid(table, col), "summarizeBy": "none"}
        if sort_by:
            cc["sortByColumn"] = sort_by
        by_name[table]["columns"].append(cc)

    measures = []
    for name, expr, fmt, folder_name in MEASURES:
        if name in zero_if_blank and fmt and fmt != "dd/MM/yyyy" and not name.startswith("Tăng trưởng"):
            expr = f"COALESCE({expr}, 0)"
        m = {"name": name, "expression": expr, "lineageTag": gid("m", name), "displayFolder": folder_name}
        if fmt:
            m["formatString"] = fmt
        measures.append(m)
    for name in sorted(MONEY_MEASURES):                     # bản triệu đồng cho thẻ số
        measures.append({"name": f"{name} (tr)", "expression": f"DIVIDE([{name}], 1000000)", "formatString": TR,
                         "lineageTag": gid("m", name, "tr"), "displayFolder": "Z Thẻ số (triệu đồng)"})
    tables.append({"name": MEASURE_TABLE, "lineageTag": gid("t", MEASURE_TABLE),
                   "columns": [{"name": "_", "dataType": "string", "sourceColumn": "_", "isHidden": True,
                                "lineageTag": gid(MEASURE_TABLE, "_"), "summarizeBy": "none"}],
                   "partitions": [{"name": MEASURE_TABLE, "mode": "import",
                                   "source": {"type": "m", "expression": ["let", "    Source = #table(type table [_ = text], {})",
                                                                         "in", "    Source"]}}],
                   "measures": measures})

    rels = [{"name": gid("r", f, fc, t, tc), "fromTable": f, "fromColumn": fc, "toTable": t, "toColumn": tc}
            for f, fc, t, tc in RELATIONSHIPS]
    folder_m = f'"{folder}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'
    return {
        "compatibilityLevel": 1567,
        "model": {
            "culture": "vi-VN",
            "dataAccessOptions": {"legacyRedirects": True, "returnErrorValuesAsNull": True},
            "defaultPowerBIDataSourceVersion": "powerBI_V3",
            "sourceQueryCulture": "vi-VN",
            "tables": tables,
            "relationships": rels,
            "expressions": [{"name": "ExportFolder", "kind": "m", "expression": folder_m, "lineageTag": gid("e", "folder"),
                             "annotations": [{"name": "PBI_ResultType", "value": "Text"}]}],
            "annotations": [{"name": "__PBI_TimeIntelligenceEnabled", "value": "0"},
                            {"name": "PBI_QueryOrder",
                             "value": json.dumps(["ExportFolder"] + [t["name"] for t in tables], ensure_ascii=False)}],
        },
    }


# =================================================================================================== BÁO CÁO
def lit(v) -> dict:
    if isinstance(v, bool):
        return {"expr": {"Literal": {"Value": "true" if v else "false"}}}
    if isinstance(v, (int, float)):
        return {"expr": {"Literal": {"Value": f"{v}D"}}}
    return {"expr": {"Literal": {"Value": "'" + str(v).replace("'", "''") + "'"}}}


def fref(f) -> tuple[dict, str, str | None]:
    """f = 'Tên measure' | ('bảng', 'cột') | ('bảng', 'cột', 'Tên hiển thị') → (field, queryRef, displayName)."""
    if isinstance(f, str):
        return ({"Measure": {"Expression": {"SourceRef": {"Entity": MEASURE_TABLE}}, "Property": f}},
                f"{MEASURE_TABLE}.{f}", None)
    return ({"Column": {"Expression": {"SourceRef": {"Entity": f[0]}}, "Property": f[1]}}, f"{f[0]}.{f[1]}",
            f[2] if len(f) > 2 else None)


def projection(f, active=False) -> dict:
    field, ref, disp = fref(f)
    pr = {"field": field, "queryRef": ref, "nativeQueryRef": disp or ref.split(".", 1)[1]}
    if disp:
        pr["displayName"] = disp
    if active:
        pr["active"] = True
    return pr


VC_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.5.0/schema.json"


def tr(m):
    """Measure tiền → bản triệu đồng (chỉ dùng trong thẻ số)."""
    return f"{m} (tr)" if isinstance(m, str) and m in MONEY_MEASURES else m


def color(c: str) -> dict:
    return {"solid": {"color": lit(c)}}


def gradient(input_field, colors: tuple, mid_value=None) -> dict:
    """Tô nền theo giá trị (conditional formatting): 2 màu (min→max) hoặc 3 màu (min→mid→max)."""
    field = fref(input_field)[0]
    if len(colors) == 2:
        rule = {"linearGradient2": {"min": {"color": lit(colors[0])["expr"]}, "max": {"color": lit(colors[1])["expr"]},
                                    "nullColoringStrategy": {"strategy": lit("asZero")["expr"]}}}
    else:
        mid = {"color": lit(colors[1])["expr"]}
        if mid_value is not None:
            mid["value"] = lit(mid_value)["expr"]
        rule = {"linearGradient3": {"min": {"color": lit(colors[0])["expr"]}, "mid": mid,
                                    "max": {"color": lit(colors[2])["expr"]},
                                    "nullColoringStrategy": {"strategy": lit("asZero")["expr"]}}}
    return {"solid": {"color": {"expr": {"FillRule": {"Input": field, "FillRule": rule}}}}}


# màu chủ đạo của từng trang (thanh tiêu đề, tiêu đề visual, thẻ số)
GOOD, WARN, BAD, NEUTRAL = "#16A34A", "#F59E0B", "#DC2626", "#F8FAFC"
PALETTE = ["#2563EB", "#16A34A", "#F97316", "#DB2777", "#7C3AED", "#0891B2", "#DC2626", "#CA8A04"]
BAD_GOOD = (BAD, "#FDE68A", GOOD)        # đỏ → vàng → xanh (giá trị cao là tốt)
GOOD_BAD = (GOOD, "#FDE68A", BAD)        # xanh → vàng → đỏ (giá trị cao là xấu)


class Page:
    def __init__(self, name: str, display: str, height: int = 720, accent: str = "#1D4ED8"):
        self.name, self.display, self.height, self.accent = name, display, height, accent
        self.visuals: list[dict] = []

    # ------------------------------------------------------------ khung chung
    def _add(self, x, y, w, h, visual: dict, title: str | None = None, accent: str | None = None):
        vid = gid("v", self.name, len(self.visuals)).replace("-", "")[:20]
        if title is not None:
            # tiêu đề visual: nền màu chủ đạo, chữ trắng đậm → mỗi khối nổi bật, dễ nhận ra nhóm số liệu
            visual.setdefault("visualContainerObjects", {})["title"] = [
                {"properties": {"show": lit(True), "text": lit(title), "fontColor": color("#FFFFFF"),
                                "background": color(accent or self.accent), "bold": lit(True),
                                "fontSize": lit(10), "alignment": lit("left")}}]
        self.visuals.append({"$schema": VC_SCHEMA, "name": vid,
                             "position": {"x": x, "y": y, "z": len(self.visuals) * 1000, "height": h, "width": w,
                                          "tabOrder": len(self.visuals) * 1000},
                             "visual": visual})

    def _visual(self, vtype, roles: dict, x, y, w, h, title=None, objects=None, extra=None, accent=None, sort=None):
        state = {role: {"projections": [projection(f, active=(role in ("Rows", "Category"))) for f in fields]}
                 for role, fields in roles.items() if fields}
        visual = {"visualType": vtype, "query": {"queryState": state}, "drillFilterOtherVisuals": True}
        if sort:                                  # sort = (trường, "Descending" | "Ascending")
            visual["query"]["sortDefinition"] = {"sort": [{"field": fref(sort[0])[0], "direction": sort[1]}],
                                                 "isDefaultSort": True}
        if objects:
            visual["objects"] = objects
        if extra:
            visual.update(extra)
        self._add(x, y, w, h, visual, title, accent)

    # ------------------------------------------------------------ các loại visual
    def text(self, x, y, w, h, text, size=18, bold=True, color="#1f2d3d"):
        runs = [{"value": text, "textStyle": {"fontSize": f"{size}pt", **({"fontWeight": "bold"} if bold else {}),
                                              "color": color}}]
        self._add(x, y, w, h, {"visualType": "textbox", "drillFilterOtherVisuals": True,
                               "objects": {"general": [{"properties": {"paragraphs": [{"textRuns": runs}]}}]}})

    def banner(self, title, subtitle):
        """Thanh tiêu đề trang: nền màu chủ đạo, chữ trắng (tên trang + 1 dòng giải thích)."""
        paragraphs = [
            {"textRuns": [{"value": title, "textStyle": {"fontSize": "18pt", "fontWeight": "bold", "color": "#FFFFFF"}}]},
            {"textRuns": [{"value": subtitle, "textStyle": {"fontSize": "9pt", "color": "#E0E7FF"}}]}]
        self._add(0, 0, 1280, 66, {"visualType": "textbox", "drillFilterOtherVisuals": True,
                                   "objects": {"general": [{"properties": {"paragraphs": paragraphs}}]},
                                   "visualContainerObjects": {
                                       "background": [{"properties": {"show": lit(True), "color": color(self.accent),
                                                                      "transparency": lit(0)}}],
                                       "border": [{"properties": {"show": lit(False)}}],
                                       "dropShadow": [{"properties": {"show": lit(False)}}],
                                       "padding": [{"properties": {"top": lit(6), "left": lit(16)}}]}})

    def note(self, x, y, w, h, text):
        self.text(x, y, w, h, text, size=9, bold=False, color="#5b6670")

    def slicer(self, field, x, y, w, h=60, title=None, mode="Dropdown", single=False, sync=None, default=None,
               date_range=None):
        objects = {"data": [{"properties": {"mode": lit(mode)}}],
                   "header": [{"properties": {"show": lit(False)}}]}
        if single:
            objects["selection"] = [{"properties": {"strictSingleSelect": lit(True)}}]
        col = {"Column": {"Expression": {"SourceRef": {"Source": "d"}}, "Property": field[1]}}
        where = None
        if default is not None:
            where = {"In": {"Expressions": [col], "Values": [[lit(default)["expr"]]]}}
        if date_range is not None:              # (từ ngày, tới ngày) dạng 'YYYY-MM-DD' → Between mặc định
            lo, hi = date_range
            dt = lambda d: {"Literal": {"Value": f"datetime'{d}T00:00:00'"}}
            where = {"And": {"Left": {"Comparison": {"ComparisonKind": 2, "Left": col, "Right": dt(lo)}},
                             "Right": {"Comparison": {"ComparisonKind": 4, "Left": col, "Right": dt(hi)}}}}
        if where is not None:
            objects["general"] = [{"properties": {"filter": {"filter": {
                "Version": 2, "From": [{"Name": "d", "Entity": field[0], "Type": 0}],
                "Where": [{"Condition": where}]}}}}]
        extra = {"syncGroup": {"groupName": sync, "fieldChanges": True, "filterChanges": True}} if sync else None
        self._visual("slicer", {"Values": [field]}, x, y, w, h, title, objects, extra)

    def card(self, measure, x, y, w=150, h=90, title=None, accent=None, size=18):
        a = accent or self.accent
        if title is None:
            title = measure
        measure = tr(measure)
        self._visual("card", {"Values": [measure]}, x, y, w, h, title if title is not None else measure,
                     {"labels": [{"properties": {"fontSize": lit(size), "color": color(a), "bold": lit(True)}}],
                      "categoryLabels": [{"properties": {"show": lit(False)}}]}, accent=a,
                     extra={"visualContainerObjects": {
                         "border": [{"properties": {"show": lit(True), "color": color(a), "radius": lit(10)}}]}})

    def cards(self, measures, x, y, w_each=150, h=90, gap=10, palette=None):
        """Hàng thẻ số; palette = danh sách màu xoay vòng (mặc định: màu chủ đạo của trang)."""
        for i, m in enumerate(measures):
            self.card(m, x + i * (w_each + gap), y, w_each, h, accent=palette[i % len(palette)] if palette else None)

    def kpis(self, measures, x, y, w, h, title, accent=None):
        a = accent or self.accent
        measures = [tr(m) for m in measures]
        self._visual("multiRowCard", {"Values": measures}, x, y, w, h, title,
                     {"dataLabels": [{"properties": {"fontSize": lit(15), "color": color("#0F172A")}}],
                      "categoryLabels": [{"properties": {"fontSize": lit(9), "color": color("#475569")}}],
                      "card": [{"properties": {"barShow": lit(True), "barColor": color(a), "barWeight": lit(4),
                                               "outlineWeight": lit(0)}}]},
                     accent=a,
                     extra={"visualContainerObjects": {
                         "border": [{"properties": {"show": lit(True), "color": color(a), "radius": lit(10)}}]}})

    def table(self, fields, x, y, w, h, title, cf=None, totals=True, sort=None):
        """cf = {measure: (màu…)} → tô nền ô theo giá trị (đỏ = xấu, xanh = tốt)."""
        objects = self._cf(cf) or {}
        if not totals:
            objects["total"] = [{"properties": {"totals": lit(False)}}]
        self._visual("tableEx", {"Values": fields}, x, y, w, h, title, objects or None, sort=sort)

    def matrix(self, rows, values, x, y, w, h, title, cf=None, sort=None, cols=None, totals=True):
        roles = {"Rows": rows, "Columns": cols or [], "Values": values}
        objects = self._cf(cf) or {}
        if not totals:                         # bảng chỉ số: cộng dồn các chỉ số khác nhau là vô nghĩa
            objects["subTotals"] = [{"properties": {"rowSubtotals": lit(False), "columnSubtotals": lit(False)}}]
        self._visual("pivotTable", roles, x, y, w, h, title, objects or None, sort=sort)

    def waterfall(self, category, measures, x, y, w, h, title, sort=None):
        """Biểu đồ thác nước: mỗi giá trị của category là 1 bước, Power BI tự thêm cột Tổng ở cuối."""
        self._visual("waterfallChart", {"Category": [category], "Y": measures}, x, y, w, h, title,
                     {"sentimentColors": [{"properties": {"increaseFill": color(GOOD), "decreaseFill": color(BAD),
                                                          "totalFill": color("#2563EB")}}],
                      "labels": [{"properties": {"show": lit(True)}}]},
                     sort=sort)

    @staticmethod
    def _cf(cf):
        if not cf:
            return None
        vals = []
        for m, spec in cf.items():
            colors, mid = (spec, None) if isinstance(spec[0], str) else spec
            vals.append({"properties": {"backColor": gradient(m, colors, mid)},
                         "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}],
                                      "metadata": fref(m)[1]}})
        return {"values": vals}

    def line(self, category, measures, x, y, w, h, title, series=None):
        self._visual("lineChart", {"Category": [category], "Y": measures, "Series": [series] if series else []},
                     x, y, w, h, title)

    def columns(self, category, measures, x, y, w, h, title, series=None, stacked=False):
        self._visual("columnChart" if stacked else "clusteredColumnChart",
                     {"Category": [category], "Y": measures, "Series": [series] if series else []}, x, y, w, h, title)

    def bars(self, category, measures, x, y, w, h, title, series=None, stacked=False, sort=None):
        roles = {"Category": [category] if category else [], "Y": measures, "Series": [series] if series else []}
        self._visual("barChart" if stacked else "clusteredBarChart", roles, x, y, w, h, title, sort=sort)

    def page_json(self) -> dict:
        return {"$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.0.0/schema.json",
                "name": self.name, "displayName": self.display, "displayOption": "FitToWidth",
                "height": self.height, "width": 1280}


# ------------------------------------------------------------------------------- trường dùng nhiều lần
DATE = ("dim_date", "date_day", "Ngày")
MONTH = ("dim_date", "Tháng")
CHANNEL = ("dim_channel", "channel_name", "Kênh")
SHOP = ("dim_shop", "shop_name", "Shop")
CATEGORY = ("dim_product", "category_name", "Nhóm hàng")
PRODUCT = ("dim_product", "product_label", "Sản phẩm")
METHOD = ("dim_method", "method_name", "Phương pháp dự báo")


def header(p: Page, title: str, subtitle: str):
    p.banner(title, subtitle)


AS_OF = "2026-11-09"            # ngày dữ liệu cuối (ghi đè bằng --as-of); khoảng ngày mặc định = 90 ngày cuối
PNL_RANGE = ("2025-11-01", "2026-10-31")   # trang 13: mặc định 12 tháng trọn gần nhất (--pnl-from / --pnl-to)
TOP_PRODUCT = "TMR-HROL-LP50 · TMR Lô cuốn tóc 50x105mm - Light Pink"   # SP mặc định trang 10 (--product)


def default_range():
    from datetime import date, timedelta
    d = date.fromisoformat(AS_OF)
    return ((d - timedelta(days=89)).isoformat(), (d + timedelta(days=1)).isoformat())


def date_filters(p: Page, y=74, extra=()):
    p.slicer(DATE, 16, y, 380, 64, "Khoảng ngày", mode="Between", sync="ngay", date_range=default_range())
    x = 410
    for f in extra:
        p.slicer(f, x, y, 200, 64, f[2] if len(f) > 2 else None)
        x += 210
    p.card("Kỳ đang xem", 1010, y, 254, 64, "Kỳ đang xem", size=11)


def build_pages() -> list[Page]:
    pages = []

    # ============================================================ 1. TỔNG QUAN
    p = Page("p01_tong_quan", "1. Tổng quan", 1000, accent="#1E3A8A")
    header(p, "Tổng quan vận hành", "Các con số chính của quá trình vận hành trong khoảng ngày đang chọn. Đơn hàng, doanh "
           "thu, phiếu kho, quảng cáo, đánh giá tính theo ngày phát sinh; tồn kho / hết hàng tính ở ngày cuối kỳ.")
    date_filters(p, extra=[CHANNEL, SHOP])
    p.kpis(["Đơn tạo", "Đơn mới", "Đơn ở kho", "Đơn đang giao", "Đơn thành công", "Đơn hoàn", "Đơn huỷ", "Đơn nhu cầu",
            "Đơn lỗi", "Đơn kẹt"], 16, 150, 410, 270, "Đơn hàng", accent="#2563EB")
    p.kpis(["Doanh thu đặt", "Doanh thu thực nhận", "Tăng trưởng doanh thu", "Giá trị đơn TB", "Khách mới", "Tỉ lệ huỷ",
            "Tỉ lệ hoàn", "Lãi gộp (ước tính)"], 435, 150, 410, 270, "Doanh thu", accent="#16A34A")
    p.kpis(["Tổng SKU", "SKU đang bán", "SKU hết hàng", "SP thêm mới", "SP sắp bán", "SP lỗi", "SP bị thay đổi",
            "SKU hàng chết"], 854, 150, 410, 270, "Sản phẩm", accent="#7C3AED")
    p.kpis(["Số phiếu kho", "Phiếu bán hàng", "Phiếu nhập hoàn", "Phiếu chuyển kho", "Phiếu nhập NCC",
            "Phiếu điều chỉnh / huỷ", "Lượng hàng nhập (K07)", "Hao hụt (K08)"], 16, 430, 410, 270, "Phiếu kho", accent="#EA580C")
    p.kpis(["Đơn đặt NCC", "Đơn NCC đã về", "Đơn NCC đang về", "Đơn NCC quá hạn", "SL đặt NCC", "Tỉ lệ về trễ",
            "Lead time thực tế TB"], 435, 430, 410, 270, "Nhập hàng (đơn nhà cung cấp)", accent="#0891B2")
    p.kpis(["Chi phí QC", "Doanh số QC", "ROAS", "ROAS hoà vốn", "CTR QC", "CPC", "QC / doanh thu Shopee",
            "Lượt khách (ngày)", "Tỉ lệ chuyển đổi"], 854, 430, 410, 270, "Quảng cáo & marketing (Shopee)", accent="#DB2777")
    p.kpis(["Số đánh giá", "Sao TB", "Tỉ lệ đánh giá xấu", "Tỉ lệ có phản hồi"], 16, 710, 300, 270, "Đánh giá khách hàng", accent="#D97706")
    p.kpis(["SKU đặt hàng ngay", "SKU sắp cần đặt", "SKU hết hàng (dự báo)", "SL đề xuất nhập", "SP nên nhập thêm",
            "SP cân nhắc ngừng bán"], 325, 710, 300, 270, "Dự báo & đề xuất (hôm nay)", accent="#DC2626")
    p.line(DATE, ["Doanh thu đặt", "Doanh thu thực nhận"], 634, 710, 630, 270, "Doanh thu theo ngày (kỳ đang chọn)")
    pages.append(p)

    # ============================================================ 2. SẢN PHẨM
    p = Page("p02_san_pham", "2. Sản phẩm", 1240, accent="#7C3AED")
    header(p, "Chi tiết sản phẩm", "Danh mục, trạng thái kinh doanh (sắp bán / mới ra mắt / đang bán / ngừng), sản phẩm "
           "khai báo thiếu thông tin và lịch sử thay đổi. 'SP thêm mới' và 'SP bị thay đổi' theo khoảng ngày đang chọn.")
    date_filters(p, extra=[CATEGORY, ("dim_product", "product_kind", "Loại"),
                           ("dim_product", "Trạng thái kinh doanh", "Trạng thái")])
    p.cards(["Tổng SKU", "SKU đang bán", "SKU hết hàng", "SP thêm mới", "SP sắp bán", "SP mới ra mắt", "SP lỗi",
             "SP bị thay đổi"], 16, 150, 148, 86, 8, PALETTE)
    p.bars(CATEGORY, ["Tổng SKU"], 16, 246, 520, 400, "Số SKU theo nhóm hàng và trạng thái",
           series=("dim_product", "Trạng thái kinh doanh", "Trạng thái"), stacked=True)
    p.table([PRODUCT, CATEGORY, ("dim_product", "Trạng thái kinh doanh", "Trạng thái"),
             ("dim_product", "Tình trạng tồn", "Tồn"), ("dim_product", "created_date", "Ngày tạo"),
             ("dim_product", "first_sold_date", "Bán đầu tiên"), ("dim_product", "retail_price", "Giá lẻ"),
             "SL nhu cầu", "Doanh thu SKU", "Tồn hiện tại", "Số ngày còn bán (K04)"],
            546, 246, 718, 400, "Danh sách sản phẩm", cf={"Số ngày còn bán (K04)": (BAD_GOOD, 30)})
    p.table([PRODUCT, ("fct_product_issues", "issue_name", "Lỗi"), ("fct_product_issues", "Mức độ"),
             ("fct_product_issues", "Bộ phận cần bổ sung")], 16, 656, 620, 280, "Sản phẩm lỗi / khai báo thiếu")
    p.table([("fct_product_changes", "change_date", "Ngày đổi"), ("fct_product_changes", "product_name", "Sản phẩm"),
             ("fct_product_changes", "changed_fields", "Thay đổi"), ("fct_product_changes", "prev_retail_price", "Giá cũ"),
             ("fct_product_changes", "retail_price", "Giá mới"), ("fct_product_changes", "price_change_pct", "% đổi giá")],
            646, 656, 618, 280, "Lịch sử thay đổi thông tin")
    p.table([PRODUCT, ("mart_product_scorecard", "Đề xuất"), ("mart_product_scorecard", "Giai đoạn vòng đời"),
             ("mart_product_scorecard", "reasons", "Lý do")], 16, 946, 1248, 280,
            "Đề xuất theo sản phẩm (chi tiết ở trang 10)")
    pages.append(p)

    # ============================================================ 3. ĐƠN HÀNG
    p = Page("p03_don_hang", "3. Đơn hàng", 1150, accent="#0369A1")
    header(p, "Chi tiết đơn hàng", "Đơn theo ngày tạo. 'Đơn lỗi' = đơn mà Nhanh ghi sai / chưa cập nhật (kẹt trạng thái, "
           "đã giao nhưng chưa cập nhật, khách đã đánh giá nhưng đơn chưa thành công) — cần người xử lý.")
    date_filters(p, extra=[CHANNEL, SHOP, ("fct_orders", "Giai đoạn đơn")])
    p.cards(["Đơn tạo", "Đơn thành công", "Tỉ lệ huỷ", "Tỉ lệ hoàn", "Giá trị đơn TB", "Đơn lỗi", "Đơn kẹt", "Đơn sỉ"],
            16, 150, 148, 86, 8)
    p.columns(DATE, ["Đơn tạo"], 16, 246, 830, 300, "Số đơn theo ngày và giai đoạn hiện tại",
              series=("fct_orders", "Giai đoạn đơn"), stacked=True)
    p.bars(("fct_orders", "Giai đoạn đơn"), ["Đơn tạo"], 856, 246, 408, 300, "Đơn theo giai đoạn")
    p.line(DATE, ["Doanh thu đặt", "Doanh thu thực nhận"], 16, 556, 830, 280, "Doanh thu đặt và thực nhận theo ngày")
    p.bars(SHOP, ["Doanh thu đặt"], 856, 556, 408, 280, "Doanh thu đặt theo shop")
    p.table([("fct_order_issues", "order_id", "Mã đơn"), ("fct_order_issues", "created_date", "Ngày tạo"),
             ("fct_order_issues", "shop_code", "Shop"), ("fct_order_issues", "status_name", "Trạng thái Nhanh"),
             ("fct_order_issues", "issue_name", "Lỗi"), ("fct_order_issues", "Mức độ"),
             ("fct_order_issues", "detail", "Chi tiết"), ("fct_order_issues", "days_since_created", "Số ngày")],
            16, 846, 1248, 290, "Đơn lỗi / lệch số liệu")
    pages.append(p)

    # ============================================================ 4. PHIẾU KHO & NHẬP HÀNG
    p = Page("p04_phieu_kho", "4. Phiếu kho & nhập hàng", 1180, accent="#C2410C")
    header(p, "Phiếu kho và đơn nhập nhà cung cấp", "Số phiếu = số phiếu Nhanh (không phải số dòng). Lượng hàng nhập "
           "(K07) không tính phiếu 'Tồn đầu kỳ'. Đơn nhà cung cấp theo ngày đặt; lead time thực tế = ngày về − ngày đặt.")
    date_filters(p, extra=[("dim_depot", "depot_group_name", "Nhóm kho"),
                           ("fct_inventory_movements", "bill_doc_group_name", "Loại phiếu")])
    p.cards(["Phiếu bán hàng", "Phiếu nhập hoàn", "Phiếu chuyển kho", "Phiếu nhập NCC", "Phiếu điều chỉnh / huỷ",
             "Lượng hàng nhập (K07)", "Hao hụt (K08)", "SL xuất bán"], 16, 150, 148, 86, 8, PALETTE)
    p.columns(MONTH, ["Số phiếu kho"], 16, 246, 830, 300, "Số phiếu theo tháng và loại phiếu",
              series=("fct_inventory_movements", "bill_doc_group_name", "Loại phiếu"), stacked=True)
    p.bars(("dim_depot", "depot_name", "Kho"), ["SL xuất bán", "SL nhập hoàn", "Lượng hàng nhập (K07)"], 856, 246, 408, 300,
           "Số lượng xuất / nhập theo kho")
    p.cards(["Đơn đặt NCC", "Đơn NCC đang về", "Đơn NCC quá hạn", "Tỉ lệ về trễ", "Lead time kế hoạch TB",
             "Lead time thực tế TB", "Số ngày trễ TB", "SL đặt NCC"], 16, 556, 148, 86, 8, PALETTE)
    p.table([("fct_purchase_orders", "po_id", "Mã đơn NCC"), PRODUCT, ("fct_purchase_orders", "supplier", "NCC"),
             ("fct_purchase_orders", "order_date", "Ngày đặt"), ("fct_purchase_orders", "expected_date", "Dự kiến về"),
             ("fct_purchase_orders", "received_date", "Ngày về"), ("fct_purchase_orders", "status", "Trạng thái"),
             ("fct_purchase_orders", "quantity", "SL"), ("fct_purchase_orders", "delay_days", "Trễ (ngày)"),
             ("fct_purchase_orders", "is_overdue", "Quá hạn")], 16, 652, 760, 510, "Đơn đặt nhà cung cấp")
    p.table([PRODUCT, "SL xuất bán", "SL nhập hoàn", "Lượng hàng nhập (K07)", "Hao hụt (K08)"], 786, 652, 478, 510,
            "Nhập / xuất theo sản phẩm", cf={"SL xuất bán": ("#FFF7ED", "#EA580C"), "Hao hụt (K08)": (NEUTRAL, BAD)})
    pages.append(p)

    # ============================================================ 5. QUẢNG CÁO & MARKETING
    p = Page("p05_quang_cao", "5. Quảng cáo & marketing", 1200, accent="#BE185D")
    header(p, "Quảng cáo Shopee và hiệu quả marketing sản phẩm", "ROAS = doanh số quảng cáo / chi phí. ROAS hoà vốn = "
           "1 / (1 − phí sàn % − giá vốn 25% − chi phí khác 5%) (giả định). Quảng cáo từ 19/05/2026 là số thật; trước đó là số MÔ PHỎNG (cột data_source).")
    date_filters(p, extra=[SHOP, ("fct_shopee_ads_daily", "ad_type_name", "Loại quảng cáo"), CATEGORY])
    p.cards(["Chi phí QC", "Doanh số QC", "ROAS", "ROAS hoà vốn", "CTR QC", "CPC", "Tỉ lệ ra đơn QC",
             "QC / doanh thu Shopee"], 16, 150, 148, 86, 8, PALETTE)
    p.line(DATE, ["Chi phí QC", "Doanh số QC"], 16, 246, 830, 300, "Chi phí và doanh số quảng cáo theo ngày")
    p.columns(SHOP, ["ROAS", "ROAS hoà vốn"], 856, 246, 408, 300, "ROAS theo shop so với hoà vốn")
    p.kpis(["Lượt hiển thị SP", "Lượt click SP", "CTR listing", "Lượt khách (ngày)", "SL thêm giỏ", "SL đặt trên Shopee",
            "Tỉ lệ chuyển đổi", "SL xác nhận trên Shopee", "Doanh số listing"], 16, 556, 300, 380,
           "Phễu sản phẩm Shopee (hiển thị → đặt → xác nhận)")
    p.table([("dim_shopee_item", "item_name", "Listing"), ("dim_shopee_item", "shop_code", "Shop"), "Chi phí QC",
             "Doanh số QC", "ROAS", "CTR QC", "Lượt khách (ngày)", "Tỉ lệ chuyển đổi", "SL đặt trên Shopee"],
            326, 556, 938, 380, "Hiệu quả theo listing", cf={"ROAS": (BAD_GOOD, 2.7), "Tỉ lệ chuyển đổi": ("#FDF2F8", "#DB2777")})
    p.table([PRODUCT, "Chi phí QC", "Doanh số QC", "ROAS", "SL nhu cầu", "Doanh thu SKU"], 16, 946, 1248, 240,
            "Hiệu quả marketing theo sản phẩm", cf={"ROAS": (BAD_GOOD, 2.7)})
    pages.append(p)

    # ============================================================ 6. TỐC ĐỘ BÁN (CÂY PHÂN CẤP)
    p = Page("p06_toc_do_ban", "6. Tốc độ bán (cây SP / combo)", 1100, accent="#047857")
    header(p, "Tốc độ bán theo cây phân cấp Nhóm hàng → Sản phẩm → Combo chứa nó",
           "SL nhu cầu = đơn chưa huỷ / xoá (gồm sỉ, không trừ hoàn), combo đã tách về SKU con. Mở rộng 1 sản phẩm để "
           "thấy bán lẻ và từng combo đóng góp bao nhiêu. Chọn sản phẩm ở đây → trang 8, 9, 10 lọc theo (slicer đồng bộ).")
    p.slicer(DATE, 16, 74, 380, 64, "Khoảng ngày", mode="Between", sync="ngay", date_range=default_range())
    p.slicer(CATEGORY, 410, 74, 200, 64, "Nhóm hàng", sync="nhom")
    p.slicer(PRODUCT, 620, 74, 380, 64, "Sản phẩm", sync="sp")
    p.card("Kỳ đang xem", 1010, 74, 254, 64, "Kỳ đang xem", size=11)
    p.cards(["SL nhu cầu", "SL bán / ngày", "Tăng trưởng SL", "% bán qua combo", "TB 10 ngày (K03)", "Tồn hiện tại",
             "Số ngày còn bán (K04)"], 16, 150, 170, 86, 9, PALETTE)
    p.matrix([CATEGORY, PRODUCT, ("dim_combo", "combo_name", "Combo")],
             ["SL nhu cầu", "SL bán / ngày", "Tăng trưởng SL", "% bán qua combo", "Doanh thu SKU", "TB 10 ngày (cây)",
              "Tồn hiện tại (cây)", "Số ngày còn bán (cây)"], 16, 246, 1248, 520, "Cây tốc độ bán",
             cf={"Tăng trưởng SL": (BAD_GOOD, 0), "Số ngày còn bán (cây)": (BAD_GOOD, 30),
                 "SL bán / ngày": ("#ECFDF5", "#059669")}, sort=("SL nhu cầu", "Descending"))
    p.line(("dim_date", "week_start", "Tuần"), ["SL nhu cầu"], 16, 776, 830, 300, "SL nhu cầu theo tuần")
    p.bars(("dim_combo", "combo_name", "Combo"), ["SL qua combo"], 856, 776, 408, 300, "Combo kéo SKU đang chọn")
    pages.append(p)

    # ============================================================ 7. ĐÁNH GIÁ
    p = Page("p07_danh_gia", "7. Đánh giá sản phẩm", 1150, accent="#B45309")
    header(p, "Đánh giá khách hàng (Shopee)", "Đánh giá xấu = 1–3 sao. Lý do chê là nhãn Shopee gắn sẵn. Tỉ lệ đơn được "
           "đánh giá = số đánh giá / đơn Shopee thành công cùng kỳ.")
    date_filters(p, extra=[SHOP, CATEGORY, ("fct_reviews", "rating_star", "Số sao")])
    p.cards(["Số đánh giá", "Sao TB", "Tỉ lệ đánh giá xấu", "Đánh giá xấu", "Tỉ lệ có phản hồi", "Tỉ lệ đơn được đánh giá"],
            16, 150, 200, 86, 9)
    p.columns(MONTH, ["Số đánh giá"], 16, 246, 620, 300, "Số đánh giá theo tháng và số sao",
              series=("fct_reviews", "rating_star", "Số sao"), stacked=True)
    p.line(MONTH, ["Tỉ lệ đánh giá xấu"], 646, 246, 618, 300, "Tỉ lệ đánh giá xấu theo tháng")
    p.kpis(["Chê: hàng lỗi / hư hỏng", "Chê: chất lượng kém", "Chê: không như mô tả", "Chê: giao hàng chậm"],
           16, 556, 400, 280, "Lý do bị chê (số đánh giá)")
    p.table([PRODUCT, "Số đánh giá", "Đánh giá xấu", "Tỉ lệ đánh giá xấu", "Sao TB"], 426, 556, 838, 280,
            "Sản phẩm theo đánh giá (bấm tiêu đề cột để sắp xếp)", cf={"Tỉ lệ đánh giá xấu": GOOD_BAD, "Sao TB": BAD_GOOD})
    p.table([("fct_reviews", "review_date", "Ngày"), PRODUCT, ("fct_reviews", "rating_star", "Sao"),
             ("fct_reviews", "comment", "Nội dung"), ("fct_reviews", "low_rating_reasons", "Lý do"),
             ("fct_reviews", "order_status_name", "Trạng thái đơn")], 16, 846, 1248, 290,
            "Chi tiết đánh giá (lọc số sao ở trên để xem đánh giá xấu)")
    pages.append(p)

    # ============================================================ 8. DỰ BÁO TỒN KHO
    p = Page("p08_du_bao_ton", "8. Dự báo tồn kho", 1180, accent="#B91C1C")
    header(p, "Dự báo tồn kho và kế hoạch nhập hàng", "Tồn hôm nay − nhu cầu dự báo từng ngày (+ đơn NCC đang về) → "
           "ngày hết hàng. Cảnh báo 'Đặt hàng ngay' khi số ngày còn bán ≤ lead time. Đổi phương pháp dự báo ở slicer.")
    p.slicer(METHOD, 16, 74, 300, 64, "Phương pháp dự báo", single=True, sync="pp",
             default="Học máy (Gradient Boosting)")
    p.slicer(CATEGORY, 326, 74, 220, 64, "Nhóm hàng", sync="nhom")
    p.slicer(PRODUCT, 556, 74, 420, 64, "Sản phẩm", sync="sp")
    p.slicer(("mart_inventory_projection", "Cảnh báo"), 986, 74, 278, 64, "Cảnh báo")
    p.cards(["SKU hết hàng (dự báo)", "SKU đặt hàng ngay", "SKU sắp cần đặt", "SKU thiếu trước khi hàng về",
             "SKU tồn nhiều", "SL đề xuất nhập", "Nhu cầu dự báo 30 ngày"], 16, 150, 170, 86, 9, PALETTE)
    p.line(DATE, ["Tồn thực tế (90 ngày)", "Tồn dự phóng", "Tồn dự phóng (không tính hàng về)"], 16, 246, 830, 330,
           "Tồn kho: 90 ngày qua và 60 ngày tới")
    p.bars(("mart_inventory_projection", "Cảnh báo"), ["Số SKU (dự phóng)"], 856, 246, 408, 330, "Số SKU theo cảnh báo")
    p.table([PRODUCT, ("mart_inventory_projection", "Cảnh báo"), ("mart_inventory_projection", "stock_now", "Tồn"),
             ("mart_inventory_projection", "avg_daily_demand", "Nhu cầu/ngày"),
             "Còn bán (ngày)",
             ("mart_inventory_projection", "stockout_date", "Ngày hết"),
             ("mart_inventory_projection", "lead_time_days", "Lead time"),
             ("mart_inventory_projection", "arrival_if_order_today", "Đặt hôm nay về"),
             ("mart_inventory_projection", "incoming_qty", "Đang về"),
             ("mart_inventory_projection", "next_po_date", "Ngày về gần nhất"),
             "Thiếu trước khi hàng về", "SL đề xuất nhập"], 16, 586, 1248, 380,
            "Kế hoạch nhập hàng theo SKU",
            cf={"Còn bán (ngày)": (BAD_GOOD, 30), "Thiếu trước khi hàng về": (NEUTRAL, BAD),
                "SL đề xuất nhập": ("#FEF2F2", "#B91C1C")})
    p.columns(DATE, ["Hàng NCC về"], 16, 976, 1248, 190, "Hàng nhà cung cấp dự kiến về theo ngày")
    pages.append(p)

    # ============================================================ 9. DỰ BÁO NHU CẦU
    p = Page("p09_du_bao_nhu_cau", "9. Dự báo nhu cầu", 1180, accent="#4338CA")
    header(p, "Dự báo nhu cầu: quy tắc 10 ngày so với học máy", "Cách 1: trung bình / trung vị 10 ngày gần nhất (cách team "
           "mua hàng đang làm). Cách 2: Gradient Boosting học từ lịch sử (thứ trong tuần, ngày đôi, xu hướng, cùng kỳ năm "
           "trước, hết hàng...). Độ chính xác đo bằng backtest 12 ngày gốc: WAPE càng thấp càng tốt.")
    p.slicer(CATEGORY, 16, 74, 260, 64, "Nhóm hàng", sync="nhom")
    p.slicer(PRODUCT, 286, 74, 480, 64, "Sản phẩm", sync="sp")
    p.card("Phương pháp tốt nhất", 776, 74, 240, 64, "Tốt nhất (WAPE 30 ngày)", size=14)
    p.card("ML giảm sai số so với TB10", 1026, 74, 238, 64, "Học máy giảm sai số vs TB10", size=14)
    p.line(DATE, ["Nhu cầu thực tế (90 ngày)", "Dự báo: trung bình 10 ngày", "Dự báo: trung vị 10 ngày", "Dự báo: học máy"],
           16, 150, 1248, 330, "Nhu cầu 90 ngày qua và dự báo 60 ngày tới")
    p.line(DATE, ["Backtest: thực tế", "Backtest: trung bình 10 ngày", "Backtest: trung vị 10 ngày", "Backtest: học máy"],
           16, 490, 830, 300, "Kiểm chứng (backtest): dự báo từ ngày gốc cuối so với thực tế 30 ngày sau đó")
    p.table([METHOD, "WAPE ngày", "WAPE 30 ngày", "Bias 30 ngày", "Tỉ lệ thắng"], 856, 490, 408, 300,
            "So sánh độ chính xác (toàn bộ SKU)", totals=False, cf={"WAPE 30 ngày": (GOOD, BAD), "WAPE ngày": (GOOD, BAD), "Tỉ lệ thắng": (NEUTRAL, GOOD)})
    p.columns(("mart_forecast_accuracy", "category_name", "Nhóm hàng"), ["WAPE 30 ngày (theo nhóm)"], 16, 800, 830, 360,
              "WAPE 30 ngày theo nhóm hàng", series=METHOD)
    p.bars(("ml_feature_importance", "Đặc trưng"), ["Tầm quan trọng"], 856, 800, 408, 360,
           "Mô hình học máy dựa vào đâu (permutation importance)", sort=("Tầm quan trọng", "Descending"))
    pages.append(p)

    # ============================================================ 10. THEO DÕI 1 SẢN PHẨM
    p = Page("p10_mot_san_pham", "10. Theo dõi 1 sản phẩm", 1300, accent="#0F766E")
    header(p, "Theo dõi một sản phẩm: vòng đời và đề xuất nhập thêm / ngừng bán", "Chọn 1 sản phẩm. Vòng đời tính từ "
           "tháng đầu tiên có hoạt động tới hiện tại; giai đoạn theo tốc độ bán 3 tháng so với 3 tháng trước "
           "(±20%). Đề xuất kết hợp vòng đời, tồn kho dự phóng (học máy), lợi nhuận và đánh giá 90 ngày gần nhất.")
    p.slicer(PRODUCT, 16, 74, 600, 64, "Sản phẩm (chọn 1 — gõ để tìm)", single=True, default=TOP_PRODUCT)
    p.card("Đề xuất", 626, 74, 240, 64, "Đề xuất", accent="#DC2626", size=16)
    p.card("Giai đoạn hiện tại", 876, 74, 190, 64, "Giai đoạn vòng đời", size=14)
    p.card("Số tháng trên sàn", 1076, 74, 188, 64, "Số tháng trên sàn", size=14)
    p.card("Lý do đề xuất", 16, 146, 1248, 60, "Lý do", size=11)
    p.cards(["Doanh thu 90 ngày", "Tăng trưởng 90 ngày", "Biên lãi gộp 90 ngày", "Đánh giá xấu 90 ngày", "ROAS 90 ngày",
             "Tồn hiện tại", "Còn bán được (ngày, ML)", "SL nên nhập (ML)"], 16, 214, 148, 86, 8, PALETTE)
    LM = ("mart_product_lifecycle_monthly", "report_month", "Tháng")
    p.line(LM, ["Nhu cầu / ngày (tháng)"], 16, 310, 620, 280, "Tốc độ bán (SL nhu cầu / ngày) qua vòng đời")
    p.columns(LM, ["SL bán lẻ (tháng)", "SL qua combo (tháng)"], 646, 310, 618, 280, "SL bán mỗi tháng: lẻ và qua combo",
              stacked=True)
    p.columns(LM, ["Doanh thu thực nhận (tháng)", "Lãi gộp (tháng)"], 16, 600, 620, 280,
              "Doanh thu thực nhận và lãi gộp (ước tính)")
    p.line(LM, ["Giá bán lẻ TB (tháng)"], 646, 600, 300, 280, "Giá bán lẻ")
    p.line(LM, ["Tỉ lệ đánh giá xấu (tháng)"], 956, 600, 308, 280, "Tỉ lệ đánh giá xấu")
    p.table([LM, ("mart_product_lifecycle_monthly", "Giai đoạn"),
             ("mart_product_lifecycle_monthly", "month_on_market", "Tháng thứ"),
             ("mart_product_lifecycle_monthly", "demand_units", "SL nhu cầu"),
             ("mart_product_lifecycle_monthly", "demand_per_day", "SL/ngày"),
             ("mart_product_lifecycle_monthly", "growth_3m_pct", "Tăng trưởng 3T (%)"),
             ("mart_product_lifecycle_monthly", "stockout_days", "Ngày hết hàng"),
             ("mart_product_lifecycle_monthly", "revenue_net", "DT thực nhận"),
             ("mart_product_lifecycle_monthly", "reviews", "Đánh giá"),
             ("mart_product_lifecycle_monthly", "avg_star", "Sao TB"),
             ("mart_product_lifecycle_monthly", "ads_expense", "Chi phí QC")], 16, 890, 830, 395,
            "Vòng đời theo tháng")
    p.table([("fct_product_changes", "change_date", "Ngày đổi"), ("fct_product_changes", "changed_fields", "Thay đổi"),
             ("fct_product_changes", "prev_retail_price", "Giá cũ"), ("fct_product_changes", "retail_price", "Giá mới")],
            856, 890, 408, 395, "Lịch sử thay đổi của sản phẩm")
    pages.append(p)

    # ============================================================ 11. SO SÁNH ĐA KÊNH
    CH_S = ("dim_shop", "Kênh (shop)", "Kênh")
    WEEK = ("dim_date", "week_start", "Tuần")
    p = Page("p11_da_kenh", "11. So sánh đa kênh", 1230, accent="#0E7490")
    header(p, "So sánh đa kênh: Shopee · TikTok Shop · Admin / sỉ", "Doanh thu đặt = đơn chưa huỷ / hoàn / xoá, theo ngày "
           "tạo đơn. Tỉ trọng = doanh thu kênh / tổng mọi kênh trong kỳ. Biên lãi gộp = lãi gộp / doanh thu thực nhận "
           "(giá vốn ước tính). Phí sàn TikTok là giả định.")
    date_filters(p, extra=[CH_S, SHOP])
    p.cards(["Doanh thu đặt", "Tăng trưởng doanh thu", "Tỉ trọng Shopee", "Tỉ trọng TikTok", "Tỉ trọng Admin / sỉ",
             "Giá trị đơn TB", "Tỉ lệ huỷ", "Biên lãi gộp"], 16, 150, 148, 86, 8, PALETTE)
    p.columns(MONTH, ["Doanh thu đặt"], 16, 246, 830, 320, "Doanh thu đặt theo tháng và kênh", series=CH_S, stacked=True)
    p.bars(CH_S, ["Tỉ trọng doanh thu"], 856, 246, 408, 320, "Tỉ trọng doanh thu theo kênh",
           sort=("Tỉ trọng doanh thu", "Descending"))
    p.matrix([CH_S, SHOP], ["Đơn tính doanh thu", "Doanh thu đặt", "Tỉ trọng doanh thu", "Tăng trưởng doanh thu",
                            "Giá trị đơn TB", "SL / đơn", "Tỉ lệ huỷ", "Tỉ lệ hoàn", "Phí sàn / doanh thu", "Biên lãi gộp",
                            "Khách mới"], 16, 576, 1248, 300, "Bảng so sánh kênh × shop",
             cf={"Tăng trưởng doanh thu": (BAD_GOOD, 0), "Tỉ lệ huỷ": (GOOD, BAD), "Tỉ lệ hoàn": (GOOD, BAD),
                 "Biên lãi gộp": (BAD, GOOD), "Tỉ trọng doanh thu": (NEUTRAL, "#0E7490")},
             sort=("Doanh thu đặt", "Descending"))
    p.columns(CH_S, ["Tỉ lệ huỷ (kênh)", "Tỉ lệ hoàn (kênh)"], 16, 886, 410, 330, "Tỉ lệ huỷ và hoàn theo kênh")
    p.columns(CH_S, ["Biên lãi gộp", "Phí sàn / doanh thu"], 436, 886, 410, 330, "Biên lãi gộp và phí sàn theo kênh")
    p.line(WEEK, ["Giá trị đơn TB (sàn)"], 856, 886, 408, 330, "Giá trị đơn TB theo tuần (2 sàn; sỉ đơn rất lớn nên tách ra)",
           series=CH_S)
    pages.append(p)

    # ============================================================ 12. KHÁCH HÀNG
    CH = ("dim_channel", "channel_name", "Kênh")
    SEG = ("mart_customer_rfm", "Phân khúc")
    p = Page("p12_khach_hang", "12. Khách hàng", 1300, accent="#A21CAF")
    header(p, "Khách hàng: mới / quay lại, phân khúc RFM và giữ chân theo cohort", "Ô số hàng đầu theo khoảng ngày đang "
           "chọn. RFM, cohort tính trên toàn bộ lịch sử tới ngày dữ liệu cuối (không theo khoảng ngày). Mã khách là mã "
           "băm theo từng sàn: 1 người mua ở 2 sàn được tính là 2 khách.")
    date_filters(p, extra=[CH])
    p.cards(["Khách mua", "Khách mới", "Khách quay lại", "Tỉ lệ khách quay lại", "Tỉ trọng DT mua lại", "Đơn / khách",
             "Tổng khách (RFM)", "Tỉ lệ khách mua ≥ 2 lần"], 16, 150, 148, 86, 8, PALETTE)
    p.columns(WEEK, ["Khách mới", "Khách quay lại"], 16, 246, 830, 300, "Khách mới và khách quay lại theo tuần",
              stacked=True)
    p.bars(SEG, ["Số khách"], 856, 246, 408, 300, "Số khách theo phân khúc RFM", sort=(SEG, "Ascending"))
    p.table([SEG, "Số khách", "Tỉ trọng khách", "Tỉ trọng doanh thu khách", "Số đơn TB / khách",
             "Doanh thu / khách (trọn đời)", "Số ngày từ lần mua cuối (TB)", ("mart_customer_rfm", "Hành động gợi ý")],
            16, 556, 1248, 300, "Phân khúc RFM: quy mô, giá trị và hành động gợi ý",
            cf={"Tỉ trọng doanh thu khách": (NEUTRAL, "#A21CAF"), "Số ngày từ lần mua cuối (TB)": (GOOD, BAD)},
            sort=(SEG, "Ascending"))
    p.matrix([("mart_customer_cohort_monthly", "Tháng mua đầu")], ["Giữ chân % (bảng)"], 16, 866, 830, 420,
             "Giữ chân theo tháng mua đầu: % khách mua lại sau N tháng (cohort)",
             cols=[("mart_customer_cohort_monthly", "months_since", "Tháng thứ")],
             cf={"Giữ chân % (bảng)": ("#FFFFFF", "#A21CAF")})
    p.columns(("mart_customer_rfm", "Số đơn đã mua"), ["Số khách"], 856, 866, 408, 200, "Khách theo số đơn đã mua")
    p.columns(("mart_customer_rfm", "Kênh mua đầu"), ["Tỉ lệ khách mua ≥ 2 lần"], 856, 1076, 408, 210,
              "Tỉ lệ mua lại theo kênh mua đầu")
    pages.append(p)

    # ============================================================ 13. LÃI LỖ
    STEP = ("mart_pnl_steps", "Bước P&L", "Bước")
    p = Page("p13_lai_lo", "13. Lãi lỗ (P&L)", 1290, accent="#15803D")
    header(p, "Lãi lỗ: từ doanh thu thực nhận tới lãi đóng góp", "Số theo tháng (mart_revenue_profit_monthly, đã đối "
           "soát với Gold). Tháng được tính khi ngày 1 của tháng nằm trong khoảng ngày; mặc định 12 tháng trọn gần nhất. "
           "Có số giả định: phí sàn / affiliate / quảng cáo TikTok, chi phí khác.")
    p.slicer(DATE, 16, 74, 380, 64, "Khoảng ngày (theo tháng)", mode="Between", date_range=PNL_RANGE)
    p.slicer(CH_S, 410, 74, 200, 64, "Kênh")
    p.slicer(SHOP, 620, 74, 200, 64, "Shop")
    p.card("Số tháng P&L", 830, 74, 170, 64, "Số tháng", size=14)
    p.card("Kỳ đang xem", 1010, 74, 254, 64, "Kỳ đang xem", size=11)
    p.cards(["P&L doanh thu", "P&L giá vốn", "P&L phí sàn & affiliate", "P&L quảng cáo", "P&L chi phí khác",
             "P&L lãi đóng góp", "Biên lãi gộp (P&L)", "Biên lãi đóng góp"], 16, 150, 148, 86, 8, PALETTE)
    p.waterfall(STEP, ["Số tiền P&L"], 16, 246, 830, 360, "Từ doanh thu tới lãi đóng góp (thác nước)",
                sort=(STEP, "Ascending"))
    p.bars(SHOP, ["Biên lãi đóng góp"], 856, 246, 408, 360, "Biên lãi đóng góp theo shop",
           sort=("Biên lãi đóng góp", "Descending"))
    p.columns(MONTH, ["P&L doanh thu", "P&L lãi đóng góp"], 16, 616, 830, 300, "Doanh thu và lãi đóng góp theo tháng")
    p.line(MONTH, ["Biên lãi gộp (P&L)", "Biên lãi đóng góp", "Phí sàn / DT (P&L)", "Quảng cáo / DT (P&L)"],
           856, 616, 408, 300, "Các tỉ lệ trên doanh thu theo tháng")
    p.matrix([STEP], ["Số tiền P&L"], 16, 926, 1248, 340, "Bảng lãi lỗ theo tháng (dòng Tổng = lãi đóng góp)",
             cols=[MONTH])
    pages.append(p)

    # ============================================================ 14. SỨC KHOẺ PIPELINE
    RUN = ("dim_run", "Lần chạy")
    p = Page("p14_pipeline", "14. Sức khoẻ pipeline", 1290, accent="#334155")
    header(p, "Sức khoẻ dữ liệu và pipeline (Airflow → Spark → dbt → Power BI)", "Task record_run_stats ghi số đo sau "
           "mỗi lần chạy DAG vào lakehouse.ops; trang này thấy tới lần chạy TRƯỚC lần xuất Parquet. \"Gần nhất\" = lần "
           "chạy mới nhất trong vùng chọn. Thời gian hiển thị giờ Việt Nam.")
    p.slicer(RUN, 16, 74, 380, 64, "Lần chạy (để trống = mọi lần)")
    p.card("Lần chạy gần nhất", 410, 74, 280, 64, "Lần chạy gần nhất", size=14)
    p.card("Số lần chạy", 700, 74, 150, 64, "Số lần chạy", size=14)
    p.card("Ngày dữ liệu cuối", 860, 74, 200, 64, "Dữ liệu tới ngày", size=14)
    p.card("Số dòng Gold", 1070, 74, 194, 64, "Số dòng ở Gold", size=14)
    p.cards(["Thời gian chạy gần nhất (phút)", "Task thành công (gần nhất)", "Model dbt (gần nhất)", "Test dbt (gần nhất)",
             "Test đạt %", "Test cảnh báo", "Test lỗi", "Dung lượng gần nhất (MB)"], 16, 150, 148, 86, 8, PALETTE)
    p.columns(RUN, ["Tổng thời gian task (phút)"], 16, 246, 830, 320,
              "Thời gian từng bước mỗi lần chạy (cộng thời gian các task, gồm task chạy song song)",
              series=("ops_task_runs", "stage", "Bước"), stacked=True)
    p.line(RUN, ["Thời gian chạy (phút)"], 856, 246, 408, 320, "Thời gian chạy từ đầu tới cuối (phút)")
    p.columns(("ops_dbt_results", "layer", "Tầng"), ["Số nút dbt (gần nhất)"], 16, 576, 410, 300,
              "Kết quả dbt lần gần nhất theo tầng", series=("ops_dbt_results", "Kết quả"), stacked=True)
    p.bars(("ops_storage", "layer", "Tầng"), ["Dung lượng gần nhất (MB)"], 436, 576, 410, 300,
           "Dung lượng lưu trữ theo tầng (MB)", sort=("Dung lượng gần nhất (MB)", "Descending"))
    p.line(RUN, ["Dung lượng (MB)"], 856, 576, 408, 300, "Dung lượng theo lần chạy", series=("ops_storage", "layer", "Tầng"))
    p.table([("ops_dbt_results", "Loại nút"), ("ops_dbt_results", "layer", "Tầng"), ("ops_dbt_results", "Kết quả"),
             "Thời gian dbt gần nhất (giây)", "Dòng ghi (dbt, gần nhất)", ("ops_dbt_results", "node_name", "Model / test")],
            16, 886, 830, 380, "Các bước dbt lần gần nhất (chậm nhất ở trên)",
            cf={"Thời gian dbt gần nhất (giây)": (NEUTRAL, "#F97316")},
            sort=("Thời gian dbt gần nhất (giây)", "Descending"))
    p.matrix([("ops_table_inventory", "layer", "Tầng")], ["Số bảng", "Số dòng"], 856, 886, 408, 160,
             "Kiểm kê: số bảng và số dòng mỗi tầng")
    p.table([("ops_table_inventory", "layer", "Tầng"), ("ops_table_inventory", "table_name", "Bảng"), "Số dòng"],
            856, 1056, 408, 210, "Số dòng từng bảng (nhiều nhất ở trên)", sort=("Số dòng", "Descending"), totals=False)
    pages.append(p)

    # ============================================================ 15. TỔNG HỢP MÔ HÌNH HỌC MÁY
    TASK = ("dim_ml_task", "task_label", "Bài toán")
    MM = lambda c, d=None: ("ml_model_metrics", c, d) if d else ("ml_model_metrics", c)
    p = Page("p15_ml_tong_hop", "15. Học máy: tổng hợp", 1060, accent="#6D28D9")
    header(p, "Học máy: 9 bài toán, so sánh nhiều mô hình cổ điển", "Mỗi bài toán chia học / kiểm tra THEO THỜI GIAN "
           "(giai đoạn sau dùng để kiểm tra), so sánh 2–6 mô hình, ★ = mô hình được chọn theo chỉ số chính. Chi tiết: "
           "trang 9 (M6 dự báo), 16 (M1–M3), 17 (M4–M5), 18 (M7–M9) và docs/ML_MO_HINH.md.")
    p.slicer(TASK, 16, 74, 600, 64, "Bài toán (xem chi tiết)", single=True, default="M1 · Dự đoán đơn huỷ / hoàn")
    p.card("Số bài toán ML", 626, 74, 200, 64, "Số bài toán", size=14)
    p.card("Số mô hình so sánh", 836, 74, 200, 64, "Số mô hình đã so sánh", size=14)
    p.card("Mô hình tốt nhất", 1046, 74, 218, 64, "Mô hình được chọn", size=12)
    p.table([MM("Bài toán"), MM("Mô hình"), MM("Chỉ số", "Chỉ số chính"), "Chỉ số chính (mọi bài toán)"],
            16, 150, 830, 430, "Kết quả mọi bài toán: chỉ số chính trên tập kiểm tra (★ = được chọn)", totals=False)
    p.bars(MM("model_name", "Phương pháp"), ["WAPE 30 ngày (M6)"], 856, 150, 408, 430,
           "M6 dự báo nhu cầu: WAPE 30 ngày (thấp = tốt)", sort=("WAPE 30 ngày (M6)", "Ascending"))
    p.matrix([MM("Mô hình")], ["Giá trị chỉ số"], 16, 590, 830, 330, "Mọi chỉ số của bài toán đang chọn",
             cols=[MM("Chỉ số")], totals=False)
    p.bars(("ml_model_feature_importance", "feature", "Đặc trưng"), ["Tầm quan trọng (ML)"], 856, 590, 408, 330,
           "Đặc trưng quan trọng (bài toán đang chọn)", sort=("Tầm quan trọng (ML)", "Descending"))
    p.note(16, 930, 1248, 110,
           "Đọc chỉ số: PR-AUC / ROC-AUC (phân loại, cao = tốt; PR-AUC hợp với lớp hiếm như đơn huỷ) · Lift top 10% = 10% "
           "điểm cao nhất có tỉ lệ thật gấp bao nhiêu lần trung bình · Silhouette (phân cụm, -1…1, cao = cụm tách bạch) · "
           "F1 (phân loại văn bản) · Confidence kiểm tra (luật mua kèm còn đúng ở giai đoạn sau) · WAPE (dự báo, thấp = tốt) "
           "· R² (hồi quy). Bất thường (M7) không có nhãn đúng / sai → đánh giá bằng tỉ lệ bắt được ngày đôi (sự kiện đã biết).")
    pages.append(p)

    # ============================================================ 16. ML: ĐƠN HÀNG & KHÁCH HÀNG
    CURVE_X = lambda d: ("ml_model_curves", "x", d)
    CURVE_M = ("ml_model_curves", "Mô hình")
    p = Page("p16_ml_don_khach", "16. Học máy: đơn & khách", 1680, accent="#9D174D")
    header(p, "M1 dự đoán đơn huỷ / hoàn · M2 phân cụm khách · M3 dự đoán khách mua lại", "M1: học trên đơn đã kết thúc, "
           "kiểm tra 120 ngày gần nhất, chấm điểm đơn đang xử lý / đang giao. M2: K-Means trên log(R, F, M), K chọn theo "
           "silhouette. M3: đặc trưng tại 1 mốc → có mua lại trong 90 ngày sau mốc không (học mốc −180 ngày, kiểm tra mốc −90).")
    p.cards(["M1 PR-AUC (tốt nhất)", "M1 ROC-AUC (tốt nhất)", "M1 Lift top 10%", "M1 Tỉ lệ nền", "Đơn đang chờ",
             "Đơn rủi ro rất cao"], 16, 74, 200, 86, 9, PALETTE)
    p.line(CURVE_X("Tỉ lệ dương tính giả (FPR)"), ["ROC M1"], 16, 170, 410, 300, "M1 · Đường ROC 3 mô hình", series=CURVE_M)
    p.columns(("ml_m1_risk_deciles", "risk_decile", "Nhóm điểm (1 = rủi ro cao nhất)"), ["Tỉ lệ huỷ/hoàn thực tế"],
              436, 170, 410, 300, "M1 · Tỉ lệ huỷ/hoàn thật theo 10 nhóm điểm (tập kiểm tra)")
    p.bars(("ml_model_feature_importance", "feature", "Đặc trưng"), ["Quan trọng M1"], 856, 170, 408, 300,
           "M1 · Đặc trưng quan trọng", sort=("Quan trọng M1", "Descending"))
    p.table([("ml_m1_open_orders", "order_id", "Mã đơn"), ("ml_m1_open_orders", "created_date", "Ngày tạo"),
             ("ml_m1_open_orders", "shop_code", "Shop"), ("ml_m1_open_orders", "status_group", "Trạng thái"),
             ("ml_m1_open_orders", "revenue", "Giá trị"), ("ml_m1_open_orders", "risk_level", "Mức rủi ro"), "Điểm rủi ro"],
            16, 480, 1248, 250, "M1 · Đơn đang xử lý / đang giao xếp theo rủi ro huỷ / hoàn (ưu tiên gọi xác nhận)",
            cf={"Điểm rủi ro": ("#FFFFFF", BAD)}, sort=("Điểm rủi ro", "Descending"), totals=False)
    p.cards(["Số cụm K (M2)", "Silhouette tốt nhất (M2)"], 16, 740, 200, 86, 9, ["#9D174D", "#7C3AED"])
    p.line(CURVE_X("Số cụm K"), ["Inertia (M2)"], 436, 740, 410, 250, "M2 · Elbow: inertia theo K")
    p.line(CURVE_X("Số cụm K"), ["Silhouette (M2)"], 856, 740, 408, 250, "M2 · Silhouette theo K (cao = tốt)")
    p.table([("ml_m2_cluster_profile", "cluster_name", "Cụm"), ("ml_m2_cluster_profile", "customers", "Số khách"),
             ("ml_m2_cluster_profile", "share_customers", "% khách"), ("ml_m2_cluster_profile", "avg_recency", "Ngày từ lần mua cuối"),
             ("ml_m2_cluster_profile", "avg_orders", "Số đơn TB"), ("ml_m2_cluster_profile", "avg_revenue", "Doanh thu / khách"),
             ("ml_m2_cluster_profile", "share_revenue", "% doanh thu")], 16, 1000, 620, 260,
            "M2 · Hồ sơ từng cụm K-Means", totals=False)
    p.matrix([("ml_m2_cluster_vs_rfm", "cluster_name", "Cụm K-Means")], ["Khách (M2)"], 646, 1000, 618, 260,
             "M2 · Cụm K-Means so với phân khúc RFM theo luật", cols=[("ml_m2_cluster_vs_rfm", "Phân khúc")],
             cf={"Khách (M2)": ("#FFFFFF", "#9D174D")})
    p.cards(["M3 PR-AUC (tốt nhất)", "M3 Lift top 10%", "Khách dự kiến mua lại", "Xác suất mua lại TB"],
            16, 1270, 200, 86, 9, PALETTE[2:])
    p.line(CURVE_X("Nhóm điểm (1 = khả năng cao nhất)"), ["Tỉ lệ mua lại theo decile (M3)"], 856, 1270, 408, 300,
           "M3 · Tỉ lệ mua lại thật theo 10 nhóm điểm", series=CURVE_M)
    p.bars(("ml_m3_score_summary", "Phân khúc"), ["Khách dự kiến mua lại"], 16, 1366, 410, 300,
           "M3 · Số khách dự kiến mua lại 90 ngày tới theo phân khúc", sort=(("ml_m3_score_summary", "Phân khúc"), "Ascending"))
    p.table([("ml_m3_top_customers", "customer_no", "Mã khách (số)"), ("ml_m3_top_customers", "segment", "Phân khúc"),
             ("ml_m3_top_customers", "first_channel", "Kênh"), ("ml_m3_top_customers", "score", "Xác suất"),
             ("ml_m3_top_customers", "recency", "Ngày từ lần mua cuối"), ("ml_m3_top_customers", "orders", "Số đơn")],
            436, 1366, 410, 300, "M3 · Khách nên chăm sóc trước", sort=(("ml_m3_top_customers", "score"), "Descending"),
            totals=False)
    pages.append(p)

    # ============================================================ 17. ML: ĐÁNH GIÁ & MUA KÈM
    p = Page("p17_ml_danh_gia_combo", "17. Học máy: đánh giá & combo", 1600, accent="#7E22CE")
    header(p, "M4 phân loại nội dung đánh giá · M5 luật mua kèm (gợi ý combo)", "M4: TF-IDF (từ và cặp từ) + 3 bộ phân "
           "loại; nhãn = 1–3 sao; kiểm tra trên 20% đánh giá mới nhất. M5: Apriori trên đơn có ≥ 2 SP (không tính quà, "
           "không tính hàng trong combo); luật học từ 80% đơn cũ, kiểm tra lại trên 20% đơn mới.")
    p.cards(["M4 F1 xấu (tốt nhất)", "Đánh giá lệch sao", "Sao cao nhưng chê"], 16, 74, 200, 86, 9, PALETTE)
    p.matrix([MM("Mô hình")], ["Chỉ số M4"], 646, 74, 618, 290, "M4 · So sánh mô hình", cols=[MM("Chỉ số")], totals=False)
    p.note(16, 170, 620, 190, "Ứng dụng: mô hình đọc nội dung, không nhìn số sao → tìm đánh giá 4–5 sao nhưng nội dung chê "
           "(khách cho sao cao theo thói quen) và đánh giá 1–3 sao nhưng nội dung khen (thường do giao hàng, không do SP). "
           "Từ khoá bên dưới cho biết khách chê / khen điều gì.")
    p.bars(("ml_m4_top_terms", "term", "Từ / cụm từ"), ["Trọng số chê"], 16, 374, 620, 340, "M4 · Từ nghiêng về CHÊ",
           sort=("Trọng số chê", "Descending"))
    p.bars(("ml_m4_top_terms", "term", "Từ / cụm từ"), ["Trọng số khen"], 646, 374, 618, 340, "M4 · Từ nghiêng về KHEN",
           sort=("Trọng số khen", "Descending"))
    p.table([("ml_m4_flagged_reviews", "review_date", "Ngày"), PRODUCT, ("ml_m4_flagged_reviews", "rating_star", "Sao"),
             "Xác suất chê", ("ml_m4_flagged_reviews", "flag", "Loại lệch"), ("ml_m4_flagged_reviews", "comment", "Nội dung")],
            16, 724, 1248, 330, "M4 · Đánh giá có số sao lệch với nội dung", sort=("Xác suất chê", "Descending"),
            cf={"Xác suất chê": ("#FFFFFF", BAD)}, totals=False)
    p.cards(["Số luật mua kèm", "Gợi ý combo mới", "Confidence (kiểm tra) TB", "Lift TB"], 16, 1064, 200, 86, 9, PALETTE[3:])
    p.note(856, 1064, 408, 86, "Lift > 1: mua A làm tăng khả năng mua B. Confidence = % đơn có A mà có B. "
           "Gợi ý combo mới = chưa có combo, lift ≥ 2 và luật vẫn đúng ở giai đoạn kiểm tra.")
    p.table(["Lift", "Confidence", "Confidence kiểm tra", "Số đơn có cả 2", ("ml_m5_rules", "suggest_new_combo", "Gợi ý combo"),
             ("ml_m5_rules", "already_combo", "Đã có combo"), ("ml_m5_rules", "antecedent", "Khi mua"),
             ("ml_m5_rules", "consequent", "Thường mua kèm")], 16, 1160, 1248, 420,
            "M5 · Luật mua kèm (lift cao ở trên)", sort=("Lift", "Descending"),
            cf={"Lift": ("#FFFFFF", "#7E22CE"), "Confidence kiểm tra": (BAD, "#FDE68A", GOOD)}, totals=False)
    pages.append(p)

    # ============================================================ 18. ML: BẤT THƯỜNG, SẢN PHẨM, QUẢNG CÁO
    p = Page("p18_ml_bat_thuong_sp_qc", "18. Học máy: bất thường, SP, QC", 1980, accent="#BE123C")
    header(p, "M7 ngày bán bất thường · M8 cụm đường bán sản phẩm · M9 hiệu quả chi phí quảng cáo", "M7: 365 ngày gần "
           "nhất, theo kênh (số đơn) và SKU (SL nhu cầu); so với mức thường ngày (trung vị 28 ngày trước). M8: hình dạng "
           "12 tháng bán gần nhất (chia trung bình). M9: CHỈ dùng quảng cáo thật (từ 19/05/2026), kiểm tra 30 ngày cuối.")
    p.cards(["Ngày bất thường", "Bất thường cả 2 cách", "Bất thường chưa giải thích"], 16, 74, 200, 86, 9, PALETTE)
    p.matrix([MM("Mô hình")], ["Chỉ số M7"], 646, 74, 618, 230, "M7 · So sánh 2 phương pháp", cols=[MM("Chỉ số")], totals=False)
    p.columns(("ml_m7_anomalies", "Tháng"), ["Ngày bất thường"], 16, 170, 620, 230, "M7 · Số ngày bất thường theo tháng",
              series=("ml_m7_anomalies", "explain", "Lý do khả dĩ"), stacked=True)
    p.table([("ml_m7_anomalies", "d", "Ngày"), ("ml_m7_anomalies", "level", "Cấp"), ("ml_m7_anomalies", "key", "Kênh / mã SP"),
             PRODUCT, "Giá trị thực tế", "Mức thường ngày", "Điểm z", ("ml_m7_anomalies", "kind", "Loại"),
             ("ml_m7_anomalies", "method", "Phát hiện bởi"), ("ml_m7_anomalies", "explain", "Lý do khả dĩ")],
            16, 410, 1248, 270, "M7 · Danh sách ngày bất thường (mới nhất ở trên)",
            sort=(("ml_m7_anomalies", "d"), "Descending"), cf={"Điểm z": ("#2563EB", "#FFFFFF", BAD)}, totals=False)
    p.line(("ml_m8_centroids", "month", "Tháng"), ["Đường bán chuẩn hoá"], 16, 690, 620, 300,
           "M8 · Đường bán trung bình của từng cụm (1 = mức trung bình 12 tháng)", series=("ml_m8_centroids", "cluster_name", "Cụm"))
    p.matrix([("ml_m8_product_clusters", "cluster_name", "Cụm đường bán")], ["Số SP (M8)"], 646, 690, 618, 300,
             "M8 · Cụm học máy so với giai đoạn vòng đời theo luật", cols=[("ml_m8_product_clusters", "Vòng đời (luật)")],
             cf={"Số SP (M8)": ("#FFFFFF", "#BE123C")})
    p.table([PRODUCT, ("ml_m8_product_clusters", "cluster_name", "Cụm"), "Xu hướng (M8)", "Dao động (M8)",
             "SL TB / tháng (M8)", ("ml_m8_product_clusters", "Vòng đời (luật)")], 16, 1000, 1248, 260,
            "M8 · Cụm của từng sản phẩm", sort=("Xu hướng (M8)", "Descending"),
            cf={"Xu hướng (M8)": (BAD, "#FFFFFF", GOOD)}, totals=False)
    p.cards(["M9 R² (tốt nhất)", "β dùng mô phỏng", "ROAS (M9)", "ROAS hoà vốn (M9)"], 16, 1270, 200, 86, 9, PALETTE[2:])
    p.note(856, 1270, 408, 86, "β quan sát > 1 vì Shopee tự chi nhiều hơn vào ngày đông khách (chi phí phụ thuộc lưu lượng) "
           "→ không phải nhân quả. Mô phỏng dùng β giới hạn 0,2–0,8; muốn chắc cần thử nghiệm A/B ngân sách.")
    p.matrix([MM("Mô hình")], ["Chỉ số M9"], 856, 1366, 408, 140, "M9 · So sánh mô hình", cols=[MM("Chỉ số")], totals=False)
    p.line(("ml_m9_budget_curve", "multiplier", "Hệ số ngân sách (1 = như 30 ngày qua)"),
           ["Doanh số QC dự kiến", "Chi phí QC mô phỏng"], 16, 1366, 410, 300, "M9 · Mô phỏng thay đổi ngân sách")
    p.line(("ml_m9_budget_curve", "multiplier", "Hệ số ngân sách"), ["ROAS dự kiến"], 436, 1366, 410, 300,
           "M9 · ROAS khi tăng / giảm ngân sách")
    p.bars(("ml_m9_item_reco", "recommendation", "Đề xuất"), ["Listing (M9)"], 856, 1516, 408, 150,
           "M9 · Số listing theo đề xuất ngân sách")
    p.table([("dim_shopee_item", "item_name", "Listing"), ("ml_m9_item_reco", "shop_code", "Shop"), "Chi phí 30 ngày (M9)",
             "Doanh số 30 ngày (M9)", "ROAS (M9)", "ROAS hoà vốn (M9)", "ROAS biên (M9)",
             ("ml_m9_item_reco", "recommendation", "Đề xuất")], 16, 1676, 1248, 290,
            "M9 · Đề xuất ngân sách từng listing (ROAS biên = doanh số thêm cho 1 đồng chi thêm)",
            sort=("Chi phí 30 ngày (M9)", "Descending"), cf={"ROAS (M9)": (BAD, "#FDE68A", GOOD)}, totals=False)
    pages.append(p)
    return pages


SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"

# Theme riêng của báo cáo (StaticResources/RegisteredResources/TLCN_Theme.json), kiểm hợp lệ với
# reportThemeSchema-2.160.json (repo microsoft/powerbi-desktop-samples). Bảng màu tươi, nền trang xám xanh nhạt,
# visual nền trắng bo góc + đổ bóng, bảng có header màu, dòng xen kẽ.
def _c(c):
    return {"solid": {"color": c}}


THEME = {
    "name": "TLCN Lakehouse",
    "dataColors": ["#2563EB", "#F97316", "#16A34A", "#DB2777", "#7C3AED", "#0891B2", "#EAB308", "#DC2626",
                   "#14B8A6", "#64748B", "#A855F7", "#84CC16"],
    "foreground": "#0F172A", "foregroundNeutralSecondary": "#475569", "foregroundNeutralTertiary": "#94A3B8",
    "background": "#FFFFFF", "backgroundLight": "#F1F5F9", "backgroundNeutral": "#CBD5E1",
    "tableAccent": "#1E3A8A", "good": "#16A34A", "neutral": "#F59E0B", "bad": "#DC2626",
    "maximum": "#1E3A8A", "center": "#FDE68A", "minimum": "#DBEAFE",
    "textClasses": {
        "callout": {"fontSize": 22, "fontFace": "Segoe UI Semibold", "color": "#0F172A"},
        "title": {"fontSize": 11, "fontFace": "Segoe UI Semibold", "color": "#0F172A"},
        "header": {"fontSize": 12, "fontFace": "Segoe UI Semibold", "color": "#0F172A"},
        "label": {"fontSize": 10, "fontFace": "Segoe UI", "color": "#334155"},
    },
    "visualStyles": {
        "*": {"*": {
            "background": [{"show": True, "color": _c("#FFFFFF"), "transparency": 0}],
            "border": [{"show": True, "color": _c("#E2E8F0"), "radius": 10}],
            "dropShadow": [{"show": True, "color": _c("#64748B"), "position": "Outer", "preset": "BottomRight",
                            "transparency": 82}],
            "visualHeader": [{"show": True}],
            "padding": [{"top": 6, "bottom": 6, "left": 8, "right": 8}],
        }},
        "page": {"*": {
            "background": [{"color": _c("#EEF2F7"), "transparency": 0}],
            "outspace": [{"color": _c("#E2E8F0"), "transparency": 0}],
        }},
        "textbox": {"*": {"background": [{"show": False}], "border": [{"show": False}],
                          "dropShadow": [{"show": False}]}},
        "lineChart": {"*": {"lineStyles": [{"strokeWidth": 3, "showMarker": True, "markerSize": 4}],
                            "legend": [{"show": True, "position": "Top"}]}},
        "columnChart": {"*": {"legend": [{"show": True, "position": "Top"}]}},
        "clusteredColumnChart": {"*": {"legend": [{"show": True, "position": "Top"}],
                                       "labels": [{"show": True}]}},
        "clusteredBarChart": {"*": {"labels": [{"show": True}], "legend": [{"show": True, "position": "Top"}]}},
        "barChart": {"*": {"legend": [{"show": True, "position": "Top"}]}},
        "tableEx": {"*": {
            "columnHeaders": [{"backColor": _c("#1E293B"), "fontColor": _c("#FFFFFF"), "bold": True}],
            "values": [{"backColorPrimary": _c("#FFFFFF"), "backColorSecondary": _c("#F1F5F9"),
                        "fontColorPrimary": _c("#0F172A"), "fontColorSecondary": _c("#0F172A")}],
            "grid": [{"gridHorizontal": True, "gridHorizontalColor": _c("#E2E8F0"), "rowPadding": 4}],
            "total": [{"backColor": _c("#E2E8F0"), "bold": True}],
        }},
        "pivotTable": {"*": {
            "columnHeaders": [{"backColor": _c("#1E293B"), "fontColor": _c("#FFFFFF"), "bold": True}],
            "rowHeaders": [{"backColor": _c("#F8FAFC"), "fontColor": _c("#0F172A"), "bold": True}],
            "values": [{"backColorPrimary": _c("#FFFFFF"), "backColorSecondary": _c("#F1F5F9")}],
            "grid": [{"gridHorizontal": True, "gridHorizontalColor": _c("#E2E8F0"), "rowPadding": 4}],
            "total": [{"backColor": _c("#E2E8F0"), "bold": True}],
        }},
        "slicer": {"*": {"header": [{"show": True, "fontColor": _c("#1E293B"), "bold": True, "textSize": 9}],
                         "items": [{"fontColor": _c("#0F172A"), "textSize": 10}]}},
    },
}


def write_report(rep: Path) -> tuple[int, int]:
    """Báo cáo định dạng PBIR: definition/report.json, version.json, pages/pages.json, pages/<trang>/page.json,
    pages/<trang>/visuals/<visual>/visual.json (đúng các schema công khai của Microsoft)."""
    pages = build_pages()
    d = rep / "definition"
    if d.exists():
        shutil.rmtree(d)
    write_json(d / "version.json", {"$schema": f"{SCHEMA}/versionMetadata/1.0.0/schema.json", "version": "2.0.0"})
    write_json(d / "report.json", {
        "$schema": f"{SCHEMA}/report/3.0.0/schema.json",
        "themeCollection": {"baseTheme": {"name": "CY24SU10", "type": "SharedResources",
                                          "reportVersionAtImport": {"visual": "1.8.70", "report": "2.0.70",
                                                                    "page": "1.3.70"}},
                            "customTheme": {"name": "TLCN_Theme.json", "type": "RegisteredResources",
                                            "reportVersionAtImport": {"visual": "1.8.70", "report": "2.0.70",
                                                                      "page": "1.3.70"}}},
        "resourcePackages": [{"name": "SharedResources", "type": "SharedResources",
                              "items": [{"name": "CY24SU10", "path": "BaseThemes/CY24SU10.json", "type": "BaseTheme"}]},
                             {"name": "RegisteredResources", "type": "RegisteredResources",
                              "items": [{"name": "TLCN_Theme.json", "path": "TLCN_Theme.json", "type": "CustomTheme"}]}],
        "settings": {"useStylableVisualContainerHeader": True, "defaultDrillFilterOtherVisuals": True,
                     "allowChangeFilterTypes": True, "useEnhancedTooltips": True}})
    res = rep / "StaticResources" / "RegisteredResources"
    write_json(res / "TLCN_Theme.json", THEME)
    write_json(d / "pages" / "pages.json", {"$schema": f"{SCHEMA}/pagesMetadata/1.0.0/schema.json",
                                            "pageOrder": [p.name for p in pages], "activePageName": pages[0].name})
    n = 0
    for p in pages:
        write_json(d / "pages" / p.name / "page.json", p.page_json())
        for v in p.visuals:
            write_json(d / "pages" / p.name / "visuals" / v["name"] / "visual.json", v)
            n += 1
    return len(pages), n


# =================================================================================================== GHI FILE
def platform(kind: str) -> dict:
    return {"$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
            "metadata": {"type": kind, "displayName": NAME},
            "config": {"version": "2.0", "logicalId": gid("platform", kind)}}


def write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent))
    ap.add_argument("--folder", default="D:\\TLCN\\lakehouse\\exports\\gold\\",
                    help="thư mục chứa file Parquet (kết thúc bằng dấu \\)")
    ap.add_argument("--as-of", default=AS_OF, help="ngày dữ liệu cuối → khoảng ngày mặc định = 90 ngày cuối")
    ap.add_argument("--product", default=TOP_PRODUCT, help="nhãn sản phẩm mặc định của trang 10")
    args = ap.parse_args()
    globals()["AS_OF"], globals()["TOP_PRODUCT"] = args.as_of, args.product
    out = Path(args.out)
    rep, sem = out / f"{NAME}.Report", out / f"{NAME}.SemanticModel"
    for d in (rep, sem):
        if d.exists():
            for f in ("report.json", "definition.pbir", "model.bim", "definition.pbism", ".platform"):
                (d / f).unlink(missing_ok=True)       # report.json ở gốc .Report = định dạng cũ, không dùng nữa

    write_json(out / f"{NAME}.pbip", {"version": "1.0", "artifacts": [{"report": {"path": f"{NAME}.Report"}}],
                                      "settings": {"enableAutoRecovery": True}})
    write_json(rep / "definition.pbir", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
        "version": "4.0", "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"}}})
    write_json(rep / ".platform", platform("Report"))
    n_pages, n_vis = write_report(rep)
    write_json(sem / "definition.pbism", {"version": "1.0", "settings": {}})
    write_json(sem / ".platform", platform("SemanticModel"))
    model = build_model(args.folder, card_only_measures(build_pages()))
    write_json(sem / "model.bim", model)
    (out / ".gitignore").write_text("**/.pbi/localSettings.json\n**/.pbi/cache.abf\n", encoding="utf-8")

    n_meas = sum(len(t.get("measures", [])) for t in model["model"]["tables"])
    print(f"Đã ghi {out / (NAME + '.pbip')}: {len(model['model']['tables'])} bảng, {len(model['model']['relationships'])} "
          f"quan hệ, {n_meas} measure, {n_pages} trang, {n_vis} visual (định dạng PBIR)")


if __name__ == "__main__":
    main()
