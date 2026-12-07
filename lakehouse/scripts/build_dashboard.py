"""
build_dashboard.py — Sinh dashboard HTML tự chứa (một file, không cần internet) từ các mart Gold trên Trino.

Chạy:
  # trong Airflow (task build_dashboard của DAG lakehouse_pipeline)
  python /opt/airflow/scripts/build_dashboard.py --trino http://trino:8080 --out /opt/airflow/dashboard/index.html
  # trên máy (Git Bash / PowerShell, đứng ở thư mục lakehouse)
  python scripts/build_dashboard.py --trino http://localhost:8090 --out dashboard/index.html

Nội dung:
  1. Chỉ số chính tháng đã chốt gần nhất (doanh thu, lợi nhuận đóng góp, đơn, khách mới, hàng cần xả)
  2. Doanh thu chốt theo tháng × kênh; bảng thác lợi nhuận theo kênh
  3. Doanh số 60 ngày gần nhất theo ngày
  4. Tồn kho: hành động đề xuất, top SKU cần xả / cần nhập
  5. Quảng cáo Shopee: ROAS theo shop × tháng, theo loại quảng cáo
  6. Vận hành pipeline: thời gian từng bước, kết quả dbt, dung lượng từng tầng (nếu đã có lakehouse.ops.*)

Chỉ dùng thư viện chuẩn Python (urllib, json, html) để chạy được ở mọi nơi.
--dump-json / --from-json: lưu / dùng lại kết quả truy vấn (để thử giao diện khi không có Trino).
"""
from __future__ import annotations

import argparse
import html
import json
import sys
import urllib.request
from datetime import datetime, timezone, timedelta

G = "lakehouse.dbt_dev_gold"

QUERIES = {
    "as_of": f"SELECT cast(max(date_day) AS varchar) FROM {G}.dim_date WHERE has_data",
    "last_closed": f"SELECT cast(max(report_month) AS varchar) FROM {G}.mart_revenue_profit_monthly WHERE is_month_closed",
    "monthly_channel": f"""
        SELECT cast(report_month AS varchar), channel_code, sum(revenue_net), sum(revenue_placed), bool_and(is_month_closed)
        FROM {G}.mart_revenue_profit_monthly GROUP BY 1, 2 ORDER BY 1, 2""",
    "pl_channel": f"""
        SELECT cast(report_month AS varchar), channel_code, sum(orders_net), sum(revenue_net), sum(cogs), sum(gross_profit),
               sum(platform_fee) + sum(affiliate_fee), sum(ads_cost), bool_and(ads_data_available), sum(other_cost),
               sum(contribution_profit), sum(new_customers_net), bool_or(has_assumed_cost),
               sum(orders_cancelled), sum(orders_total)
        FROM {G}.mart_revenue_profit_monthly
        WHERE report_month >= date_add('month', -6, (SELECT max(report_month) FROM {G}.mart_revenue_profit_monthly WHERE is_month_closed))
        GROUP BY 1, 2 ORDER BY 1, 2""",
    "daily": f"""
        SELECT cast(date_day AS varchar), channel_code, revenue_placed, orders_placed, is_double_day
        FROM {G}.mart_sales_daily
        WHERE date_day > date_add('day', -60, (SELECT max(date_day) FROM {G}.mart_sales_daily))
        ORDER BY 1, 2""",
    "inv_action": f"""
        SELECT action, count(*), sum(sellable_qty), sum(sellable_stock_value)
        FROM {G}.mart_inventory_health GROUP BY 1""",
    "inv_xa": f"""
        SELECT sku_code, product_name, category_name, sellable_qty, sellable_stock_value, cast(last_sold_date AS varchar)
        FROM {G}.mart_inventory_health WHERE action = 'xa_hang' ORDER BY sellable_stock_value DESC LIMIT 8""",
    "inv_nhap": f"""
        SELECT sku_code, product_name, sellable_qty, units_sold_30d, days_of_cover_incl_incoming, lead_time_days, incoming_qty, action
        FROM {G}.mart_inventory_health WHERE action IN ('nhap_gap', 'can_nhap')
        ORDER BY CASE action WHEN 'nhap_gap' THEN 0 ELSE 1 END, days_of_cover_incl_incoming LIMIT 10""",
    "ads_shop": f"""
        SELECT cast(report_month AS varchar), shop_code, sum(expense), sum(broad_gmv), bool_or(is_partial_month), max(shop_revenue_placed)
        FROM {G}.mart_shopee_ads_monthly GROUP BY 1, 2 ORDER BY 1, 2""",
    "ads_type": f"""
        SELECT ad_type, sum(expense), sum(broad_gmv), sum(clicks), sum(impressions)
        FROM {G}.mart_shopee_ads_monthly WHERE NOT is_partial_month GROUP BY 1 ORDER BY 2 DESC""",
    "ops_runs": """
        SELECT run_id, mode, cast(run_start AS varchar),
               sum(CASE WHEN task_id = 'bronze' THEN duration_s END), sum(CASE WHEN task_id LIKE 'silver_%' THEN duration_s END),
               sum(CASE WHEN task_id = 'dbt_build' THEN duration_s END), sum(CASE WHEN task_id = 'landing_replay' THEN duration_s END),
               count_if(state = 'failed'), max(ended_at) - min(started_at)
        FROM lakehouse.ops.pipeline_task_runs GROUP BY 1, 2, 3 ORDER BY 3 DESC LIMIT 8""",
    "ops_dbt": """
        SELECT resource_type, status, count(*) FROM lakehouse.ops.dbt_node_results
        WHERE run_id = (SELECT max_by(run_id, recorded_at) FROM lakehouse.ops.dbt_node_results)
        GROUP BY 1, 2 ORDER BY 1, 2""",
    "ops_storage": """
        SELECT layer, objects, total_bytes, data_bytes FROM lakehouse.ops.storage_stats
        WHERE run_id = (SELECT max_by(run_id, recorded_at) FROM lakehouse.ops.storage_stats)
        ORDER BY total_bytes DESC""",
}
OPTIONAL = {"ops_runs", "ops_dbt", "ops_storage"}   # chưa chạy DAG lần nào thì chưa có bảng ops.*

CH = {"shopee": ("Shopee", "#257de0"), "tiktok": ("TikTok Shop", "#f47230"), "admin": ("Admin (sỉ, B2B)", "#00b894")}
CH_ORDER = ["shopee", "tiktok", "admin"]
SHOP_COLOR = {"shopee_hcm": "#257de0", "shopee_hn": "#00b894"}
ACTION = {"xa_hang": ("Cần xả", "#ec4647"), "nhap_gap": ("Nhập gấp", "#f2a600"),
          "can_nhap": ("Cần nhập", "#f47230"), "theo_doi": ("Theo dõi", "#8a94a0")}


# ------------------------------------------------------------------------------------------- truy vấn
def trino(base: str, sql: str) -> list:
    req = urllib.request.Request(f"{base}/v1/statement", data=sql.encode("utf-8"),
                                 headers={"X-Trino-User": "dashboard"}, method="POST")
    payload = json.loads(urllib.request.urlopen(req, timeout=60).read())
    rows = []
    while True:
        if "error" in payload:
            raise RuntimeError(payload["error"].get("message"))
        rows.extend(payload.get("data", []))
        nxt = payload.get("nextUri")
        if not nxt:
            return rows
        r = urllib.request.Request(nxt, headers={"X-Trino-User": "dashboard"})
        payload = json.loads(urllib.request.urlopen(r, timeout=60).read())


def fetch(base: str) -> dict:
    data = {}
    for k, sql in QUERIES.items():
        try:
            data[k] = trino(base, sql)
        except Exception as e:  # bảng ops.* chưa có → bỏ phần đó
            if k in OPTIONAL:
                print(f"  (bỏ qua {k}: {str(e)[:80]})")
                data[k] = []
            else:
                raise
    return data


# ------------------------------------------------------------------------------------------- định dạng
def f(x) -> float:
    return float(x) if x is not None else 0.0


def vnd(x, unit="tr") -> str:
    """Số tiền → '342,7 tr' / '1,23 tỷ' (dấu phẩy thập phân kiểu Việt)."""
    v = f(x)
    if unit == "auto":
        unit = "tỷ" if abs(v) >= 1e9 else "tr"
    s = f"{v / 1e9:,.2f}" if unit == "tỷ" else f"{v / 1e6:,.1f}"
    return s.replace(",", "#").replace(".", ",").replace("#", ".") + " " + unit


def num(x, d=0) -> str:
    s = f"{f(x):,.{d}f}"
    return s.replace(",", "#").replace(".", ",").replace("#", ".")


def pct(x, d=1) -> str:
    return "—" if x is None else num(x, d) + "%"


def month_label(m: str) -> str:
    return f"{m[5:7]}/{m[:4]}"


esc = html.escape


# ------------------------------------------------------------------------------------------- biểu đồ SVG
def stacked_bars(categories, series, height=240, label_every=3, unit=1e6, width=720):
    """categories: [nhãn]; series: [(tên, màu, [giá trị])]; cột chồng, có tooltip <title>."""
    W, H, ml, mr, mt, mb = width, height, 44, 8, 10, 34
    pw, ph = W - ml - mr, H - mt - mb
    totals = [sum(f(s[2][i]) for s in series) for i in range(len(categories))]
    top = max(totals or [1]) / unit
    step_v = nice_step(top)
    ymax = step_v * (int(top / step_v) + 1)
    n = len(categories)
    bw = pw / n * 0.7
    y = lambda v: mt + ph - v / ymax * ph
    out = [f'<svg viewBox="0 0 {W} {H}" class="chart" role="img">']
    t = 0.0
    while t <= ymax + 1e-9:
        out.append(f'<line x1="{ml}" x2="{W - mr}" y1="{y(t):.1f}" y2="{y(t):.1f}" class="grid"/>'
                   f'<text x="{ml - 6}" y="{y(t) + 3.5:.1f}" text-anchor="end" class="ax">{num(t)}</text>')
        t += step_v
    for i, cat in enumerate(categories):
        x = ml + i * pw / n + (pw / n - bw) / 2
        base = 0.0
        tip = [cat] + [f"{s[0]}: {vnd(s[2][i])}" for s in series]
        out.append(f'<g><title>{esc(" | ".join(tip))}</title>')
        for name, color, vals in series:
            v = f(vals[i]) / unit
            if v <= 0:
                continue
            y0, y1 = y(base), y(base + v)
            out.append(f'<rect x="{x:.1f}" y="{y1:.1f}" width="{bw:.1f}" height="{max(y0 - y1 - (1 if base else 0), .5):.1f}" '
                       f'fill="{color}" rx="1.5"/>')
            base += v
        out.append("</g>")
        if i % label_every == 0:
            out.append(f'<text x="{x + bw / 2:.1f}" y="{H - mb + 14}" text-anchor="middle" class="ax">{esc(cat)}</text>')
    out.append("</svg>")
    return "".join(out)


def grouped_bars(categories, series, height=220, fmt=lambda v: num(v, 2), ref=None, width=720, values=True):
    W, H, ml, mr, mt, mb = width, height, 34, 6, 14, 30
    pw, ph = W - ml - mr, H - mt - mb
    top = max([f(v) for s in series for v in s[2] if v is not None] + [ref or 0, 0.0001])
    step_v = nice_step(top)
    ymax = step_v * (int(top / step_v) + 1)
    y = lambda v: mt + ph - v / ymax * ph
    n, k = len(categories), len(series)
    gw = pw / n
    bw = min(gw * 0.8 / k, 34)
    out = [f'<svg viewBox="0 0 {W} {H}" class="chart" role="img">']
    t = 0.0
    while t <= ymax + 1e-9:
        out.append(f'<line x1="{ml}" x2="{W - mr}" y1="{y(t):.1f}" y2="{y(t):.1f}" class="grid"/>'
                   f'<text x="{ml - 6}" y="{y(t) + 3.5:.1f}" text-anchor="end" class="ax">{num(t, 1 if step_v < 1 else 0)}</text>')
        t += step_v
    if ref is not None:
        out.append(f'<line x1="{ml}" x2="{W - mr}" y1="{y(ref):.1f}" y2="{y(ref):.1f}" class="ref"/>'
                   f'<text x="{ml + 4}" y="{y(ref) - 4:.1f}" class="ax">hoà vốn</text>')
    for i, cat in enumerate(categories):
        gx = ml + i * gw + (gw - bw * k - 2 * (k - 1)) / 2
        for j, (name, color, vals) in enumerate(series):
            v = vals[i]
            if v is None:
                continue
            x = gx + j * (bw + 2)
            out.append(f'<rect x="{x:.1f}" y="{y(f(v)):.1f}" width="{bw:.1f}" height="{max(y(0) - y(f(v)), .5):.1f}" '
                       f'fill="{color}" rx="2"><title>{esc(f"{cat} · {name}: {fmt(v)}")}</title></rect>')
            if values:
                out.append(f'<text x="{x + bw / 2:.1f}" y="{y(f(v)) - 3:.1f}" text-anchor="middle" class="val">{fmt(v)}</text>')
        out.append(f'<text x="{ml + i * gw + gw / 2:.1f}" y="{H - mb + 14}" text-anchor="middle" class="ax">{esc(cat)}</text>')
    out.append("</svg>")
    return "".join(out)


def lines(categories, series, height=260, marks=None, width=1200):
    W, H, ml, mr, mt, mb = width, height, 44, 8, 10, 30
    pw, ph = W - ml - mr, H - mt - mb
    top = max([f(v) for s in series for v in s[2]] + [1]) / 1e6
    step_v = nice_step(top)
    ymax = step_v * (int(top / step_v) + 1)
    n = len(categories)
    x = lambda i: ml + (i / max(n - 1, 1)) * pw
    y = lambda v: mt + ph - v / ymax * ph
    out = [f'<svg viewBox="0 0 {W} {H}" class="chart" role="img">']
    t = 0.0
    while t <= ymax + 1e-9:
        out.append(f'<line x1="{ml}" x2="{W - mr}" y1="{y(t):.1f}" y2="{y(t):.1f}" class="grid"/>'
                   f'<text x="{ml - 6}" y="{y(t) + 3.5:.1f}" text-anchor="end" class="ax">{num(t)}</text>')
        t += step_v
    for i in (marks or []):
        out.append(f'<line x1="{x(i):.1f}" x2="{x(i):.1f}" y1="{mt}" y2="{mt + ph}" class="mark"/>'
                   f'<text x="{x(i):.1f}" y="{mt + 8}" text-anchor="middle" class="ax">{esc(categories[i][:5])}</text>')
    for name, color, vals in series:
        pts = " ".join(f"{x(i):.1f},{y(f(v) / 1e6):.1f}" for i, v in enumerate(vals))
        out.append(f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="2" stroke-linejoin="round"/>')
        for i, v in enumerate(vals):
            out.append(f'<circle cx="{x(i):.1f}" cy="{y(f(v) / 1e6):.1f}" r="5" fill="transparent">'
                       f'<title>{esc(f"{categories[i]} · {name}: {vnd(v)}")}</title></circle>')
    for i in range(0, n, 7):
        out.append(f'<text x="{x(i):.1f}" y="{H - mb + 14}" text-anchor="middle" class="ax">{esc(categories[i][:5])}</text>')
    out.append("</svg>")
    return "".join(out)


def hbars(items, color="#257de0", fmt=num):
    """items: [(nhãn, giá trị)] — thanh ngang đơn giản bằng HTML."""
    mx = max([f(v) for _, v in items] + [1])
    rows = "".join(f'<div class="hb"><span class="hl">{esc(l)}</span><span class="ht"><i style="width:{f(v) / mx * 100:.1f}%;'
                   f'background:{color}"></i></span><span class="hv">{fmt(v)}</span></div>' for l, v in items)
    return f'<div class="hbars">{rows}</div>'


def nice_step(top: float) -> float:
    for s in (0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 25, 50, 100, 200, 250, 500, 1000, 2000, 5000):
        if top / s <= 6:
            return s
    return 10000


def legend(items):
    return '<div class="legend">' + "".join(f'<span><i style="background:{c}"></i>{esc(n)}</span>' for n, c in items) + "</div>"


def table(headers, rows, num_cols=()):
    h = "".join(f'<th class="{"n" if i in num_cols else ""}">{esc(x)}</th>' for i, x in enumerate(headers))
    b = "".join("<tr>" + "".join(f'<td class="{"n" if i in num_cols else ""}">{c}</td>' for i, c in enumerate(r)) + "</tr>"
                for r in rows)
    return f'<div class="tw"><table><thead><tr>{h}</tr></thead><tbody>{b}</tbody></table></div>'


# ------------------------------------------------------------------------------------------- trang
CSS = """
:root{--bg:#f6f7f9;--card:#fff;--ink:#1b1f24;--ink2:#5b6570;--line:#e4e7eb;--grid:#eceef1;--accent:#12324f;--bad:#c0392b;--good:#0a7a2a}
@media (prefers-color-scheme:dark){:root{--bg:#121417;--card:#1b1e22;--ink:#e9ecef;--ink2:#9aa4ae;--line:#2c3137;--grid:#262a2f;--accent:#9cc3ef}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
header{padding:20px 24px 8px;max-width:1280px;margin:auto}h1{font-size:20px;margin:0 0 4px;color:var(--accent)}
.sub{color:var(--ink2);font-size:12.5px}main{max-width:1280px;margin:auto;padding:8px 24px 40px;display:grid;gap:16px;grid-template-columns:repeat(12,1fr)}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px 16px;grid-column:span 12;min-width:0}
.s6{grid-column:span 6}.s4{grid-column:span 4}.s8{grid-column:span 8}
@media (max-width:900px){.s6,.s4,.s8{grid-column:span 12}main{padding:8px 12px 32px}header{padding:16px 12px 4px}}
h2{font-size:14.5px;margin:0 0 2px}.note{color:var(--ink2);font-size:12px;margin:0 0 8px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;grid-column:span 12}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px 14px}
.kpi b{display:block;font-size:22px;font-variant-numeric:tabular-nums;margin:2px 0}.kpi span{color:var(--ink2);font-size:12px}
.up{color:var(--good)}.down{color:var(--bad)}
svg.chart{width:100%;height:auto;display:block}svg .grid{stroke:var(--grid)}svg .ref{stroke:var(--bad);stroke-dasharray:4 3}
svg .mark{stroke:var(--line);stroke-dasharray:2 3}svg .ax{font-size:11px;fill:var(--ink2)}svg .val{font-size:9.5px;fill:var(--ink)}
.legend{display:flex;flex-wrap:wrap;gap:14px;font-size:12px;color:var(--ink2);margin:2px 0 6px}.legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px;vertical-align:-1px}
.tw{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:12.5px}th{text-align:left;color:var(--ink2);font-weight:600;border-bottom:1px solid var(--line);padding:6px 8px;white-space:nowrap}
td{border-bottom:1px solid var(--line);padding:6px 8px;vertical-align:top}.n{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}
.tag{white-space:nowrap;display:inline-block;padding:1px 7px;border-radius:9px;font-size:11px;font-weight:600;color:#fff}
.hbars{display:grid;gap:6px}.hb{display:grid;grid-template-columns:130px 1fr 90px;gap:8px;align-items:center;font-size:12.5px}
.ht{background:var(--grid);border-radius:3px;height:12px;overflow:hidden}.ht i{display:block;height:100%;border-radius:3px}.hv{text-align:right;font-variant-numeric:tabular-nums}
footer{max-width:1280px;margin:auto;padding:0 24px 24px;color:var(--ink2);font-size:11.5px}
"""


def build(d: dict) -> str:
    as_of = d["as_of"][0][0]
    last = d["last_closed"][0][0]
    prev = sorted({r[0] for r in d["pl_channel"] if r[0] < last})[-1:] or [None]
    prev = prev[0]

    # ---------------- KPI tháng đã chốt gần nhất
    def tot(month, idx):
        return sum(f(r[idx]) for r in d["pl_channel"] if r[0] == month)

    rev, rev_p = tot(last, 3), tot(prev, 3) if prev else None
    cp, cp_p = tot(last, 10), tot(prev, 10) if prev else None
    orders, newc = tot(last, 2), tot(last, 11)
    inv = {r[0]: r for r in d["inv_action"]}
    xa = inv.get("xa_hang", [None, 0, 0, 0])
    stock_total = sum(f(r[3]) for r in d["inv_action"])

    def delta(a, b):
        if not b:
            return ""
        ch = (a - b) / b * 100
        return f'<span class="{"up" if ch >= 0 else "down"}">{"▲" if ch >= 0 else "▼"} {num(abs(ch), 1)}% so với tháng trước</span>'

    kpis = f"""<div class="kpis">
      <div class="kpi"><span>Doanh thu chốt {month_label(last)}</span><b>{vnd(rev)}</b>{delta(rev, rev_p)}</div>
      <div class="kpi"><span>Lợi nhuận đóng góp {month_label(last)}</span><b>{vnd(cp)}</b><span>biên {pct(cp / rev * 100 if rev else None)}</span></div>
      <div class="kpi"><span>Đơn thành công {month_label(last)}</span><b>{num(orders)}</b><span>{num(newc)} khách mới</span></div>
      <div class="kpi"><span>Tồn cần xả (SKU)</span><b>{num(xa[1])}</b><span>{vnd(xa[3])} · {pct(f(xa[3]) / stock_total * 100 if stock_total else None, 0)} giá trị tồn</span></div>
    </div>"""

    # ---------------- doanh thu theo tháng
    months = sorted({r[0] for r in d["monthly_channel"]})
    mval = {(r[0], r[1]): r for r in d["monthly_channel"]}
    series = [(CH[c][0], CH[c][1], [f(mval.get((m, c), [0, 0, 0])[2]) for m in months]) for c in CH_ORDER]
    cats = [month_label(m) for m in months]
    rev_chart = (legend([(CH[c][0], CH[c][1]) for c in CH_ORDER]) +
                 stacked_bars(cats, series, label_every=3, width=820, height=300))

    # ---------------- bảng thác lợi nhuận tháng chốt gần nhất
    pl_rows = []
    for c in CH_ORDER:
        r = next((x for x in d["pl_channel"] if x[0] == last and x[1] == c), None)
        if not r:
            continue
        ads = "—" if not r[8] else vnd(r[7])
        star = " *" if r[12] and c == "tiktok" else ""
        pl_rows.append([esc(CH[c][0]) + star, vnd(r[3]), vnd(r[4]), vnd(r[5]), vnd(r[6]), ads, vnd(r[9]), f"<b>{vnd(r[10])}</b>",
                        pct(f(r[10]) / f(r[3]) * 100 if f(r[3]) else None), pct(f(r[13]) / f(r[14]) * 100 if f(r[14]) else None)])
    pl = table(["Kênh", "Doanh thu chốt", "Giá vốn", "Lãi gộp", "Phí sàn + aff.", "Quảng cáo", "CP khác", "LN đóng góp", "Biên", "Tỷ lệ hủy"],
               pl_rows, num_cols=range(1, 10))

    # biên lợi nhuận đóng góp theo tháng (6 tháng)
    pm = sorted({r[0] for r in d["pl_channel"]})
    margin_series = []
    for c in CH_ORDER:
        vals = []
        for m in pm:
            r = next((x for x in d["pl_channel"] if x[0] == m and x[1] == c), None)
            vals.append(round(f(r[10]) / f(r[3]) * 100, 1) if r and f(r[3]) and r[8] else None)
        margin_series.append((CH[c][0], CH[c][1], vals))
    margin_chart = grouped_bars([month_label(m)[:2] + '/' + m[2:4] for m in pm], margin_series, height=300, fmt=lambda v: num(v, 0),
                                 width=380, values=False)

    # ---------------- doanh số 60 ngày
    days = sorted({r[0] for r in d["daily"]})
    dval = {(r[0], r[1]): r for r in d["daily"]}
    dseries = [(CH[c][0], CH[c][1], [f(dval.get((x, c), [0, 0, 0])[2]) for x in days]) for c in CH_ORDER]
    marks = [i for i, x in enumerate(days) if any(r[4] for r in d["daily"] if r[0] == x)]
    daily_chart = legend([(CH[c][0], CH[c][1]) for c in CH_ORDER]) + lines([x[8:10] + "/" + x[5:7] for x in days], dseries, marks=marks)

    # ---------------- tồn kho
    inv_items = [(ACTION[k][0], f(inv[k][3]) if k in inv else 0) for k in ACTION]
    inv_cards = "".join(
        f'<div class="kpi"><span><i class="tag" style="background:{ACTION[k][1]}">{ACTION[k][0]}</i></span>'
        f'<b>{num(inv[k][1]) if k in inv else 0} SKU</b><span>{num(inv[k][2]) if k in inv else 0} sp · {vnd(inv[k][3]) if k in inv else "0"}</span></div>'
        for k in ACTION)
    xa_rows = [[esc(r[0]), esc(r[2]), num(r[3]), vnd(r[4]), esc(r[5] or "chưa bán")] for r in d["inv_xa"]]
    nhap_rows = [[esc(r[0]), num(r[2]), num(r[3]), "—" if r[4] is None else num(r[4], 1), num(r[5]), num(r[6]),
                  f'<i class="tag" style="background:{ACTION[r[7]][1]}">{ACTION[r[7]][0]}</i>'] for r in d["inv_nhap"]]

    # ---------------- quảng cáo
    am = sorted({r[0] for r in d["ads_shop"]})
    shops = sorted({r[1] for r in d["ads_shop"]})
    aval = {(r[0], r[1]): r for r in d["ads_shop"]}
    roas_series = [(s, SHOP_COLOR.get(s, "#6a4ce2"),
                    [round(f(aval[(m, s)][3]) / f(aval[(m, s)][2]), 2) if (m, s) in aval and f(aval[(m, s)][2]) else None for m in am])
                   for s in shops]
    roas_chart = legend([(s, SHOP_COLOR.get(s, "#6a4ce2")) for s in shops]) + grouped_bars(
        [month_label(m) + (" (từ 19)" if any(aval.get((m, s), [0] * 5)[4] for s in shops) else "") for m in am],
        roas_series, ref=1, width=820, height=260)
    type_rows = [[esc(r[0]), vnd(r[1]), vnd(r[2]), num(f(r[2]) / f(r[1]), 2) if f(r[1]) else "—",
                  pct(f(r[3]) / f(r[4]) * 100 if f(r[4]) else None, 2)] for r in d["ads_type"]]

    # ---------------- vận hành
    if d["ops_runs"]:
        run_rows = [[esc(r[2][:16]), esc(r[1]), num(f(r[6]) / 60, 1) if r[6] else "—", num(f(r[3]) / 60, 1), num(f(r[4]) / 60, 1),
                     num(f(r[5]) / 60, 1), esc(str(r[8])[:12] if r[8] else "—"),
                     '<span class="down">lỗi</span>' if r[7] else '<span class="up">OK</span>'] for r in d["ops_runs"]]
        dbt_items = ", ".join(f"{r[0]} {r[1]}: {r[2]}" for r in d["ops_dbt"]) or "chưa có"
        storage = hbars([(r[0], f(r[2]) / 1024 / 1024) for r in d["ops_storage"]], "#6a4ce2", lambda v: num(v, 1) + " MB")
        ops = f"""<section class="card s8"><h2>Vận hành pipeline (Airflow)</h2>
          <p class="note">Thời gian các lần chạy gần nhất (phút). Kết quả dbt lần cuối: {esc(dbt_items)}</p>
          {table(["Bắt đầu", "Chế độ", "Landing", "Bronze", "Silver", "dbt", "Tổng", "Kết quả"], run_rows, num_cols=(2, 3, 4, 5))}</section>
          <section class="card s4"><h2>Dung lượng theo tầng</h2><p class="note">Lần đo gần nhất, gồm cả snapshot cũ của Iceberg</p>{storage}</section>"""
    else:
        ops = ('<section class="card"><h2>Vận hành pipeline</h2><p class="note">Chưa có số đo — chạy DAG '
               '<code>lakehouse_pipeline</code> trên Airflow để ghi vào <code>lakehouse.ops.*</code>.</p></section>')

    gen = datetime.now(timezone(timedelta(hours=7))).strftime("%d/%m/%Y %H:%M")
    return f"""<!doctype html><html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Dashboard bán hàng đa kênh</title><style>{CSS}</style></head><body>
<header><h1>Dashboard bán hàng đa kênh</h1>
<div class="sub">Dữ liệu tới {as_of[8:10]}/{as_of[5:7]}/{as_of[:4]} · tháng đã chốt sổ gần nhất {month_label(last)} · sinh lúc {gen}
 · nguồn: lakehouse.dbt_dev_gold (dữ liệu mô phỏng)</div></header>
<main>
{kpis}
<section class="card s8"><h2>Doanh thu chốt theo tháng</h2><p class="note">Triệu đồng · đơn thành công, quà tặng = 0 · tháng chưa chốt sổ còn tăng</p>{rev_chart}</section>
<section class="card s4"><h2>Biên lợi nhuận đóng góp (%)</h2><p class="note">6 tháng gần nhất · Shopee chỉ tính tháng có dữ liệu quảng cáo</p>{legend([(CH[c][0], CH[c][1]) for c in CH_ORDER])}{margin_chart}</section>
<section class="card"><h2>Thác lợi nhuận tháng {month_label(last)}</h2><p class="note">* Phí sàn, affiliate, quảng cáo TikTok là chi phí giả định · chi phí khác 5% là giả định cho mọi kênh</p>{pl}</section>
<section class="card"><h2>Doanh số đặt hàng 60 ngày gần nhất</h2><p class="note">Triệu đồng/ngày · vạch dọc = ngày đôi (sale lớn)</p>{daily_chart}</section>
<div class="kpis">{inv_cards}</div>
<section class="card s6"><h2>Top SKU cần xả</h2><p class="note">Đã ngừng kinh doanh hoặc không bán được quá 45 ngày, xếp theo giá trị tồn</p>
{table(["SKU", "Danh mục", "Tồn", "Giá trị", "Bán lần cuối"], xa_rows, num_cols=(2, 3))}</section>
<section class="card s6"><h2>SKU cần nhập</h2><p class="note">Số ngày đủ bán (gồm hàng đang về) ≤ lead time</p>
{table(["SKU", "Tồn", "Bán 30 ngày", "Đủ bán (ngày)", "Lead time", "Đang về", ""], nhap_rows, num_cols=(1, 2, 3, 4, 5))}</section>
<section class="card s8"><h2>ROAS quảng cáo Shopee theo shop</h2><p class="note">GMV quảng cáo / chi phí · dưới 1 = lỗ</p>{roas_chart}</section>
<section class="card s4"><h2>Theo loại quảng cáo</h2><p class="note">Các tháng đủ dữ liệu</p>{table(["Loại", "Chi phí", "GMV", "ROAS", "CTR"], type_rows, num_cols=(1, 2, 3, 4))}</section>
{ops}
</main>
<footer>Sinh tự động bởi scripts/build_dashboard.py (task build_dashboard của DAG lakehouse_pipeline). Số liệu tính trong dbt; tài liệu: docs/DBT_GOLD.md.</footer>
</body></html>"""


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    p = argparse.ArgumentParser(description="Sinh dashboard HTML từ mart Gold")
    p.add_argument("--trino", default="http://localhost:8090")
    p.add_argument("--out", default="dashboard/index.html")
    p.add_argument("--dump-json", help="Lưu kết quả truy vấn ra file JSON")
    p.add_argument("--from-json", help="Dùng kết quả truy vấn từ file JSON thay vì gọi Trino")
    a = p.parse_args()
    data = json.load(open(a.from_json, encoding="utf-8")) if a.from_json else fetch(a.trino)
    if a.dump_json:
        json.dump(data, open(a.dump_json, "w", encoding="utf-8"), ensure_ascii=False)
    for k in OPTIONAL:
        data.setdefault(k, [])
    page = build(data)
    import os
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as fh:
        fh.write(page)
    print(f"Đã ghi {a.out} ({len(page) / 1024:,.0f} KB)")


if __name__ == "__main__":
    main()
