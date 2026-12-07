"""
rs_m1_m3.py — nghiên cứu M1 (đơn huỷ / hoàn) và M3 (khách mua lại 90 ngày) bằng khung rs_tabular.

M1 — chia THEO NGÀY ĐẶT (đơn của 21 ngày cuối chưa đủ thời gian để biết kết quả → bỏ):
     train = trước validation · validation = 90 ngày · test = 120 ngày cuối cùng đã có kết quả.
M3 — 3 "ảnh chụp" khách tại 3 mốc (đặc trưng tính tới mốc, nhãn = có mua trong 90 ngày SAU mốc):
     train = mốc (cuối − 180 ngày) · test = mốc (cuối − 90 ngày) · validation = 20% khách của train (phân tầng),
     test là giai đoạn sau → kiểm tra "ngoài thời gian" (out-of-time).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from rs_common import Features, Profile, Report, Results, leakage_audit, log
from rs_tabular import run_binary_study

M1_GROUPS = {
    "Thanh toán (COD / trả trước, giảm giá)": ["payment_method", "cod_share", "discount_pct"],
    "Vùng giao (tỉnh, miền, nội tỉnh kho)": ["ship_region", "ship_province", "is_metro_ship", "same_province_depot",
                                             "same_region_depot"],
    "Vận chuyển (phí ship, cho xem hàng)": ["ship_fee", "customer_ship_fee", "allow_check_goods"],
    "Lịch sử khách": ["prev_orders", "prev_failed", "prev_fail_rate", "days_since_prev", "is_new_customer"],
    "Sản phẩm (danh mục, tỉ lệ huỷ lịch sử)": ["main_category", "product_prior_fail_rate", "product_prior_orders",
                                               "n_products", "has_combo", "has_gift", "unit_value"],
    "Thời gian đặt (giờ, thứ, ngày đôi)": ["hour", "dow", "dom", "is_double_day"],
    "Kênh / shop": ["channel_code", "shop_code", "is_wholesale"],
}

M3_GROUPS = {
    "Recency / tần suất": ["recency", "orders", "orders_90d", "orders_365d", "avg_gap", "overdue_ratio", "tenure"],
    "Giá trị": ["revenue", "last_value", "avg_value"],
    "Huỷ / hoàn": ["cancels", "returns"],
    "Kênh": ["first_channel", "channels"],
    "Thanh toán / vùng (mới)": ["prepaid_share", "metro_share", "avg_discount_pct", "last_region", "last_payment"],
}


def m1(F: Features, R: Results, prof: Profile, out):
    from ml_models import M1_CAT, M1_NUM, m1_features
    rep = Report("m1", "Dự đoán đơn huỷ / hoàn ngay lúc đặt", out)
    df = m1_features(F.get("m1_orders"))
    cat = [c for c in M1_CAT if c in df.columns]
    num = [c for c in M1_NUM if c in df.columns]
    miss = [c for c in M1_CAT + M1_NUM if c not in df.columns]
    if miss:
        log(f"  M1: thiếu cột {miss} (đặc trưng lưu từ pipeline cũ) → bỏ qua các cột này")
    as_of = df["created_date"].max()
    done = df[df["label"].notna() & (df["created_date"] <= as_of - pd.Timedelta(days=21))].copy()
    done["label"] = done["label"].astype(int)
    t_test = done["created_date"].max() - pd.Timedelta(days=120)
    t_val = t_test - pd.Timedelta(days=90)
    tr = done[done["created_date"] <= t_val]
    va = done[(done["created_date"] > t_val) & (done["created_date"] <= t_test)]
    te = done[done["created_date"] > t_test]
    split = pd.DataFrame([
        {"tap": "train", "tu_ngay": tr["created_date"].min().date(), "den_ngay": t_val.date(), "so_dong": len(tr),
         "ti_le_duong": tr["label"].mean()},
        {"tap": "validation", "tu_ngay": (t_val + pd.Timedelta(days=1)).date(), "den_ngay": t_test.date(),
         "so_dong": len(va), "ti_le_duong": va["label"].mean()},
        {"tap": "test", "tu_ngay": (t_test + pd.Timedelta(days=1)).date(), "den_ngay": te["created_date"].max().date(),
         "so_dong": len(te), "ti_le_duong": te["label"].mean()},
        {"tap": "bỏ (chưa đủ 21 ngày để biết kết quả)", "tu_ngay": (as_of - pd.Timedelta(days=20)).date(),
         "den_ngay": as_of.date(), "so_dong": int((df["created_date"] > as_of - pd.Timedelta(days=21)).sum()),
         "ti_le_duong": np.nan}])
    R.add("chia_du_lieu", "m1", split)
    rep.h("Bài toán và dữ liệu")
    rep.p("Nhãn = 1 nếu đơn kết thúc ở trạng thái **huỷ** hoặc **hoàn**, 0 nếu **thành công**; đơn đang xử lý / đang giao "
          "chưa có nhãn (dùng để chấm điểm, không dùng để học). Mọi đặc trưng chỉ dùng thông tin có tại lúc đặt đơn; "
          "đặc trưng lịch sử (khách, sản phẩm) chỉ đếm các đơn TRƯỚC đó — tỉ lệ huỷ lịch sử của sản phẩm còn lùi 21 ngày "
          "để chỉ dùng đơn đã biết kết quả (tránh rò rỉ nhãn).")
    rep.p(f"Đặc trưng: {len(cat)} cột phân loại, {len(num)} cột số. Chia dữ liệu theo thời gian:")
    rep.table(split)
    leak = leakage_audit(tr, "label", cat, num)
    R.add("kiem_tra_ro_ri", "m1", leak)
    rep.h("Kiểm tra rò rỉ nhãn", 3)
    rep.p("AUC khi dùng từng đặc trưng một mình (trên train). Hai lần rò rỉ đã phát hiện và loại bỏ trong quá trình làm: "
          "(1) thông tin thanh toán lấy ở bản MỚI NHẤT của đơn — hệ thống đưa COD về 0 khi đơn hoàn → PR-AUC giả 0,986; "
          "nay lấy ở phiên bản ĐẦU (lúc đặt). (2) hãng vận chuyển — với đơn sàn chỉ được gán khi đơn sẵn sàng giao, đơn "
          "huỷ sớm giữ giá trị chờ \"Tự Vận Chuyển\" → không dùng làm đặc trưng.")
    rep.table(leak.head(12))
    groups = {g: [c for c in cols if c in cat + num] for g, cols in M1_GROUPS.items()}
    groups = {g: c for g, c in groups.items() if c}
    df_b = {"Baseline: tỉ lệ huỷ lịch sử của khách": "prev_fail_rate",
            "Baseline: tỉ lệ huỷ lịch sử của sản phẩm": "product_prior_fail_rate"}
    df_b = {k: v for k, v in df_b.items() if v in te.columns}
    segs = [c for c in ("channel_code", "payment_method", "ship_region", "is_new_customer") if c in te]
    res = run_binary_study(R, prof, rep, "m1", tr, va, te, "label", cat, num, groups, segs, df_b, cv="time",
                           date_col="created_date", figdir=out / "figures")
    rep.h("Ghi chú phương pháp", 3)
    rep.p("- PR-AUC là chỉ số chính vì lớp dương (huỷ / hoàn) là thiểu số; ROC-AUC dễ cho ấn tượng tốt giả.\n"
          "- Tập test là 120 ngày cuối đã có kết quả, không tham gia vào bất kỳ bước chọn lựa nào.\n"
          "- Mô hình dùng trong pipeline (scripts/ml_models.py) đọc tham số tốt nhất từ scripts/ml_best_params.json.")
    rep.write()
    return res


def m3(F: Features, R: Results, prof: Profile, out):
    from ml_models import M3_CAT, M3_NUM, m3_features
    from sklearn.model_selection import train_test_split
    rep = Report("m3", "Dự đoán khách mua lại trong 90 ngày", out)
    full = m3_features(F.get("m3_snap_train"))
    te = m3_features(F.get("m3_snap_test"))
    cat = [c for c in M3_CAT if c in full.columns]
    num = [c for c in M3_NUM if c in full.columns]
    tr, va = train_test_split(full, test_size=0.2, stratify=full["label"], random_state=42)
    asof = pd.Timestamp(F.get("m3_asof")["d"][0])
    split = pd.DataFrame([
        {"tap": "train (80% khách)", "moc": (asof - pd.Timedelta(days=180)).date(), "so_khach": len(tr),
         "ti_le_duong": tr["label"].mean()},
        {"tap": "validation (20% khách)", "moc": (asof - pd.Timedelta(days=180)).date(), "so_khach": len(va),
         "ti_le_duong": va["label"].mean()},
        {"tap": "test (mốc sau 90 ngày)", "moc": (asof - pd.Timedelta(days=90)).date(), "so_khach": len(te),
         "ti_le_duong": te["label"].mean()}])
    R.add("chia_du_lieu", "m3", split)
    rep.h("Bài toán và dữ liệu")
    rep.p("Tại mỗi mốc, mỗi khách đã từng mua là 1 dòng: đặc trưng tính từ lịch sử TỚI mốc, nhãn = 1 nếu khách có đơn "
          "trong 90 ngày SAU mốc. Test là mốc muộn hơn 90 ngày → đánh giá khả năng tổng quát ra giai đoạn tương lai.")
    rep.table(split)
    leak = leakage_audit(tr, "label", cat, num)
    R.add("kiem_tra_ro_ri", "m3", leak)
    groups = {g: [c for c in cols if c in cat + num] for g, cols in M3_GROUPS.items()}
    groups = {g: c for g, c in groups.items() if c}
    te = te.assign(_inv_recency=-te["recency"].astype(float), _freq=te["orders_365d"].astype(float))
    base = {"Baseline: mua gần đây (−recency)": "_inv_recency", "Baseline: số đơn 365 ngày": "_freq"}
    segs = [c for c in ("first_channel", "last_region", "last_payment") if c in te]
    te["nhom_so_don"] = pd.cut(te["orders"], [0, 1, 2, 4, 1e9], labels=["1 đơn", "2 đơn", "3–4 đơn", "5+ đơn"])
    res = run_binary_study(R, prof, rep, "m3", tr, va, te, "label", cat, num, groups, segs + ["nhom_so_don"], base,
                           cv="kfold", figdir=out / "figures")
    rep.write()
    return res
