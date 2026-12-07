"""
ml_models.py — 8 bài toán học máy cổ điển trên Gold của lakehouse (M6 = dự báo nhu cầu nằm ở ml_forecast.py).

  M1 rui_ro_don      Dự đoán đơn bị HUỶ / HOÀN ngay lúc đặt          Logistic Regression · Random Forest · Gradient Boosting
  M2 cum_khach       Phân cụm khách theo R, F, M                      K-Means (chọn K bằng Elbow + Silhouette) · DBSCAN
  M3 mua_lai         Dự đoán khách mua lại trong 90 ngày              Logistic Regression · Random Forest · Gradient Boosting
  M4 danh_gia_text   Phân loại đánh giá xấu + lý do chê từ nội dung   TF-IDF + Naive Bayes · Logistic Regression · Linear SVM
  M5 mua_kem         Luật kết hợp "mua A thường mua kèm B" → gợi ý combo  Apriori (cặp, bộ ba): support · confidence · lift
  M7 bat_thuong      Phát hiện ngày bán bất thường (kênh, SKU)        Isolation Forest · robust z-score (median / MAD)
  M8 cum_san_pham    Phân cụm SP theo hình dạng đường bán 12 tháng    K-Means · Agglomerative (Ward)
  M9 quang_cao       Doanh số QC phản ứng thế nào khi tăng chi phí     Hồi quy log-log (độ co giãn) · Random Forest

Mỗi bài toán: chuẩn bị dữ liệu (SQL trên Gold) → chia train / test THEO THỜI GIAN (không xáo trộn, không rò rỉ tương lai)
→ so sánh nhiều mô hình → chọn mô hình tốt nhất → ghi kết quả + chỉ số vào lakehouse.ml.* cho dbt / Power BI.

Bảng dùng chung (mỗi lần chạy 1 bài toán thì xoá và ghi lại các dòng của bài toán đó):
    ml.model_metrics             task × model × metric → value (chỉ số đánh giá trên tập kiểm tra)
    ml.model_curves              task × model × đường cong (ROC, PR, lift, elbow...) → (x, y)
    ml.model_feature_importance  task × model × đặc trưng → mức quan trọng (permutation importance / hệ số)
Bảng riêng từng bài toán: xem hàm write_* trong từng phần (tên bắt đầu bằng m1_ … m9_).

Chạy (trong container Airflow, task ml_models của DAG):
    python /opt/airflow/scripts/ml_models.py --trino http://trino:8080 --tasks all
    python ml_models.py --tasks m1,m4 --dry-run                  # chỉ tính, in kết quả, không ghi
    python ml_models.py --tasks all --save-features DIR           # lưu dữ liệu đã chuẩn bị ra Parquet (đã ẩn danh)
    python ml_models.py --tasks all --source DIR --dry-run       # chạy KHÔNG cần Trino, đọc Parquet (dùng trên Colab)
Tài liệu: docs/ML_MO_HINH.md
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import time
import warnings
from collections import Counter
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd

warnings.filterwarnings("ignore")
SEED = 42
TASKS = {
    "m1": "Dự đoán đơn huỷ / hoàn",
    "m2": "Phân cụm khách hàng (RFM)",
    "m3": "Dự đoán khách mua lại 90 ngày",
    "m4": "Phân loại nội dung đánh giá",
    "m5": "Luật mua kèm (gợi ý combo)",
    "m7": "Phát hiện ngày bán bất thường",
    "m8": "Phân cụm đường bán sản phẩm",
    "m9": "Hiệu quả chi phí quảng cáo",
}


# ===================================================================================================== hạ tầng
class Trino:
    def __init__(self, base: str, user: str = "ml_models"):
        import requests
        self.requests = requests
        self.base = base.rstrip("/")
        self.headers = {"X-Trino-User": user, "X-Trino-Catalog": "lakehouse"}

    def run(self, sql: str):
        r = self.requests.post(f"{self.base}/v1/statement", data=sql.encode("utf-8"), headers=self.headers, timeout=300)
        r.raise_for_status()
        payload, cols, rows = r.json(), None, []
        while True:
            if "error" in payload:
                raise RuntimeError(f"Trino lỗi: {payload['error'].get('message')}\nSQL: {sql[:500]}")
            if payload.get("columns") and cols is None:
                cols = [c["name"] for c in payload["columns"]]
            rows.extend(payload.get("data", []))
            nxt = payload.get("nextUri")
            if not nxt:
                return cols or [], rows
            payload = self.requests.get(nxt, headers=self.headers, timeout=300).json()

    def df(self, sql: str) -> pd.DataFrame:
        cols, rows = self.run(sql)
        return pd.DataFrame(rows, columns=cols)


class Source:
    """Nơi lấy dữ liệu: Trino (mặc định) hoặc thư mục Parquet (--source DIR, dùng trên Colab).
    save_dir: lưu mọi bảng đã đọc ra Parquet (cột định danh khách được băm lại bằng muối riêng → ẩn danh)."""

    ID_COLS = ("customer_key", "ck")

    def __init__(self, trino: Trino | None, parquet_dir: str | None, save_dir: str | None):
        self.trino, self.dir, self.save = trino, parquet_dir, save_dir
        self.salt = os.getenv("ML_ANON_SALT", "tlcn")

    def get(self, name: str, sql: str) -> pd.DataFrame:
        t0 = time.time()
        if self.dir:
            df = pd.read_parquet(Path(self.dir) / f"{name}.parquet")
        else:
            df = self.trino.df(sql)
        print(f"    đọc {name}: {len(df):,} dòng ({time.time() - t0:.1f} giây)")
        if self.save and not self.dir:
            out = df.copy()
            for c in self.ID_COLS:
                if c in out.columns:
                    out[c] = out[c].map(lambda v: None if v is None else
                                        hashlib.sha256((self.salt + str(v)).encode()).hexdigest()[:16])
            Path(self.save).mkdir(parents=True, exist_ok=True)
            out.to_parquet(Path(self.save) / f"{name}.parquet", index=False)
        return df


class Raw(str):
    """Biểu thức SQL đưa nguyên văn."""


def lit(v) -> str:
    if isinstance(v, Raw):
        return str(v)
    if v is None or (isinstance(v, float) and (math.isnan(v) or math.isinf(v))):
        return "NULL"
    if isinstance(v, (bool, np.bool_)):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, np.integer)):
        return str(int(v))
    if isinstance(v, (float, np.floating)):
        f = float(v)
        return "NULL" if math.isnan(f) or math.isinf(f) else repr(round(f, 6))
    if isinstance(v, pd.Timestamp):
        return "NULL" if pd.isna(v) else f"DATE '{v.date().isoformat()}'"
    return "'" + str(v).replace("'", "''") + "'"


SQLTYPE = {"s": "VARCHAR", "i": "BIGINT", "d": "DOUBLE", "b": "BOOLEAN", "date": "DATE"}


class Sink:
    """Ghi kết quả vào lakehouse.ml (hoặc chỉ in ra nếu dry-run)."""

    def __init__(self, trino: Trino | None, run_id: str, dry: bool, out_dir: str | None = None):
        self.trino, self.run_id, self.dry, self.out_dir = trino, run_id, dry, out_dir
        self.created = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if not dry:
            self.trino.run("CREATE SCHEMA IF NOT EXISTS lakehouse.ml")
            for t, cols in SHARED.items():
                ddl = ", ".join(f"{c} {SQLTYPE[k]}" for c, k in cols)
                self.trino.run(f"CREATE TABLE IF NOT EXISTS lakehouse.ml.{t} (run_id VARCHAR, created_at VARCHAR, {ddl})")

    def _insert(self, table: str, cols: list[str], rows: list[tuple], batch: int = 800):
        for i in range(0, len(rows), batch):
            values = ", ".join("(" + ", ".join(lit(v) for v in r) + ")" for r in rows[i:i + batch])
            self.trino.run(f"INSERT INTO lakehouse.ml.{table} ({', '.join(cols)}) VALUES {values}")

    def table(self, name: str, df: pd.DataFrame, spec: list[tuple[str, str]]):
        """Thay toàn bộ bảng riêng của 1 bài toán."""
        cols = [c for c, _ in spec]
        df = df[cols].copy()
        for c, k in spec:                                   # ép đúng kiểu cột của bảng đích (vd comment_id số → chữ)
            if k == "date":
                df[c] = pd.to_datetime(df[c])
            elif k == "s":
                df[c] = df[c].map(lambda v: None if v is None or (isinstance(v, float) and math.isnan(v)) else
                                  (str(int(v)) if isinstance(v, (float, np.floating)) and float(v).is_integer() else str(v)))
            elif k == "d":
                df[c] = pd.to_numeric(df[c], errors="coerce").astype(float)
            elif k == "i":
                df[c] = pd.to_numeric(df[c], errors="coerce").round().astype("Int64").astype(object).where(df[c].notna(), None)
        if self.out_dir:
            Path(self.out_dir).mkdir(parents=True, exist_ok=True)
            df.to_csv(Path(self.out_dir) / f"{name}.csv", index=False)
        if self.dry:
            print(f"    [dry-run] {name}: {len(df):,} dòng")
            return
        ddl = ", ".join(f"{c} {SQLTYPE[k]}" for c, k in spec)
        self.trino.run(f"DROP TABLE IF EXISTS lakehouse.ml.{name}")
        self.trino.run(f"CREATE TABLE lakehouse.ml.{name} (run_id VARCHAR, {ddl})")
        rows = [(self.run_id, *r) for r in df.itertuples(index=False, name=None)]
        self._insert(name, ["run_id"] + cols, rows)
        print(f"    ghi ml.{name}: {len(rows):,} dòng")

    def shared(self, task: str, name: str, df: pd.DataFrame):
        """Ghi vào bảng dùng chung (model_metrics / model_curves / model_feature_importance): xoá dòng cũ của task."""
        cols = [c for c, _ in SHARED[name]]
        df = df.assign(task=task)[cols]
        if self.out_dir:
            Path(self.out_dir).mkdir(parents=True, exist_ok=True)
            df.to_csv(Path(self.out_dir) / f"{task}_{name}.csv", index=False)
        if self.dry:
            return
        self.trino.run(f"DELETE FROM lakehouse.ml.{name} WHERE task = {lit(task)}")
        rows = [(self.run_id, self.created, *r) for r in df.itertuples(index=False, name=None)]
        self._insert(name, ["run_id", "created_at"] + cols, rows)


SHARED = {
    "model_metrics": [("task", "s"), ("task_name", "s"), ("model", "s"), ("model_name", "s"), ("metric", "s"),
                      ("value", "d"), ("is_best_model", "b"), ("is_primary_metric", "b"), ("higher_is_better", "b"),
                      ("n_train", "i"), ("n_test", "i"), ("note", "s")],
    "model_curves": [("task", "s"), ("model", "s"), ("curve", "s"), ("x", "d"), ("y", "d")],
    "model_feature_importance": [("task", "s"), ("model", "s"), ("feature", "s"), ("importance", "d")],
}


class Report:
    """Gom chỉ số / đường cong / tầm quan trọng của 1 bài toán rồi ghi một lần."""

    def __init__(self, task: str):
        self.task, self.metrics, self.curves, self.fi = task, [], [], []

    def metric(self, model, model_name, metric, value, primary=False, higher=True, n_train=None, n_test=None, note=""):
        self.metrics.append(dict(task_name=TASKS[self.task], model=model, model_name=model_name, metric=metric,
                                 value=None if value is None else float(value), is_best_model=False,
                                 is_primary_metric=primary, higher_is_better=higher, n_train=n_train, n_test=n_test,
                                 note=note))

    def best(self, model):
        for m in self.metrics:
            if m["model"] == model:
                m["is_best_model"] = True

    def curve(self, model, curve, xs, ys):
        self.curves += [dict(model=model, curve=curve, x=float(x), y=float(y)) for x, y in zip(xs, ys)]

    def importance(self, model, names, values, top=25):
        pairs = sorted(zip(names, values), key=lambda p: -abs(p[1]))[:top]
        self.fi += [dict(model=model, feature=str(n), importance=float(v)) for n, v in pairs]

    def flush(self, sink: Sink):
        sink.shared(self.task, "model_metrics", pd.DataFrame(self.metrics))
        if self.curves:
            sink.shared(self.task, "model_curves", pd.DataFrame(self.curves))
        if self.fi:
            sink.shared(self.task, "model_feature_importance", pd.DataFrame(self.fi))
        prim = [m for m in self.metrics if m["is_primary_metric"]]
        for m in prim:
            star = "  ← tốt nhất" if m["is_best_model"] else ""
            print(f"    {m['model_name']:34s} {m['metric']:22s} {m['value']:.4f}{star}")


# ===================================================================================================== tiện ích ML
def clf_eval(rep: Report, key: str, name: str, y, p, n_train, primary="pr_auc", top=0.10, curves=True):
    """Chỉ số phân loại nhị phân trên tập kiểm tra. p = xác suất / điểm của lớp 1."""
    from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score, roc_curve, precision_recall_curve
    y = np.asarray(y).astype(int)
    p = np.asarray(p, dtype=float)
    n = len(y)
    base = y.mean()
    k = max(1, int(round(n * top)))
    order = np.argsort(-p)
    prec_k = y[order[:k]].mean()
    rec_k = y[order[:k]].sum() / max(y.sum(), 1)
    vals = {"roc_auc": roc_auc_score(y, p), "pr_auc": average_precision_score(y, p),
            "precision_top10": prec_k, "recall_top10": rec_k, "lift_top10": prec_k / base if base else None,
            "base_rate": base}
    if p.min() >= 0 and p.max() <= 1:
        vals["brier"] = brier_score_loss(y, p)
    for m, v in vals.items():
        rep.metric(key, name, m, v, primary=(m == primary), higher=(m not in ("brier",)), n_train=n_train, n_test=n)
    if curves:
        # nội suy về lưới x cố định 0; 0,02; …; 1 → mọi mô hình cùng trục x, vẽ chồng được trong Power BI
        grid = np.round(np.linspace(0, 1, 51), 2)
        fpr, tpr, _ = roc_curve(y, p)
        rep.curve(key, "roc", grid, np.interp(grid, fpr, tpr))
        pr, rc, _ = precision_recall_curve(y, p)
        o = np.argsort(rc)
        rep.curve(key, "pr", grid, np.interp(grid, rc[o], pr[o]))
        # lift theo thập phân vị điểm (decile 1 = 10% điểm cao nhất)
        dec = np.array_split(order, 10)
        rep.curve(key, "decile_rate", range(1, 11), [y[d].mean() for d in dec])
    return vals


def calibrator(p_test, y_test):
    """Hiệu chỉnh xác suất (isotonic) trên tập kiểm tra. Mô hình học với class_weight='balanced' cho điểm XẾP HẠNG tốt
    nhưng xác suất bị thổi phồng (vd 40% trong khi tỉ lệ thật 3%). Tập kiểm tra là giai đoạn đã qua, đánh giá đã xong
    → dùng nó để quy đổi điểm ra xác suất thật khi chấm điểm hiện tại là hợp lệ."""
    from sklearn.isotonic import IsotonicRegression
    iso = IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1).fit(np.asarray(p_test, float), np.asarray(y_test, int))
    return lambda p: iso.predict(np.asarray(p, float))


def pick_best(results: dict, metric: str) -> str:
    return max(results, key=lambda m: results[m][metric] if results[m][metric] is not None else -1)


def make_tabular(cat_cols, num_cols):
    """Tiền xử lý dùng chung cho mô hình tuyến tính: one-hot cột phân loại, chuẩn hoá cột số (log1p trước)."""
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler
    num = make_pipeline(SimpleImputer(strategy="median"),
                        FunctionTransformer(lambda a: np.sign(a) * np.log1p(np.abs(a)), feature_names_out="one-to-one"),
                        StandardScaler())
    cat = make_pipeline(SimpleImputer(strategy="most_frequent"), OneHotEncoder(handle_unknown="ignore", min_frequency=30))
    return ColumnTransformer([("num", num, num_cols), ("cat", cat, cat_cols)])


def tree_matrix(df, cat_cols, num_cols, cats=None):
    """Ma trận số cho mô hình cây: cột phân loại → mã số (giữ cùng bảng mã giữa train / test)."""
    X = df[num_cols].astype(float).copy()
    cats = cats or {}
    for c in cat_cols:
        if c not in cats:
            cats[c] = {v: i for i, v in enumerate(sorted(df[c].fillna("NA").astype(str).unique()))}
        X[c] = df[c].fillna("NA").astype(str).map(cats[c]).fillna(-1).astype(float)
    return X, cats


BEST_PARAMS_FILE = Path(__file__).with_name("ml_best_params.json")


def best_params(task: str) -> dict:
    """Tham số đã tinh chỉnh bởi gói nghiên cứu (ml/research → scripts/ml_best_params.json). Không có file → {}."""
    try:
        return json.loads(BEST_PARAMS_FILE.read_text("utf-8")).get(task, {})
    except (OSError, ValueError):
        return {}


def three_classifiers(cat_cols, num_cols, task: str | None = None):
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    bp = best_params(task) if task else {}
    if bp:
        print(f"    dùng tham số đã tinh chỉnh từ {BEST_PARAMS_FILE.name}")
        lp, rp, gp = bp.get("logreg", {}), bp.get("rf", {}), bp.get("gbm", {})
        none = lambda v: None if v == "none" else v
        mf = rp.get("max_features", "sqrt")
        mf = mf if mf in ("sqrt", "log2") else float(mf)
        # cùng cách dựng mô hình với ml/research/rs_tabular.py (build)
        return {
            "logreg": ("Logistic Regression", "linear",
                       make_pipeline(make_tabular(cat_cols, num_cols),
                                     LogisticRegression(C=lp.get("C", 1.0), class_weight=none(lp.get("class_weight", "balanced")),
                                                        max_iter=3000))),
            "rf": ("Random Forest", "tree",
                   RandomForestClassifier(n_estimators=rp.get("n_estimators", 200), max_depth=rp.get("max_depth") or None,
                                          min_samples_leaf=rp.get("min_samples_leaf", 20), max_features=mf,
                                          class_weight=none(rp.get("class_weight", "balanced_subsample")),
                                          max_samples=0.6, n_jobs=-1, random_state=SEED)),
            "gbm": ("Gradient Boosting (HistGB)", "tree",
                    HistGradientBoostingClassifier(learning_rate=gp.get("learning_rate", 0.06),
                                                   max_iter=gp.get("max_iter", 300),
                                                   max_leaf_nodes=gp.get("max_leaf_nodes", 31),
                                                   min_samples_leaf=gp.get("min_samples_leaf", 50),
                                                   l2_regularization=gp.get("l2_regularization", 1.0),
                                                   max_features=gp.get("max_features", 1.0), random_state=SEED)),
        }
    return {
        "logreg": ("Logistic Regression", "linear",
                   make_pipeline(make_tabular(cat_cols, num_cols),
                                 LogisticRegression(max_iter=2000, class_weight="balanced", C=1.0))),
        "rf": ("Random Forest", "tree",
               RandomForestClassifier(n_estimators=200, min_samples_leaf=20, max_features="sqrt",
                                      class_weight="balanced_subsample", n_jobs=-1, random_state=SEED)),
        "gbm": ("Gradient Boosting (HistGB)", "tree",
                HistGradientBoostingClassifier(learning_rate=0.06, max_iter=300, max_leaf_nodes=31,
                                               min_samples_leaf=50, l2_regularization=1.0, random_state=SEED)),
    }


def fit_compare(rep, tr, te, ycol, cat_cols, num_cols, primary="pr_auc", task=None):
    """Huấn luyện 3 bộ phân loại, đánh giá trên te. Trả (tên tốt nhất, {tên: (mô hình, kiểu, ma trận te, xác suất)})."""
    from sklearn.inspection import permutation_importance
    models = three_classifiers(cat_cols, num_cols, task)
    Xtr_t, cats = tree_matrix(tr, cat_cols, num_cols)
    Xte_t, _ = tree_matrix(te, cat_cols, num_cols, cats)
    out, res = {}, {}
    for key, (name, kind, m) in models.items():
        t0 = time.time()
        if kind == "linear":
            m.fit(tr[cat_cols + num_cols], tr[ycol])
            p = m.predict_proba(te[cat_cols + num_cols])[:, 1]
            Xte = te[cat_cols + num_cols]
        else:
            Xtr = Xtr_t.fillna(-999) if key == "rf" else Xtr_t
            m.fit(Xtr, tr[ycol])
            Xte = Xte_t.fillna(-999) if key == "rf" else Xte_t
            p = m.predict_proba(Xte)[:, 1]
        res[key] = clf_eval(rep, key, name, te[ycol], p, len(tr))
        rep.metric(key, name, "fit_seconds", time.time() - t0, higher=False, n_train=len(tr), n_test=len(te))
        out[key] = (m, kind, Xte, p)
    best = pick_best(res, primary)
    rep.best(best)
    m, kind, Xte, _ = out[best]
    n = min(8000, len(te))
    sub = te.sample(n, random_state=SEED) if n < len(te) else te
    Xs = sub[cat_cols + num_cols] if kind == "linear" else Xte.loc[sub.index]
    pi = permutation_importance(m, Xs, sub[ycol], scoring="average_precision", n_repeats=3, random_state=SEED, n_jobs=-1)
    rep.importance(best, list(Xs.columns), pi.importances_mean)
    return best, out, cats


# ===================================================================================================== M1 đơn huỷ / hoàn
# KHÔNG dùng hãng vận chuyển: với đơn sàn, hãng chỉ được gán khi đơn sẵn sàng giao ("Tự Vận Chuyển" là giá trị chờ);
# đơn huỷ trước khi giao giữ giá trị chờ → biến này lộ kết quả (đã kiểm: Shopee "Tự Vận Chuyển" huỷ/hoàn 21% vs SPX 6%).
M1_CAT = ["channel_code", "shop_code", "main_category", "payment_method", "ship_region", "ship_province"]
M1_NUM = ["revenue", "item_qty", "line_count", "gift_line_count", "is_wholesale", "hour", "dow", "dom", "is_double_day",
          "n_products", "has_combo", "has_gift", "prev_orders", "prev_failed", "prev_fail_rate", "days_since_prev",
          "unit_value", "is_new_customer",
          # giai đoạn 10
          "is_metro_ship", "same_province_depot", "same_region_depot", "allow_check_goods", "discount_pct",
          "cod_share", "ship_fee", "customer_ship_fee", "product_prior_fail_rate", "product_prior_orders"]


def prior_rate(df: pd.DataFrame, key: str, date_col: str = "created_date", label: str = "label", lag_days: int = 21,
               prefix: str = "product"):
    """Tỉ lệ huỷ / hoàn LỊCH SỬ của `key` (vd sản phẩm chính) tính tới (ngày đặt − lag_days) — chỉ dùng đơn đã có kết quả
    trước thời điểm đó → không rò rỉ nhãn (leakage-safe). Làm mượt Bayes với tỉ lệ chung (m = 20 đơn)."""
    done = df[df[label].notna()]
    daily = (done.groupby([key, date_col])[label].agg(["sum", "count"]).reset_index()
             .sort_values([key, date_col]))
    daily[["cum_fail", "cum_n"]] = daily.groupby(key)[["sum", "count"]].cumsum()
    daily = daily.rename(columns={date_col: "_d"})[[key, "_d", "cum_fail", "cum_n"]]
    q = df[[key, date_col]].copy()
    q["_d"] = q[date_col] - pd.Timedelta(days=lag_days)
    q["_i"] = np.arange(len(q))
    m = pd.merge_asof(q.sort_values("_d"), daily.sort_values("_d"), on="_d", by=key, direction="backward")
    m = m.sort_values("_i")
    g = float(done[label].mean()) if len(done) else 0.0
    n = m["cum_n"].fillna(0).to_numpy()
    f = m["cum_fail"].fillna(0).to_numpy()
    df[f"{prefix}_prior_fail_rate"] = (f + 20 * g) / (n + 20)
    df[f"{prefix}_prior_orders"] = n
    return df


def m1_features(df: pd.DataFrame) -> pd.DataFrame:
    """Đặc trưng suy ra cho M1 (dùng chung cho pipeline và gói nghiên cứu ml/research)."""
    df["created_date"] = pd.to_datetime(df["created_date"])
    df["prev_fail_rate"] = df["prev_failed"] / df["prev_orders"].replace(0, np.nan)
    df["unit_value"] = df["revenue"] / df["item_qty"].replace(0, np.nan)
    df["is_new_customer"] = (df["prev_orders"] == 0).astype(int)
    return add_m1_extra(df)


def add_m1_extra(df: pd.DataFrame) -> pd.DataFrame:
    df["discount_pct"] = df["order_discount"] / (df["revenue"] + df["order_discount"]).replace(0, np.nan)
    df["cod_share"] = (df["cod_amount"] / df["revenue"].replace(0, np.nan)).clip(0, 2)
    df["main_product"] = df["main_product"].fillna(-1)
    return prior_rate(df, "main_product")


def m1(src: Source, sink: Sink, G: str):
    rep = Report("m1")
    df = src.get("m1_orders", f"""
        with lines as (
            select l.order_id,
                   max_by(coalesce(p.category_name, 'Khác'), l.revenue_amount)  as main_category,
                   max_by(l.product_id, l.revenue_amount)                        as main_product,
                   count(distinct l.product_id)                                  as n_products,
                   max(case when l.is_from_combo then 1 else 0 end)              as has_combo,
                   max(case when l.is_gift then 1 else 0 end)                    as has_gift
            from {G}.fct_order_lines l
            left join {G}.dim_product_current p on p.product_id = l.product_id
            group by l.order_id
        ),
        o as (
            select o.*, coalesce(o.customer_key, 'o' || cast(o.order_id as varchar)) as ck,
                   case when o.status_group in ('huy', 'hoan') then 1 else 0 end   as failed
            from {G}.fct_orders o
            where not o.is_deleted
        )
        select o.order_id, cast(o.created_date as varchar) as created_date, o.channel_code, o.shop_code, o.status_group,
               case when o.status_group in ('huy', 'hoan') then 1 when o.status_group = 'thanh_cong' then 0 end as label,
               cast(o.revenue_amount as double) as revenue, o.item_qty, o.line_count, o.gift_line_count,
               case when o.is_wholesale then 1 else 0 end as is_wholesale,
               hour(o.created_at) as hour, day_of_week(o.created_date) as dow, day(o.created_date) as dom,
               case when d.is_double_day then 1 else 0 end as is_double_day,
               l.main_category, l.main_product, l.n_products, l.has_combo, l.has_gift,
               -- giai đoạn 10: thanh toán / giao hàng (Silver → fct_orders)
               o.payment_method, o.ship_region, coalesce(o.ship_province, 'Không rõ') as ship_province,
               coalesce(o.carrier_name_initial, 'Không rõ') as carrier_name,   -- hãng LÚC ĐẶT (bản mới nhất rò rỉ kết quả)
               case when o.is_metro_ship then 1 else 0 end as is_metro_ship,
               case when o.is_same_province_as_depot then 1 else 0 end as same_province_depot,
               case when o.is_same_region_as_depot then 1 else 0 end as same_region_depot,
               case when o.allow_check_goods then 1 else 0 end as allow_check_goods,
               cast(o.order_discount_amount as double) as order_discount, cast(o.cod_amount as double) as cod_amount,
               cast(o.ship_fee as double) as ship_fee, cast(o.customer_ship_fee as double) as customer_ship_fee,
               count(*) over w as prev_orders,
               coalesce(sum(o.failed) over w, 0) as prev_failed,
               date_diff('day', lag(o.created_date) over (partition by o.ck order by o.created_at, o.order_id),
                         o.created_date) as days_since_prev
        from o
        left join lines l on l.order_id = o.order_id
        left join {G}.dim_date d on d.date_day = o.created_date
        window w as (partition by o.ck order by o.created_at, o.order_id rows between unbounded preceding and 1 preceding)
    """)
    df = m1_features(df)
    cat, num = M1_CAT, M1_NUM
    task_key = "m1"
    as_of = df["created_date"].max()
    done = df[df["label"].notna() & (df["created_date"] <= as_of - pd.Timedelta(days=21))].copy()
    done["label"] = done["label"].astype(int)
    split = done["created_date"].max() - pd.Timedelta(days=120)
    tr, te = done[done["created_date"] <= split], done[done["created_date"] > split]
    print(f"    học {len(tr):,} đơn (tới {split.date()}), kiểm tra {len(te):,} đơn; tỉ lệ huỷ/hoàn test {te['label'].mean():.3f}")
    best, out, cats = fit_compare(rep, tr, te, "label", cat, num, task=task_key)
    model, kind, _, p_te = out[best]
    cal = calibrator(p_te, te["label"])

    # bảng thập phân vị rủi ro trên tập kiểm tra
    te = te.assign(score=p_te)
    te["risk_decile"] = 10 - pd.qcut(te["score"].rank(method="first"), 10, labels=False)
    bands = (te.groupby("risk_decile").agg(orders=("label", "size"), failed=("label", "sum"), avg_score=("score", "mean"),
                                           revenue=("revenue", "sum")).reset_index())
    bands["failed_rate"] = bands["failed"] / bands["orders"]
    bands["by_channel"] = "all"
    sink.table("m1_risk_deciles", bands, [("risk_decile", "i"), ("orders", "i"), ("failed", "i"), ("failed_rate", "d"),
                                          ("avg_score", "d"), ("revenue", "d"), ("by_channel", "s")])
    # chấm điểm đơn đang xử lý / đang giao (chưa có kết quả) bằng mô hình tốt nhất
    opn = df[df["status_group"].isin(["dang_xu_ly", "dang_giao"])].copy()
    if len(opn):
        if kind == "linear":
            opn["risk_score"] = model.predict_proba(opn[cat + num])[:, 1]
        else:
            X, _ = tree_matrix(opn, cat, num, cats)
            opn["risk_score"] = model.predict_proba(X.fillna(-999) if best == "rf" else X)[:, 1]
        cuts = np.quantile(te["score"], [0.5, 0.8, 0.9])                # ngưỡng theo điểm gốc (trước hiệu chỉnh)
        opn["risk_raw"] = opn["risk_score"]
        opn["risk_score"] = cal(opn["risk_raw"])                          # xác suất huỷ / hoàn đã hiệu chỉnh
        opn["risk_level"] = np.select([opn["risk_raw"] >= cuts[2], opn["risk_raw"] >= cuts[1],
                                       opn["risk_raw"] >= cuts[0]], ["1. Rất cao", "2. Cao", "3. Trung bình"], "4. Thấp")
        sink.table("m1_open_orders", opn, [("order_id", "i"), ("created_date", "date"), ("channel_code", "s"),
                                           ("shop_code", "s"), ("status_group", "s"), ("revenue", "d"),
                                           ("risk_score", "d"), ("risk_level", "s")])
    rep.flush(sink)


# ===================================================================================================== M2 cụm khách
def m2(src: Source, sink: Sink, G: str):
    from sklearn.cluster import DBSCAN, KMeans
    from sklearn.metrics import silhouette_score
    from sklearn.neighbors import NearestNeighbors
    from sklearn.preprocessing import StandardScaler
    rep = Report("m2")
    df = src.get("m2_rfm", f"""select customer_key, recency_days, orders, cast(revenue as double) as revenue,
                                      first_channel_code, segment
                               from {G}.mart_customer_rfm""")
    X = np.column_stack([np.log1p(df["recency_days"]), np.log1p(df["orders"]), np.log1p(df["revenue"].clip(lower=0))])
    Xs = StandardScaler().fit_transform(X)
    rng = np.random.RandomState(SEED)
    samp = rng.choice(len(Xs), min(15000, len(Xs)), replace=False)
    ks, inertia, sil = list(range(2, 9)), [], []
    fits = {}
    for k in ks:
        km = KMeans(n_clusters=k, n_init=5, random_state=SEED).fit(Xs)
        fits[k] = km
        inertia.append(km.inertia_)
        sil.append(silhouette_score(Xs[samp], km.labels_[samp]))
        print(f"    K={k}: inertia {km.inertia_:,.0f}  silhouette {sil[-1]:.3f}")
    rep.curve("kmeans", "elbow_inertia", ks, inertia)
    rep.curve("kmeans", "silhouette", ks, sil)
    # chọn K trong 3..6 (dễ diễn giải cho kinh doanh) theo silhouette cao nhất
    cand = [k for k in ks if 3 <= k <= 6]
    k_best = max(cand, key=lambda k: sil[ks.index(k)])
    km = fits[k_best]
    lab = km.labels_
    rep.metric("kmeans", f"K-Means (K={k_best})", "silhouette", sil[ks.index(k_best)], primary=True, n_train=len(Xs))
    rep.metric("kmeans", f"K-Means (K={k_best})", "k", k_best, n_train=len(Xs))
    rep.metric("kmeans", f"K-Means (K={k_best})", "inertia", km.inertia_, higher=False, n_train=len(Xs))
    # DBSCAN trên mẫu (O(n²) bộ nhớ): eps = phân vị 90% khoảng cách tới láng giềng thứ 10
    nn = NearestNeighbors(n_neighbors=10).fit(Xs[samp])
    eps = float(np.quantile(nn.kneighbors(Xs[samp])[0][:, -1], 0.90))
    db = DBSCAN(eps=eps, min_samples=10).fit(Xs[samp])
    core = db.labels_ >= 0
    n_db = len(set(db.labels_[core]))
    sil_db = silhouette_score(Xs[samp][core], db.labels_[core]) if n_db >= 2 else None
    rep.metric("dbscan", "DBSCAN (mẫu 15.000)", "silhouette", sil_db, primary=True, n_train=len(samp),
               note=f"eps={eps:.3f}, min_samples=10")
    rep.metric("dbscan", "DBSCAN (mẫu 15.000)", "so_cum", n_db, n_train=len(samp))
    rep.metric("dbscan", "DBSCAN (mẫu 15.000)", "ti_le_nhieu", 1 - core.mean(), higher=False, n_train=len(samp))
    rep.best("kmeans")
    print(f"    chọn K={k_best}; DBSCAN: {n_db} cụm, {100 * (1 - core.mean()):.1f}% điểm nhiễu")

    df["cluster"] = lab
    prof = df.groupby("cluster").agg(customers=("orders", "size"), avg_recency=("recency_days", "mean"),
                                     avg_orders=("orders", "mean"), avg_revenue=("revenue", "mean"),
                                     revenue=("revenue", "sum")).reset_index()
    prof["share_customers"] = prof["customers"] / prof["customers"].sum()
    prof["share_revenue"] = prof["revenue"] / prof["revenue"].sum()
    # đặt tên cụm theo vị trí tâm cụm: mua gần đây? mua nhiều lần? chi nhiều?
    m_med = df["revenue"].median()                                     # ngưỡng tuyệt đối, dễ giải thích
    names = {}
    for _, r in prof.iterrows():
        recent = r["avg_recency"] <= 180
        loyal = r["avg_orders"] >= 1.8
        rich = r["avg_revenue"] >= m_med
        if loyal and recent:
            n = "Trung thành, mua gần đây"
        elif loyal:
            n = "Từng mua nhiều, lâu chưa quay lại"
        elif recent and rich:
            n = "Mới, giá trị đơn cao"
        elif recent:
            n = "Mới, giá trị đơn thấp"
        elif rich:
            n = "Ngủ đông, giá trị cao"
        else:
            n = "Ngủ đông, giá trị thấp"
        names[r["cluster"]] = n
    # tránh trùng tên
    seen = Counter()
    for c in sorted(names, key=lambda c: -prof.set_index("cluster").at[c, "avg_revenue"]):
        seen[names[c]] += 1
        if seen[names[c]] > 1:
            names[c] = f"{names[c]} ({seen[names[c]]})"
    order = prof.sort_values("avg_revenue", ascending=False)["cluster"].tolist()
    label_of = {c: f"C{i + 1}. {names[c]}" for i, c in enumerate(order)}
    prof["cluster_name"] = prof["cluster"].map(label_of)
    df["cluster_name"] = df["cluster"].map(label_of)
    sink.table("m2_cluster_profile", prof, [("cluster", "i"), ("cluster_name", "s"), ("customers", "i"),
                                            ("share_customers", "d"), ("avg_recency", "d"), ("avg_orders", "d"),
                                            ("avg_revenue", "d"), ("revenue", "d"), ("share_revenue", "d")])
    ct = (df.groupby(["cluster_name", "segment", "first_channel_code"])
          .agg(customers=("orders", "size"), revenue=("revenue", "sum")).reset_index())
    sink.table("m2_cluster_vs_rfm", ct, [("cluster_name", "s"), ("segment", "s"), ("first_channel_code", "s"),
                                         ("customers", "i"), ("revenue", "d")])
    # độ khớp giữa cụm K-Means và phân khúc RFM theo luật (Adjusted Rand Index)
    from sklearn.metrics import adjusted_rand_score
    rep.metric("kmeans", f"K-Means (K={k_best})", "ari_vs_rfm_rule", adjusted_rand_score(df["segment"], df["cluster"]),
               n_train=len(df), note="ARI so với 8 phân khúc RFM theo luật")
    rep.flush(sink)


# ===================================================================================================== M3 mua lại
def _m3_snapshot(src: Source, G: str, cutoff: pd.Timestamp, name: str) -> pd.DataFrame:
    c = f"date '{cutoff.date().isoformat()}'"
    df = src.get(name, f"""
        with o as (
            select customer_key as ck, created_date, channel_code, cast(revenue_amount as double) as rev,
                   in_placed_revenue as p, status_group, payment_method, ship_region, is_metro_ship,
                   cast(order_discount_amount as double)
                     / nullif(cast(revenue_amount + order_discount_amount as double), 0) as disc_pct
            from {G}.fct_orders
            where not is_deleted and customer_key is not null
        ),
        h as (
            select ck,
                   count_if(p)                                                        as orders,
                   sum(case when p then rev end)                                      as revenue,
                   max(case when p then created_date end)                             as last_date,
                   min(case when p then created_date end)                             as first_date,
                   count_if(p and created_date > {c} - interval '90' day)             as orders_90d,
                   count_if(p and created_date > {c} - interval '365' day)            as orders_365d,
                   count_if(status_group = 'huy')                                     as cancels,
                   count_if(status_group = 'hoan')                                    as returns,
                   count(distinct channel_code)                                       as channels,
                   min_by(channel_code, created_date)                                 as first_channel,
                   max_by(case when p then rev end, case when p then created_date end) as last_value,
                   -- giai đoạn 10: thanh toán / vùng giao
                   avg(case when p and payment_method <> 'cod' then 1.0 when p then 0.0 end)   as prepaid_share,
                   avg(case when p and is_metro_ship then 1.0 when p then 0.0 end)              as metro_share,
                   avg(case when p then disc_pct end)                                           as avg_discount_pct,
                   max_by(ship_region, created_date)                                            as last_region,
                   max_by(payment_method, created_date)                                         as last_payment
            from o
            where created_date <= {c}
            group by ck
            having count_if(p) > 0
        ),
        y as (
            select distinct ck from o
            where p and created_date > {c} and created_date <= {c} + interval '90' day
        )
        select h.ck, date_diff('day', h.last_date, {c}) as recency, date_diff('day', h.first_date, {c}) as tenure,
               h.orders, h.revenue, h.orders_90d, h.orders_365d, h.cancels, h.returns, h.channels, h.first_channel,
               h.last_value, h.prepaid_share, h.metro_share, h.avg_discount_pct, h.last_region, h.last_payment,
               case when y.ck is not null then 1 else 0 end as label
        from h left join y on y.ck = h.ck
    """)
    return m3_features(df)


def m3_features(df: pd.DataFrame) -> pd.DataFrame:
    """Đặc trưng suy ra (dùng chung cho pipeline và gói nghiên cứu ml/research)."""
    df["avg_value"] = df["revenue"] / df["orders"]
    df["avg_gap"] = np.where(df["orders"] > 1, df["tenure"] / (df["orders"] - 1).clip(lower=1), np.nan)
    df["overdue_ratio"] = df["recency"] / df["avg_gap"].where(df["avg_gap"] > 0)
    return df.replace([np.inf, -np.inf], np.nan)


M3_CAT = ["first_channel", "last_region", "last_payment"]
M3_NUM = ["recency", "tenure", "orders", "revenue", "orders_90d", "orders_365d", "cancels", "returns", "channels",
          "last_value", "avg_value", "avg_gap", "overdue_ratio", "prepaid_share", "metro_share", "avg_discount_pct"]


def m3(src: Source, sink: Sink, G: str):
    rep = Report("m3")
    as_of = pd.Timestamp(src.get("m3_asof", f"select cast(max(created_date) as varchar) as d from {G}.fct_orders")["d"][0])
    c_train, c_test = as_of - pd.Timedelta(days=180), as_of - pd.Timedelta(days=90)
    tr = _m3_snapshot(src, G, c_train, "m3_snap_train")
    te = _m3_snapshot(src, G, c_test, "m3_snap_test")
    now = _m3_snapshot(src, G, as_of, "m3_snap_now")
    print(f"    mốc học {c_train.date()} ({len(tr):,} khách, {tr['label'].mean():.3f} quay lại) · "
          f"mốc kiểm tra {c_test.date()} ({len(te):,} khách, {te['label'].mean():.3f} quay lại)")
    cat, num = M3_CAT, M3_NUM
    task_key = "m3"
    best, out, cats = fit_compare(rep, tr, te, "label", cat, num, task=task_key)
    model, kind, _, p_te = out[best]
    cal = calibrator(p_te, te["label"])
    # chấm điểm hiện tại: khả năng mua lại trong 90 ngày tới
    if kind == "linear":
        now["score"] = model.predict_proba(now[cat + num])[:, 1]
    else:
        X, _ = tree_matrix(now, cat, num, cats)
        now["score"] = model.predict_proba(X.fillna(-999) if best == "rf" else X)[:, 1]
    now["score"] = cal(now["score"])                                   # xác suất mua lại thật (đã hiệu chỉnh)
    now["score_decile"] = 10 - pd.qcut(now["score"].rank(method="first"), 10, labels=False)
    seg = src.get("m3_segments", f"select customer_key as ck, customer_no, segment from {G}.mart_customer_rfm")
    now = now.merge(seg, on="ck", how="left")
    summ = (now.groupby(["segment", "first_channel", "score_decile"])
            .agg(customers=("score", "size"), avg_score=("score", "mean"), expected_buyers=("score", "sum"),
                 revenue=("revenue", "sum")).reset_index())
    sink.table("m3_score_summary", summ, [("segment", "s"), ("first_channel", "s"), ("score_decile", "i"),
                                          ("customers", "i"), ("avg_score", "d"), ("expected_buyers", "d"),
                                          ("revenue", "d")])
    top = now.sort_values("score", ascending=False).head(1000)
    sink.table("m3_top_customers", top, [("customer_no", "i"), ("segment", "s"), ("first_channel", "s"),
                                         ("score", "d"), ("recency", "i"), ("orders", "i"), ("revenue", "d")])
    rep.flush(sink)


# ===================================================================================================== M4 nội dung đánh giá
REASONS = {"reason_hang_loi": "Hàng lỗi", "reason_chat_luong": "Chất lượng kém",
           "reason_khong_nhu_mo_ta": "Không như mô tả", "reason_giao_cham": "Giao chậm"}


TEMPLATE_LINE = re.compile(r"(?m)^[^:\n]{2,30}:[^\n]*$")


def _clean(t: str) -> str:
    # bỏ các dòng "mẫu" Shopee cho khách chọn sẵn (vd "Chất liệu:kém", "Đúng với mô tả:không") — chúng gần như
    # nói thẳng số sao, giữ lại làm bài toán quá dễ (F1 ≈ 0,99). Chỉ học trên phần khách TỰ VIẾT.
    t = TEMPLATE_LINE.sub(" ", t or "")
    t = re.sub(r"\[Cập nhật\]", " ", t)
    t = t.lower()
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"[^\w\s]", " ", t)
    t = re.sub(r"\d+", " 0 ", t)
    return re.sub(r"\s+", " ", t).strip()


def m4(src: Source, sink: Sink, G: str):
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import f1_score, precision_score, recall_score, roc_auc_score
    from sklearn.naive_bayes import ComplementNB
    from sklearn.svm import LinearSVC
    rep = Report("m4")
    df = src.get("m4_reviews", f"""select comment_id, cast(review_date as varchar) as review_date, product_id, shop_code,
                                          rating_star, is_bad, comment, {", ".join(REASONS)}
                                   from {G}.fct_reviews where has_comment""")
    df["review_date"] = pd.to_datetime(df["review_date"])
    df["text"] = df["comment"].map(_clean)
    df = df[df["text"].str.len() >= 3].copy()
    df["y"] = df["is_bad"].astype(int)
    split = df["review_date"].quantile(0.8)
    tr, te = df[df["review_date"] <= split], df[df["review_date"] > split]
    print(f"    {len(tr):,} đánh giá học, {len(te):,} kiểm tra (sau {split.date()}); tỉ lệ xấu {te['y'].mean():.3f}")
    bp = best_params("m4")
    lr_p = bp.get("logreg", {})
    if lr_p:
        print(f"    dùng tham số đã tinh chỉnh (TF-IDF của Logistic Regression) từ {BEST_PARAMS_FILE.name}")
    ng = str(lr_p.get("tfidf_ngram", "1-2"))
    lo, hi = (ng.split("-") + [ng])[:2]
    vec = TfidfVectorizer(analyzer=lr_p.get("tfidf_analyzer", "word"), ngram_range=(int(lo), int(hi)),
                          min_df=int(lr_p.get("tfidf_min_df", 3)), max_df=float(lr_p.get("tfidf_max_df", 0.9)),
                          sublinear_tf=True, max_features=300_000)
    Xtr, Xte = vec.fit_transform(tr["text"]), vec.transform(te["text"])
    cw = lambda k, d: (None if bp.get(k, {}).get("class_weight", d) == "none" else bp.get(k, {}).get("class_weight", d))
    models = {"nb": ("Naive Bayes (Complement)", ComplementNB(alpha=bp.get("nb", {}).get("alpha", 0.5))),
              "logreg": ("Logistic Regression", LogisticRegression(max_iter=3000, class_weight=cw("logreg", "balanced"),
                                                                   C=lr_p.get("C", 4.0))),
              "svm": ("Linear SVM", LinearSVC(class_weight=cw("svm", "balanced"), C=bp.get("svm", {}).get("C", 0.5)))}
    res, fitted = {}, {}
    for key, (name, m) in models.items():
        t0 = time.time()
        m.fit(Xtr, tr["y"])
        pred = m.predict(Xte)
        score = m.predict_proba(Xte)[:, 1] if hasattr(m, "predict_proba") else m.decision_function(Xte)
        res[key] = {"f1_bad": f1_score(te["y"], pred), "precision_bad": precision_score(te["y"], pred),
                    "recall_bad": recall_score(te["y"], pred), "f1_macro": f1_score(te["y"], pred, average="macro"),
                    "roc_auc": roc_auc_score(te["y"], score)}
        for k, v in res[key].items():
            rep.metric(key, name, k, v, primary=(k == "f1_bad"), n_train=len(tr), n_test=len(te))
        rep.metric(key, name, "fit_seconds", time.time() - t0, higher=False, n_train=len(tr), n_test=len(te))
        fitted[key] = m
    best = pick_best(res, "f1_bad")
    # từ khoá đặc trưng (hệ số Logistic Regression): dương = nghiêng về đánh giá xấu
    lr = fitted["logreg"]
    terms = np.array(vec.get_feature_names_out())
    coef = lr.coef_[0]
    idx = np.r_[np.argsort(-coef)[:40], np.argsort(coef)[:40]]
    tt = pd.DataFrame({"term": terms[idx], "weight": coef[idx]})
    tt["polarity"] = np.where(tt["weight"] > 0, "Chê", "Khen")
    sink.table("m4_top_terms", tt, [("term", "s"), ("weight", "d"), ("polarity", "s")])

    # bài toán phụ: đoán LÝ DO chê (4 nhãn, 1 đánh giá có thể nhiều nhãn) — chỉ đánh giá xấu có nhãn lý do
    from sklearn.multiclass import OneVsRestClassifier
    bad = df[(df["y"] == 1) & df[list(REASONS)].any(axis=1)]
    btr, bte = bad[bad["review_date"] <= split], bad[bad["review_date"] > split]
    if len(btr) > 200 and len(bte) > 50:
        v2 = TfidfVectorizer(ngram_range=(1, 2), min_df=2, sublinear_tf=True)
        ovr = OneVsRestClassifier(LogisticRegression(max_iter=3000, class_weight="balanced", C=4.0))
        ovr.fit(v2.fit_transform(btr["text"]), btr[list(REASONS)].astype(int))
        pr = ovr.predict(v2.transform(bte["text"]))
        for i, (col, nm) in enumerate(REASONS.items()):
            rep.metric("reason_ovr", "Lý do chê: OvR Logistic", f"f1_{col.replace('reason_', '')}",
                       f1_score(bte[col].astype(int), pr[:, i], zero_division=0), n_train=len(btr), n_test=len(bte),
                       note=nm)
        rep.metric("reason_ovr", "Lý do chê: OvR Logistic", "f1_micro",
                   f1_score(bte[list(REASONS)].astype(int), pr, average="micro", zero_division=0), primary=True,
                   n_train=len(btr), n_test=len(bte))
    # ứng dụng: chấm mọi đánh giá có nội dung → tìm đánh giá 4–5 sao nhưng nội dung chê (sao không phản ánh đúng)
    mb = fitted["logreg"]                                          # cần xác suất → dùng Logistic Regression
    mb.fit(vec.transform(df["text"]), df["y"])
    df["prob_bad"] = mb.predict_proba(vec.transform(df["text"]))[:, 1]
    df["flag"] = np.select([(df["rating_star"] >= 4) & (df["prob_bad"] >= 0.7),
                            (df["rating_star"] <= 3) & (df["prob_bad"] < 0.3)],
                           ["Sao cao nhưng nội dung chê", "Sao thấp nhưng nội dung khen"], "")
    fl = df[df["flag"] != ""].sort_values("prob_bad", ascending=False)
    rep.metric("logreg", "Logistic Regression", "so_danh_gia_lech_sao", (df["flag"] == "Sao cao nhưng nội dung chê").sum(),
               n_train=len(df), note="4–5 sao nhưng mô hình chấm ≥ 70% là chê")
    rep.best(best)
    sink.table("m4_flagged_reviews", fl.head(2000), [("comment_id", "s"), ("review_date", "date"), ("product_id", "i"),
                                                     ("shop_code", "s"), ("rating_star", "i"), ("prob_bad", "d"),
                                                     ("flag", "s"), ("comment", "s")])
    rep.flush(sink)


# ===================================================================================================== M5 mua kèm
def m5(src: Source, sink: Sink, G: str, min_support_count: int = 25):
    rep = Report("m5")
    lines = src.get("m5_lines", f"""select order_id, cast(created_date as varchar) as created_date, product_id
                                    from {G}.fct_order_lines
                                    where in_placed_revenue and not is_gift and not is_from_combo""")
    combos = src.get("m5_combos", f"""select distinct combo_product_id as combo_id, product_id from {G}.fct_order_lines
                                      where is_from_combo and combo_product_id is not null""")
    labels = src.get("m5_products", f"select product_id, product_label from {G}.dim_product_current")
    short = lambda t: t if len(str(t)) <= 48 else str(t)[:46] + "…"
    lab = {k: short(v) for k, v in zip(labels["product_id"], labels["product_label"])}
    lines["created_date"] = pd.to_datetime(lines["created_date"])
    baskets = lines.groupby("order_id").agg(items=("product_id", lambda s: tuple(sorted(set(int(x) for x in s)))),
                                            d=("created_date", "min"))
    baskets = baskets[baskets["items"].map(len) >= 2]
    split = baskets["d"].quantile(0.8)
    tr, te = baskets[baskets["d"] <= split]["items"], baskets[baskets["d"] > split]["items"]
    n = len(tr)
    print(f"    {n:,} giỏ ≥ 2 SP để học (tới {split.date()}), {len(te):,} giỏ kiểm tra")

    # Apriori: tập 1 phần tử phổ biến → cặp → bộ ba (chỉ ghép từ cặp phổ biến)
    c1 = Counter(i for b in tr for i in b)
    f1 = {i for i, c in c1.items() if c >= min_support_count}
    c2 = Counter(p for b in tr for p in combinations([i for i in b if i in f1], 2))
    f2 = {p: c for p, c in c2.items() if c >= min_support_count}
    c3 = Counter()
    for b in tr:
        its = [i for i in b if i in f1]
        if len(its) >= 3:
            for t in combinations(its, 3):
                if all(p in f2 for p in combinations(t, 2)):
                    c3[t] += 1
    f3 = {t: c for t, c in c3.items() if c >= min_support_count}
    print(f"    tập phổ biến: {len(f1)} SP, {len(f2)} cặp, {len(f3)} bộ ba (ngưỡng {min_support_count} giỏ)")

    combo_sets = combos.groupby("combo_id")["product_id"].apply(lambda s: set(int(x) for x in s)).tolist()
    in_combo = lambda items: any(set(items) <= cs for cs in combo_sets)
    rules = []
    for itemset, cnt in list(f2.items()) + list(f3.items()):
        for k in range(1, len(itemset)):
            for ante in combinations(itemset, k):
                cons = tuple(i for i in itemset if i not in ante)
                if len(cons) != 1:
                    continue
                a_cnt = c1[ante[0]] if len(ante) == 1 else f2.get(ante, 0)
                if not a_cnt:
                    continue
                conf = cnt / a_cnt
                lift = conf / (c1[cons[0]] / n)
                rules.append((ante, cons[0], cnt / n, conf, lift, cnt))
    r = pd.DataFrame(rules, columns=["ante", "cons", "support", "confidence", "lift", "orders_both"])
    r = r[(r["lift"] > 1.2) & (r["confidence"] >= 0.05)].copy()
    # kiểm tra trên giai đoạn sau: luật còn đúng không (confidence trên tập kiểm tra)
    te_sets = [set(b) for b in te]

    def test_conf(ante, cons):
        has_a = [b for b in te_sets if set(ante) <= b]
        return (sum(cons in b for b in has_a) / len(has_a)) if has_a else np.nan, len(has_a)
    tc = [test_conf(a, c) for a, c in zip(r["ante"], r["cons"])]
    r["test_confidence"] = [t[0] for t in tc]
    r["test_support_orders"] = [t[1] for t in tc]
    r["rule_size"] = r["ante"].map(len) + 1
    r["antecedent_ids"] = r["ante"].map(lambda a: ",".join(map(str, a)))
    r["antecedent"] = r["ante"].map(lambda a: " + ".join(str(lab.get(i, i)) for i in a))
    r["consequent_id"] = r["cons"].astype(int)
    r["consequent"] = r["cons"].map(lambda i: str(lab.get(i, i)))
    r["main_product_id"] = r["ante"].map(lambda a: int(a[0]))
    r["already_combo"] = [in_combo(a + (c,)) for a, c in zip(r["ante"], r["cons"])]
    r["suggest_new_combo"] = (~r["already_combo"]) & (r["lift"] >= 2) & (r["test_confidence"] >= 0.5 * r["confidence"])
    r = r.sort_values(["lift", "support"], ascending=False).head(500)
    sink.table("m5_rules", r, [("rule_size", "i"), ("main_product_id", "i"), ("antecedent_ids", "s"), ("antecedent", "s"),
                               ("consequent_id", "i"), ("consequent", "s"), ("support", "d"), ("confidence", "d"),
                               ("lift", "d"), ("orders_both", "i"), ("test_confidence", "d"),
                               ("test_support_orders", "i"), ("already_combo", "b"), ("suggest_new_combo", "b")])
    ok = r["test_confidence"].notna()
    for k, v in {"so_gio_hoc": n, "so_cap_pho_bien": len(f2), "so_bo_ba_pho_bien": len(f3), "so_luat": len(r),
                 "lift_tb": r["lift"].mean(), "confidence_tb_hoc": r["confidence"].mean(),
                 "confidence_tb_kiem_tra": r.loc[ok, "test_confidence"].mean(),
                 "so_goi_y_combo_moi": int(r["suggest_new_combo"].sum())}.items():
        rep.metric("apriori", "Apriori (cặp, bộ ba)", k, v, primary=(k == "confidence_tb_kiem_tra"), n_train=n,
                   n_test=len(te))
    rep.best("apriori")
    rep.flush(sink)


# ===================================================================================================== M7 bất thường
def _robust_z(s: pd.Series, w: int = 28):
    med = s.shift(1).rolling(w, min_periods=14).median()
    mad = (s.shift(1) - med).abs().rolling(w, min_periods=14).median()
    return (s - med) / (1.4826 * mad.replace(0, np.nan)), med


def m7(src: Source, sink: Sink, G: str):
    from sklearn.ensemble import IsolationForest
    rep = Report("m7")
    cal = src.get("m7_calendar", f"""select cast(date_day as varchar) as date_day, is_double_day from {G}.dim_date""")
    cal["date_day"] = pd.to_datetime(cal["date_day"])
    dd = set(cal.loc[cal["is_double_day"].astype(bool), "date_day"])
    ch = src.get("m7_channel_daily", f"""select cast(created_date as varchar) as d, channel_code,
                                                count_if(in_placed_revenue) as orders,
                                                sum(case when in_placed_revenue then cast(revenue_amount as double) end) as revenue
                                         from {G}.fct_orders where not is_deleted group by 1, 2""")
    sku = src.get("m7_sku_daily", f"""select cast(f.date_day as varchar) as d, f.product_id, f.demand_units,
                                             case when f.is_stockout then 1 else 0 end as stockout
                                      from {G}.fct_demand_daily f
                                      join {G}.dim_product_current p on p.product_id = f.product_id
                                      where p.is_active and not p.is_gift_sku
                                        and f.date_day > (select max(date_day) from {G}.fct_demand_daily) - interval '400' day""")
    rows = []
    for level, data, key, val in (("Kênh", ch, "channel_code", "orders"), ("SKU", sku, "product_id", "demand_units")):
        data = data.copy()
        data["d"] = pd.to_datetime(data["d"])
        full = []
        for k, g in data.groupby(key):
            g = g.set_index("d").reindex(pd.date_range(g["d"].min(), data["d"].max())).fillna({val: 0})
            g[key] = k
            if level == "SKU" and g[val].sum() < 60:                    # bỏ SKU bán quá ít (≈ < 1 SP / 5 ngày)
                continue
            z, med = _robust_z(g[val].astype(float))
            g["z"], g["expected"] = z, med
            g["ratio"] = np.log1p(g[val]) - np.log1p(med)
            full.append(g.reset_index(names="d"))
        if not full:
            continue
        a = pd.concat(full)
        a = a[a["expected"].notna() & (a["d"] > a["d"].max() - pd.Timedelta(days=365))].copy()
        a["dow"] = a["d"].dt.dayofweek
        a["dom"] = a["d"].dt.day
        a["is_double_day"] = a["d"].isin(dd).astype(int)
        feats = ["ratio", "dow", "dom", "is_double_day"] + (["stockout"] if level == "SKU" else [])
        a["z"] = a["z"].replace([np.inf, -np.inf], np.nan).fillna(0).clip(-50, 50)
        a["z_feat"] = a["z"]
        iso = IsolationForest(n_estimators=200, contamination=0.01, random_state=SEED).fit(a[feats + ["z_feat"]].fillna(0))
        a["if_score"] = -iso.score_samples(a[feats + ["z_feat"]].fillna(0))
        a["flag_if"] = iso.predict(a[feats + ["z_feat"]].fillna(0)) == -1
        a["flag_z"] = a["z"].abs() > 3.5
        a["kind"] = np.where(a[val] >= a["expected"], "Tăng đột biến", "Giảm đột biến")
        a["explain"] = np.select([a["is_double_day"] == 1, (a.get("stockout", 0) == 1) if level == "SKU" else False],
                                 ["Ngày đôi / sale", "Hết hàng"], "Chưa rõ – cần kiểm tra")
        a["level"], a["key"], a["value"] = level, a[key].astype(str), a[val].astype(float)
        both = a["flag_if"] & a["flag_z"]
        either = a["flag_if"] | a["flag_z"]
        dd_days = a[a["is_double_day"] == 1]
        for mk, mn, col in (("iforest", "Isolation Forest", "flag_if"), ("zscore", "Robust z-score (|z|>3,5)", "flag_z")):
            rep.metric(f"{mk}_{level}", f"{mn} – {level}", "ti_le_bat_thuong", a[col].mean(), higher=False, n_train=len(a))
            rep.metric(f"{mk}_{level}", f"{mn} – {level}", "ty_le_bat_ngay_doi",
                       (dd_days[col] & (dd_days["kind"] == "Tăng đột biến")).mean() if len(dd_days) else None,
                       primary=True, n_train=len(a), note="% ngày đôi được phát hiện là tăng đột biến (sự kiện đã biết)")
            rep.metric(f"{mk}_{level}", f"{mn} – {level}", "ti_le_chua_giai_thich",
                       (a.loc[a[col], "explain"] == "Chưa rõ – cần kiểm tra").mean() if a[col].any() else None,
                       higher=False, n_train=len(a))
        rep.metric(f"iforest_{level}", f"Isolation Forest – {level}", "jaccard_voi_zscore",
                   both.sum() / either.sum() if either.sum() else None, n_train=len(a),
                   note="độ trùng giữa 2 phương pháp")
        rows.append(a[either])
    rep.best("iforest_Kênh")
    rep.best("iforest_SKU")
    out = pd.concat(rows) if rows else pd.DataFrame()
    out["product_id"] = np.where(out["level"] == "SKU", pd.to_numeric(out["key"], errors="coerce"), np.nan)
    out["method"] = np.select([out["flag_if"] & out["flag_z"], out["flag_if"]], ["Cả hai", "Isolation Forest"], "z-score")
    sink.table("m7_anomalies", out, [("level", "s"), ("key", "s"), ("product_id", "i"), ("d", "date"), ("value", "d"),
                                     ("expected", "d"), ("z", "d"), ("if_score", "d"), ("method", "s"), ("kind", "s"),
                                     ("explain", "s"), ("is_double_day", "i")])
    rep.flush(sink)


# ===================================================================================================== M8 cụm đường bán
def m8(src: Source, sink: Sink, G: str):
    from sklearn.cluster import AgglomerativeClustering, KMeans
    from sklearn.metrics import adjusted_rand_score, silhouette_score
    rep = Report("m8")
    lc = src.get("m8_lifecycle", f"""select product_id, cast(report_month as varchar) as m, demand_units
                                     from {G}.mart_product_lifecycle_monthly where not is_partial_month""")
    sc = src.get("m8_scorecard", f"select product_id, lifecycle_stage from {G}.mart_product_scorecard")
    lc["m"] = pd.to_datetime(lc["m"])
    months = sorted(lc["m"].unique())[-12:]
    piv = lc[lc["m"].isin(months)].pivot_table(index="product_id", columns="m", values="demand_units", aggfunc="sum")
    piv = piv.reindex(columns=months)
    piv = piv[piv.notna().sum(axis=1) == 12]                         # đủ 12 tháng
    piv = piv[piv.mean(axis=1) >= 10]                                 # bán ít nhất ~10 SP / tháng
    shape = piv.div(piv.mean(axis=1), axis=0)                         # hình dạng: chia trung bình → so sánh SP to / nhỏ
    X = shape.to_numpy()
    print(f"    {len(X)} sản phẩm đủ 12 tháng; tháng {pd.Timestamp(months[0]).date()} → {pd.Timestamp(months[-1]).date()}")
    if len(X) < 12:
        print("    quá ít sản phẩm, bỏ qua M8")
        return
    ks, sil, fits = list(range(2, 8)), [], {}
    for k in ks:
        km = KMeans(n_clusters=k, n_init=20, random_state=SEED).fit(X)
        fits[k] = km
        sil.append(silhouette_score(X, km.labels_))
    rep.curve("kmeans", "silhouette", ks, sil)
    rep.curve("kmeans", "elbow_inertia", ks, [fits[k].inertia_ for k in ks])
    cand = [k for k in ks if 3 <= k <= 6]
    k_best = max(cand, key=lambda k: sil[ks.index(k)])
    lab = fits[k_best].labels_
    agg = AgglomerativeClustering(n_clusters=k_best, linkage="ward").fit(X)
    s_agg = silhouette_score(X, agg.labels_)
    rep.metric("kmeans", f"K-Means (K={k_best})", "silhouette", sil[ks.index(k_best)], primary=True, n_train=len(X))
    rep.metric("agglomerative", f"Agglomerative Ward (K={k_best})", "silhouette", s_agg, primary=True, n_train=len(X))
    rep.metric("agglomerative", f"Agglomerative Ward (K={k_best})", "ari_vs_kmeans", adjusted_rand_score(lab, agg.labels_),
               n_train=len(X), note="độ giống nhau giữa 2 cách phân cụm")
    rep.best("kmeans" if sil[ks.index(k_best)] >= s_agg else "agglomerative")
    if s_agg > sil[ks.index(k_best)]:
        lab = agg.labels_
    # đặt tên cụm theo tâm: độ dốc (xu hướng) và hệ số biến thiên (dao động)
    t = np.arange(12)
    names, cent_rows = {}, []
    for c in sorted(set(lab)):
        cen = X[lab == c].mean(axis=0)
        slope = np.polyfit(t, cen, 1)[0] * 11                         # thay đổi từ đầu tới cuối kỳ (so với TB)
        cv = cen.std()
        if slope >= 0.5:
            n = "Tăng trưởng"
        elif slope <= -0.5:
            n = "Suy giảm"
        elif cv >= 0.35:
            n = "Dao động / theo mùa"
        else:
            n = "Ổn định"
        names[c] = (n, slope, cv)
    cnt = Counter(v[0] for v in names.values())
    seen = Counter()
    final = {}
    for c, (n, s, v) in sorted(names.items(), key=lambda x: -x[1][1]):
        seen[n] += 1
        final[c] = n if cnt[n] == 1 else f"{n} {seen[n]}"
    for c in sorted(set(lab)):
        cen = X[lab == c].mean(axis=0)
        for i, (mth, val) in enumerate(zip(months, cen)):
            cent_rows.append((c, final[c], i + 1, pd.Timestamp(mth), float(val), int((lab == c).sum())))
    cents = pd.DataFrame(cent_rows, columns=["cluster", "cluster_name", "month_index", "month", "value", "products"])
    sink.table("m8_centroids", cents, [("cluster", "i"), ("cluster_name", "s"), ("month_index", "i"), ("month", "date"),
                                       ("value", "d"), ("products", "i")])
    prod = pd.DataFrame({"product_id": piv.index.astype(int), "cluster": lab})
    prod["cluster_name"] = prod["cluster"].map(final)
    prod["trend"] = [np.polyfit(t, row, 1)[0] * 11 for row in X]
    prod["volatility"] = X.std(axis=1)
    prod["avg_monthly_units"] = piv.mean(axis=1).to_numpy()
    prod = prod.merge(sc, on="product_id", how="left")
    prod["rule_stage"] = prod["lifecycle_stage"].fillna("khong_co")
    rep.metric("kmeans", f"K-Means (K={k_best})", "ari_vs_rule_stage", adjusted_rand_score(prod["rule_stage"], prod["cluster"]),
               n_train=len(prod), note="so với giai đoạn vòng đời theo luật (±20%)")
    sink.table("m8_product_clusters", prod, [("product_id", "i"), ("cluster", "i"), ("cluster_name", "s"), ("trend", "d"),
                                             ("volatility", "d"), ("avg_monthly_units", "d"), ("rule_stage", "s")])
    rep.flush(sink)


# ===================================================================================================== M9 quảng cáo
def m9(src: Source, sink: Sink, G: str, cogs_pct=0.25, other_pct=0.05):
    from sklearn.ensemble import RandomForestRegressor
    from sklearn.linear_model import LinearRegression
    from sklearn.metrics import mean_absolute_error, r2_score
    rep = Report("m9")
    ads = src.get("m9_ads", f"""
        select cast(a.ads_date as varchar) as d, a.shop_code, a.item_key, max(a.product_id) as product_id,
               sum(cast(a.expense as double)) as spend, sum(cast(a.broad_gmv as double)) as gmv,
               sum(a.clicks) as clicks, sum(a.impressions) as impressions,
               max(case when dd.is_double_day then 1 else 0 end) as is_double_day
        from {G}.fct_shopee_ads_daily a
        left join {G}.dim_date dd on dd.date_day = a.ads_date
        where not a.is_simulated and a.ad_type = 'product_ads' and a.item_key is not null
        group by 1, 2, 3""")
    fee = src.get("m9_fee", f"""
        select shop_code, sum(cast(platform_fee_amount + affiliate_fee_amount as double))
                          / nullif(sum(cast(revenue_amount as double)), 0) as fee_pct
        from {G}.fct_orders
        where in_net_revenue and created_date > (select max(created_date) from {G}.fct_orders) - interval '90' day
        group by 1""")
    ads["d"] = pd.to_datetime(ads["d"])
    ads = ads[ads["spend"] > 0].copy()
    ads["ls"], ads["lg"] = np.log1p(ads["spend"]), np.log1p(ads["gmv"])
    ads["dow"] = ads["d"].dt.dayofweek
    split = ads["d"].max() - pd.Timedelta(days=30)
    tr, te = ads[ads["d"] <= split].copy(), ads[ads["d"] > split].copy()
    # mã hoá listing bằng mức trung bình (tính trên tập học) để mô hình biết "listing này vốn bán tốt hay không"
    item_mean = tr.groupby("item_key")["lg"].mean()
    glob = tr["lg"].mean()
    for d in (tr, te):
        d["item_level"] = d["item_key"].map(item_mean).fillna(glob)
        d["item_spend_level"] = d["item_key"].map(tr.groupby("item_key")["ls"].mean()).fillna(tr["ls"].mean())
        d["ls_rel"] = d["ls"] - d["item_spend_level"]              # chi nhiều / ít hơn mức thường ngày của listing
    feats = ["ls_rel", "item_spend_level", "item_level", "is_double_day", "dow"]
    print(f"    {len(tr):,} listing-ngày học, {len(te):,} kiểm tra (30 ngày cuối); {ads['item_key'].nunique()} listing")
    res = {}
    lin = LinearRegression().fit(tr[feats], tr["lg"])
    rf = RandomForestRegressor(n_estimators=300, min_samples_leaf=10, n_jobs=-1, random_state=SEED).fit(tr[feats], tr["lg"])
    for key, name, m in (("loglog", "Hồi quy log-log", lin), ("rf", "Random Forest", rf)):
        p = m.predict(te[feats])
        res[key] = {"r2": r2_score(te["lg"], p), "mae_log": mean_absolute_error(te["lg"], p),
                    "mape_gmv_tong": abs(np.expm1(p).sum() - te["gmv"].sum()) / te["gmv"].sum()}
        for k, v in res[key].items():
            rep.metric(key, name, k, v, primary=(k == "r2"), higher=(k == "r2"), n_train=len(tr), n_test=len(te))
    beta = float(lin.coef_[feats.index("ls_rel")])
    # β ước lượng từ dữ liệu quan sát bị lệch lên: Shopee tự chi nhiều hơn vào ngày có nhiều click / đơn (chi phí phụ
    # thuộc lưu lượng, không chỉ ngược lại) → β > 1 là KHÔNG hợp lý về kinh tế. Khi mô phỏng ngân sách chỉ dùng β trong
    # khoảng lợi suất giảm dần [0,2; 0,8]; muốn β nhân quả cần thử nghiệm A/B thay đổi ngân sách.
    beta_sim = float(min(max(beta, 0.2), 0.8))
    rep.metric("loglog", "Hồi quy log-log", "do_co_gian", beta, n_train=len(tr),
               note="hệ số quan sát, KHÔNG phải nhân quả (chi phí QC tăng theo lưu lượng)")
    rep.metric("loglog", "Hồi quy log-log", "do_co_gian_mo_phong", beta_sim, n_train=len(tr),
               note="β dùng để mô phỏng ngân sách, giới hạn 0,2–0,8 (lợi suất giảm dần)")
    rep.importance("loglog", feats, lin.coef_)
    rep.importance("rf", feats, rf.feature_importances_)
    best = pick_best(res, "r2")
    rep.best(best)

    # mô phỏng thay đổi ngân sách cho từng listing (dùng độ co giãn β của mô hình log-log — dễ giải thích)
    last = ads[ads["d"] > ads["d"].max() - pd.Timedelta(days=30)]
    it = last.groupby(["item_key", "shop_code"]).agg(product_id=("product_id", "max"), spend=("spend", "sum"),
                                                      gmv=("gmv", "sum"), days=("d", "nunique")).reset_index()
    it = it[it["spend"] > 0]
    it = it.merge(fee, on="shop_code", how="left")
    it["fee_pct"] = it["fee_pct"].fillna(it["fee_pct"].median() if it["fee_pct"].notna().any() else 0.2)
    it["roas"] = it["gmv"] / it["spend"]
    it["breakeven_roas"] = 1 / (1 - it["fee_pct"] - cogs_pct - other_pct)
    it["marginal_roas"] = beta_sim * it["roas"]                      # d(GMV)/d(chi phí) = β · GMV / chi phí
    it["recommendation"] = np.select(
        [it["roas"] < it["breakeven_roas"], it["marginal_roas"] >= it["breakeven_roas"],
         it["marginal_roas"] < 0.8 * it["breakeven_roas"]],
        ["Giảm / dừng: đang lỗ", "Tăng ngân sách (thử A/B)", "Giữ, không tăng thêm"], "Giữ nguyên")
    sink.table("m9_item_reco", it, [("item_key", "s"), ("shop_code", "s"), ("product_id", "i"), ("spend", "d"), ("gmv", "d"),
                                    ("days", "i"), ("roas", "d"), ("fee_pct", "d"), ("breakeven_roas", "d"),
                                    ("marginal_roas", "d"), ("recommendation", "s")])
    curve = []
    for mult in (0.5, 0.75, 1.0, 1.25, 1.5, 2.0):
        g = it["gmv"] * mult ** beta_sim
        curve.append((mult, float((it["spend"] * mult).sum()), float(g.sum()), float(g.sum() / (it["spend"] * mult).sum())))
    cv = pd.DataFrame(curve, columns=["multiplier", "spend", "pred_gmv", "pred_roas"])
    sink.table("m9_budget_curve", cv, [("multiplier", "d"), ("spend", "d"), ("pred_gmv", "d"), ("pred_roas", "d")])
    rep.flush(sink)


# ===================================================================================================== chạy
RUNNERS = {"m1": m1, "m2": m2, "m3": m3, "m4": m4, "m5": m5, "m7": m7, "m8": m8, "m9": m9}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--trino", default=os.getenv("TRINO_URI", "http://trino:8080"))
    ap.add_argument("--gold-schema", default=os.getenv("GOLD_SCHEMA", "dbt_dev_gold"))
    ap.add_argument("--tasks", default="all", help="all hoặc danh sách, vd m1,m4")
    ap.add_argument("--source", default=None, help="đọc dữ liệu từ thư mục Parquet thay vì Trino (Colab)")
    ap.add_argument("--save-features", default=None, help="lưu dữ liệu đã đọc ra thư mục Parquet (ẩn danh khách)")
    ap.add_argument("--out-dir", default=None, help="lưu kết quả ra CSV (hữu ích khi --dry-run trên Colab)")
    ap.add_argument("--dry-run", action="store_true", help="không ghi vào Trino")
    ap.add_argument("--run-id", default=os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
                    or "manual__" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S"))
    args = ap.parse_args()
    tasks = list(RUNNERS) if args.tasks == "all" else [t.strip() for t in args.tasks.split(",")]
    trino = None if args.source else Trino(args.trino)
    src = Source(trino, args.source, args.save_features)
    sink = Sink(trino, args.run_id, args.dry_run or bool(args.source), args.out_dir)
    G = f"lakehouse.{args.gold_schema}" if not args.source else "gold"
    t_all, failed = time.time(), []
    for t in tasks:
        print(f"== {t}: {TASKS[t]}")
        t0 = time.time()
        try:
            RUNNERS[t](src, sink, G)
        except Exception as e:  # noqa: BLE001 — 1 bài toán lỗi không làm dừng các bài toán khác
            import traceback
            traceback.print_exc()
            failed.append(t)
            print(f"   LỖI {t}: {e}")
        print(f"   xong {t} trong {time.time() - t0:.1f} giây")
    print(f"Tổng {time.time() - t_all:.1f} giây; lỗi: {failed or 'không'}")
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
