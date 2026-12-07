"""
ml_forecast.py — Dự báo nhu cầu theo SKU × ngày bằng 2 cách và so sánh độ chính xác (Power BI trang 8–9).

  Cách 1 — quy tắc vận hành (baseline, đúng cách team mua hàng đang làm, chỉ số K03 của doanh nghiệp):
      tb10 = trung bình SL nhu cầu 10 ngày gần nhất (tính cả ngày lễ)
      tv10 = trung vị 10 ngày gần nhất (ít bị kéo lệch bởi ngày sale lớn)
    → dự báo mỗi ngày tương lai bằng đúng con số đó.
  Cách 2 — học máy, 4 mô hình so sánh với nhau (M6 của đề tài):
    hw     = Holt-Winters (làm trơn hàm mũ, xu hướng tắt dần + mùa vụ theo thứ trong tuần), từng SKU riêng — chuỗi thời gian cổ điển
    ridge  = hồi quy tuyến tính Ridge trên cùng bộ đặc trưng với ml_gbm
    rf     = Random Forest trên cùng bộ đặc trưng
    ml_gbm = Gradient Boosting (scikit-learn HistGradientBoostingRegressor, hàm mất mát Poisson
    cho dữ liệu đếm), MỘT mô hình chung cho mọi SKU, dự báo TRỰC TIẾP từng ngày h = 1..H sau ngày gốc.
    Đặc trưng tại ngày gốc t: trung bình / trung vị / độ lệch / tỉ lệ ngày 0 bán trong 7–90 ngày, số ngày hết hàng,
    tồn hiện tại, số ngày từ lần bán cuối, tuổi SKU, giá và thay đổi giá, nhóm hàng, mức bán cùng kỳ năm trước;
    đặc trưng của ngày cần dự báo: h, thứ trong tuần (và hệ số thứ của riêng SKU), ngày trong tháng, tháng, ngày đôi.

  Đánh giá (backtest, rolling origin, KHÔNG rò rỉ tương lai):
    12 ngày gốc cách nhau 7 ngày, ngày gốc cuối = ngày dữ liệu cuối − 30. Với mỗi nhóm 4 ngày gốc, mô hình chỉ được
    học từ các dòng có ngày mục tiêu ≤ ngày gốc nhỏ nhất của nhóm. So sánh trên 30 ngày sau mỗi ngày gốc:
      WAPE ngày  = Σ|dự báo − thực tế| / Σ thực tế  (theo từng SKU-ngày)
      WAPE 30 ngày = Σ|tổng dự báo 30 ngày − tổng thực tế 30 ngày| / Σ tổng thực tế (theo SKU — sát quyết định nhập hàng)
      bias = Σ(dự báo − thực tế) / Σ thực tế  (> 0 là dự báo dư)

  Ghi ra (Iceberg qua Trino, schema lakehouse.ml; mỗi lần chạy thay toàn bộ số cũ trừ model_runs giữ lịch sử):
    ml.demand_forecast          SKU × phương pháp × ngày tương lai (h = 1..H) tính từ ngày dữ liệu cuối
    ml.forecast_backtest        SKU × ngày gốc × phương pháp: tổng 7 / 30 ngày dự báo và thực tế, sai số ngày
    ml.forecast_backtest_daily  ngày gốc cuối cùng: SKU × phương pháp × ngày (vẽ "dự báo vs thực tế")
    ml.feature_importance       tầm quan trọng đặc trưng (permutation importance) của mô hình cuối
    ml.model_runs               1 dòng / lần chạy: tham số, số dòng học, thời gian, WAPE từng phương pháp

Chạy (trong container Airflow, task ml_forecast của DAG lakehouse_pipeline):
    python /opt/airflow/scripts/ml_forecast.py --trino http://trino:8080
Chạy tay trên máy (cần pandas, numpy, scikit-learn, requests):
    python scripts/ml_forecast.py --trino http://localhost:8090
Tài liệu: docs/DU_BAO_NHU_CAU.md
"""
from __future__ import annotations

import argparse
from pathlib import Path
import json
import math
import os
import time
from datetime import datetime, timezone

import warnings

import numpy as np
import pandas as pd
import requests

warnings.filterwarnings("ignore", category=RuntimeWarning)       # chia cho NaN / 0 ở đặc trưng đã xử lý bằng NaN

METHODS = ("tb10", "tv10", "hw", "ridge", "rf", "ml_gbm")
ORIG = ("tb10", "tv10", "ml_gbm")              # 3 phương pháp có cột riêng trong ml.model_runs (giữ lịch sử cũ)
METHOD_NAMES = {"tb10": "Trung bình 10 ngày", "tv10": "Trung vị 10 ngày", "hw": "Holt-Winters",
                "ridge": "Hồi quy Ridge", "rf": "Random Forest", "ml_gbm": "Học máy (Gradient Boosting)"}
EVAL_DAYS = 30


# ----------------------------------------------------------------------------------------------------- Trino
class Trino:
    def __init__(self, base: str, user: str = "ml_forecast"):
        self.base = base.rstrip("/")
        self.headers = {"X-Trino-User": user, "X-Trino-Catalog": "lakehouse"}

    def run(self, sql: str) -> tuple[list[str], list]:
        r = requests.post(f"{self.base}/v1/statement", data=sql.encode("utf-8"), headers=self.headers, timeout=120)
        r.raise_for_status()
        payload, cols, rows = r.json(), None, []
        while True:
            if "error" in payload:
                raise RuntimeError(f"Trino lỗi: {payload['error'].get('message')}\nSQL: {sql[:400]}")
            if payload.get("columns") and cols is None:
                cols = [c["name"] for c in payload["columns"]]
            rows.extend(payload.get("data", []))
            nxt = payload.get("nextUri")
            if not nxt:
                return cols or [], rows
            payload = requests.get(nxt, headers=self.headers, timeout=120).json()

    def df(self, sql: str) -> pd.DataFrame:
        cols, rows = self.run(sql)
        return pd.DataFrame(rows, columns=cols)

    def insert(self, table: str, columns: list[str], rows: list[tuple], batch: int = 1000) -> None:
        for i in range(0, len(rows), batch):
            values = ", ".join("(" + ", ".join(lit(v) for v in r) + ")" for r in rows[i:i + batch])
            self.run(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {values}")


class Raw(str):
    """Biểu thức SQL đưa nguyên văn (không quote), vd from_iso8601_timestamp(...)."""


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
        return repr(round(float(v), 6))
    if isinstance(v, pd.Timestamp):
        return f"DATE '{v.date().isoformat()}'"
    return "'" + str(v).replace("'", "''") + "'"


DDL = {
    "demand_forecast": """(run_id VARCHAR, created_at TIMESTAMP(6) WITH TIME ZONE, origin_date DATE, product_id BIGINT,
        method VARCHAR, horizon INTEGER, forecast_date DATE, forecast_units DOUBLE)""",
    "forecast_backtest": """(run_id VARCHAR, origin_date DATE, product_id BIGINT, method VARCHAR,
        actual_7d DOUBLE, forecast_7d DOUBLE, actual_30d DOUBLE, forecast_30d DOUBLE, abs_err_daily_30d DOUBLE,
        stockout_days_30d INTEGER)""",
    "forecast_backtest_daily": """(run_id VARCHAR, origin_date DATE, product_id BIGINT, method VARCHAR,
        forecast_date DATE, horizon INTEGER, forecast_units DOUBLE, actual_units DOUBLE)""",
    "feature_importance": """(run_id VARCHAR, feature VARCHAR, importance DOUBLE, importance_std DOUBLE)""",
    "model_runs": """(run_id VARCHAR, created_at TIMESTAMP(6) WITH TIME ZONE, data_as_of DATE, model_name VARCHAR,
        params VARCHAR, n_skus INTEGER, n_train_rows BIGINT, n_features INTEGER, fit_seconds DOUBLE,
        backtest_origins INTEGER, wape_daily_tb10 DOUBLE, wape_daily_tv10 DOUBLE, wape_daily_ml_gbm DOUBLE,
        wape_30d_tb10 DOUBLE, wape_30d_tv10 DOUBLE, wape_30d_ml_gbm DOUBLE,
        bias_30d_tb10 DOUBLE, bias_30d_tv10 DOUBLE, bias_30d_ml_gbm DOUBLE, best_method VARCHAR)""",
}


# ----------------------------------------------------------------------------------------------------- dữ liệu
def load(trino: Trino, gold: str):
    t0 = time.time()
    d = trino.df(f"""select cast(date_day as varchar) as date_day, product_id, demand_units, sellable_qty,
                            cast(retail_price as double) as retail_price
                     from lakehouse.{gold}.fct_demand_daily""")
    prod = trino.df(f"""select product_id, category_name, is_active, is_gift_sku
                        from lakehouse.{gold}.dim_product_current where not is_combo and not is_internal""")
    cal = trino.df(f"select cast(date_day as varchar) as date_day, is_double_day from lakehouse.{gold}.dim_date")
    print(f"Đọc {len(d):,} dòng fct_demand_daily, {len(prod)} SKU trong {time.time() - t0:.1f} giây")
    d["date_day"] = pd.to_datetime(d["date_day"])
    cal["date_day"] = pd.to_datetime(cal["date_day"])
    return d, prod, cal


class Panel:
    """Ma trận ngày × SKU và các thống kê trượt tính sẵn (tính 1 lần, dùng cho mọi ngày gốc)."""

    def __init__(self, d: pd.DataFrame, prod: pd.DataFrame, cal: pd.DataFrame, horizon: int):
        self.as_of = d["date_day"].max()
        dates = pd.date_range(d["date_day"].min(), self.as_of, freq="D")
        y = d.pivot_table(index="date_day", columns="product_id", values="demand_units", aggfunc="sum").reindex(dates)
        last365 = y.iloc[-365:].sum()
        meta = prod.set_index("product_id")
        keep = [p for p in y.columns
                if p in meta.index and bool(meta.at[p, "is_active"]) and not bool(meta.at[p, "is_gift_sku"])
                and last365.get(p, 0) > 0]
        self.skus = np.array(keep)
        self.y = y[keep].astype(float)
        self.stock = (d.pivot_table(index="date_day", columns="product_id", values="sellable_qty", aggfunc="sum")
                      .reindex(dates)[keep].ffill().fillna(0.0))
        self.price = (d.pivot_table(index="date_day", columns="product_id", values="retail_price", aggfunc="max")
                      .reindex(dates)[keep].ffill().bfill())
        cats = meta.loc[keep, "category_name"].fillna("Chưa phân loại")
        self.cat_codes = pd.Categorical(cats).codes.astype(float)
        self.dates = dates
        self.T, self.N, self.H = len(dates), len(keep), horizon
        self.cal = cal.set_index("date_day")["is_double_day"].astype(bool)

        y = self.y
        r = lambda w, f="mean": getattr(y.rolling(w, min_periods=1), f)()
        self.f = {
            "m7": r(7), "m10": r(10), "med10": r(10, "median"), "m28": r(28), "m56": r(56), "m90": r(90),
            "sd28": r(28, "std"), "max28": r(28, "max"),
            "zero28": (y == 0).where(y.notna()).rolling(28, min_periods=1).mean(),
            "so10": (self.stock <= 0).astype(float).where(y.notna()).rolling(10, min_periods=1).sum(),
        }
        self.c7 = y.rolling(7, center=True, min_periods=1).mean()          # mức bán quanh 1 ngày (dùng cho cùng kỳ năm trước)
        wd = dates.weekday
        self.dow_mean = np.stack([y.where(np.repeat((wd == k)[:, None], self.N, axis=1))
                                  .rolling(56, min_periods=1).mean().to_numpy() for k in range(7)])
        idx = np.arange(self.T, dtype=float)[:, None].repeat(self.N, axis=1)
        last_sale = pd.DataFrame(np.where(y.to_numpy() > 0, idx, np.nan)).ffill().to_numpy()
        self.days_since_sale = idx - last_sale
        first_valid = y.notna().to_numpy().argmax(axis=0)
        self.age = idx - first_valid[None, :]
        self.Y = y.to_numpy()

    FEATURES = ["h", "t_dow", "t_dom", "t_month", "t_double_day", "t_double_eve",
                "m7", "m10", "med10", "m28", "m56", "m90", "sd28", "max28", "zero28", "so10",
                "stock", "days_since_sale", "age", "price", "price_chg28", "category",
                "dow_ratio", "ly_level", "ly_growth"]

    def origin_block(self, ti: int, horizons: np.ndarray):
        """Đặc trưng cho mọi SKU × mọi h tại ngày gốc chỉ số ti. Trả (X, target_index, sku_index, baselines)."""
        N, Hn = self.N, len(horizons)
        g = {k: v.iloc[ti].to_numpy() for k, v in self.f.items()}
        tgt = ti + horizons                                                    # chỉ số ngày mục tiêu (có thể > T-1)
        tdates = self.dates[0] + pd.to_timedelta(tgt, unit="D")
        t_dow = tdates.weekday.to_numpy()
        t_dd = np.array([bool(self.cal.get(x, False)) for x in tdates])
        t_eve = np.array([bool(self.cal.get(x + pd.Timedelta(days=1), False)) for x in tdates])
        price_now = self.price.iloc[ti].to_numpy()
        price_28 = self.price.iloc[max(ti - 28, 0)].to_numpy()
        ly_idx = tgt - 364
        ly = np.where(ly_idx[:, None] >= 0, self.c7.to_numpy()[np.clip(ly_idx, 0, None)], np.nan)      # Hn × N
        m28_ly = self.f["m28"].to_numpy()[ti - 364] if ti - 364 >= 0 else np.full(N, np.nan)
        m56 = np.where(g["m56"] > 0, g["m56"], np.nan)
        dow_ratio = self.dow_mean[t_dow, ti, :] / m56[None, :]                                          # Hn × N

        rep = lambda a: np.tile(a, Hn)                                         # SKU-level → (Hn·N)
        per_h = lambda a: np.repeat(a, N)                                      # horizon-level → (Hn·N)
        cols = {
            "h": per_h(horizons.astype(float)), "t_dow": per_h(t_dow.astype(float)),
            "t_dom": per_h(tdates.day.to_numpy().astype(float)), "t_month": per_h(tdates.month.to_numpy().astype(float)),
            "t_double_day": per_h(t_dd.astype(float)), "t_double_eve": per_h(t_eve.astype(float)),
            **{k: rep(g[k]) for k in ("m7", "m10", "med10", "m28", "m56", "m90", "sd28", "max28", "zero28", "so10")},
            "stock": rep(self.stock.iloc[ti].to_numpy()), "days_since_sale": rep(self.days_since_sale[ti]),
            "age": rep(self.age[ti]), "price": rep(price_now),
            "price_chg28": rep(np.where(price_28 > 0, price_now / price_28 - 1, 0.0)),
            "category": rep(self.cat_codes), "dow_ratio": dow_ratio.reshape(-1),
            "ly_level": ly.reshape(-1), "ly_growth": rep(np.divide(g["m28"], m28_ly, out=np.full(N, np.nan), where=m28_ly > 0)),
        }
        X = np.column_stack([cols[c] for c in self.FEATURES]).astype(np.float32)
        sku_i = np.tile(np.arange(N), Hn)
        tgt_i = np.repeat(tgt, N)
        valid = rep(self.age[ti] >= 28)                                        # SKU đã có ≥ 28 ngày lịch sử
        base = {"tb10": np.nan_to_num(rep(g["m10"])), "tv10": np.nan_to_num(rep(g["med10"]))}
        return X, tgt_i, sku_i, valid, base

    def training_set(self, origins: list[int], max_target: int):
        Xs, ys = [], []
        hs = np.arange(1, self.H + 1)
        for ti in origins:
            X, tgt, sku, valid, _ = self.origin_block(ti, hs)
            ok = valid & (tgt <= max_target)
            yv = self.Y[np.clip(tgt, 0, self.T - 1), sku]
            ok &= ~np.isnan(yv)
            Xs.append(X[ok])
            ys.append(yv[ok])
        return np.vstack(Xs), np.concatenate(ys)


def holt_winters(Y: np.ndarray, ti: int, horizons: np.ndarray, window: int = 112, alpha=0.15, beta=0.03, gamma=0.10,
                 phi=0.9) -> np.ndarray:
    """Holt-Winters cộng tính, xu hướng tắt dần, mùa vụ 7 ngày; chạy song song cho mọi SKU (cột của Y).
    Chỉ dùng dữ liệu tới ngày gốc ti. Trả mảng (len(horizons) · N) cùng thứ tự với origin_block (h ngoài, SKU trong)."""
    lo = max(0, ti - window + 1)
    W = Y[lo:ti + 1].copy()                                                # ngày × SKU
    W = np.where(np.isnan(W), np.nan, W)
    first = np.nan_to_num(np.nanmean(W[:14], axis=0))
    level = first.copy()
    trend = np.nan_to_num((np.nanmean(W[7:14], axis=0) - np.nanmean(W[:7], axis=0)) / 7.0)
    dev = W - np.nanmean(W, axis=0)[None, :]
    season = np.zeros((7, W.shape[1]))
    for k in range(7):
        season[k] = np.nan_to_num(np.nanmean(dev[k::7], axis=0))
    season -= season.mean(axis=0)
    for t in range(W.shape[0]):
        y = W[t]
        s = season[t % 7]
        ok = ~np.isnan(y)
        new_level = np.where(ok, alpha * (y - s) + (1 - alpha) * (level + phi * trend), level + phi * trend)
        trend = np.where(ok, beta * (new_level - level) + (1 - beta) * phi * trend, phi * trend)
        season[t % 7] = np.where(ok, gamma * (y - new_level) + (1 - gamma) * s, s)
        level = new_level
    n_obs = W.shape[0]
    out = []
    for h in horizons:
        damp = sum(phi ** i for i in range(1, int(h) + 1))
        out.append(np.clip(level + damp * trend + season[(n_obs - 1 + int(h)) % 7], 0, None))
    return np.concatenate(out)


def make_ridge():
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    return make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                         Ridge(alpha=best_params("ridge").get("alpha", 1.0)))


def make_rf(seed: int = 42):
    from sklearn.ensemble import RandomForestRegressor
    return RandomForestRegressor(n_estimators=60, max_depth=16, min_samples_leaf=30, max_features=0.5,
                                 max_samples=150_000, n_jobs=-1, random_state=seed)


def fit_all(Xtr, ytr):
    """Huấn luyện 3 mô hình học trên cùng bộ đặc trưng. RF không nhận NaN → thay bằng -1."""
    t0 = time.time()
    models = {"ml_gbm": make_model().fit(Xtr, ytr), "ridge": make_ridge().fit(Xtr, ytr),
              "rf": make_rf().fit(np.nan_to_num(Xtr, nan=-1.0), ytr)}
    return models, time.time() - t0


def predict_all(models, X) -> dict:
    return {"ml_gbm": np.clip(models["ml_gbm"].predict(X), 0, None),
            "ridge": np.clip(models["ridge"].predict(X), 0, None),
            "rf": np.clip(models["rf"].predict(np.nan_to_num(X, nan=-1.0)), 0, None)}


def best_params(model: str) -> dict:
    """Tham số đã tinh chỉnh bởi ml/research (scripts/ml_best_params.json, mục "m6"). Không có → {}."""
    try:
        return json.loads(Path(__file__).with_name("ml_best_params.json").read_text("utf-8")).get("m6", {}).get(model, {})
    except (OSError, ValueError):
        return {}


def make_model(seed: int = 42):
    from sklearn.ensemble import HistGradientBoostingRegressor
    cat_idx = [Panel.FEATURES.index("category")]
    p = {"learning_rate": 0.05, "max_iter": 400, "max_leaf_nodes": 31, "min_samples_leaf": 40,
         "l2_regularization": 1.0, **best_params("gbm")}
    return HistGradientBoostingRegressor(loss="poisson", categorical_features=cat_idx, random_state=seed, **p)


# ----------------------------------------------------------------------------------------------------- chạy
def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trino", default=os.getenv("TRINO_URI", "http://trino:8080"))
    ap.add_argument("--gold-schema", default=os.getenv("GOLD_SCHEMA", "dbt_dev_gold"))
    ap.add_argument("--horizon", type=int, default=60, help="số ngày dự báo (mặc định 60 để phủ lead time dài)")
    ap.add_argument("--train-step", type=int, default=7, help="khoảng cách (ngày) giữa các ngày gốc dùng để học")
    ap.add_argument("--backtest-origins", type=int, default=12)
    ap.add_argument("--run-id", default=os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
                    or "manual__" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S"))
    ap.add_argument("--dry-run", action="store_true", help="chỉ tính, không ghi Trino")
    ap.add_argument("--save-inputs", help="lưu 3 bảng đầu vào ra Parquet (cho gói nghiên cứu ml/research)")
    ap.add_argument("--only-save", action="store_true", help="chỉ lưu đầu vào rồi dừng (không huấn luyện)")
    args = ap.parse_args()

    t_all = time.time()
    trino = Trino(args.trino)
    d, prod, cal = load(trino, args.gold_schema)
    if args.save_inputs:
        out = Path(args.save_inputs)
        out.mkdir(parents=True, exist_ok=True)
        d.to_parquet(out / "m6_demand_daily.parquet", index=False)
        prod.to_parquet(out / "m6_products.parquet", index=False)
        cal.to_parquet(out / "m6_calendar.parquet", index=False)
        print(f"Đã lưu đầu vào M6 vào {out}")
        if args.only_save:
            return
    P = Panel(d, prod, cal, args.horizon)
    print(f"Ngày dữ liệu cuối {P.as_of.date()} · {P.N} SKU được dự báo · {P.T} ngày lịch sử")
    last = P.T - 1
    first_origin = 90

    # ---------------- 1. backtest rolling-origin
    test_origins = sorted(last - EVAL_DAYS - 7 * k for k in range(args.backtest_origins))
    groups = [test_origins[i:i + 4] for i in range(0, len(test_origins), 4)]
    eval_h = np.arange(1, EVAL_DAYS + 1)
    bt_rows, daily_rows = [], []
    fit_seconds, n_train_last = 0.0, 0
    for grp in groups:
        cutoff = grp[0]                                                        # học từ mục tiêu ≤ ngày gốc nhỏ nhất
        origins = list(range(first_origin, cutoff, args.train_step))
        Xtr, ytr = P.training_set(origins, max_target=cutoff)
        t0 = time.time()
        models, sec = fit_all(Xtr, ytr)
        fit_seconds += sec
        n_train_last = len(ytr)
        print(f"  backtest nhóm gốc {P.dates[grp[0]].date()}…{P.dates[grp[-1]].date()}: học {len(ytr):,} dòng "
              f"trong {time.time() - t0:.1f} giây")
        for ti in grp:
            X, tgt, sku, valid, base = P.origin_block(ti, eval_h)
            pred = {**predict_all(models, X), "hw": holt_winters(P.Y, ti, eval_h, **best_params("hw")), **base}
            actual = np.nan_to_num(P.Y[tgt, sku])
            stockout = (P.stock.to_numpy()[tgt, sku] <= 0).astype(int)
            for j in range(P.N):
                if not valid[j]:
                    continue
                m = sku == j
                for meth in METHODS:
                    f = pred[meth][m]
                    a = actual[m]
                    bt_rows.append((args.run_id, P.dates[ti], int(P.skus[j]), meth,
                                    float(a[:7].sum()), float(f[:7].sum()), float(a.sum()), float(f.sum()),
                                    float(np.abs(f - a).sum()), int(stockout[m].sum())))
                    if ti == test_origins[-1]:
                        for k in range(EVAL_DAYS):
                            daily_rows.append((args.run_id, P.dates[ti], int(P.skus[j]), meth,
                                               P.dates[tgt[m][k]], int(k + 1), float(f[k]), float(a[k])))

    bt = pd.DataFrame(bt_rows, columns=["run_id", "origin_date", "product_id", "method", "a7", "f7", "a30", "f30",
                                        "abs_daily", "so"])
    summary = {}
    for meth, g in bt.groupby("method"):
        a30 = g["a30"].sum()
        summary[meth] = {
            "wape_daily": g["abs_daily"].sum() / a30 if a30 else None,
            "wape_30d": (g["f30"] - g["a30"]).abs().sum() / a30 if a30 else None,
            "bias_30d": (g["f30"] - g["a30"]).sum() / a30 if a30 else None,
        }
    best = min(METHODS, key=lambda m: summary[m]["wape_30d"] if summary[m]["wape_30d"] is not None else 9e9)
    print("Kết quả backtest (WAPE thấp hơn là tốt hơn):")
    for meth in METHODS:
        s = summary[meth]
        print(f"  {meth:7s}  WAPE ngày {s['wape_daily']:.3f}   WAPE 30 ngày {s['wape_30d']:.3f}   bias {s['bias_30d']:+.3f}")
    print(f"  → phương pháp tốt nhất theo WAPE 30 ngày: {best}")

    # ---------------- 2. mô hình cuối + dự báo từ ngày dữ liệu cuối
    origins = list(range(first_origin, last, args.train_step))
    Xtr, ytr = P.training_set(origins, max_target=last)
    finals, fit_final = fit_all(Xtr, ytr)
    final = finals["ml_gbm"]
    fit_seconds += fit_final
    print(f"Mô hình cuối: {len(ytr):,} dòng học, {fit_final:.1f} giây")
    hs = np.arange(1, args.horizon + 1)
    X, tgt, sku, valid, base = P.origin_block(last, hs)
    pred = {**predict_all(finals, X), "hw": holt_winters(P.Y, last, hs, **best_params("hw")), **base}
    created = Raw("from_iso8601_timestamp('" + datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") + "')")
    fc_rows = []
    for meth in METHODS:
        for k in range(len(sku)):
            fc_rows.append((args.run_id, created, P.as_of, int(P.skus[sku[k]]), meth, int(hs[k // P.N]),
                            P.dates[0] + pd.Timedelta(days=int(tgt[k])), float(pred[meth][k])))

    # tầm quan trọng đặc trưng (permutation, trên mẫu 20.000 dòng học gần nhất)
    from sklearn.inspection import permutation_importance
    n_s = min(20000, len(ytr))
    pi = permutation_importance(final, Xtr[-n_s:], ytr[-n_s:], n_repeats=3, random_state=0,
                                scoring="neg_mean_absolute_error")
    fi_rows = [(args.run_id, f, float(m), float(s)) for f, m, s in
               sorted(zip(Panel.FEATURES, pi.importances_mean, pi.importances_std), key=lambda x: -x[1])]
    print("Đặc trưng quan trọng nhất: " + ", ".join(f"{f} ({m:.3f})" for _, f, m, _ in fi_rows[:6]))

    if args.dry_run:
        print("--dry-run: không ghi Trino")
        return

    # ---------------- 3. ghi kết quả
    trino.run("CREATE SCHEMA IF NOT EXISTS lakehouse.ml")
    for t, ddl in DDL.items():
        trino.run(f"CREATE TABLE IF NOT EXISTS lakehouse.ml.{t} {ddl}")
    for t in ("demand_forecast", "forecast_backtest", "forecast_backtest_daily", "feature_importance"):
        trino.run(f"DELETE FROM lakehouse.ml.{t}")
    t0 = time.time()
    trino.insert("lakehouse.ml.demand_forecast",
                 ["run_id", "created_at", "origin_date", "product_id", "method", "horizon", "forecast_date", "forecast_units"],
                 fc_rows)
    trino.insert("lakehouse.ml.forecast_backtest",
                 ["run_id", "origin_date", "product_id", "method", "actual_7d", "forecast_7d", "actual_30d",
                  "forecast_30d", "abs_err_daily_30d", "stockout_days_30d"], bt_rows)
    trino.insert("lakehouse.ml.forecast_backtest_daily",
                 ["run_id", "origin_date", "product_id", "method", "forecast_date", "horizon", "forecast_units",
                  "actual_units"], daily_rows)
    trino.insert("lakehouse.ml.feature_importance", ["run_id", "feature", "importance", "importance_std"], fi_rows)
    params = json.dumps({"model": "HistGradientBoostingRegressor", "loss": "poisson", "learning_rate": 0.05,
                         "max_iter": 400, "max_leaf_nodes": 31, "min_samples_leaf": 40, "horizon": args.horizon,
                         "train_step_days": args.train_step}, ensure_ascii=False)
    s = summary
    trino.run(f"DELETE FROM lakehouse.ml.model_runs WHERE run_id = {lit(args.run_id)}")
    trino.run("INSERT INTO lakehouse.ml.model_runs VALUES (" + ", ".join([
        lit(args.run_id), lit(created), lit(P.as_of), lit("ml_gbm"),
        lit(params), lit(P.N), lit(len(ytr)), lit(len(Panel.FEATURES)), lit(round(fit_seconds, 1)),
        lit(len(test_origins)),
        *[lit(s[m]["wape_daily"]) for m in ORIG], *[lit(s[m]["wape_30d"]) for m in ORIG],
        *[lit(s[m]["bias_30d"]) for m in ORIG], lit(best)]) + ")")
    # chỉ số so sánh 6 phương pháp vào bảng dùng chung ml.model_metrics (task m6) cho trang "Tổng hợp mô hình"
    trino.run("""CREATE TABLE IF NOT EXISTS lakehouse.ml.model_metrics (run_id VARCHAR, created_at VARCHAR, task VARCHAR,
        task_name VARCHAR, model VARCHAR, model_name VARCHAR, metric VARCHAR, value DOUBLE, is_best_model BOOLEAN,
        is_primary_metric BOOLEAN, higher_is_better BOOLEAN, n_train BIGINT, n_test BIGINT, note VARCHAR)""")
    trino.run("DELETE FROM lakehouse.ml.model_metrics WHERE task = 'm6'")
    ca = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    n_test = int(bt["product_id"].nunique() * len(test_origins))
    mrows = []
    for meth in METHODS:
        for metric in ("wape_30d", "wape_daily", "bias_30d"):
            v = s[meth][metric]
            mrows.append((args.run_id, ca, "m6", "Dự báo nhu cầu SKU × ngày", meth, METHOD_NAMES[meth], metric,
                          v, meth == best, metric == "wape_30d", False, len(ytr), n_test,
                          "backtest rolling-origin 12 ngày gốc, 30 ngày sau mỗi gốc"))
    trino.insert("lakehouse.ml.model_metrics", ["run_id", "created_at", "task", "task_name", "model", "model_name",
                                                "metric", "value", "is_best_model", "is_primary_metric",
                                                "higher_is_better", "n_train", "n_test", "note"], mrows)
    print(f"Đã ghi {len(fc_rows):,} dòng dự báo, {len(bt_rows):,} dòng backtest, {len(daily_rows):,} dòng backtest "
          f"theo ngày trong {time.time() - t0:.1f} giây. Tổng thời gian {time.time() - t_all:.1f} giây.")


if __name__ == "__main__":
    main()
