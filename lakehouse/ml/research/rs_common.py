"""
rs_common.py — hạ tầng dùng chung cho gói nghiên cứu học máy (ml/research).

Gồm:
  - Cấu hình chạy (PROFILES: quick / full), đường dẫn, seed.
  - Đọc đặc trưng đã lưu (exports/ml_features/*.parquet) + băm dữ liệu để tái lập (data hash).
  - Thống kê: bootstrap khoảng tin cậy 95%, kiểm định cặp bằng bootstrap, McNemar, Diebold–Mariano.
  - Vẽ biểu đồ (matplotlib, một phong cách thống nhất, lưu PNG 160 dpi).
  - Results: gom bảng kết quả của mọi bài toán → 1 file Excel nhiều sheet + báo cáo Markdown.

Quy ước "nghiên cứu sạch" áp dụng ở mọi bài toán:
  1. Chia train / validation / test THEO THỜI GIAN, ghi rõ ngày cắt trong báo cáo.
  2. Tinh chỉnh tham số (Optuna) CHỈ dùng train (kiểm định chéo chuỗi thời gian) hoặc validation.
  3. Tập test bị "khoá": chỉ chấm 1 lần cho cấu hình cuối cùng của mỗi mô hình.
  4. Mọi chỉ số test đi kèm khoảng tin cậy 95% (bootstrap) và so sánh có kiểm định thống kê.
"""
from __future__ import annotations

import hashlib
import json
import os
import platform
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]                    # thư mục lakehouse/
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))                          # dùng lại đặc trưng của pipeline (ml_models, ml_forecast)

DEFAULT_FEATURES = ROOT / "exports" / "ml_features"
DEFAULT_OUT = ROOT / "ml" / "research" / "outputs"
BEST_PARAMS_FILE = ROOT / "scripts" / "ml_best_params.json"

SEED = 42


@dataclass
class Profile:
    name: str
    n_trials: dict = field(default_factory=dict)              # số thử nghiệm Optuna theo mô hình
    cv_folds: int = 3
    n_boot: int = 1000                                        # số lần bootstrap
    seeds: tuple = (0, 1, 2, 3, 4)                            # lặp lại với 5 seed → trung bình ± độ lệch chuẩn
    max_train_rows: int = 250_000                             # giới hạn dòng học khi tinh chỉnh (tốc độ)
    shap_rows: int = 3000
    m6_trials: int = 20
    m6_max_rows: int = 600_000


PROFILES = {
    "quick": Profile("quick", {"logreg": 6, "rf": 4, "gbm": 8, "nb": 6, "svm": 6}, cv_folds=2, n_boot=200,
                     seeds=(0, 1, 2), max_train_rows=60_000, shap_rows=800, m6_trials=4, m6_max_rows=150_000),
    "full": Profile("full", {"logreg": 25, "rf": 15, "gbm": 40, "nb": 20, "svm": 20}, cv_folds=3, n_boot=1000,
                    seeds=(0, 1, 2, 3, 4), max_train_rows=250_000, shap_rows=3000, m6_trials=20, m6_max_rows=600_000),
}


# ============================================================================================ dữ liệu
class Features:
    """Đọc Parquet đặc trưng; ghi lại mã băm từng file để báo cáo tái lập được."""

    def __init__(self, folder: Path):
        self.dir = Path(folder)
        self.hashes: dict[str, str] = {}

    def has(self, name: str) -> bool:
        return (self.dir / f"{name}.parquet").exists()

    def get(self, name: str) -> pd.DataFrame:
        p = self.dir / f"{name}.parquet"
        if not p.exists():
            raise FileNotFoundError(f"Thiếu {p} — chạy pipeline (scripts/runsilverpay hoặc runml) để lưu đặc trưng trước")
        h = hashlib.sha256(p.read_bytes()).hexdigest()[:12]
        self.hashes[name] = h
        return pd.read_parquet(p)


def env_info() -> pd.DataFrame:
    import sklearn
    rows = [("python", platform.python_version()), ("platform", platform.platform()), ("numpy", np.__version__),
            ("pandas", pd.__version__), ("scikit-learn", sklearn.__version__)]
    for mod in ("optuna", "shap", "scipy", "statsmodels", "matplotlib"):
        try:
            rows.append((mod, __import__(mod).__version__))
        except Exception:                                      # noqa: BLE001
            rows.append((mod, "không có"))
    rows.append(("cpu", str(os.cpu_count())))
    rows.append(("seed gốc", str(SEED)))
    return pd.DataFrame(rows, columns=["thanh_phan", "phien_ban"])


def subsample(df: pd.DataFrame, n: int, seed: int = SEED) -> pd.DataFrame:
    """Lấy mẫu giữ thứ tự thời gian (cho tinh chỉnh nhanh); không lấy mẫu nếu đã nhỏ."""
    if len(df) <= n:
        return df
    return df.sample(n, random_state=seed).sort_index()


# ============================================================================================ thống kê
def bootstrap_ci(y, p, metric, n_boot=1000, seed=SEED, alpha=0.05, stratified=True):
    """Khoảng tin cậy (1−alpha) cho metric(y, p) bằng bootstrap (lấy mẫu lại có hoàn lại các quan sát test).
    stratified: lấy lại riêng lớp 0 / lớp 1 (giữ tỉ lệ lớp, ổn định với PR-AUC khi lớp dương hiếm)."""
    y = np.asarray(y)
    p = np.asarray(p)
    rng = np.random.default_rng(seed)
    point = metric(y, p)
    vals = []
    if stratified and set(np.unique(y)) <= {0, 1}:
        i1, i0 = np.where(y == 1)[0], np.where(y == 0)[0]
        for _ in range(n_boot):
            idx = np.r_[rng.choice(i1, len(i1)), rng.choice(i0, len(i0))]
            vals.append(metric(y[idx], p[idx]))
    else:
        n = len(y)
        for _ in range(n_boot):
            idx = rng.integers(0, n, n)
            vals.append(metric(y[idx], p[idx]))
    lo, hi = np.nanpercentile(vals, [100 * alpha / 2, 100 * (1 - alpha / 2)])
    return float(point), float(lo), float(hi), float(np.nanstd(vals))


def paired_bootstrap(y, p_a, p_b, metric, n_boot=1000, seed=SEED):
    """So sánh 2 mô hình trên CÙNG tập test: Δ = metric(A) − metric(B), CI 95% và p-value hai phía
    (tỉ lệ bootstrap có Δ đổi dấu × 2). Cùng chỉ số lấy mẫu cho A và B → kiểm định cặp."""
    y, p_a, p_b = map(np.asarray, (y, p_a, p_b))
    rng = np.random.default_rng(seed)
    d0 = metric(y, p_a) - metric(y, p_b)
    i1, i0 = np.where(y == 1)[0], np.where(y == 0)[0]
    ds = []
    for _ in range(n_boot):
        idx = np.r_[rng.choice(i1, len(i1)), rng.choice(i0, len(i0))] if len(i1) and len(i0) else \
            rng.integers(0, len(y), len(y))
        ds.append(metric(y[idx], p_a[idx]) - metric(y[idx], p_b[idx]))
    ds = np.asarray(ds)
    lo, hi = np.percentile(ds, [2.5, 97.5])
    p = 2 * min((ds <= 0).mean(), (ds >= 0).mean())
    return float(d0), float(lo), float(hi), float(min(1.0, max(p, 1.0 / n_boot)))


def mcnemar(y, pred_a, pred_b):
    """Kiểm định McNemar (có hiệu chỉnh liên tục) cho 2 bộ phân loại trên cùng tập test."""
    from scipy.stats import chi2
    y, a, b = map(np.asarray, (y, pred_a, pred_b))
    ca, cb = a == y, b == y
    n01, n10 = int((ca & ~cb).sum()), int((~ca & cb).sum())
    if n01 + n10 == 0:
        return 0.0, 1.0, n01, n10
    stat = (abs(n01 - n10) - 1) ** 2 / (n01 + n10)
    return float(stat), float(1 - chi2.cdf(stat, 1)), n01, n10


def diebold_mariano(e_a, e_b, h=1, power=1):
    """Kiểm định Diebold–Mariano (bản hiệu chỉnh mẫu nhỏ Harvey-Leybourne-Newbold, 1997).
    e_a, e_b: chuỗi sai số theo thời gian (vd sai số tổng 30 ngày mỗi ngày gốc). H0: hai dự báo chính xác như nhau.
    DM < 0 → A tốt hơn B. Phương sai dài hạn dùng Newey–West với độ trễ h−1."""
    from scipy.stats import t as tdist
    e_a, e_b = np.asarray(e_a, float), np.asarray(e_b, float)
    d = np.abs(e_a) ** power - np.abs(e_b) ** power
    n = len(d)
    if n < 3 or np.allclose(d, d[0]):
        return float("nan"), float("nan")
    dbar = d.mean()
    gamma = [np.mean((d[k:] - dbar) * (d[:n - k] - dbar)) for k in range(h)]
    var = (gamma[0] + 2 * sum(gamma[1:])) / n
    if var <= 0:
        return float("nan"), float("nan")
    dm = dbar / np.sqrt(var)
    k = np.sqrt((n + 1 - 2 * h + h * (h - 1) / n) / n)
    dm_hln = dm * k
    p = 2 * (1 - tdist.cdf(abs(dm_hln), df=n - 1))
    return float(dm_hln), float(p)


def holm(pvals: list[float]) -> list[float]:
    """Hiệu chỉnh Holm–Bonferroni cho nhiều so sánh."""
    p = np.asarray(pvals, float)
    order = np.argsort(p)
    m = len(p)
    adj = np.empty(m)
    run = 0.0
    for rank, i in enumerate(order):
        run = max(run, min(1.0, (m - rank) * p[i]))
        adj[i] = run
    return adj.tolist()


# ============================================================================================ chỉ số phân loại
def pr_auc(y, p):
    from sklearn.metrics import average_precision_score
    return average_precision_score(y, p) if 0 < np.mean(y) < 1 else np.nan


def roc_auc(y, p):
    from sklearn.metrics import roc_auc_score
    return roc_auc_score(y, p) if 0 < np.mean(y) < 1 else np.nan


def lift_at(y, p, top=0.10):
    y, p = np.asarray(y), np.asarray(p)
    k = max(1, int(round(len(y) * top)))
    base = y.mean()
    return y[np.argsort(-p)[:k]].mean() / base if base else np.nan


def brier(y, p):
    return float(np.mean((np.asarray(p, float) - np.asarray(y, float)) ** 2))


def ece(y, p, bins=10):
    """Expected Calibration Error (chia 10 khoảng theo phân vị điểm)."""
    y, p = np.asarray(y, float), np.asarray(p, float)
    q = np.unique(np.quantile(p, np.linspace(0, 1, bins + 1)))
    idx = np.clip(np.searchsorted(q, p, side="right") - 1, 0, len(q) - 2)
    e = 0.0
    for b in range(len(q) - 1):
        m = idx == b
        if m.any():
            e += m.mean() * abs(y[m].mean() - p[m].mean())
    return float(e)


CLF_METRICS = {"pr_auc": pr_auc, "roc_auc": roc_auc, "lift_top10": lift_at, "brier": brier}


# ============================================================================================ biểu đồ
COLORS = ["#2F6DB5", "#D9822B", "#3A9E6F", "#B5485A", "#7A5CC2", "#8A8F98", "#C2A13A"]
INK, MUTED, GRID = "#1F2328", "#5B6270", "#E3E6EA"


def plt_setup():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({
        "figure.dpi": 110, "savefig.dpi": 160, "font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold",
        "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.spines.top": False,
        "axes.spines.right": False, "legend.frameon": False, "axes.prop_cycle": matplotlib.cycler(color=COLORS),
        "lines.linewidth": 2.0, "font.family": "DejaVu Sans",
    })
    return plt


def savefig(fig, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(path, bbox_inches="tight", facecolor="white")
    import matplotlib.pyplot as plt
    plt.close(fig)
    return path


# ============================================================================================ gom kết quả
class Results:
    """Sổ ghi kết quả của 1 lần chạy nghiên cứu. Mỗi bài toán thêm bảng vào các 'sheet' chung,
    cuối cùng ghi ra ket_qua_ML.xlsx (định dạng sẵn) và best_params.json."""

    SHEETS = {
        "tong_hop": "Tổng hợp: chỉ số test của mô hình cuối, CI 95%",
        "so_sanh_mo_hinh": "Mọi mô hình × chỉ số trên test (kèm CI 95%, trung bình ± SD qua các seed)",
        "kiem_dinh": "Kiểm định thống kê giữa mô hình tốt nhất và các mô hình khác",
        "trials": "Toàn bộ thử nghiệm Optuna (tham số → điểm validation)",
        "do_nhay_tham_so": "Ảnh hưởng của từng tham số (importance Optuna / quét tham số)",
        "best_params": "Tham số tốt nhất của từng mô hình",
        "ablation": "Bỏ từng nhóm đặc trưng → điểm thay đổi",
        "learning_curve": "Điểm theo kích thước tập học",
        "calibration": "Độ tin cậy xác suất (trước / sau hiệu chỉnh)",
        "phan_khuc": "Hiệu năng theo phân khúc (kênh, thanh toán, vùng…)",
        "giai_thich": "Giải thích mô hình: SHAP trung bình |giá trị| / hệ số / permutation importance",
        "nguong": "Precision / Recall / F1 theo ngưỡng",
        "do_nhay_bai_toan_nhe": "Phân tích độ nhạy cho M2, M5, M7, M8, M9",
        "chia_du_lieu": "Mốc chia train / validation / test và kích thước",
        "kiem_tra_ro_ri": "Kiểm tra rò rỉ nhãn: AUC của từng đặc trưng đứng một mình (> 0,85 là đáng ngờ)",
        "moi_truong": "Phiên bản thư viện, mã băm dữ liệu (tái lập)",
    }

    def __init__(self, out: Path, profile: Profile):
        self.out = Path(out)
        self.out.mkdir(parents=True, exist_ok=True)
        self.profile = profile
        self.tables: dict[str, list[pd.DataFrame]] = {k: [] for k in self.SHEETS}
        self.best_params: dict = {}
        self.started = time.time()

    def add(self, sheet: str, task: str, df: pd.DataFrame):
        if df is None or len(df) == 0:
            return
        df = df.copy()
        if "task" in df.columns:
            df = df.drop(columns="task")
        df.insert(0, "task", task)
        self.tables[sheet].append(df)

    def set_best(self, task: str, model: str, params: dict):
        self.best_params.setdefault(task, {})[model] = {k: (v.item() if hasattr(v, "item") else v)
                                                        for k, v in params.items()}

    def frame(self, sheet: str) -> pd.DataFrame:
        return pd.concat(self.tables[sheet], ignore_index=True) if self.tables[sheet] else pd.DataFrame()

    def write_excel(self, features: Features):
        from openpyxl.styles import Alignment, Font, PatternFill
        from openpyxl.utils import get_column_letter
        env = env_info()
        env = pd.concat([env, pd.DataFrame([(f"data:{k}", v) for k, v in sorted(features.hashes.items())],
                                           columns=env.columns),
                         pd.DataFrame([("profile", self.profile.name),
                                       ("thoi_gian_chay_giay", f"{time.time() - self.started:,.0f}")],
                                      columns=env.columns)])
        self.tables["moi_truong"] = [env.assign(task="chung")[["task", "thanh_phan", "phien_ban"]]]
        path = self.out / "ket_qua_ML.xlsx"
        head_fill = PatternFill("solid", fgColor="1F3A5F")
        with pd.ExcelWriter(path, engine="openpyxl") as xw:
            readme = pd.DataFrame([(k, v) for k, v in self.SHEETS.items()], columns=["sheet", "noi_dung"])
            readme.to_excel(xw, sheet_name="doc_truoc", index=False)
            for sheet in self.SHEETS:
                df = self.frame(sheet)
                if df.empty:
                    df = pd.DataFrame({"ghi_chu": ["(không có dữ liệu ở lần chạy này)"]})
                df.to_excel(xw, sheet_name=sheet[:31], index=False)
            for ws in xw.book.worksheets:
                ws.freeze_panes = "A2"
                for c in ws[1]:
                    c.font = Font(bold=True, color="FFFFFF")
                    c.fill = head_fill
                    c.alignment = Alignment(vertical="center", wrap_text=True)
                for i, col in enumerate(ws.iter_cols(min_row=1, max_row=min(ws.max_row, 300)), start=1):
                    width = max(len(str(c.value)) if c.value is not None else 0 for c in col)
                    ws.column_dimensions[get_column_letter(i)].width = min(max(10, width + 2), 60)
                    for c in col[1:]:
                        if isinstance(c.value, float):
                            c.number_format = "0.0000" if abs(c.value) < 100 else "#,##0.0"
                ws.auto_filter.ref = ws.dimensions
        return path

    def write_best_params(self):
        payload = {"_ghi_chu": "Sinh bởi ml/research/run_research.py — pipeline (ml_models / ml_forecast) đọc file này "
                               "nếu tồn tại để dùng tham số đã tinh chỉnh. Xoá file để quay về tham số mặc định.",
                   "_profile": self.profile.name, "_created": time.strftime("%Y-%m-%d %H:%M:%S"), **self.best_params}
        (self.out / "best_params.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), "utf-8")
        return self.out / "best_params.json"


# ============================================================================================ báo cáo Markdown
def fmt(v, nd=4):
    if v is None or (isinstance(v, float) and not np.isfinite(v)):
        return "–"
    if isinstance(v, (int, np.integer)):
        return f"{int(v):,}"
    if isinstance(v, (float, np.floating)):
        if float(v).is_integer() and abs(v) >= 100:
            return f"{int(v):,}"
        return f"{v:,.{nd}f}"
    return str(v).replace("|", "\\|")


def md_table(df: pd.DataFrame, nd=4, max_rows=40) -> str:
    if df is None or df.empty:
        return "_(không có dữ liệu)_\n"
    d = df.head(max_rows)
    head = "| " + " | ".join(map(str, d.columns)) + " |"
    sep = "|" + "|".join("---" for _ in d.columns) + "|"
    rows = ["| " + " | ".join(fmt(v, nd) for v in r) + " |" for r in d.itertuples(index=False)]
    more = f"\n_… còn {len(df) - max_rows} dòng, xem Excel._" if len(df) > max_rows else ""
    return "\n".join([head, sep, *rows]) + more + "\n"


class Report:
    """Tích luỹ nội dung báo cáo Markdown của 1 bài toán."""

    def __init__(self, task: str, title: str, out: Path):
        self.task, self.title, self.out = task, title, Path(out)
        self.parts: list[str] = [f"# {task.upper()} — {title}\n"]

    def h(self, text, level=2):
        self.parts.append(f"\n{'#' * level} {text}\n")

    def p(self, text):
        self.parts.append(text.strip() + "\n")

    def table(self, df, nd=4, max_rows=40):
        self.parts.append(md_table(df, nd, max_rows))

    def fig(self, path: Path, caption: str):
        rel = os.path.relpath(path, self.out)
        self.parts.append(f"\n![{caption}]({rel.replace(os.sep, '/')})\n\n*Hình: {caption}*\n")

    def write(self) -> Path:
        p = self.out / f"report_{self.task}.md"
        p.write_text("\n".join(self.parts), "utf-8")
        return p


def leakage_audit(df: pd.DataFrame, y: str, cat: list, num: list, threshold: float = 0.85) -> pd.DataFrame:
    """AUC của từng đặc trưng dùng một mình để đoán nhãn (trên train). Đặc trưng nào gần như "đoán trúng" nhãn
    thường là dấu hiệu rò rỉ (thông tin chỉ có SAU khi biết kết quả). Phân loại: mã hoá bằng tỉ lệ nhãn của nhóm."""
    from sklearn.metrics import roc_auc_score
    rows = []
    yy = df[y].to_numpy()
    for c in num + cat:
        x = df[c]
        if c in cat:
            x = x.fillna("NA").astype(str).map(df.groupby(x.fillna("NA").astype(str))[y].mean())
        x = pd.to_numeric(x, errors="coerce")
        x = x.fillna(x.median() if x.notna().any() else 0).to_numpy()
        try:
            a = roc_auc_score(yy, x)
        except ValueError:
            continue
        a = max(a, 1 - a)
        rows.append({"dac_trung": c, "loai": "phân loại" if c in cat else "số", "auc_mot_minh": a,
                     "canh_bao": "NGHI RÒ RỈ" if a >= threshold else ""})
    return pd.DataFrame(rows).sort_values("auc_mot_minh", ascending=False).reset_index(drop=True)


def log(msg: str):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)
