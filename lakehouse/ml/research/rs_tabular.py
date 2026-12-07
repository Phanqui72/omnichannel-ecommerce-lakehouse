"""
rs_tabular.py — "bộ khung nghiên cứu" cho bài toán PHÂN LOẠI NHỊ PHÂN trên dữ liệu bảng (dùng cho M1 và M3).

Quy trình (giống nhau cho M1, M3 → so sánh được, viết báo cáo thống nhất):
  1. Tinh chỉnh tham số bằng Optuna (TPE sampler, seed cố định) cho 3 mô hình: Logistic Regression, Random Forest,
     Gradient Boosting (HistGB). Hàm mục tiêu = PR-AUC trung bình qua k fold kiểm định chéo TRÊN TẬP TRAIN
     (M1: TimeSeriesSplit mở rộng dần — không dùng tương lai; M3: StratifiedKFold vì mọi đặc trưng đã chốt tại 1 mốc).
  2. Học lại mỗi mô hình với tham số tốt nhất trên TOÀN BỘ train → chấm validation → chọn mô hình,
     hiệu chỉnh xác suất (isotonic / Platt) và chọn ngưỡng trên validation.
  3. Mở tập TEST một lần: chỉ số + CI 95% bootstrap, trung bình ± SD qua nhiều seed, kiểm định cặp (paired bootstrap,
     hiệu chỉnh Holm), so với mô hình nền (baseline).
  4. Phân tích thêm (chỉ dùng train / validation, KHÔNG đụng test): ablation nhóm đặc trưng, learning curve.
  5. Giải thích: SHAP (mô hình cây) / hệ số chuẩn hoá (Logistic), hiệu năng theo phân khúc trên test.
"""
from __future__ import annotations

import time
import warnings

import numpy as np
import pandas as pd

from rs_common import (SEED, CLF_METRICS, Profile, Report, Results, bootstrap_ci, brier, ece, holm, lift_at, log,
                       paired_bootstrap, plt_setup, pr_auc, roc_auc, savefig, subsample, COLORS)

warnings.filterwarnings("ignore")

MODEL_NAMES = {"logreg": "Logistic Regression", "rf": "Random Forest", "gbm": "Gradient Boosting (HistGB)"}


# ============================================================================================ mô hình + không gian tham số
def suggest(trial, key):
    if key == "logreg":
        return {"C": trial.suggest_float("C", 1e-3, 20.0, log=True),
                "class_weight": trial.suggest_categorical("class_weight", ["balanced", "none"])}
    if key == "rf":
        return {"n_estimators": trial.suggest_int("n_estimators", 100, 400, step=50),
                "max_depth": trial.suggest_int("max_depth", 4, 24),
                "min_samples_leaf": trial.suggest_int("min_samples_leaf", 5, 150, log=True),
                "max_features": trial.suggest_categorical("max_features", ["sqrt", "0.3", "0.5"]),
                "class_weight": trial.suggest_categorical("class_weight", ["balanced_subsample", "none"])}
    if key == "gbm":
        return {"learning_rate": trial.suggest_float("learning_rate", 0.01, 0.3, log=True),
                "max_iter": trial.suggest_int("max_iter", 100, 700, step=50),
                "max_leaf_nodes": trial.suggest_int("max_leaf_nodes", 8, 128, log=True),
                "min_samples_leaf": trial.suggest_int("min_samples_leaf", 10, 400, log=True),
                "l2_regularization": trial.suggest_float("l2_regularization", 1e-4, 10.0, log=True),
                "max_features": trial.suggest_float("max_features", 0.3, 1.0)}
    raise KeyError(key)


DEFAULTS = {   # tham số mặc định của pipeline hiện tại (scripts/ml_models.py) — dùng làm "trước tinh chỉnh"
    "logreg": {"C": 1.0, "class_weight": "balanced"},
    "rf": {"n_estimators": 200, "max_depth": 0, "min_samples_leaf": 20, "max_features": "sqrt",
           "class_weight": "balanced_subsample"},
    "gbm": {"learning_rate": 0.06, "max_iter": 300, "max_leaf_nodes": 31, "min_samples_leaf": 50,
            "l2_regularization": 1.0, "max_features": 1.0},
}


def build(key, params, cat, num, seed=SEED):
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from ml_models import make_tabular
    p = dict(params)
    if key == "logreg":
        cw = None if p.get("class_weight") == "none" else p.get("class_weight")
        return make_pipeline(make_tabular(cat, num), LogisticRegression(C=p["C"], class_weight=cw, max_iter=3000))
    if key == "rf":
        mf = p["max_features"]
        mf = float(mf) if mf not in ("sqrt", "log2") else mf
        cw = None if p.get("class_weight") == "none" else p.get("class_weight")
        return RandomForestClassifier(n_estimators=p["n_estimators"], max_depth=p["max_depth"] or None,
                                      min_samples_leaf=p["min_samples_leaf"], max_features=mf, class_weight=cw,
                                      max_samples=0.6, n_jobs=-1, random_state=seed)
    if key == "gbm":
        return HistGradientBoostingClassifier(learning_rate=p["learning_rate"], max_iter=p["max_iter"],
                                              max_leaf_nodes=p["max_leaf_nodes"],
                                              min_samples_leaf=p["min_samples_leaf"],
                                              l2_regularization=p["l2_regularization"],
                                              max_features=p.get("max_features", 1.0), random_state=seed)
    raise KeyError(key)


class Design:
    """Chuyển DataFrame → ma trận cho từng loại mô hình (giữ bảng mã phân loại cố định theo train)."""

    def __init__(self, train: pd.DataFrame, cat, num):
        from ml_models import tree_matrix
        self.cat, self.num = list(cat), list(num)
        self._tm = tree_matrix
        _, self.cats = tree_matrix(train, self.cat, self.num)

    def X(self, key, df):
        if key == "logreg":
            return df[self.cat + self.num]
        X, _ = self._tm(df, self.cat, self.num, self.cats)
        return X.fillna(-999) if key == "rf" else X


def fit_predict(key, params, design: Design, tr, te, y, seed=SEED):
    m = build(key, params, design.cat, design.num, seed)
    m.fit(design.X(key, tr), tr[y])
    return m, m.predict_proba(design.X(key, te))[:, 1]


# ============================================================================================ quy trình chính
def run_binary_study(R: Results, prof: Profile, rep: Report, task: str, tr: pd.DataFrame, va: pd.DataFrame,
                     te: pd.DataFrame, y: str, cat: list, num: list, groups: dict, segments: list,
                     baselines: dict, cv: str = "time", date_col: str | None = None, figdir=None):
    """Chạy toàn bộ nghiên cứu cho 1 bài toán phân loại. Trả dict tóm tắt."""
    import optuna
    from sklearn.model_selection import StratifiedKFold, TimeSeriesSplit
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    plt = plt_setup()
    fig_paths = {}

    # ---------------------------------------------------------------- 1. Optuna trên train (CV)
    tune = subsample(tr, prof.max_train_rows)
    if cv == "time":
        tune = tune.sort_values(date_col)
        splits = list(TimeSeriesSplit(n_splits=prof.cv_folds).split(tune))
    else:
        splits = list(StratifiedKFold(n_splits=prof.cv_folds, shuffle=True, random_state=SEED).split(tune, tune[y]))
    design_tune = Design(tune, cat, num)
    trials_rows, best_params, studies, imp_rows = [], {}, {}, []
    for key in MODEL_NAMES:
        n_trials = prof.n_trials.get(key, 10)
        t0 = time.time()

        def objective(trial, key=key):
            params = suggest(trial, key)
            scores = []
            for k, (a, b) in enumerate(splits):
                ta, tb = tune.iloc[a], tune.iloc[b]
                if ta[y].nunique() < 2 or tb[y].nunique() < 2:
                    continue
                _, p = fit_predict(key, params, design_tune, ta, tb, y)
                scores.append(pr_auc(tb[y].to_numpy(), p))
                trial.report(float(np.mean(scores)), k)
                if trial.should_prune():
                    raise optuna.TrialPruned()
            return float(np.mean(scores))

        study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED),
                                    pruner=optuna.pruners.MedianPruner(n_startup_trials=4, n_warmup_steps=0))
        study.enqueue_trial({k: v for k, v in DEFAULTS[key].items()
                             if k not in ("max_depth",) or v})          # trial 0 = tham số mặc định của pipeline
        study.optimize(objective, n_trials=n_trials, show_progress_bar=False)
        studies[key] = study
        best_params[key] = {**DEFAULTS[key], **study.best_params}
        default_score = study.trials[0].value if study.trials[0].value is not None else np.nan
        log(f"  {task} · Optuna {MODEL_NAMES[key]}: {n_trials} thử nghiệm, PR-AUC CV mặc định {default_score:.4f} "
            f"→ tốt nhất {study.best_value:.4f} ({time.time() - t0:,.0f} giây)")
        for t in study.trials:
            trials_rows.append({"model": key, "trial": t.number, "state": t.state.name, "pr_auc_cv": t.value,
                                "seconds": (t.duration.total_seconds() if t.duration else None),
                                **{f"p_{k}": v for k, v in t.params.items()}})
        try:
            imp = optuna.importance.get_param_importances(study)
            imp_rows += [{"model": key, "tham_so": k, "importance": v} for k, v in imp.items()]
        except Exception:                                                 # noqa: BLE001 (quá ít trial)
            pass
        R.set_best(task, key, best_params[key])
    R.add("trials", task, pd.DataFrame(trials_rows))
    R.add("do_nhay_tham_so", task, pd.DataFrame(imp_rows))
    R.add("best_params", task, pd.DataFrame([{"model": k, **v} for k, v in best_params.items()]).astype(str))

    # biểu đồ lịch sử tối ưu + mức quan trọng tham số
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
    for i, (key, st) in enumerate(studies.items()):
        vals = [t.value for t in st.trials if t.value is not None]
        axes[0].plot(range(1, len(vals) + 1), np.maximum.accumulate(vals), label=MODEL_NAMES[key], color=COLORS[i])
        axes[0].scatter(range(1, len(vals) + 1), vals, s=10, alpha=0.35, color=COLORS[i])
    axes[0].set(title="Lịch sử tối ưu Optuna (PR-AUC CV trên train)", xlabel="Thử nghiệm", ylabel="PR-AUC")
    axes[0].legend()
    if imp_rows:
        im = pd.DataFrame(imp_rows)
        im["label"] = im["model"] + " · " + im["tham_so"]
        im = im.sort_values("importance")
        axes[1].barh(im["label"], im["importance"], color=[COLORS[list(MODEL_NAMES).index(m)] for m in im["model"]])
        axes[1].set(title="Mức ảnh hưởng của tham số (fANOVA)", xlabel="Importance")
    fig_paths["optuna"] = savefig(fig, figdir / f"{task}_01_optuna.png")

    # ---------------------------------------------------------------- 2. học trên train → validation (chọn mô hình)
    design = Design(tr, cat, num)
    val_scores, val_pred, models_tr = {}, {}, {}
    for key in MODEL_NAMES:
        m, p = fit_predict(key, best_params[key], design, tr, va, y)
        models_tr[key], val_pred[key] = m, p
        val_scores[key] = pr_auc(va[y].to_numpy(), p)
    _, p_def = fit_predict("gbm", DEFAULTS["gbm"], design, tr, va, y)
    best = max(val_scores, key=val_scores.get)
    log(f"  {task} · validation PR-AUC: " + ", ".join(f"{k} {v:.4f}" for k, v in val_scores.items())
        + f" → chọn {best}")

    # ---------------------------------------------------------------- 3. TEST (mở 1 lần)
    yt = te[y].to_numpy()
    test_pred = {k: models_tr[k].predict_proba(design.X(k, te))[:, 1] for k in MODEL_NAMES}
    for name, col in baselines.items():                                  # baseline: điểm có sẵn, không học
        test_pred[name] = te[col].fillna(te[col].median() if te[col].notna().any() else 0).to_numpy(float)
    rows = []
    for k, p in test_pred.items():
        for mname, fn in CLF_METRICS.items():
            if mname == "brier" and (p.min() < 0 or p.max() > 1):
                continue
            pt, lo, hi, sd = bootstrap_ci(yt, p, fn, n_boot=prof.n_boot)
            rows.append({"model": k, "ten_mo_hinh": MODEL_NAMES.get(k, k), "metric": mname, "value": pt,
                         "ci_low": lo, "ci_high": hi, "boot_sd": sd})
    cmp = pd.DataFrame(rows)
    # nhiều seed (chỉ mô hình có ngẫu nhiên)
    seed_rows = []
    for k in ("rf", "gbm"):
        vals = []
        for s in prof.seeds:
            _, p = fit_predict(k, best_params[k], design, tr, te, y, seed=s)
            vals.append(pr_auc(yt, p))
        seed_rows.append({"model": k, "pr_auc_mean": np.mean(vals), "pr_auc_sd": np.std(vals, ddof=1) if len(vals) > 1 else 0,
                          "n_seeds": len(vals)})
    seed_rows.append({"model": "logreg", "pr_auc_mean": pr_auc(yt, test_pred["logreg"]), "pr_auc_sd": 0.0,
                      "n_seeds": 1})
    seeds_df = pd.DataFrame(seed_rows)
    cmp = cmp.merge(seeds_df.rename(columns={"pr_auc_mean": "seed_mean", "pr_auc_sd": "seed_sd"})
                    .assign(metric="pr_auc"), on=["model", "metric"], how="left")
    base_rate = float(yt.mean())
    cmp = pd.concat([cmp, pd.DataFrame([{"model": "random", "ten_mo_hinh": "Ngẫu nhiên (tỉ lệ nền)", "metric": "pr_auc",
                                         "value": base_rate, "ci_low": base_rate, "ci_high": base_rate}])])
    R.add("so_sanh_mo_hinh", task, cmp)

    # kiểm định cặp: best vs mọi mô hình / baseline khác
    tests = []
    for k in test_pred:
        if k == best:
            continue
        d, lo, hi, p = paired_bootstrap(yt, test_pred[best], test_pred[k], pr_auc, n_boot=prof.n_boot)
        tests.append({"so_sanh": f"{best} − {k}", "metric": "pr_auc", "delta": d, "ci_low": lo, "ci_high": hi,
                      "p_value": p, "kiem_dinh": "paired bootstrap (phân tầng theo lớp)"})
    if tests:
        adj = holm([t["p_value"] for t in tests])
        for t, a in zip(tests, adj):
            t["p_holm"] = a
            t["ket_luan"] = "khác biệt có ý nghĩa (α=0,05)" if a < 0.05 else "chưa đủ bằng chứng khác biệt"
    tests_df = pd.DataFrame(tests)
    R.add("kiem_dinh", task, tests_df)

    # ROC / PR trên test
    from sklearn.metrics import precision_recall_curve, roc_curve
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    for i, k in enumerate(MODEL_NAMES):
        fpr, tpr, _ = roc_curve(yt, test_pred[k])
        axes[0].plot(fpr, tpr, label=f"{MODEL_NAMES[k]} ({roc_auc(yt, test_pred[k]):.3f})", color=COLORS[i])
        pr, rc, _ = precision_recall_curve(yt, test_pred[k])
        axes[1].plot(rc, pr, label=f"{MODEL_NAMES[k]} ({pr_auc(yt, test_pred[k]):.3f})", color=COLORS[i])
    axes[0].plot([0, 1], [0, 1], ls="--", color="#999", lw=1)
    axes[1].axhline(base_rate, ls="--", color="#999", lw=1, label=f"Tỉ lệ nền ({base_rate:.3f})")
    axes[0].set(title="ROC trên tập test", xlabel="Tỉ lệ dương tính giả", ylabel="Tỉ lệ dương tính thật")
    axes[1].set(title="Precision–Recall trên tập test", xlabel="Recall", ylabel="Precision")
    axes[0].legend(fontsize=8)
    axes[1].legend(fontsize=8)
    fig_paths["roc_pr"] = savefig(fig, figdir / f"{task}_02_roc_pr.png")

    # so sánh PR-AUC có CI
    pc = cmp[cmp["metric"] == "pr_auc"].sort_values("value")
    fig, ax = plt.subplots(figsize=(8, 0.45 * len(pc) + 1.2))
    ax.barh(pc["ten_mo_hinh"], pc["value"], color=[COLORS[0] if m == best else "#9DB5D6" for m in pc["model"]])
    ax.errorbar(pc["value"], np.arange(len(pc)), xerr=[pc["value"] - pc["ci_low"], pc["ci_high"] - pc["value"]],
                fmt="none", ecolor="#333", capsize=3, lw=1)
    for yv, (v, h) in enumerate(zip(pc["value"], pc["ci_high"])):
        ax.text(max(v, h), yv, f"  {v:.3f}", va="center", fontsize=8)
    ax.set(title="PR-AUC trên test, CI 95% (bootstrap)", xlabel="PR-AUC")
    fig_paths["cmp"] = savefig(fig, figdir / f"{task}_03_so_sanh_ci.png")

    # ---------------------------------------------------------------- 4. hiệu chỉnh xác suất + ngưỡng (fit trên validation)
    from sklearn.isotonic import IsotonicRegression
    from sklearn.linear_model import LogisticRegression
    pv, pt_raw = val_pred[best], test_pred[best]
    iso = IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1).fit(pv, va[y])
    platt = LogisticRegression().fit(pv.reshape(-1, 1), va[y])
    cal_pred = {"chua_hieu_chinh": pt_raw, "isotonic": iso.predict(pt_raw),
                "platt": platt.predict_proba(pt_raw.reshape(-1, 1))[:, 1]}
    cal_rows = [{"model": best, "cach": k, "brier": brier(yt, v), "ece": ece(yt, v), "pr_auc": pr_auc(yt, v),
                 "tb_du_doan": float(np.mean(v)), "ti_le_thuc": base_rate} for k, v in cal_pred.items()]
    R.add("calibration", task, pd.DataFrame(cal_rows))
    fig, ax = plt.subplots(figsize=(5.2, 4.6))
    for i, (k, v) in enumerate(cal_pred.items()):
        q = pd.qcut(pd.Series(v).rank(method="first"), 10, labels=False)
        g = pd.DataFrame({"p": v, "y": yt, "q": q}).groupby("q").mean()
        ax.plot(g["p"], g["y"], marker="o", ms=4, label=f"{k} (ECE {ece(yt, v):.3f})", color=COLORS[i])
    lim = max(0.05, float(np.max([np.quantile(v, 0.99) for v in cal_pred.values()])))
    ax.plot([0, lim], [0, lim], ls="--", color="#999", lw=1)
    ax.set(title=f"Biểu đồ độ tin cậy – {MODEL_NAMES[best]}", xlabel="Xác suất dự đoán (TB nhóm)",
           ylabel="Tỉ lệ thực tế")
    ax.legend(fontsize=8)
    fig_paths["calib"] = savefig(fig, figdir / f"{task}_04_calibration.png")

    # ngưỡng: chọn trên validation (F1 lớn nhất, dùng xác suất đã hiệu chỉnh isotonic), áp lên test
    from sklearn.metrics import confusion_matrix, f1_score, precision_score, recall_score
    pv_cal = iso.predict(pv)
    grid = np.unique(np.quantile(pv_cal, np.linspace(0.5, 0.995, 60)))
    f1s = [f1_score(va[y], pv_cal >= t, zero_division=0) for t in grid]
    thr = float(grid[int(np.argmax(f1s))]) if len(grid) else 0.5
    pt_cal = cal_pred["isotonic"]
    thr_rows = []
    for t in np.unique(np.quantile(pt_cal, np.linspace(0.3, 0.995, 40))):
        pr_ = pt_cal >= t
        thr_rows.append({"nguong": t, "ti_le_canh_bao": pr_.mean(),
                         "precision": precision_score(yt, pr_, zero_division=0),
                         "recall": recall_score(yt, pr_, zero_division=0), "f1": f1_score(yt, pr_, zero_division=0)})
    thr_df = pd.DataFrame(thr_rows)
    R.add("nguong", task, thr_df.assign(model=best, nguong_chon_tren_val=thr))
    cm = confusion_matrix(yt, pt_cal >= thr)
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    axes[0].plot(thr_df["nguong"], thr_df["precision"], label="Precision")
    axes[0].plot(thr_df["nguong"], thr_df["recall"], label="Recall")
    axes[0].plot(thr_df["nguong"], thr_df["f1"], label="F1")
    axes[0].axvline(thr, ls="--", color="#666", lw=1, label=f"Ngưỡng chọn trên val ({thr:.3f})")
    axes[0].set(title="Precision / Recall / F1 theo ngưỡng (test)", xlabel="Ngưỡng xác suất (đã hiệu chỉnh)")
    axes[0].legend(fontsize=8)
    axes[1].imshow(cm, cmap="Blues")
    for (i, j), v in np.ndenumerate(cm):
        axes[1].text(j, i, f"{v:,}", ha="center", va="center", color="#111" if v < cm.max() * 0.6 else "white")
    axes[1].set(xticks=[0, 1], yticks=[0, 1], xticklabels=["Dự đoán 0", "Dự đoán 1"],
                yticklabels=["Thực tế 0", "Thực tế 1"], title="Ma trận nhầm lẫn tại ngưỡng chọn")
    axes[1].grid(False)
    fig_paths["thr"] = savefig(fig, figdir / f"{task}_05_nguong.png")

    # ---------------------------------------------------------------- 5. ablation + learning curve (train → validation)
    ab_rows = []
    full_val = val_scores[best]
    for g, cols in groups.items():
        cat2 = [c for c in cat if c not in cols]
        num2 = [c for c in num if c not in cols]
        if not cat2 and not num2:
            continue
        d2 = Design(tr, cat2, num2)
        _, p = fit_predict(best, best_params[best], d2, tr, va, y)
        s = pr_auc(va[y].to_numpy(), p)
        ab_rows.append({"nhom_bo_di": g, "so_cot": len(cols), "pr_auc_val": s, "delta_vs_day_du": s - full_val})
    ab = pd.DataFrame(ab_rows).sort_values("delta_vs_day_du")
    R.add("ablation", task, ab.assign(model=best, pr_auc_day_du=full_val))
    if len(ab):
        fig, ax = plt.subplots(figsize=(8, 0.45 * len(ab) + 1.2))
        ax.barh(ab["nhom_bo_di"], ab["delta_vs_day_du"],
                color=[COLORS[3] if v < 0 else COLORS[2] for v in ab["delta_vs_day_du"]])
        ax.axvline(0, color="#333", lw=1)
        ax.set(title=f"Ablation: bỏ nhóm đặc trưng → ΔPR-AUC (validation, {MODEL_NAMES[best]})",
               xlabel="ΔPR-AUC (âm = nhóm đó có ích)")
        fig_paths["ablation"] = savefig(fig, figdir / f"{task}_06_ablation.png")

    lc_rows = []
    trs = tr.sort_values(date_col) if date_col else tr
    for frac in (0.1, 0.2, 0.4, 0.6, 0.8, 1.0):
        part = trs.iloc[-max(200, int(len(trs) * frac)):] if date_col else trs.sample(frac=frac, random_state=SEED)
        if part[y].nunique() < 2:
            continue
        m, p = fit_predict(best, best_params[best], Design(part, cat, num), part, va, y)
        p_in = m.predict_proba(Design(part, cat, num).X(best, part))[:, 1]
        lc_rows.append({"ti_le_train": frac, "so_dong": len(part), "pr_auc_train": pr_auc(part[y].to_numpy(), p_in),
                        "pr_auc_val": pr_auc(va[y].to_numpy(), p)})
    lc = pd.DataFrame(lc_rows)
    R.add("learning_curve", task, lc.assign(model=best))
    fig, ax = plt.subplots(figsize=(6.5, 4))
    ax.plot(lc["so_dong"], lc["pr_auc_train"], marker="o", label="Train (trong mẫu)")
    ax.plot(lc["so_dong"], lc["pr_auc_val"], marker="o", label="Validation")
    ax.set(title=f"Learning curve – {MODEL_NAMES[best]}", xlabel="Số dòng học" + (" (gần nhất)" if date_col else ""),
           ylabel="PR-AUC")
    ax.legend()
    fig_paths["lc"] = savefig(fig, figdir / f"{task}_07_learning_curve.png")

    # ---------------------------------------------------------------- 6. giải thích + phân khúc (test)
    expl = explain(best, models_tr[best], design, te, y, prof, figdir / f"{task}_08_giai_thich.png", plt)
    if expl is not None:
        R.add("giai_thich", task, expl.assign(model=best))
        fig_paths["shap"] = figdir / f"{task}_08_giai_thich.png"
    seg_rows = []
    for col in segments:
        for v, g in te.assign(_p=pt_raw).groupby(col, dropna=False):
            if len(g) < 200 or g[y].nunique() < 2:
                continue
            seg_rows.append({"phan_khuc": col, "gia_tri": str(v), "so_dong": len(g), "ti_le_nen": g[y].mean(),
                             "pr_auc": pr_auc(g[y].to_numpy(), g["_p"].to_numpy()),
                             "roc_auc": roc_auc(g[y].to_numpy(), g["_p"].to_numpy()),
                             "lift_top10": lift_at(g[y].to_numpy(), g["_p"].to_numpy())})
    seg = pd.DataFrame(seg_rows)
    R.add("phan_khuc", task, seg.assign(model=best))
    if len(seg):
        fig, ax = plt.subplots(figsize=(8, 0.38 * len(seg) + 1.2))
        lab = seg["phan_khuc"] + " = " + seg["gia_tri"]
        ax.barh(lab, seg["pr_auc"] / seg["ti_le_nen"], color=COLORS[0])
        ax.axvline(1, color="#999", ls="--", lw=1)
        ax.set(title="Hiệu năng theo phân khúc: PR-AUC / tỉ lệ nền (>1 = tốt hơn ngẫu nhiên)", xlabel="Bội số")
        ax.invert_yaxis()
        fig_paths["seg"] = savefig(fig, figdir / f"{task}_09_phan_khuc.png")

    # tổng hợp
    best_row = cmp[(cmp["model"] == best) & (cmp["metric"] == "pr_auc")].iloc[0]
    summary = {"task": task, "mo_hinh_chon": MODEL_NAMES[best], "chi_so_chinh": "pr_auc", "test": best_row["value"],
               "ci_low": best_row["ci_low"], "ci_high": best_row["ci_high"], "ti_le_nen": base_rate,
               "bo_so_lan_ngau_nhien": best_row["value"] / base_rate if base_rate else np.nan,
               "roc_auc": float(cmp[(cmp["model"] == best) & (cmp["metric"] == "roc_auc")]["value"].iloc[0]),
               "val_best": val_scores[best], "gbm_mac_dinh_val": pr_auc(va[y].to_numpy(), p_def),
               "n_train": len(tr), "n_val": len(va), "n_test": len(te)}
    R.add("tong_hop", task, pd.DataFrame([summary]))

    # ---------------------------------------------------------------- báo cáo
    rep.h("Kết quả chính")
    rep.p(f"Mô hình được chọn (theo PR-AUC trên **validation**): **{MODEL_NAMES[best]}**. "
          f"Trên tập **test** (mở một lần): PR-AUC = **{summary['test']:.4f}** "
          f"(CI 95%: {summary['ci_low']:.4f} – {summary['ci_high']:.4f}), gấp **{summary['bo_so_lan_ngau_nhien']:.2f} lần** "
          f"tỉ lệ nền {base_rate:.4f}; ROC-AUC = {summary['roc_auc']:.4f}.")
    rep.h("1. Tinh chỉnh tham số (Optuna, CV trên train)", 3)
    rep.p(f"TPE sampler (seed {SEED}), Median pruner; trial đầu tiên = tham số mặc định của pipeline để đo mức cải thiện. "
          f"CV: {'TimeSeriesSplit' if cv == 'time' else 'StratifiedKFold'} {prof.cv_folds} fold trên "
          f"{len(tune):,} dòng train.")
    tb = pd.DataFrame([{"mo_hinh": MODEL_NAMES[k], "so_thu_nghiem": len(st.trials),
                        "pr_auc_cv_mac_dinh": st.trials[0].value, "pr_auc_cv_tot_nhat": st.best_value,
                        "pr_auc_val": val_scores[k]} for k, st in studies.items()])
    rep.table(tb)
    rep.p("Tham số tốt nhất:")
    rep.table(pd.DataFrame([{"mo_hinh": MODEL_NAMES[k], "tham_so": ", ".join(f"{a}={_short(b)}" for a, b in v.items())}
                            for k, v in best_params.items()]))
    rep.fig(fig_paths["optuna"], "Lịch sử tối ưu và mức ảnh hưởng của tham số")
    rep.h("2. So sánh mô hình trên test (CI 95% bootstrap)", 3)
    piv = cmp.pivot_table(index="ten_mo_hinh", columns="metric", values="value").reset_index()
    ci = cmp[cmp["metric"] == "pr_auc"].set_index("ten_mo_hinh")
    piv["pr_auc_CI95"] = piv["ten_mo_hinh"].map(lambda m: f"{ci.at[m, 'ci_low']:.4f} – {ci.at[m, 'ci_high']:.4f}")
    rep.table(piv.sort_values("pr_auc", ascending=False))
    rep.p("Độ ổn định theo seed (học lại với nhiều seed, PR-AUC test):")
    rep.table(seeds_df.assign(model=seeds_df["model"].map(MODEL_NAMES)))
    rep.fig(fig_paths["cmp"], "PR-AUC trên test kèm khoảng tin cậy 95%")
    rep.fig(fig_paths["roc_pr"], "Đường ROC và Precision–Recall trên test")
    rep.h("3. Kiểm định thống kê", 3)
    rep.p("Paired bootstrap trên cùng tập test (lấy mẫu lại phân tầng theo lớp), p-value hiệu chỉnh Holm cho nhiều so sánh.")
    rep.table(tests_df)
    rep.h("4. Hiệu chỉnh xác suất và chọn ngưỡng", 3)
    rep.p("Bộ hiệu chỉnh học trên validation, đánh giá trên test. ECE = sai số hiệu chỉnh kỳ vọng (càng nhỏ càng tốt).")
    rep.table(pd.DataFrame(cal_rows))
    rep.fig(fig_paths["calib"], "Biểu đồ độ tin cậy trước / sau hiệu chỉnh")
    rep.p(f"Ngưỡng chọn trên validation (F1 lớn nhất): **{thr:.4f}**.")
    rep.fig(fig_paths["thr"], "Precision / Recall / F1 theo ngưỡng và ma trận nhầm lẫn")
    rep.h("5. Ablation nhóm đặc trưng (validation)", 3)
    rep.table(ab)
    if "ablation" in fig_paths:
        rep.fig(fig_paths["ablation"], "Mức giảm PR-AUC khi bỏ từng nhóm đặc trưng")
    rep.h("6. Learning curve", 3)
    rep.table(lc)
    rep.fig(fig_paths["lc"], "Learning curve")
    rep.h("7. Giải thích mô hình", 3)
    if expl is not None:
        rep.table(expl.head(20))
        rep.fig(fig_paths["shap"], "Đặc trưng ảnh hưởng nhiều nhất")
    rep.h("8. Hiệu năng theo phân khúc (test)", 3)
    rep.table(seg)
    if "seg" in fig_paths:
        rep.fig(fig_paths["seg"], "PR-AUC chia tỉ lệ nền theo phân khúc")
    return {"best": best, "best_params": best_params, "summary": summary, "iso": iso, "models": models_tr,
            "design": design}


def _short(v):
    return f"{v:.4g}" if isinstance(v, float) else str(v)


def explain(key, model, design: Design, te, ycol, prof: Profile, path, plt):
    """SHAP cho mô hình cây (TreeExplainer); Logistic → hệ số chuẩn hoá. Thiếu shap → permutation importance."""
    sample = te.sample(min(prof.shap_rows, len(te)), random_state=SEED)
    X = design.X(key, sample)
    try:
        import shap
        if key == "logreg":
            pre, clf = model[:-1], model[-1]
            Xt = pre.transform(X)
            Xt = Xt.toarray() if hasattr(Xt, "toarray") else Xt
            names = pre.get_feature_names_out()
            ex = shap.LinearExplainer(clf, Xt)
            sv = ex.shap_values(Xt)
            Xshow = pd.DataFrame(Xt, columns=[n.split("__", 1)[-1] for n in names])
        else:
            ex = shap.TreeExplainer(model)
            sv = ex.shap_values(X)
            if isinstance(sv, list):
                sv = sv[1]
            if getattr(sv, "ndim", 2) == 3:
                sv = sv[:, :, 1]
            Xshow = X
        imp = pd.DataFrame({"dac_trung": Xshow.columns, "shap_tb_tuyet_doi": np.abs(sv).mean(axis=0)}) \
            .sort_values("shap_tb_tuyet_doi", ascending=False)
        plt.figure(figsize=(8, 6))
        shap.summary_plot(sv, Xshow, max_display=18, show=False, plot_size=None)
        plt.title("SHAP: tác động của đặc trưng lên dự đoán (test)")
        savefig(plt.gcf(), path)
        return imp.reset_index(drop=True)
    except Exception as e:                                               # noqa: BLE001
        log(f"  SHAP không chạy được ({e.__class__.__name__}: {e}) → dùng permutation importance")
        from sklearn.inspection import permutation_importance
        pi = permutation_importance(model, X, sample[ycol], scoring="average_precision", n_repeats=3,
                                    random_state=SEED, n_jobs=-1)
        imp = pd.DataFrame({"dac_trung": X.columns, "permutation_importance": pi.importances_mean}) \
            .sort_values("permutation_importance", ascending=False).reset_index(drop=True)
        fig, ax = plt.subplots(figsize=(7, 5))
        top = imp.head(18).iloc[::-1]
        ax.barh(top["dac_trung"], top["permutation_importance"], color=COLORS[0])
        ax.set(title="Permutation importance (ΔPR-AUC khi xáo trộn cột, test)")
        savefig(fig, path)
        return imp
