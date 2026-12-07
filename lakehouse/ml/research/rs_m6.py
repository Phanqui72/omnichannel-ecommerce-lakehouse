"""
rs_m6.py — nghiên cứu M6: dự báo nhu cầu SKU × ngày (6+ phương pháp, rolling-origin backtest).

Thiết kế thời gian (mọi "ngày gốc" = ngày đứng dự báo, chỉ dùng dữ liệu tới ngày đó):
    TEST       : 12 ngày gốc cách nhau 7 ngày, ngày gốc muộn nhất = (ngày cuối − 30) → mỗi gốc chấm 30 ngày sau.
                 Giống hệt pipeline (scripts/ml_forecast.py) để số liệu so sánh được.
    VALIDATION : 4 ngày gốc kết thúc trước ngày gốc test đầu tiên ≥ 30 ngày (không chồng lấn mục tiêu với test).
    TRAIN      : mọi ngày gốc từ ngày 90 tới trước validation (bước 7 ngày), mục tiêu ≤ ngày gốc validation đầu.
Tinh chỉnh trên validation: GBM (Optuna), Random Forest (Optuna), Ridge (quét alpha), Holt-Winters (quét lưới α, β, γ, φ).
Test: học lại theo nhóm 4 ngày gốc (như pipeline), so sánh WAPE 30 ngày + CI 95% (bootstrap theo SKU),
kiểm định Diebold–Mariano (chuỗi sai số theo ngày gốc) + paired bootstrap theo SKU, hiệu chỉnh Holm.
"""
from __future__ import annotations

import time

import numpy as np
import pandas as pd

from rs_common import (COLORS, SEED, Features, Profile, Report, Results, diebold_mariano, holm, log, plt_setup,
                       savefig)

EVAL = 30
GROUPS = {
    "Lịch (thứ, ngày, tháng, ngày đôi)": ["t_dow", "t_dom", "t_month", "t_double_day", "t_double_eve"],
    "Mức bán trượt (7–90 ngày)": ["m7", "m10", "med10", "m28", "m56", "m90", "sd28", "max28", "zero28"],
    "Tồn kho / hết hàng": ["so10", "stock", "days_since_sale"],
    "Giá": ["price", "price_chg28"],
    "Cùng kỳ năm trước": ["ly_level", "ly_growth"],
    "Mùa vụ theo thứ (dow_ratio)": ["dow_ratio"],
    "Sản phẩm (tuổi, danh mục)": ["age", "category"],
}
NAMES = {"tb10": "Trung bình 10 ngày", "tv10": "Trung vị 10 ngày", "hw_default": "Holt-Winters (mặc định)",
         "hw": "Holt-Winters (tinh chỉnh)", "ridge": "Ridge (tinh chỉnh)", "rf": "Random Forest (tinh chỉnh)",
         "gbm_default": "GBM Poisson (mặc định pipeline)", "gbm": "GBM Poisson (tinh chỉnh)"}
GBM_DEFAULT = {"learning_rate": 0.05, "max_iter": 400, "max_leaf_nodes": 31, "min_samples_leaf": 40,
               "l2_regularization": 1.0, "max_features": 1.0}
HW_DEFAULT = {"alpha": 0.15, "beta": 0.03, "gamma": 0.10, "phi": 0.9}


def gbm(params, cols, seed=SEED):
    from sklearn.ensemble import HistGradientBoostingRegressor
    from ml_forecast import Panel
    idx = [cols.index(Panel.FEATURES[Panel.FEATURES.index("category")])] if "category" in cols else None
    return HistGradientBoostingRegressor(loss="poisson", categorical_features=idx, random_state=seed, **params)


def ridge(alpha):
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    return make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), Ridge(alpha=alpha))


def rf(p, seed=SEED):
    from sklearn.ensemble import RandomForestRegressor
    return RandomForestRegressor(n_estimators=p.get("n_estimators", 60), max_depth=p.get("max_depth", 16),
                                 min_samples_leaf=p.get("min_samples_leaf", 30), max_features=p.get("max_features", 0.5),
                                 max_samples=min(150_000, p.get("_n", 150_000)), n_jobs=-1, random_state=seed)


class Backtest:
    """Gom sai số (ngày gốc × SKU × phương pháp) cho một tập ngày gốc."""

    def __init__(self, P):
        self.P, self.rows, self.daily = P, [], []

    def add(self, ti, preds: dict, keep_daily=True):
        P = self.P
        hs = np.arange(1, EVAL + 1)
        X, tgt, sku, valid, base = P.origin_block(ti, hs)
        actual = np.nan_to_num(P.Y[np.clip(tgt, 0, P.T - 1), sku])
        for meth, f in preds.items():
            f = np.asarray(f)
            for j in range(P.N):
                if not valid[j]:
                    continue
                m = sku == j
                a, ff = actual[m], f[m]
                self.rows.append((P.dates[ti], j, meth, a.sum(), ff.sum(), np.abs(ff - a).sum()))
                if keep_daily:
                    self.daily.append(pd.DataFrame({"origin": ti, "sku": j, "method": meth, "h": hs,
                                                    "a": a, "f": ff}))

    def frame(self):
        return pd.DataFrame(self.rows, columns=["origin", "sku", "method", "a30", "f30", "abs_daily"])


def wape30(g):
    a = g["a30"].sum()
    return (g["f30"] - g["a30"]).abs().sum() / a if a else np.nan


def m6(F: Features, R: Results, prof: Profile, out):
    import optuna
    from ml_forecast import Panel, holt_winters
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    plt = plt_setup()
    figdir = out / "figures"
    rep = Report("m6", "Dự báo nhu cầu SKU × ngày", out)
    d = F.get("m6_demand_daily")
    prod = F.get("m6_products")
    cal = F.get("m6_calendar")
    d["date_day"] = pd.to_datetime(d["date_day"])
    cal["date_day"] = pd.to_datetime(cal["date_day"])
    P = Panel(d, prod, cal, horizon=EVAL)
    last = P.T - 1
    test_origins = sorted(last - EVAL - 7 * k for k in range(12))
    val_origins = sorted(test_origins[0] - EVAL - 7 * k for k in range(4))
    cols_all = list(Panel.FEATURES)
    hs = np.arange(1, EVAL + 1)
    split = pd.DataFrame([
        {"tap": "train (ngày gốc học)", "tu": P.dates[90].date(), "den": P.dates[val_origins[0] - 1].date(),
         "ghi_chu": "bước 7 ngày, mục tiêu ≤ gốc validation đầu"},
        {"tap": "validation (4 ngày gốc)", "tu": P.dates[val_origins[0]].date(), "den": P.dates[val_origins[-1]].date(),
         "ghi_chu": "chấm 30 ngày sau mỗi gốc"},
        {"tap": "test (12 ngày gốc)", "tu": P.dates[test_origins[0]].date(), "den": P.dates[test_origins[-1]].date(),
         "ghi_chu": "giống pipeline; học lại theo nhóm 4 gốc"}])
    R.add("chia_du_lieu", "m6", split)
    log(f"  m6: {P.N} SKU, {P.T} ngày; validation {len(val_origins)} gốc, test {len(test_origins)} gốc")

    # ------------------------------------------------------------- dữ liệu validation
    tr_orig = list(range(90, val_origins[0], 7))
    Xtr, ytr = P.training_set(tr_orig, max_target=val_origins[0])
    rng = np.random.default_rng(SEED)
    if len(ytr) > prof.m6_max_rows:
        keep = np.sort(rng.choice(len(ytr), prof.m6_max_rows, replace=False))
        Xtr_s, ytr_s = Xtr[keep], ytr[keep]
    else:
        Xtr_s, ytr_s = Xtr, ytr
    vblocks = []
    for ti in val_origins:
        X, tgt, sku, valid, base = P.origin_block(ti, hs)
        ok = valid
        vblocks.append((ti, X, tgt, sku, ok, base, np.nan_to_num(P.Y[np.clip(tgt, 0, P.T - 1), sku])))

    def val_wape(predict_fn, cols=None):
        """WAPE 30 ngày cộng dồn trên mọi gốc validation (tổng |F30 − A30| / tổng A30 theo SKU)."""
        num = den = 0.0
        for ti, X, tgt, sku, ok, base, act in vblocks:
            Xc = X if cols is None else X[:, [cols_all.index(c) for c in cols]]
            f = predict_fn(Xc, ti, base)
            df_ = pd.DataFrame({"sku": sku[ok], "a": act[ok], "f": f[ok]}).groupby("sku").sum()
            num += (df_["f"] - df_["a"]).abs().sum()
            den += df_["a"].sum()
        return num / den if den else np.nan

    trials_rows, imp_rows, best = [], [], {}
    # GBM
    t0 = time.time()

    def obj_gbm(trial):
        p = {"learning_rate": trial.suggest_float("learning_rate", 0.01, 0.2, log=True),
             "max_iter": trial.suggest_int("max_iter", 150, 800, step=50),
             "max_leaf_nodes": trial.suggest_int("max_leaf_nodes", 15, 127, log=True),
             "min_samples_leaf": trial.suggest_int("min_samples_leaf", 20, 400, log=True),
             "l2_regularization": trial.suggest_float("l2_regularization", 1e-3, 10, log=True),
             "max_features": trial.suggest_float("max_features", 0.4, 1.0)}
        m = gbm(p, cols_all).fit(Xtr_s, ytr_s)
        return val_wape(lambda X, ti, b: np.clip(m.predict(X), 0, None))

    st = optuna.create_study(direction="minimize", sampler=optuna.samplers.TPESampler(seed=SEED))
    st.enqueue_trial(GBM_DEFAULT)
    st.optimize(obj_gbm, n_trials=prof.m6_trials)
    best["gbm"] = {**GBM_DEFAULT, **st.best_params}
    gbm_default_val = st.trials[0].value
    log(f"  m6 · Optuna GBM: WAPE val mặc định {gbm_default_val:.4f} → {st.best_value:.4f} ({time.time() - t0:,.0f} giây)")
    studies = {"gbm": st}
    # RF
    t0 = time.time()

    def obj_rf(trial):
        p = {"max_depth": trial.suggest_int("max_depth", 8, 24), "min_samples_leaf": trial.suggest_int(
            "min_samples_leaf", 5, 200, log=True), "max_features": trial.suggest_float("max_features", 0.2, 0.8),
             "n_estimators": 60, "_n": len(ytr_s)}
        m = rf(p).fit(np.nan_to_num(Xtr_s, nan=-1.0), ytr_s)
        return val_wape(lambda X, ti, b: np.clip(m.predict(np.nan_to_num(X, nan=-1.0)), 0, None))

    st = optuna.create_study(direction="minimize", sampler=optuna.samplers.TPESampler(seed=SEED))
    st.enqueue_trial({"max_depth": 16, "min_samples_leaf": 30, "max_features": 0.5})
    st.optimize(obj_rf, n_trials=max(3, prof.m6_trials // 3))
    best["rf"] = {"n_estimators": 60, **st.best_params}
    studies["rf"] = st
    log(f"  m6 · Optuna RF: WAPE val mặc định {st.trials[0].value:.4f} → {st.best_value:.4f} ({time.time() - t0:,.0f} giây)")
    for k, s in studies.items():
        for t in s.trials:
            trials_rows.append({"model": k, "trial": t.number, "wape30_val": t.value,
                                **{f"p_{a}": b for a, b in t.params.items()}})
        try:
            imp_rows += [{"model": k, "tham_so": a, "importance": b}
                         for a, b in optuna.importance.get_param_importances(s).items()]
        except Exception:                                                  # noqa: BLE001
            pass
    # Ridge: quét alpha
    sweep = []
    for a in np.logspace(-2, 3, 11):
        m = ridge(a).fit(Xtr_s, ytr_s)
        w = val_wape(lambda X, ti, b: np.clip(m.predict(X), 0, None))
        sweep.append({"model": "ridge", "tham_so": "alpha", "gia_tri": a, "wape30_val": w})
    best["ridge"] = {"alpha": float(min(sweep, key=lambda r: r["wape30_val"])["gia_tri"])}
    # Holt-Winters: lưới tham số (không cần học)
    grid = [(a, b, g, ph) for a in (0.05, 0.1, 0.15, 0.25, 0.4) for b in (0.0, 0.03, 0.1)
            for g in (0.05, 0.1, 0.2) for ph in (0.8, 0.9, 0.98)]
    if prof.name == "quick":
        grid = grid[::6]
    hw_rows = []
    for a, b, g, ph in grid:
        w = val_wape(lambda X, ti, base: holt_winters(P.Y, ti, hs, alpha=a, beta=b, gamma=g, phi=ph))
        hw_rows.append({"model": "hw", "alpha": a, "beta": b, "gamma": g, "phi": ph, "wape30_val": w})
    hw_df = pd.DataFrame(hw_rows)
    bh = hw_df.loc[hw_df["wape30_val"].idxmin()]
    best["hw"] = {k: float(bh[k]) for k in ("alpha", "beta", "gamma", "phi")}
    hw_default_val = val_wape(lambda X, ti, base: holt_winters(P.Y, ti, hs, **HW_DEFAULT))
    base_val = {k: val_wape(lambda X, ti, base, k=k: base[k]) for k in ("tb10", "tv10")}
    for k, v in best.items():
        R.set_best("m6", k, v)
    R.add("trials", "m6", pd.DataFrame(trials_rows))
    R.add("do_nhay_tham_so", "m6", pd.concat([pd.DataFrame(imp_rows), pd.DataFrame(sweep),
                                               hw_df.sort_values("wape30_val").head(30)], ignore_index=True))
    R.add("best_params", "m6", pd.DataFrame([{"model": k, "params": str(v)} for k, v in best.items()]))

    # seeds (GBM tốt nhất, validation)
    seed_w = []
    for s in prof.seeds:
        m = gbm(best["gbm"], cols_all, seed=s).fit(Xtr_s, ytr_s)
        seed_w.append(val_wape(lambda X, ti, b: np.clip(m.predict(X), 0, None)))
    # ablation + learning curve (validation)
    m_full = gbm(best["gbm"], cols_all).fit(Xtr_s, ytr_s)
    full_w = val_wape(lambda X, ti, b: np.clip(m_full.predict(X), 0, None))
    ab = []
    for g, cols in GROUPS.items():
        keep = [c for c in cols_all if c not in cols]
        ix = [cols_all.index(c) for c in keep]
        m = gbm(best["gbm"], keep).fit(Xtr_s[:, ix], ytr_s)
        w = val_wape(lambda X, ti, b: np.clip(m.predict(X), 0, None), cols=keep)
        ab.append({"nhom_bo_di": g, "so_cot": len(cols), "wape30_val": w, "delta_vs_day_du": w - full_w})
    ab = pd.DataFrame(ab).sort_values("delta_vs_day_du", ascending=False)
    R.add("ablation", "m6", ab.assign(model="gbm", wape30_day_du=full_w))
    lc = []
    for frac in (0.2, 0.4, 0.6, 0.8, 1.0):
        sub = tr_orig[-max(4, int(len(tr_orig) * frac)):]
        Xs, ys = P.training_set(sub, max_target=val_origins[0])
        if len(ys) > prof.m6_max_rows:
            k = np.sort(rng.choice(len(ys), prof.m6_max_rows, replace=False))
            Xs, ys = Xs[k], ys[k]
        m = gbm(best["gbm"], cols_all).fit(Xs, ys)
        lc.append({"ti_le_ngay_goc": frac, "so_ngay_goc": len(sub), "so_dong": len(ys),
                   "wape30_val": val_wape(lambda X, ti, b: np.clip(m.predict(X), 0, None))})
    lc = pd.DataFrame(lc)
    R.add("learning_curve", "m6", lc.assign(model="gbm"))
    # tầm quan trọng (permutation trên mẫu validation)
    from sklearn.inspection import permutation_importance
    Xv = np.vstack([b[1][b[4]] for b in vblocks])
    yv = np.concatenate([b[6][b[4]] for b in vblocks])
    k = rng.choice(len(yv), min(20000, len(yv)), replace=False)
    pi = permutation_importance(m_full, Xv[k], yv[k], n_repeats=3, random_state=SEED, scoring="neg_mean_absolute_error")
    fi = pd.DataFrame({"dac_trung": cols_all, "permutation_importance_mae": pi.importances_mean}) \
        .sort_values("permutation_importance_mae", ascending=False)
    R.add("giai_thich", "m6", fi.assign(model="gbm"))

    # ------------------------------------------------------------- TEST
    bt = Backtest(P)
    groups = [test_origins[i:i + 4] for i in range(0, len(test_origins), 4)]
    for grp in groups:
        cutoff = grp[0]
        X_, y_ = P.training_set(list(range(90, cutoff, 7)), max_target=cutoff)
        t0 = time.time()
        models = {"gbm": gbm(best["gbm"], cols_all).fit(X_, y_),
                  "gbm_default": gbm(GBM_DEFAULT, cols_all).fit(X_, y_),
                  "ridge": ridge(best["ridge"]["alpha"]).fit(X_, y_),
                  "rf": rf({**best["rf"], "_n": len(y_)}).fit(np.nan_to_num(X_, nan=-1.0), y_)}
        log(f"  m6 · test nhóm {P.dates[grp[0]].date()}: học {len(y_):,} dòng ({time.time() - t0:,.0f} giây)")
        for ti in grp:
            X, tgt, sku, valid, base = P.origin_block(ti, hs)
            preds = {"tb10": base["tb10"], "tv10": base["tv10"],
                     "hw_default": holt_winters(P.Y, ti, hs, **HW_DEFAULT),
                     "hw": holt_winters(P.Y, ti, hs, **best["hw"]),
                     "ridge": np.clip(models["ridge"].predict(X), 0, None),
                     "rf": np.clip(models["rf"].predict(np.nan_to_num(X, nan=-1.0)), 0, None),
                     "gbm_default": np.clip(models["gbm_default"].predict(X), 0, None),
                     "gbm": np.clip(models["gbm"].predict(X), 0, None)}
            bt.add(ti, preds)
    res = bt.frame()
    daily = pd.concat(bt.daily, ignore_index=True)

    # chỉ số + CI (bootstrap theo SKU: lấy lại SKU có hoàn lại, giữ mọi ngày gốc của SKU đó)
    skus = res["sku"].unique()
    res["abs30"] = (res["f30"] - res["a30"]).abs()
    res["err30"] = res["f30"] - res["a30"]
    agg = res.groupby(["method", "sku"])[["a30", "abs30", "err30", "abs_daily"]].sum()
    B = np.random.default_rng(SEED).integers(0, len(skus), (prof.n_boot, len(skus)))
    rows = []
    for meth in NAMES:
        g = agg.loc[meth].reindex(skus).fillna(0)
        a, e = g["a30"].to_numpy(), g["abs30"].to_numpy()
        point = e.sum() / a.sum()
        boots = e[B].sum(1) / a[B].sum(1)
        rows.append({"model": meth, "ten_mo_hinh": NAMES[meth], "wape30": point,
                     "ci_low": np.percentile(boots, 2.5), "ci_high": np.percentile(boots, 97.5),
                     "wape_ngay": g["abs_daily"].sum() / a.sum(), "bias30": g["err30"].sum() / a.sum()})
    cmp = pd.DataFrame(rows).sort_values("wape30")
    val_map = {"tb10": base_val["tb10"], "tv10": base_val["tv10"], "hw_default": hw_default_val,
               "hw": float(bh["wape30_val"]), "ridge": min(r["wape30_val"] for r in sweep),
               "rf": studies["rf"].best_value, "gbm_default": gbm_default_val, "gbm": studies["gbm"].best_value}
    cmp["wape30_val"] = cmp["model"].map(val_map)
    chosen = min(val_map, key=val_map.get)                     # chọn theo VALIDATION, không theo test
    R.add("so_sanh_mo_hinh", "m6", cmp.melt(id_vars=["model", "ten_mo_hinh"], var_name="metric", value_name="value"))

    # kiểm định: DM theo chuỗi ngày gốc + paired bootstrap theo SKU
    per_origin = res.groupby(["method", "origin"])["abs30"].sum().unstack(0)
    tests = []
    for meth in NAMES:
        if meth == chosen:
            continue
        dm, p_dm = diebold_mariano(per_origin[chosen].to_numpy(), per_origin[meth].to_numpy(), h=5)
        ga, gb = agg.loc[chosen].reindex(skus).fillna(0), agg.loc[meth].reindex(skus).fillna(0)
        a = ga["a30"].to_numpy()
        da = ga["abs30"].to_numpy()[B].sum(1) / a[B].sum(1) - gb["abs30"].to_numpy()[B].sum(1) / a[B].sum(1)
        d0 = ga["abs30"].sum() / a.sum() - gb["abs30"].sum() / a.sum()
        p_b = min(1.0, 2 * min((da <= 0).mean(), (da >= 0).mean()))
        tests.append({"so_sanh": f"{chosen} − {meth}", "metric": "wape30", "delta": d0,
                      "ci_low": np.percentile(da, 2.5), "ci_high": np.percentile(da, 97.5), "p_value": max(p_b, 1 / prof.n_boot),
                      "dm_stat": dm, "dm_p": p_dm, "kiem_dinh": "bootstrap theo SKU + Diebold–Mariano (HLN, h=5)"})
    adj = holm([t["p_value"] for t in tests])
    for t, a_ in zip(tests, adj):
        t["p_holm"] = a_
        t["ket_luan"] = ("tốt hơn có ý nghĩa" if t["delta"] < 0 else "kém hơn có ý nghĩa") if a_ < 0.05 \
            else "chưa đủ bằng chứng khác biệt"
    tests_df = pd.DataFrame(tests)
    R.add("kiem_dinh", "m6", tests_df)

    # sai số theo tầm dự báo + phân khúc SKU
    daily["bucket"] = pd.cut(daily["h"], [0, 7, 14, 30], labels=["1–7 ngày", "8–14 ngày", "15–30 ngày"])
    hz = daily.groupby(["method", "h"]).apply(lambda g: np.abs(g["f"] - g["a"]).sum() / max(g["a"].sum(), 1e-9)) \
        .rename("wape_ngay").reset_index()
    vel = pd.Series(np.nanmean(P.Y[max(0, val_origins[0] - 90):val_origins[0]], axis=0), name="v")
    zero = pd.Series(np.nanmean(P.Y[max(0, val_origins[0] - 90):val_origins[0]] == 0, axis=0), name="z")
    seg_map = pd.DataFrame({"sku": np.arange(P.N),
                            "toc_do": pd.qcut(vel.rank(method="first"), 4,
                                              labels=["Chậm (Q1)", "TB thấp (Q2)", "TB cao (Q3)", "Nhanh (Q4)"]),
                            "gian_doan": np.where(zero > 0.5, "Gián đoạn (>50% ngày 0)", "Đều")})
    rs = res.merge(seg_map, on="sku")
    seg_rows = []
    for col in ("toc_do", "gian_doan"):
        for (v, meth), g in rs.groupby([col, "method"], observed=True):
            seg_rows.append({"phan_khuc": col, "gia_tri": str(v), "model": meth, "so_sku": g["sku"].nunique(),
                             "wape30": wape30(g)})
    seg = pd.DataFrame(seg_rows)
    R.add("phan_khuc", "m6", seg)

    # ------------------------------------------------------------- biểu đồ
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.2))
    c2 = cmp.iloc[::-1]
    axes[0].barh(c2["ten_mo_hinh"], c2["wape30"], color=[COLORS[0] if m == chosen else "#9DB5D6" for m in c2["model"]])
    axes[0].errorbar(c2["wape30"], np.arange(len(c2)), xerr=[c2["wape30"] - c2["ci_low"], c2["ci_high"] - c2["wape30"]],
                     fmt="none", ecolor="#333", capsize=3, lw=1)
    axes[0].set(title="WAPE 30 ngày trên test, CI 95% (bootstrap SKU)", xlabel="WAPE (thấp hơn = tốt hơn)")
    for i, meth in enumerate(["tb10", "hw", "ridge", "rf", "gbm"]):
        h_ = hz[hz["method"] == meth]
        axes[1].plot(h_["h"], h_["wape_ngay"], label=NAMES[meth], color=COLORS[i])
    axes[1].set(title="WAPE theo ngày dự báo (tầm h)", xlabel="h (ngày sau ngày gốc)", ylabel="WAPE ngày")
    axes[1].legend(fontsize=8)
    f1_ = savefig(fig, figdir / "m6_01_so_sanh_tam_du_bao.png")
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.2))
    v = [t.value for t in studies["gbm"].trials]
    axes[0].plot(range(1, len(v) + 1), np.minimum.accumulate(v), color=COLORS[0], label="GBM")
    axes[0].scatter(range(1, len(v) + 1), v, s=10, alpha=0.4, color=COLORS[0])
    v = [t.value for t in studies["rf"].trials]
    axes[0].plot(range(1, len(v) + 1), np.minimum.accumulate(v), color=COLORS[1], label="RF")
    axes[0].set(title="Optuna: WAPE validation tốt nhất", xlabel="Thử nghiệm", ylabel="WAPE 30")
    axes[0].legend()
    sw = pd.DataFrame(sweep)
    axes[1].semilogx(sw["gia_tri"], sw["wape30_val"], marker="o", color=COLORS[2], label="Ridge alpha")
    axes[1].set(title="Quét tham số Ridge (validation)", xlabel="alpha", ylabel="WAPE 30")
    a2 = ab.iloc[::-1]
    axes[2].barh(a2["nhom_bo_di"], a2["delta_vs_day_du"],
                 color=[COLORS[3] if x > 0 else COLORS[2] for x in a2["delta_vs_day_du"]])
    axes[2].axvline(0, color="#333", lw=1)
    axes[2].set(title="Ablation GBM: bỏ nhóm → ΔWAPE (val)", xlabel="ΔWAPE (dương = nhóm đó có ích)")
    f2_ = savefig(fig, figdir / "m6_02_tinh_chinh_ablation.png")
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.2))
    piv = seg[seg["phan_khuc"] == "toc_do"].pivot(index="gia_tri", columns="model", values="wape30")
    piv = piv.reindex([x for x in ["Chậm (Q1)", "TB thấp (Q2)", "TB cao (Q3)", "Nhanh (Q4)"] if x in piv.index])
    for i, meth in enumerate(["tb10", "hw", "gbm"]):
        axes[0].plot(piv.index.astype(str), piv[meth], marker="o", label=NAMES[meth], color=COLORS[i])
    axes[0].set(title="WAPE 30 theo tốc độ bán của SKU", ylabel="WAPE 30")
    axes[0].legend(fontsize=8)
    axes[0].tick_params(axis="x", rotation=15)
    axes[1].plot(lc["so_dong"], lc["wape30_val"], marker="o", color=COLORS[0])
    axes[1].set(title="Learning curve GBM (validation)", xlabel="Số dòng học", ylabel="WAPE 30")
    f3 = fi.head(15).iloc[::-1]
    axes[2].barh(f3["dac_trung"], f3["permutation_importance_mae"], color=COLORS[0])
    axes[2].set(title="Permutation importance (ΔMAE, validation)")
    f3_ = savefig(fig, figdir / "m6_03_phan_khuc_lc_dac_trung.png")
    po = per_origin.copy()
    po.index = [pd.Timestamp(i).date() for i in po.index]
    fig, ax = plt.subplots(figsize=(10, 3.8))
    a_or = res[res["method"] == "gbm"].groupby("origin")["a30"].sum()
    for i, meth in enumerate(["tb10", "hw", "gbm"]):
        ax.plot(range(len(po)), (per_origin[meth] / a_or.to_numpy()).to_numpy(), marker="o", label=NAMES[meth],
                color=COLORS[i])
    ax.set_xticks(range(len(po)))
    ax.set_xticklabels([str(x) for x in po.index], rotation=35, fontsize=8)
    ax.set(title="WAPE 30 theo từng ngày gốc test (cơ sở của kiểm định Diebold–Mariano)", ylabel="WAPE 30")
    ax.legend(fontsize=8)
    f4_ = savefig(fig, figdir / "m6_04_theo_ngay_goc.png")

    bc = cmp[cmp["model"] == chosen].iloc[0]
    R.add("tong_hop", "m6", pd.DataFrame([{"mo_hinh_chon": NAMES[chosen], "chi_so_chinh": "wape30 (thấp = tốt)",
                                           "test": bc["wape30"], "ci_low": bc["ci_low"], "ci_high": bc["ci_high"],
                                           "val_best": val_map[chosen], "n_train": len(ytr), "n_val": len(val_origins),
                                           "n_test": len(test_origins)}]))
    rep.h("Bài toán và thiết kế đánh giá")
    rep.p(f"{P.N} SKU đang bán; dự báo số lượng bán từng ngày cho 30 ngày tới. Rolling-origin backtest — mỗi ngày gốc "
          "chỉ dùng dữ liệu tới ngày đó.")
    rep.table(split)
    rep.h("Kết quả chính")
    rep.p(f"Chọn theo validation: **{NAMES[chosen]}**. Test (12 ngày gốc): WAPE 30 ngày = **{bc['wape30']:.4f}** "
          f"(CI 95% {bc['ci_low']:.4f} – {bc['ci_high']:.4f}). GBM với 5 seed trên validation: "
          f"{np.mean(seed_w):.4f} ± {np.std(seed_w, ddof=1) if len(seed_w) > 1 else 0:.4f}.")
    rep.table(cmp)
    rep.fig(f1_, "WAPE test kèm CI 95% và sai số theo tầm dự báo")
    rep.h("Kiểm định thống kê", 3)
    rep.table(tests_df)
    rep.fig(f4_, "WAPE theo từng ngày gốc test")
    rep.h("Tinh chỉnh, ablation, learning curve", 3)
    rep.table(pd.DataFrame([{"mo_hinh": k, "tham_so_tot_nhat": str(v)} for k, v in best.items()]))
    rep.table(ab)
    rep.fig(f2_, "Optuna, quét Ridge và ablation nhóm đặc trưng")
    rep.h("Phân khúc SKU và đặc trưng quan trọng", 3)
    rep.table(seg[seg["model"].isin(["tb10", "hw", chosen])].sort_values(["phan_khuc", "gia_tri", "model"]))
    rep.fig(f3_, "WAPE theo tốc độ bán, learning curve, đặc trưng quan trọng")
    rep.write()
