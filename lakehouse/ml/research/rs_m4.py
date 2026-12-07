"""
rs_m4.py — nghiên cứu M4: phân loại đánh giá XẤU từ nội dung khách tự viết (TF-IDF + mô hình tuyến tính).

Chia theo NGÀY đánh giá: train 70% sớm nhất · validation 10% kế tiếp · test 20% muộn nhất.
Optuna tinh chỉnh ĐỒNG THỜI cách biểu diễn văn bản (từ / ký tự, n-gram, min_df, max_df) và tham số mô hình,
mục tiêu = F1 lớp "xấu" trên validation (mô hình học trên train). Mô hình cuối học lại trên train + validation,
chấm test một lần. So sánh: McNemar (dự đoán nhãn) + paired bootstrap (F1), hiệu chỉnh Holm.
Báo cáo KHÔNG in nội dung đánh giá (dữ liệu khách), chỉ in từ khoá / n-gram và số liệu tổng hợp.
"""
from __future__ import annotations

import time

import numpy as np
import pandas as pd

from rs_common import (COLORS, SEED, Features, Profile, Report, Results, bootstrap_ci, holm, log, mcnemar,
                       paired_bootstrap, plt_setup, pr_auc, savefig)

NAMES = {"nb": "Naive Bayes (Complement)", "logreg": "Logistic Regression", "svm": "Linear SVM"}
NEG_LEXICON = ["lỗi", "hỏng", "kém", "tệ", "thất vọng", "không giống", "sai", "chậm", "rách", "bung", "phai", "mỏng",
               "không như", "đổi trả", "hoàn tiền", "không đúng", "dở", "xấu", "bể", "vỡ", "thiếu", "không hài lòng"]


def f1_bad(y, pred):
    from sklearn.metrics import f1_score
    return f1_score(y, pred, zero_division=0)


def vec_params(trial):
    analyzer = trial.suggest_categorical("analyzer", ["word", "char_wb"])
    if analyzer == "word":
        ng = trial.suggest_categorical("word_ngram", ["1", "1-2", "1-3"])
    else:
        ng = trial.suggest_categorical("char_ngram", ["2-4", "2-5", "3-5"])
    return {"analyzer": analyzer, "ngram": ng, "min_df": trial.suggest_int("min_df", 1, 6),
            "max_df": trial.suggest_float("max_df", 0.5, 1.0), "sublinear_tf": True}


def make_vec(vp):
    from sklearn.feature_extraction.text import TfidfVectorizer
    lo, hi = (vp["ngram"].split("-") + [vp["ngram"]])[:2]
    return TfidfVectorizer(analyzer=vp["analyzer"], ngram_range=(int(lo), int(hi)), min_df=vp["min_df"],
                           max_df=vp["max_df"], sublinear_tf=vp.get("sublinear_tf", True), max_features=300_000)


def model_params(trial, key):
    if key == "nb":
        return {"alpha": trial.suggest_float("alpha", 1e-3, 3.0, log=True)}
    if key == "logreg":
        return {"C": trial.suggest_float("C", 1e-2, 50.0, log=True),
                "class_weight": trial.suggest_categorical("class_weight", ["balanced", "none"])}
    return {"C": trial.suggest_float("C", 1e-3, 10.0, log=True),
            "class_weight": trial.suggest_categorical("class_weight", ["balanced", "none"])}


def make_model(key, p):
    from sklearn.linear_model import LogisticRegression
    from sklearn.naive_bayes import ComplementNB
    from sklearn.svm import LinearSVC
    cw = None if p.get("class_weight") == "none" else p.get("class_weight")
    if key == "nb":
        return ComplementNB(alpha=p["alpha"])
    if key == "logreg":
        return LogisticRegression(C=p["C"], class_weight=cw, max_iter=4000)
    return LinearSVC(C=p["C"], class_weight=cw, random_state=SEED)


DEFAULTS = {"nb": ({"analyzer": "word", "ngram": "1-2", "min_df": 3, "max_df": 0.9}, {"alpha": 0.5}),
            "logreg": ({"analyzer": "word", "ngram": "1-2", "min_df": 3, "max_df": 0.9},
                       {"C": 4.0, "class_weight": "balanced"}),
            "svm": ({"analyzer": "word", "ngram": "1-2", "min_df": 3, "max_df": 0.9},
                    {"C": 0.5, "class_weight": "balanced"})}


def fit_eval(key, vp, mp, tr_text, tr_y, te_text):
    vec = make_vec(vp)
    Xtr = vec.fit_transform(tr_text)
    m = make_model(key, mp).fit(Xtr, tr_y)
    Xte = vec.transform(te_text)
    pred = m.predict(Xte)
    score = m.predict_proba(Xte)[:, 1] if hasattr(m, "predict_proba") else m.decision_function(Xte)
    return vec, m, pred, score


def m4(F: Features, R: Results, prof: Profile, out):
    import optuna
    from sklearn.metrics import confusion_matrix, f1_score, precision_score, recall_score
    from ml_models import REASONS, _clean
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    plt = plt_setup()
    figdir = out / "figures"
    rep = Report("m4", "Phân loại đánh giá xấu từ nội dung", out)
    df = F.get("m4_reviews")
    df["review_date"] = pd.to_datetime(df["review_date"])
    df["text"] = df["comment"].map(_clean)
    df["raw"] = df["comment"].fillna("").str.lower()
    df = df[df["text"].str.len() >= 3].sort_values("review_date").reset_index(drop=True)
    df["y"] = df["is_bad"].astype(int)
    q70, q80 = df["review_date"].quantile(0.7), df["review_date"].quantile(0.8)
    tr, va, te = df[df["review_date"] <= q70], df[(df["review_date"] > q70) & (df["review_date"] <= q80)], \
        df[df["review_date"] > q80]
    split = pd.DataFrame([{"tap": n, "tu_ngay": d["review_date"].min().date(), "den_ngay": d["review_date"].max().date(),
                           "so_dong": len(d), "ti_le_xau": d["y"].mean()} for n, d in
                          (("train", tr), ("validation", va), ("test", te))])
    R.add("chia_du_lieu", "m4", split)
    rep.h("Bài toán và dữ liệu")
    rep.p("Nhãn = đánh giá xấu (từ số sao). Đầu vào CHỈ là phần chữ khách tự viết: đã bỏ các dòng mẫu Shopee "
          "(\"Chất liệu: …\", \"Đúng với mô tả: …\") vì chúng gần như nói thẳng số sao (rò rỉ nhãn) — xem ablation.")
    rep.table(split)

    # ------------------------------------------------------------- Optuna (train → validation)
    studies, best, trials_rows, imp_rows = {}, {}, [], []
    for key in NAMES:
        t0 = time.time()

        def objective(trial, key=key):
            vp, mp = vec_params(trial), model_params(trial, key)
            _, _, pred, _ = fit_eval(key, vp, mp, tr["text"], tr["y"], va["text"])
            return f1_bad(va["y"], pred)

        st = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=SEED))
        dv, dm = DEFAULTS[key]
        st.enqueue_trial({"analyzer": "word", "word_ngram": dv["ngram"], "min_df": dv["min_df"], "max_df": dv["max_df"],
                          **dm})
        st.optimize(objective, n_trials=prof.n_trials.get(key, 10))
        studies[key] = st
        p = st.best_params
        vp = {"analyzer": p["analyzer"], "ngram": p.get("word_ngram", p.get("char_ngram")), "min_df": p["min_df"],
              "max_df": p["max_df"]}
        mp = {k: v for k, v in p.items() if k in ("alpha", "C", "class_weight")}
        best[key] = (vp, mp)
        R.set_best("m4", key, {**{f"tfidf_{k}": v for k, v in vp.items()}, **mp})
        log(f"  m4 · Optuna {NAMES[key]}: F1 val mặc định {st.trials[0].value:.4f} → {st.best_value:.4f} "
            f"({time.time() - t0:,.0f} giây)")
        for t in st.trials:
            trials_rows.append({"model": key, "trial": t.number, "f1_val": t.value,
                                **{f"p_{k}": v for k, v in t.params.items()}})
        try:
            imp_rows += [{"model": key, "tham_so": k, "importance": v}
                         for k, v in optuna.importance.get_param_importances(st).items()]
        except Exception:                                                  # noqa: BLE001
            pass
    R.add("trials", "m4", pd.DataFrame(trials_rows))
    R.add("do_nhay_tham_so", "m4", pd.DataFrame(imp_rows))
    R.add("best_params", "m4", pd.DataFrame([{"model": k, "tfidf": str(v[0]), "model_params": str(v[1])}
                                             for k, v in best.items()]))
    val_f1 = {k: st.best_value for k, st in studies.items()}
    chosen = max(val_f1, key=val_f1.get)

    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
    for i, (k, st) in enumerate(studies.items()):
        v = [t.value for t in st.trials]
        axes[0].plot(range(1, len(v) + 1), np.maximum.accumulate(v), color=COLORS[i], label=NAMES[k])
        axes[0].scatter(range(1, len(v) + 1), v, s=10, alpha=0.35, color=COLORS[i])
    axes[0].set(title="Lịch sử tối ưu Optuna (F1 lớp xấu, validation)", xlabel="Thử nghiệm", ylabel="F1")
    axes[0].legend(fontsize=8)
    if imp_rows:
        im = pd.DataFrame(imp_rows).sort_values("importance")
        axes[1].barh(im["model"] + " · " + im["tham_so"], im["importance"],
                     color=[COLORS[list(NAMES).index(m)] for m in im["model"]])
        axes[1].set(title="Mức ảnh hưởng của tham số (fANOVA)", xlabel="Importance")
    f_opt = savefig(fig, figdir / "m4_01_optuna.png")

    # ------------------------------------------------------------- TEST (học lại train + val)
    trva = pd.concat([tr, va])
    yt = te["y"].to_numpy()
    preds, scores, fitted = {}, {}, {}
    for k, (vp, mp) in best.items():
        vec, m, preds[k], scores[k] = fit_eval(k, vp, mp, trva["text"], trva["y"], te["text"])
        fitted[k] = (vec, m)
    lex = te["text"].map(lambda t: int(any(w in t for w in NEG_LEXICON))).to_numpy()
    preds["lexicon"], scores["lexicon"] = lex, lex.astype(float)
    rows = []
    for k in preds:
        f1, lo, hi, _ = bootstrap_ci(yt, preds[k], f1_bad, n_boot=prof.n_boot)
        rows.append({"model": k, "ten_mo_hinh": NAMES.get(k, "Baseline: từ điển từ chê"), "f1_bad": f1,
                     "f1_ci_low": lo, "f1_ci_high": hi,
                     "precision_bad": precision_score(yt, preds[k], zero_division=0),
                     "recall_bad": recall_score(yt, preds[k], zero_division=0),
                     "f1_macro": f1_score(yt, preds[k], average="macro", zero_division=0),
                     "pr_auc": pr_auc(yt, scores[k]), "f1_val": val_f1.get(k)})
    cmp = pd.DataFrame(rows).sort_values("f1_bad", ascending=False)
    R.add("so_sanh_mo_hinh", "m4", cmp.melt(id_vars=["model", "ten_mo_hinh"], var_name="metric", value_name="value"))
    tests = []
    for k in preds:
        if k == chosen:
            continue
        stat, p, n01, n10 = mcnemar(yt, preds[chosen], preds[k])
        d, lo, hi, pb = paired_bootstrap(yt, preds[chosen], preds[k], f1_bad, n_boot=prof.n_boot)
        tests.append({"so_sanh": f"{chosen} − {k}", "metric": "f1_bad", "delta": d, "ci_low": lo, "ci_high": hi,
                      "p_value": pb, "mcnemar_chi2": stat, "mcnemar_p": p, "chi_A_dung": n01, "chi_B_dung": n10,
                      "kiem_dinh": "paired bootstrap + McNemar"})
    adj = holm([t["p_value"] for t in tests])
    for t, a in zip(tests, adj):
        t["p_holm"] = a
        t["ket_luan"] = "khác biệt có ý nghĩa (α=0,05)" if a < 0.05 else "chưa đủ bằng chứng khác biệt"
    tests_df = pd.DataFrame(tests)
    R.add("kiem_dinh", "m4", tests_df)

    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    c2 = cmp.iloc[::-1]
    axes[0].barh(c2["ten_mo_hinh"], c2["f1_bad"], color=[COLORS[0] if m == chosen else "#9DB5D6" for m in c2["model"]])
    axes[0].errorbar(c2["f1_bad"], np.arange(len(c2)), xerr=[c2["f1_bad"] - c2["f1_ci_low"],
                                                              c2["f1_ci_high"] - c2["f1_bad"]],
                     fmt="none", ecolor="#333", capsize=3, lw=1)
    axes[0].set(title="F1 lớp xấu trên test, CI 95%", xlabel="F1")
    cm = confusion_matrix(yt, preds[chosen])
    axes[1].imshow(cm, cmap="Blues")
    for (i, j), v in np.ndenumerate(cm):
        axes[1].text(j, i, f"{v:,}", ha="center", va="center", color="#111" if v < cm.max() * 0.6 else "white")
    axes[1].set(xticks=[0, 1], yticks=[0, 1], xticklabels=["Dự đoán tốt", "Dự đoán xấu"],
                yticklabels=["Thực tế tốt", "Thực tế xấu"], title=f"Ma trận nhầm lẫn – {NAMES[chosen]}")
    axes[1].grid(False)
    f_cmp = savefig(fig, figdir / "m4_02_so_sanh.png")

    # ------------------------------------------------------------- ablation biểu diễn (train → validation)
    vp, mp = best[chosen]
    ab = []
    variants = {
        "Cấu hình tốt nhất": (vp, "text"),
        "Chỉ unigram (từ đơn)": ({**vp, "analyzer": "word", "ngram": "1"}, "text"),
        "Từ, n-gram 1–2": ({**vp, "analyzer": "word", "ngram": "1-2"}, "text"),
        "Ký tự 2–5 (char_wb)": ({**vp, "analyzer": "char_wb", "ngram": "2-5"}, "text"),
        "GIỮ dòng mẫu Shopee (rò rỉ nhãn)": (vp, "raw"),
    }
    for name, (v, col) in variants.items():
        _, _, pred, _ = fit_eval(chosen, v, mp, tr[col], tr["y"], va[col])
        ab.append({"bien_the": name, "f1_val": f1_bad(va["y"], pred)})
    ab = pd.DataFrame(ab)
    ab["delta_vs_tot_nhat"] = ab["f1_val"] - ab.loc[0, "f1_val"]
    R.add("ablation", "m4", ab.assign(model=chosen))

    # learning curve
    lc = []
    for frac in (0.1, 0.2, 0.4, 0.6, 0.8, 1.0):
        part = tr.iloc[-max(300, int(len(tr) * frac)):]
        _, _, pred, _ = fit_eval(chosen, vp, mp, part["text"], part["y"], va["text"])
        _, _, pin, _ = fit_eval(chosen, vp, mp, part["text"], part["y"], part["text"])
        lc.append({"ti_le_train": frac, "so_dong": len(part), "f1_train": f1_bad(part["y"], pin),
                   "f1_val": f1_bad(va["y"], pred)})
    lc = pd.DataFrame(lc)
    R.add("learning_curve", "m4", lc.assign(model=chosen))

    # phân khúc test: độ dài nội dung, số sao không dùng (là nhãn) → shop, độ dài
    tt = te.assign(pred=preds[chosen], n_words=te["text"].str.split().str.len())
    tt["do_dai"] = pd.cut(tt["n_words"], [0, 5, 15, 40, 1e9], labels=["1–5 từ", "6–15 từ", "16–40 từ", ">40 từ"])
    seg = []
    for col in ("do_dai", "shop_code"):
        for v, g in tt.groupby(col, observed=True):
            if len(g) >= 100 and g["y"].nunique() == 2:
                seg.append({"phan_khuc": col, "gia_tri": str(v), "so_dong": len(g), "ti_le_nen": g["y"].mean(),
                            "f1_bad": f1_bad(g["y"], g["pred"]),
                            "recall_bad": recall_score(g["y"], g["pred"], zero_division=0)})
    seg = pd.DataFrame(seg)
    R.add("phan_khuc", "m4", seg.assign(model=chosen))

    # từ khoá (hệ số LR, chỉ khi dùng word analyzer thì dễ đọc)
    vec, lr = fitted["logreg"]
    terms = np.array(vec.get_feature_names_out())
    coef = lr.coef_[0]
    top = pd.concat([pd.DataFrame({"term": terms[np.argsort(-coef)[:20]], "weight": np.sort(coef)[::-1][:20],
                                   "huong": "Chê"}),
                     pd.DataFrame({"term": terms[np.argsort(coef)[:20]], "weight": np.sort(coef)[:20],
                                   "huong": "Khen"})])
    R.add("giai_thich", "m4", top.assign(model="logreg"))

    fig, axes = plt.subplots(1, 3, figsize=(15, 4.6))
    a2 = ab.iloc[::-1]
    axes[0].barh(a2["bien_the"], a2["f1_val"], color=[COLORS[3] if "rò rỉ" in b else COLORS[0] for b in a2["bien_the"]])
    axes[0].set(title="Ablation biểu diễn văn bản (F1 val)", xlabel="F1")
    axes[1].plot(lc["so_dong"], lc["f1_train"], marker="o", label="Train")
    axes[1].plot(lc["so_dong"], lc["f1_val"], marker="o", label="Validation")
    axes[1].set(title="Learning curve", xlabel="Số đánh giá học (gần nhất)", ylabel="F1")
    axes[1].legend()
    t2 = top.iloc[np.r_[0:12, 20:32]].sort_values("weight")
    axes[2].barh(t2["term"], t2["weight"], color=[COLORS[3] if w > 0 else COLORS[2] for w in t2["weight"]])
    axes[2].set(title="Từ khoá: hệ số Logistic (đỏ = chê)", xlabel="Hệ số")
    f_ab = savefig(fig, figdir / "m4_03_ablation_lc_tu_khoa.png")

    # ------------------------------------------------------------- lý do chê (OvR)
    from sklearn.linear_model import LogisticRegression
    from sklearn.multiclass import OneVsRestClassifier
    cols = [c for c in REASONS if c in df.columns]
    bad = df[(df["y"] == 1) & df[cols].any(axis=1)]
    btr, bte = bad[bad["review_date"] <= q80], bad[bad["review_date"] > q80]
    reason_rows = []
    if len(btr) > 200 and len(bte) > 50:
        v2 = make_vec({**vp, "min_df": 2})
        ovr = OneVsRestClassifier(LogisticRegression(max_iter=3000, class_weight="balanced", C=4.0))
        ovr.fit(v2.fit_transform(btr["text"]), btr[cols].astype(int))
        pr = ovr.predict(v2.transform(bte["text"]))
        Y = bte[cols].astype(int).to_numpy()
        for i, c in enumerate(cols):
            prior = btr[c].mean()
            reason_rows.append({"ly_do": REASONS[c], "ti_le_test": Y[:, i].mean(),
                                "f1": f1_score(Y[:, i], pr[:, i], zero_division=0),
                                "f1_baseline_doan_tat_ca": f1_score(Y[:, i], np.ones_like(Y[:, i]), zero_division=0),
                                "prior_train": prior})
        reason_rows.append({"ly_do": "micro-F1 (cả 4)", "f1": f1_score(Y, pr, average="micro", zero_division=0),
                            "f1_baseline_doan_tat_ca": f1_score(Y, np.ones_like(Y), average="micro", zero_division=0)})
    reasons = pd.DataFrame(reason_rows)
    R.add("phan_khuc", "m4", reasons.assign(phan_khuc="ly_do_che"))

    best_row = cmp[cmp["model"] == chosen].iloc[0]
    R.add("tong_hop", "m4", pd.DataFrame([{
        "mo_hinh_chon": NAMES[chosen], "chi_so_chinh": "f1_bad", "test": best_row["f1_bad"],
        "ci_low": best_row["f1_ci_low"], "ci_high": best_row["f1_ci_high"], "ti_le_nen": float(yt.mean()),
        "roc_auc": np.nan, "val_best": val_f1[chosen], "n_train": len(trva), "n_val": len(va), "n_test": len(te)}]))

    rep.h("Kết quả chính")
    rep.p(f"Mô hình chọn theo validation: **{NAMES[chosen]}** (TF-IDF {vp['analyzer']} {vp['ngram']}, "
          f"min_df={vp['min_df']}). Test: F1 lớp xấu = **{best_row['f1_bad']:.4f}** "
          f"(CI 95% {best_row['f1_ci_low']:.4f} – {best_row['f1_ci_high']:.4f}).")
    rep.h("1. Tinh chỉnh (Optuna: biểu diễn văn bản + mô hình, train → validation)", 3)
    rep.table(pd.DataFrame([{"mo_hinh": NAMES[k], "f1_val_mac_dinh": st.trials[0].value, "f1_val_tot_nhat": st.best_value,
                             "tfidf": f"{best[k][0]['analyzer']} {best[k][0]['ngram']} min_df={best[k][0]['min_df']}",
                             "tham_so": str(best[k][1])} for k, st in studies.items()]))
    rep.fig(f_opt, "Lịch sử tối ưu và mức ảnh hưởng của tham số")
    rep.h("2. So sánh trên test", 3)
    rep.table(cmp)
    rep.fig(f_cmp, "F1 trên test kèm CI 95% và ma trận nhầm lẫn")
    rep.h("3. Kiểm định thống kê", 3)
    rep.table(tests_df)
    rep.h("4. Ablation biểu diễn văn bản & learning curve", 3)
    rep.p("Dòng \"GIỮ dòng mẫu Shopee\" cho thấy nếu không làm sạch, F1 bị thổi phồng do mẫu chọn sẵn chứa thông tin "
          "số sao — đây là lý do bước làm sạch là bắt buộc.")
    rep.table(ab)
    rep.table(lc)
    rep.fig(f_ab, "Ablation, learning curve và từ khoá đặc trưng")
    rep.h("5. Phân khúc và bài toán phụ: lý do chê", 3)
    rep.table(seg)
    rep.table(reasons)
    rep.write()
