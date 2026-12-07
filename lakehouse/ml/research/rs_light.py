"""
rs_light.py — nghiên cứu "nhẹ" cho M2, M5, M7, M8, M9: phân tích độ nhạy tham số + khoảng tin cậy + độ ổn định.

Các bài toán này không có "nhãn đúng" rõ ràng (phân cụm, luật kết hợp, bất thường) hoặc dữ liệu ngắn (quảng cáo),
nên trọng tâm là: kết luận có còn đúng khi đổi tham số không (sensitivity), kết quả có ổn định khi lấy mẫu lại không
(bootstrap / nhiều seed), và chỉ số kiểm tra ngoài mẫu (holdout theo thời gian) khi có thể.
"""
from __future__ import annotations

from collections import Counter
from itertools import combinations

import numpy as np
import pandas as pd

from rs_common import COLORS, SEED, Features, Profile, Report, Results, log, plt_setup, savefig


# ============================================================================================ M2
def m2(F: Features, R: Results, prof: Profile, out):
    from sklearn.cluster import DBSCAN, KMeans
    from sklearn.metrics import (adjusted_rand_score, calinski_harabasz_score, davies_bouldin_score,
                                 silhouette_score)
    from sklearn.mixture import GaussianMixture
    from sklearn.neighbors import NearestNeighbors
    from sklearn.preprocessing import StandardScaler
    plt = plt_setup()
    rep = Report("m2", "Phân cụm khách hàng (R, F, M) — độ nhạy và độ ổn định", out)
    df = F.get("m2_rfm")
    X = np.column_stack([np.log1p(df["recency_days"]), np.log1p(df["orders"]), np.log1p(df["revenue"].clip(lower=0))])
    Xs = StandardScaler().fit_transform(X)
    rng = np.random.default_rng(SEED)
    n_s = min(15000 if prof.name == "full" else 5000, len(Xs))
    samp = rng.choice(len(Xs), n_s, replace=False)
    rows = []
    for k in range(2, 11):
        km = KMeans(n_clusters=k, n_init=5, random_state=SEED).fit(Xs)
        lab = km.labels_
        sils = [silhouette_score(Xs[s], lab[s]) for s in
                (rng.choice(len(Xs), n_s, replace=False) for _ in range(5))]
        ari = []
        for s in prof.seeds:                                               # độ ổn định: học lại trên 80% mẫu, seed khác
            sub = np.random.default_rng(s).choice(len(Xs), int(0.8 * len(Xs)), replace=False)
            km2 = KMeans(n_clusters=k, n_init=3, random_state=s).fit(Xs[sub])
            ari.append(adjusted_rand_score(lab[sub], km2.labels_))
        gm = GaussianMixture(n_components=k, random_state=SEED).fit(Xs[samp])
        rows.append({"k": k, "silhouette": np.mean(sils), "silhouette_sd": np.std(sils, ddof=1),
                     "davies_bouldin": davies_bouldin_score(Xs[samp], lab[samp]),
                     "calinski_harabasz": calinski_harabasz_score(Xs[samp], lab[samp]), "inertia": km.inertia_,
                     "ari_on_dinh_tb": np.mean(ari), "ari_on_dinh_min": np.min(ari), "gmm_bic": gm.bic(Xs[samp])})
    kd = pd.DataFrame(rows)
    nn = NearestNeighbors(n_neighbors=20).fit(Xs[samp])
    dist = nn.kneighbors(Xs[samp])[0]
    db_rows = []
    for ms in (5, 10, 20):
        for q in (0.80, 0.85, 0.90, 0.95):
            eps = float(np.quantile(dist[:, ms - 1], q))
            lab = DBSCAN(eps=eps, min_samples=ms).fit(Xs[samp]).labels_
            core = lab >= 0
            n_c = len(set(lab[core]))
            db_rows.append({"min_samples": ms, "phan_vi_eps": q, "eps": eps, "so_cum": n_c, "ti_le_nhieu": 1 - core.mean(),
                            "silhouette": silhouette_score(Xs[samp][core], lab[core]) if n_c >= 2 else np.nan})
    db = pd.DataFrame(db_rows)
    R.add("do_nhay_bai_toan_nhe", "m2", pd.concat([kd.assign(phan_tich="kmeans_theo_k"),
                                                    db.assign(phan_tich="dbscan_luoi")], ignore_index=True))
    cand = kd[(kd["k"] >= 3) & (kd["k"] <= 6)]
    k_best = int(cand.loc[cand["silhouette"].idxmax(), "k"])
    lab = KMeans(n_clusters=k_best, n_init=10, random_state=SEED).fit(Xs).labels_
    ari_rfm = adjusted_rand_score(df["segment"].astype(str), lab)
    br = kd[kd["k"] == k_best].iloc[0]
    R.add("tong_hop", "m2", pd.DataFrame([{"mo_hinh_chon": f"K-Means K={k_best}", "chi_so_chinh": "silhouette",
                                           "test": br["silhouette"],
                                           "ci_low": br["silhouette"] - 1.96 * br["silhouette_sd"],
                                           "ci_high": br["silhouette"] + 1.96 * br["silhouette_sd"],
                                           "ghi_chu": f"ARI ổn định {br['ari_on_dinh_tb']:.3f}; ARI với phân khúc RFM luật "
                                                      f"{ari_rfm:.3f}", "n_train": len(Xs)}]))
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    axes[0].errorbar(kd["k"], kd["silhouette"], yerr=1.96 * kd["silhouette_sd"], marker="o", capsize=3, color=COLORS[0])
    axes[0].axvline(k_best, ls="--", color="#666", lw=1)
    axes[0].set(title="Silhouette theo K (5 mẫu, ±1,96 SD)", xlabel="K", ylabel="Silhouette")
    axes[1].plot(kd["k"], kd["ari_on_dinh_tb"], marker="o", label="ARI trung bình", color=COLORS[1])
    axes[1].plot(kd["k"], kd["ari_on_dinh_min"], marker="o", ls=":", label="ARI thấp nhất", color=COLORS[1])
    axes[1].set(title="Độ ổn định cụm (học lại trên 80% dữ liệu)", xlabel="K", ylabel="ARI")
    axes[1].legend()
    ax2 = axes[2]
    ax2.plot(kd["k"], kd["davies_bouldin"], marker="o", color=COLORS[2], label="Davies–Bouldin (thấp = tốt)")
    ax2.set(title="Davies–Bouldin và BIC (GMM)", xlabel="K")
    ax3 = ax2.twinx()
    ax3.plot(kd["k"], kd["gmm_bic"], marker="s", color=COLORS[3], label="BIC GMM")
    ax3.grid(False)
    ax2.legend(loc="upper left", fontsize=8)
    ax3.legend(loc="upper right", fontsize=8)
    f1 = savefig(fig, out / "figures" / "m2_01_chon_k_on_dinh.png")
    rep.h("Kết quả")
    rep.p(f"K được chọn (3–6, silhouette cao nhất): **{k_best}**, silhouette {br['silhouette']:.3f} ± "
          f"{1.96 * br['silhouette_sd']:.3f}; độ ổn định ARI {br['ari_on_dinh_tb']:.3f} (1 = luôn chia giống nhau). "
          f"So với phân khúc RFM theo luật: ARI = {ari_rfm:.3f}.")
    rep.table(kd)
    rep.fig(f1, "Chọn K: silhouette, độ ổn định, Davies–Bouldin, BIC")
    rep.h("DBSCAN: lưới tham số", 3)
    rep.p("DBSCAN rất nhạy với eps: số cụm và tỉ lệ điểm nhiễu thay đổi mạnh → lý do không chọn DBSCAN cho phân khúc.")
    rep.table(db)
    rep.write()


# ============================================================================================ M5
def _apriori(baskets, min_cnt):
    n = len(baskets)
    c1 = Counter(i for b in baskets for i in b)
    f1 = {i for i, c in c1.items() if c >= min_cnt}
    c2 = Counter(p for b in baskets for p in combinations([i for i in b if i in f1], 2))
    f2 = {p: c for p, c in c2.items() if c >= min_cnt}
    c3 = Counter()
    for b in baskets:
        its = [i for i in b if i in f1]
        if len(its) >= 3:
            for t in combinations(its, 3):
                if all(p in f2 for p in combinations(t, 2)):
                    c3[t] += 1
    f3 = {t: c for t, c in c3.items() if c >= min_cnt}
    rules = []
    for itemset, cnt in list(f2.items()) + list(f3.items()):
        for cons in itemset:
            ante = tuple(i for i in itemset if i != cons)
            a_cnt = c1[ante[0]] if len(ante) == 1 else f2.get(ante, 0)
            if a_cnt:
                conf = cnt / a_cnt
                rules.append((ante, cons, cnt / n, conf, conf / (c1[cons] / n)))
    return pd.DataFrame(rules, columns=["ante", "cons", "support", "confidence", "lift"]), len(f2), len(f3)


def m5(F: Features, R: Results, prof: Profile, out):
    plt = plt_setup()
    rep = Report("m5", "Luật mua kèm — độ nhạy ngưỡng và kiểm tra ngoài thời gian", out)
    lines = F.get("m5_lines")
    lines["created_date"] = pd.to_datetime(lines["created_date"])
    b = lines.groupby("order_id").agg(items=("product_id", lambda s: tuple(sorted(set(int(x) for x in s)))),
                                      d=("created_date", "min"))
    b = b[b["items"].map(len) >= 2]
    split = b["d"].quantile(0.8)
    tr, te = list(b[b["d"] <= split]["items"]), [set(x) for x in b[b["d"] > split]["items"]]
    R.add("chia_du_lieu", "m5", pd.DataFrame([{"tap": "train (80% giỏ sớm)", "den_ngay": split.date(), "so_gio": len(tr)},
                                              {"tap": "test (20% giỏ muộn)", "den_ngay": b["d"].max().date(),
                                               "so_gio": len(te)}]))
    rows, keep_rules = [], None
    rng = np.random.default_rng(SEED)
    for ms in (10, 15, 25, 40, 60):
        r, n2, n3 = _apriori(tr, ms)
        for lt in (1.2, 1.5, 2.0):
            rr = r[(r["lift"] > lt) & (r["confidence"] >= 0.05)].copy()
            if len(rr) == 0:
                rows.append({"min_support_gio": ms, "nguong_lift": lt, "so_luat": 0})
                continue
            tc = []
            for a, c in zip(rr["ante"], rr["cons"]):
                has = [x for x in te if set(a) <= x]
                tc.append(sum(c in x for x in has) / len(has) if has else np.nan)
            rr["test_conf"] = tc
            ok = rr["test_conf"].notna()
            v = rr.loc[ok, "test_conf"].to_numpy()
            boots = [rng.choice(v, len(v)).mean() for _ in range(prof.n_boot)] if len(v) else [np.nan]
            ratio = (rr.loc[ok, "test_conf"] / rr.loc[ok, "confidence"]).median() if ok.any() else np.nan
            rows.append({"min_support_gio": ms, "nguong_lift": lt, "so_cap_pho_bien": n2, "so_bo_ba": n3,
                         "so_luat": len(rr), "confidence_train_tb": rr["confidence"].mean(),
                         "confidence_test_tb": v.mean() if len(v) else np.nan,
                         "ci_low": np.nanpercentile(boots, 2.5), "ci_high": np.nanpercentile(boots, 97.5),
                         "ti_le_giu_confidence_trung_vi": ratio, "ti_le_luat_kiem_duoc": ok.mean()})
            if ms == 25 and lt == 1.2:
                keep_rules = rr
    sens = pd.DataFrame(rows)
    R.add("do_nhay_bai_toan_nhe", "m5", sens.assign(phan_tich="min_support_x_lift"))
    main = sens[(sens["min_support_gio"] == 25) & (sens["nguong_lift"] == 1.2)]
    if len(main) and main["so_luat"].iloc[0] > 0:
        mr = main.iloc[0]
        R.add("tong_hop", "m5", pd.DataFrame([{"mo_hinh_chon": "Apriori (min 25 giỏ, lift>1,2)",
                                               "chi_so_chinh": "confidence trên test", "test": mr["confidence_test_tb"],
                                               "ci_low": mr["ci_low"], "ci_high": mr["ci_high"],
                                               "ghi_chu": f"{int(mr['so_luat'])} luật", "n_train": len(tr),
                                               "n_test": len(te)}]))
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    for i, lt in enumerate((1.2, 1.5, 2.0)):
        s = sens[sens["nguong_lift"] == lt]
        axes[0].plot(s["min_support_gio"], s["so_luat"], marker="o", label=f"lift > {lt}", color=COLORS[i])
        axes[1].errorbar(s["min_support_gio"] + i * 0.6, s["confidence_test_tb"],
                         yerr=[s["confidence_test_tb"] - s["ci_low"], s["ci_high"] - s["confidence_test_tb"]],
                         marker="o", capsize=3, label=f"lift > {lt}", color=COLORS[i])
    axes[0].set(title="Số luật theo ngưỡng support", xlabel="Số giỏ tối thiểu", ylabel="Số luật")
    axes[1].set(title="Confidence trên giai đoạn test (CI 95%)", xlabel="Số giỏ tối thiểu", ylabel="Confidence test")
    axes[0].legend()
    axes[1].legend()
    f1 = savefig(fig, out / "figures" / "m5_01_do_nhay.png")
    if keep_rules is not None and len(keep_rules):
        fig, ax = plt.subplots(figsize=(5.5, 5))
        k = keep_rules.dropna(subset=["test_conf"])
        ax.scatter(k["confidence"], k["test_conf"], s=12 + 4 * np.clip(k["lift"], 0, 20), alpha=0.5, color=COLORS[0])
        mx = max(k["confidence"].max(), k["test_conf"].max())
        ax.plot([0, mx], [0, mx], ls="--", color="#999", lw=1)
        ax.set(title="Luật: confidence train vs test (cỡ = lift)", xlabel="Confidence train", ylabel="Confidence test")
        f2 = savefig(fig, out / "figures" / "m5_02_train_vs_test.png")
    rep.h("Kết quả")
    rep.p("Luật học trên 80% giỏ sớm, kiểm tra trên 20% giỏ muộn: luật tốt phải giữ được confidence ở giai đoạn sau.")
    rep.table(sens)
    rep.fig(f1, "Độ nhạy theo ngưỡng support và lift")
    if keep_rules is not None and len(keep_rules):
        rep.fig(f2, "Confidence train so với test của từng luật")
    rep.write()


# ============================================================================================ M7
def _robust_z(s, w):
    med = s.shift(1).rolling(w, min_periods=max(7, w // 2)).median()
    mad = (s.shift(1) - med).abs().rolling(w, min_periods=max(7, w // 2)).median()
    return (s - med) / (1.4826 * mad.replace(0, np.nan)), med


def m7(F: Features, R: Results, prof: Profile, out):
    from sklearn.ensemble import IsolationForest
    plt = plt_setup()
    rep = Report("m7", "Phát hiện ngày bán bất thường — độ nhạy ngưỡng", out)
    cal = F.get("m7_calendar")
    cal["date_day"] = pd.to_datetime(cal["date_day"])
    dd = set(cal.loc[cal["is_double_day"].astype(bool), "date_day"])
    ch = F.get("m7_channel_daily")
    ch["d"] = pd.to_datetime(ch["d"])
    rows = []
    for w in (14, 28, 56):
        parts = []
        for k, g in ch.groupby("channel_code"):
            g = g.set_index("d").reindex(pd.date_range(g["d"].min(), ch["d"].max())).fillna({"orders": 0})
            z, med = _robust_z(g["orders"].astype(float), w)
            parts.append(pd.DataFrame({"d": g.index, "key": k, "v": g["orders"].to_numpy(), "z": z.to_numpy(),
                                       "med": med.to_numpy()}))
        a = pd.concat(parts)
        a = a[a["med"].notna() & (a["d"] > a["d"].max() - pd.Timedelta(days=365))].copy()
        a["z"] = a["z"].replace([np.inf, -np.inf], np.nan).fillna(0).clip(-50, 50)
        a["is_dd"] = a["d"].isin(dd)
        a["ratio"] = np.log1p(a["v"]) - np.log1p(a["med"])
        a["dow"] = a["d"].dt.dayofweek
        feats = a[["ratio", "dow", "z"]].assign(dd=a["is_dd"].astype(int)).fillna(0)
        for zt in (2.5, 3.0, 3.5, 4.0, 5.0):
            fz = (a["z"].abs() > zt).to_numpy()
            rows.append({"phuong_phap": "robust z", "cua_so": w, "tham_so": zt, "ti_le_bat_thuong": fz.mean(),
                         "bat_ngay_doi": (fz & a["is_dd"].to_numpy() & (a["z"] > 0).to_numpy()).sum()
                         / max(a["is_dd"].sum(), 1), "ti_le_ngay_thuong_bi_bat": fz[~a["is_dd"].to_numpy()].mean()})
        for cont in (0.005, 0.01, 0.02, 0.05):
            fi = IsolationForest(n_estimators=200, contamination=cont, random_state=SEED).fit_predict(feats) == -1
            fz = (a["z"].abs() > 3.5).to_numpy()
            rows.append({"phuong_phap": "Isolation Forest", "cua_so": w, "tham_so": cont, "ti_le_bat_thuong": fi.mean(),
                         "bat_ngay_doi": (fi & a["is_dd"].to_numpy() & (a["z"] > 0).to_numpy()).sum()
                         / max(a["is_dd"].sum(), 1), "ti_le_ngay_thuong_bi_bat": fi[~a["is_dd"].to_numpy()].mean(),
                         "jaccard_voi_z3_5": (fi & fz).sum() / max((fi | fz).sum(), 1)})
    sens = pd.DataFrame(rows)
    R.add("do_nhay_bai_toan_nhe", "m7", sens.assign(phan_tich="nguong_x_cua_so (cấp kênh)"))
    main = sens[(sens["phuong_phap"] == "Isolation Forest") & (sens["cua_so"] == 28) & (sens["tham_so"] == 0.01)]
    if len(main):
        R.add("tong_hop", "m7", pd.DataFrame([{"mo_hinh_chon": "Isolation Forest (1%) + robust z (|z|>3,5), cửa sổ 28",
                                               "chi_so_chinh": "tỉ lệ bắt ngày đôi", "test": main["bat_ngay_doi"].iloc[0],
                                               "ghi_chu": f"Jaccard với z = {main['jaccard_voi_z3_5'].iloc[0]:.3f}"}]))
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    for i, w in enumerate((14, 28, 56)):
        s = sens[(sens["phuong_phap"] == "robust z") & (sens["cua_so"] == w)]
        axes[0].plot(s["ti_le_ngay_thuong_bi_bat"], s["bat_ngay_doi"], marker="o", label=f"z, cửa sổ {w}", color=COLORS[i])
        s = sens[(sens["phuong_phap"] == "Isolation Forest") & (sens["cua_so"] == w)]
        axes[0].plot(s["ti_le_ngay_thuong_bi_bat"], s["bat_ngay_doi"], marker="s", ls=":", label=f"IF, cửa sổ {w}",
                     color=COLORS[i])
    axes[0].set(title="Đánh đổi: bắt ngày đôi vs báo động ngày thường", xlabel="Tỉ lệ ngày thường bị gắn cờ",
                ylabel="Tỉ lệ ngày đôi được bắt (tăng)")
    axes[0].legend(fontsize=7)
    s = sens[(sens["phuong_phap"] == "Isolation Forest")]
    for i, w in enumerate((14, 28, 56)):
        q = s[s["cua_so"] == w]
        axes[1].plot(q["tham_so"], q["jaccard_voi_z3_5"], marker="o", label=f"cửa sổ {w}", color=COLORS[i])
    axes[1].set(title="Độ trùng IF với z-score (|z|>3,5)", xlabel="contamination", ylabel="Jaccard")
    axes[1].legend()
    f1 = savefig(fig, out / "figures" / "m7_01_do_nhay.png")
    rep.h("Kết quả")
    rep.p("Không có nhãn \"bất thường thật\"; dùng ngày đôi (sự kiện đã biết, bán tăng mạnh) làm phép thử: phương pháp tốt "
          "bắt được nhiều ngày đôi mà không gắn cờ quá nhiều ngày thường.")
    rep.table(sens)
    rep.fig(f1, "Độ nhạy ngưỡng và cửa sổ")
    rep.write()


# ============================================================================================ M8
def m8(F: Features, R: Results, prof: Profile, out):
    from sklearn.cluster import AgglomerativeClustering, KMeans
    from sklearn.metrics import adjusted_rand_score, silhouette_score
    plt = plt_setup()
    rep = Report("m8", "Phân cụm hình dạng đường bán — độ nhạy và độ ổn định", out)
    lc = F.get("m8_lifecycle")
    lc["m"] = pd.to_datetime(lc["m"])
    months = sorted(lc["m"].unique())[-12:]
    piv = lc[lc["m"].isin(months)].pivot_table(index="product_id", columns="m", values="demand_units", aggfunc="sum")
    piv = piv.reindex(columns=months)
    piv = piv[(piv.notna().sum(axis=1) == 12) & (piv.mean(axis=1) >= 10)]
    X = piv.div(piv.mean(axis=1), axis=0).to_numpy()
    if len(X) < 12:
        log("  m8: quá ít sản phẩm, bỏ qua")
        return
    rows = []
    for k in range(2, min(9, len(X) // 3)):
        km = KMeans(n_clusters=k, n_init=20, random_state=SEED).fit(X)
        r = {"k": k, "kmeans": silhouette_score(X, km.labels_)}
        for link in ("ward", "average", "complete"):
            r[f"agglo_{link}"] = silhouette_score(X, AgglomerativeClustering(n_clusters=k, linkage=link).fit(X).labels_)
        aris = []
        for s in prof.seeds:
            idx = np.random.default_rng(s).choice(len(X), len(X), replace=True)
            km2 = KMeans(n_clusters=k, n_init=10, random_state=s).fit(X[idx])
            aris.append(adjusted_rand_score(km.labels_, km2.predict(X)))
        r["ari_bootstrap_tb"], r["ari_bootstrap_sd"] = np.mean(aris), np.std(aris, ddof=1)
        rows.append(r)
    kd = pd.DataFrame(rows)
    R.add("do_nhay_bai_toan_nhe", "m8", kd.assign(phan_tich="k_x_thuat_toan"))
    cand = kd[(kd["k"] >= 3) & (kd["k"] <= 6)] if (kd["k"] >= 3).any() else kd
    kb = int(cand.loc[cand["kmeans"].idxmax(), "k"])
    br = kd[kd["k"] == kb].iloc[0]
    R.add("tong_hop", "m8", pd.DataFrame([{"mo_hinh_chon": f"K-Means K={kb}", "chi_so_chinh": "silhouette",
                                           "test": br["kmeans"], "ghi_chu": f"ARI bootstrap {br['ari_bootstrap_tb']:.3f}",
                                           "n_train": len(X)}]))
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    for i, c in enumerate(["kmeans", "agglo_ward", "agglo_average", "agglo_complete"]):
        axes[0].plot(kd["k"], kd[c], marker="o", label=c, color=COLORS[i])
    axes[0].set(title="Silhouette theo K và thuật toán", xlabel="K")
    axes[0].legend(fontsize=8)
    axes[1].errorbar(kd["k"], kd["ari_bootstrap_tb"], yerr=kd["ari_bootstrap_sd"], marker="o", capsize=3, color=COLORS[1])
    axes[1].set(title="Độ ổn định K-Means (bootstrap sản phẩm)", xlabel="K", ylabel="ARI")
    f1 = savefig(fig, out / "figures" / "m8_01_do_nhay.png")
    rep.h("Kết quả")
    rep.p(f"{len(X)} sản phẩm đủ 12 tháng. K chọn = {kb} (silhouette {br['kmeans']:.3f}, ARI bootstrap "
          f"{br['ari_bootstrap_tb']:.3f} ± {br['ari_bootstrap_sd']:.3f}).")
    rep.table(kd)
    rep.fig(f1, "Độ nhạy theo K, thuật toán và độ ổn định")
    rep.write()


# ============================================================================================ M9
def m9(F: Features, R: Results, prof: Profile, out):
    from sklearn.ensemble import RandomForestRegressor
    from sklearn.linear_model import LinearRegression
    from sklearn.metrics import r2_score
    plt = plt_setup()
    rep = Report("m9", "Hiệu quả chi phí quảng cáo — kiểm định chéo thời gian và khoảng tin cậy độ co giãn", out)
    ads = F.get("m9_ads")
    ads["d"] = pd.to_datetime(ads["d"])
    ads = ads[ads["spend"] > 0].sort_values("d").copy()
    ads["ls"], ads["lg"] = np.log1p(ads["spend"]), np.log1p(ads["gmv"])
    ads["dow"] = ads["d"].dt.dayofweek
    feats = ["ls_rel", "item_spend_level", "item_level", "is_double_day", "dow"]

    def prep(tr, te):
        im, sm = tr.groupby("item_key")["lg"].mean(), tr.groupby("item_key")["ls"].mean()
        out_ = []
        for d in (tr.copy(), te.copy()):
            d["item_level"] = d["item_key"].map(im).fillna(tr["lg"].mean())
            d["item_spend_level"] = d["item_key"].map(sm).fillna(tr["ls"].mean())
            d["ls_rel"] = d["ls"] - d["item_spend_level"]
            out_.append(d)
        return out_

    days = np.sort(ads["d"].unique())
    cv_rows = []
    n_fold = 5
    for k in range(n_fold):                                                # expanding window, mỗi fold 14 ngày
        end = len(days) - (n_fold - k - 1) * 14
        cut = end - 14
        if cut < 30:
            continue
        tr, te = prep(ads[ads["d"] < days[cut]], ads[(ads["d"] >= days[cut]) & (ads["d"] < days[min(end, len(days) - 1)])])
        if len(te) < 30:
            continue
        lin = LinearRegression().fit(tr[feats], tr["lg"])
        rf = RandomForestRegressor(n_estimators=200, min_samples_leaf=10, n_jobs=-1, random_state=SEED).fit(tr[feats],
                                                                                                           tr["lg"])
        cv_rows.append({"fold": k + 1, "tu_ngay": pd.Timestamp(days[cut]).date(), "so_dong_test": len(te),
                        "r2_loglog": r2_score(te["lg"], lin.predict(te[feats])),
                        "r2_rf": r2_score(te["lg"], rf.predict(te[feats])),
                        "beta_fold": lin.coef_[0]})
    cv = pd.DataFrame(cv_rows)
    tr, _ = prep(ads, ads)
    beta = LinearRegression().fit(tr[feats], tr["lg"]).coef_[0]
    items = ads["item_key"].unique()
    rng = np.random.default_rng(SEED)
    bs = []
    g = {k: v for k, v in tr.groupby("item_key")}
    for _ in range(min(prof.n_boot, 500)):                                 # bootstrap theo listing (cụm)
        pick = rng.choice(items, len(items))
        d = pd.concat([g[i] for i in pick])
        bs.append(LinearRegression().fit(d[feats], d["lg"]).coef_[0])
    lo, hi = np.percentile(bs, [2.5, 97.5])
    sim = []
    for b in (0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8):
        sim.append({"beta_mo_phong": b, "roas_bien_he_so": b,
                    "gmv_khi_tang_ngan_sach_25pct": 1.25 ** b - 1, "gmv_khi_giam_ngan_sach_25pct": 0.75 ** b - 1})
    sens = pd.concat([cv.assign(phan_tich="cv_thoi_gian"),
                      pd.DataFrame([{"phan_tich": "beta_bootstrap_listing", "beta": beta, "ci_low": lo, "ci_high": hi,
                                     "so_listing": len(items)}]),
                      pd.DataFrame(sim).assign(phan_tich="do_nhay_beta_mo_phong")], ignore_index=True)
    R.add("do_nhay_bai_toan_nhe", "m9", sens)
    if len(cv):
        best = "Random Forest" if cv["r2_rf"].mean() > cv["r2_loglog"].mean() else "Hồi quy log-log"
        col = "r2_rf" if best == "Random Forest" else "r2_loglog"
        R.add("tong_hop", "m9", pd.DataFrame([{"mo_hinh_chon": best, "chi_so_chinh": "R² (CV thời gian)",
                                               "test": cv[col].mean(), "ci_low": cv[col].mean() - 1.96 * cv[col].std(),
                                               "ci_high": cv[col].mean() + 1.96 * cv[col].std(),
                                               "ghi_chu": f"β = {beta:.2f} (CI {lo:.2f}–{hi:.2f}), quan sát, không nhân quả",
                                               "n_train": len(ads)}]))
    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    if len(cv):
        x = np.arange(len(cv))
        axes[0].bar(x - 0.2, cv["r2_loglog"], 0.4, label="Log-log", color=COLORS[0])
        axes[0].bar(x + 0.2, cv["r2_rf"], 0.4, label="Random Forest", color=COLORS[1])
        axes[0].set_xticks(x)
        axes[0].set_xticklabels([str(d) for d in cv["tu_ngay"]], rotation=20, fontsize=8)
        axes[0].set(title="R² theo fold thời gian (14 ngày / fold)", ylabel="R²")
        axes[0].legend(loc="lower right", fontsize=8)
    axes[1].hist(bs, bins=30, color=COLORS[2], alpha=0.8)
    axes[1].axvline(beta, color="#333", lw=1.5, label=f"β = {beta:.2f}")
    axes[1].axvspan(0.2, 0.8, color=COLORS[1], alpha=0.12, label="Khoảng β dùng mô phỏng")
    axes[1].set(title="Phân phối bootstrap của β (lấy lại theo listing)", xlabel="β")
    axes[1].legend(fontsize=8)
    f1 = savefig(fig, out / "figures" / "m9_01_cv_beta.png")
    rep.h("Kết quả")
    rep.p(f"Độ co giãn quan sát β = **{beta:.3f}** (CI 95% bootstrap theo listing: {lo:.3f} – {hi:.3f}). β > 1 không hợp lý "
          "về kinh tế → phản ánh nội sinh (chi phí QC tăng theo lưu lượng) chứ không phải tác động nhân quả; mô phỏng "
          "ngân sách chỉ dùng β trong 0,2–0,8. Muốn β nhân quả cần thử nghiệm A/B ngân sách.")
    rep.table(cv)
    rep.table(pd.DataFrame(sim))
    rep.fig(f1, "R² theo fold thời gian và phân phối bootstrap của β")
    rep.write()
