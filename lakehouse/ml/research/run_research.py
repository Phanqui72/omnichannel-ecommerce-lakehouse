"""
run_research.py — chạy gói nghiên cứu học máy và xuất: báo cáo Markdown, biểu đồ PNG, Excel thống kê, best_params.json.

    python ml/research/run_research.py                       # mọi bài toán, profile full
    python ml/research/run_research.py --profile quick       # chạy thử nhanh (ít thử nghiệm, ít bootstrap)
    python ml/research/run_research.py --tasks m1,m3 --features exports/ml_features --out ml/research/outputs
    python ml/research/run_research.py --apply-best-params   # chép best_params.json sang scripts/ (pipeline dùng)

Đầu ra (thư mục --out):
    BAO_CAO_NGHIEN_CUU_ML.md   báo cáo tổng (mục lục + bảng tổng hợp)
    report_mX.md               báo cáo chi tiết từng bài toán
    figures/*.png              biểu đồ
    ket_qua_ML.xlsx            mọi bảng thống kê (mỗi loại 1 sheet)
    best_params.json           tham số tốt nhất (pipeline đọc khi chép sang scripts/ml_best_params.json)
"""
from __future__ import annotations

import argparse
import shutil
import sys
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from rs_common import (BEST_PARAMS_FILE, DEFAULT_FEATURES, DEFAULT_OUT, PROFILES, Features, Results, log,  # noqa: E402
                       md_table)

TASKS = {
    "m1": ("Dự đoán đơn huỷ / hoàn", "sâu"),
    "m3": ("Dự đoán khách mua lại 90 ngày", "sâu"),
    "m4": ("Phân loại nội dung đánh giá", "sâu"),
    "m6": ("Dự báo nhu cầu SKU × ngày", "sâu"),
    "m2": ("Phân cụm khách hàng", "nhẹ"),
    "m5": ("Luật mua kèm", "nhẹ"),
    "m7": ("Phát hiện bất thường", "nhẹ"),
    "m8": ("Phân cụm đường bán", "nhẹ"),
    "m9": ("Hiệu quả quảng cáo", "nhẹ"),
}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tasks", default="all")
    ap.add_argument("--profile", default="full", choices=list(PROFILES))
    ap.add_argument("--features", default=str(DEFAULT_FEATURES))
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    ap.add_argument("--apply-best-params", action="store_true",
                    help="sau khi chạy, chép best_params.json → scripts/ml_best_params.json")
    args = ap.parse_args(argv)
    tasks = list(TASKS) if args.tasks == "all" else [t.strip() for t in args.tasks.split(",")]
    prof = PROFILES[args.profile]
    out = Path(args.out)
    (out / "figures").mkdir(parents=True, exist_ok=True)
    F = Features(Path(args.features))
    R = Results(out, prof)
    log(f"Nghiên cứu ML · profile {prof.name} · đặc trưng {F.dir} · đầu ra {out}")
    status = {}
    import rs_m1_m3
    import rs_m4
    import rs_m6
    import rs_light
    runners = {"m1": rs_m1_m3.m1, "m3": rs_m1_m3.m3, "m4": rs_m4.m4, "m6": rs_m6.m6, "m2": rs_light.m2,
               "m5": rs_light.m5, "m7": rs_light.m7, "m8": rs_light.m8, "m9": rs_light.m9}
    for t in tasks:
        t0 = time.time()
        log(f"== {t.upper()} {TASKS[t][0]}")
        try:
            runners[t](F, R, prof, out)
            status[t] = ("xong", time.time() - t0, "")
        except Exception as e:                                              # noqa: BLE001
            traceback.print_exc()
            status[t] = ("LỖI", time.time() - t0, f"{e.__class__.__name__}: {e}")
        log(f"   {t.upper()} {status[t][0]} trong {status[t][1]:,.0f} giây")
    xlsx = R.write_excel(F)
    bp = R.write_best_params()
    write_master(out, R, status, prof)
    if args.apply_best_params:
        shutil.copy(bp, BEST_PARAMS_FILE)
        log(f"Đã chép {bp} → {BEST_PARAMS_FILE} (pipeline sẽ dùng ở lần chạy sau)")
    log(f"XONG · {xlsx} · {out / 'BAO_CAO_NGHIEN_CUU_ML.md'}")
    return status


def write_master(out: Path, R: Results, status: dict, prof):
    import pandas as pd
    lines = ["# Báo cáo nghiên cứu học máy — TLCN Data Lakehouse thương mại điện tử đa kênh\n",
             f"_Sinh tự động bởi `ml/research/run_research.py` · profile **{prof.name}** "
             f"(Optuna: {prof.n_trials}, CV {prof.cv_folds} fold, bootstrap {prof.n_boot} lần, seed {list(prof.seeds)})._\n",
             "## Giao thức đánh giá (áp dụng cho mọi bài toán)\n",
             "1. Chia **train / validation / test theo thời gian**; ngày cắt ghi trong từng báo cáo và sheet `chia_du_lieu`.",
             "2. Tinh chỉnh tham số bằng **Optuna** chỉ trên train (kiểm định chéo chuỗi thời gian) hoặc validation.",
             "3. **Tập test bị khoá**, chỉ chấm một lần cho cấu hình cuối cùng của mỗi mô hình.",
             "4. Chỉ số test kèm **khoảng tin cậy 95% (bootstrap)**; so sánh mô hình bằng **kiểm định cặp** "
             "(paired bootstrap / McNemar / Diebold–Mariano) với hiệu chỉnh Holm.",
             "5. Luôn có **mô hình nền (baseline)** đơn giản để biết mô hình học được bao nhiêu.",
             "6. Phân tích thêm trên validation: **ablation** nhóm đặc trưng, **learning curve**; "
             "giải thích bằng **SHAP**; hiệu năng theo **phân khúc**.",
             "7. Tái lập: seed cố định, phiên bản thư viện và mã băm dữ liệu ở sheet `moi_truong`.\n",
             "## Trạng thái chạy\n"]
    st = pd.DataFrame([{"bai_toan": t.upper(), "ten": TASKS[t][0], "muc_do": TASKS[t][1], "trang_thai": s[0],
                        "giay": round(s[1]), "loi": s[2], "bao_cao": f"[report_{t}.md](report_{t}.md)" if s[0] == "xong"
                        else ""} for t, s in status.items()])
    lines.append(md_table(st))
    lines.append("\n## Tổng hợp kết quả test\n")
    lines.append(md_table(R.frame("tong_hop")))
    lines.append("\n## Kiểm định thống kê\n")
    lines.append(md_table(R.frame("kiem_dinh"), max_rows=60))
    lines.append("\nChi tiết từng bài toán: các file `report_mX.md`; mọi bảng số: `ket_qua_ML.xlsx`.\n")
    (out / "BAO_CAO_NGHIEN_CUU_ML.md").write_text("\n".join(lines), "utf-8")


if __name__ == "__main__":
    main()
