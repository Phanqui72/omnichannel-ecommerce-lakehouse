#!/usr/bin/env python3
"""Tạo _preview/<source>__<entity>.csv (≤200 dòng mỗi bảng, phẳng hoá 1 cấp) để mở bằng Excel.
Chạy: python make_preview.py <dataset>"""
import csv, glob, gzip, json, os, sys

root = sys.argv[1]
out = os.path.join(root, "_preview")
os.makedirs(out, exist_ok=True)
for ent_dir in sorted(glob.glob(os.path.join(root, "source=*", "entity=*"))):
    src = ent_dir.split("source=")[1].split(os.sep)[0]
    ent = ent_dir.split("entity=")[1]
    rows = []
    for f in sorted(glob.glob(os.path.join(ent_dir, "dt=*", "*.jsonl.gz")), reverse=True):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for l in fh:
                r = json.loads(l)
                flat = {"_batch_id": r["_batch_id"], "_extracted_at": r["_extracted_at"]}
                for k, v in r["data"].items():
                    flat[k] = json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                rows.append(flat)
                if len(rows) >= 200:
                    break
        if len(rows) >= 200:
            break
    cols = list(dict.fromkeys(k for r in rows for k in r))
    with open(os.path.join(out, f"{src}__{ent}.csv"), "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    print(f"{src}__{ent}.csv  {len(rows)} dòng")
