"""
replay_landing.py — Đẩy file từ thư mục dataset lên bucket landing (MinIO), giữ nguyên đường dẫn.

Vai trò: đóng vai "extractor". Hệ thống thật gọi API rồi ghi file vào landing; ở đây dataset
đã có sẵn file đúng định dạng nên script chỉ chép lên MinIO, KHÔNG sửa nội dung file.

    D:/TLCN/dataset/source=nhanh/entity=orders/dt=2026-11-01/<batch>-part0001.jsonl.gz
    → s3://landing/source=nhanh/entity=orders/dt=2026-11-01/<batch>-part0001.jsonl.gz

Key cố định theo tên file nên chạy lại chỉ ghi đè, không sinh file trùng (idempotent).

Ví dụ (đứng ở thư mục lakehouse, đã activate .venv):
    # Xem trước, không upload
    python pipelines/ingest/replay_landing.py --dataset D:/TLCN/dataset --dry-run
    # Một entity, một khoảng ngày
    python pipelines/ingest/replay_landing.py --dataset D:/TLCN/dataset --source nhanh --entity orders --start 2026-11-01 --end 2026-11-08
    # Toàn bộ
    python pipelines/ingest/replay_landing.py --dataset D:/TLCN/dataset
"""
import argparse
import os
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv

# .env nằm ở gốc repo: lakehouse/pipelines/ingest/replay_landing.py → parents[2] = lakehouse/
REPO_ROOT = Path(__file__).resolve().parents[2]
# Script chạy trên Windows nên gọi MinIO qua cổng đã mở ra máy (không phải "minio:9000" trong mạng Docker)
DEFAULT_ENDPOINT = "http://localhost:9000"
PROGRESS_EVERY = 500  # in tiến độ sau mỗi N file


def parse_args():
    """Đọc tham số dòng lệnh. Mọi bộ lọc đều tùy chọn: không truyền = lấy tất cả."""
    p = argparse.ArgumentParser(description="Replay dataset lên bucket landing trên MinIO")
    p.add_argument("--dataset", required=True, help="Thư mục gốc dataset, ví dụ D:/TLCN/dataset")
    p.add_argument("--source", default=None, help="Chỉ lấy một nguồn: nhanh | shopee | manual")
    p.add_argument("--entity", default=None, help="Chỉ lấy một entity, ví dụ orders")
    p.add_argument("--start", default=None, help="dt nhỏ nhất, YYYY-MM-DD (tính cả ngày này)")
    p.add_argument("--end", default=None, help="dt lớn nhất, YYYY-MM-DD (tính cả ngày này)")
    p.add_argument("--workers", type=int, default=8, help="Số luồng upload song song (mặc định 8)")
    p.add_argument("--endpoint", default=os.getenv("LANDING_S3_ENDPOINT", DEFAULT_ENDPOINT),
                   help="Địa chỉ S3 API của MinIO (mặc định http://localhost:9000)")
    p.add_argument("--dry-run", action="store_true", help="Chỉ liệt kê, không upload")
    return p.parse_args()


def make_s3_client(endpoint):
    """
    Nạp .env rồi tạo boto3 client tới MinIO. Trả về (client, tên bucket landing).
    boto3 client dùng chung được giữa nhiều luồng (thread-safe) nên chỉ tạo 1 lần.
    """
    load_dotenv(REPO_ROOT / ".env")
    try:
        user = os.environ["MINIO_ROOT_USER"]
        password = os.environ["MINIO_ROOT_PASSWORD"]
        region = os.environ.get("AWS_REGION", "us-east-1")
        bucket = os.environ["LANDING_BUCKET"]
    except KeyError as e:
        sys.exit(f"Thiếu biến {e} — kiểm tra file {REPO_ROOT / '.env'}")

    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=user,
        aws_secret_access_key=password,
        region_name=region,
        config=Config(
            s3={"addressing_style": "path"},   # gọi localhost:9000/landing/... thay vì landing.localhost
            max_pool_connections=32,          # đủ kết nối cho nhiều luồng upload cùng lúc
            retries={"max_attempts": 5, "mode": "standard"},  # tự thử lại khi mạng chập chờn
        ),
    )
    return client, bucket


def discover_files(dataset, source=None, entity=None, start=None, end=None):
    """
    Tìm file cần đẩy, trả về list[(local_path, key)] sắp theo key.
    Chỉ duyệt mẫu source=*/entity=*/dt=*/*.jsonl.gz nên thư mục _generator tự bị bỏ qua.
    """
    root = Path(dataset)
    if not root.is_dir():
        sys.exit(f"Không thấy thư mục dataset: {root}")

    pattern = f"source={source or '*'}/entity={entity or '*'}/dt=*/*.jsonl.gz"
    files = []
    for path in root.glob(pattern):
        dt = path.parent.name.split("=", 1)[1]   # "dt=2026-11-01" → "2026-11-01"
        # So sánh chuỗi YYYY-MM-DD là đủ vì định dạng này sắp đúng thứ tự thời gian
        if start and dt < start:
            continue
        if end and dt > end:
            continue
        key = path.relative_to(root).as_posix()  # dùng "/" kể cả trên Windows
        files.append((path, key))
    files.sort(key=lambda x: x[1])
    return files


def count_by_entity(keys):
    """Đếm số file theo 'source=X/entity=Y' (2 phần đầu của key)."""
    return Counter("/".join(k.split("/")[:2]) for k in keys)


def print_counts(counter, title):
    """In bảng số file theo entity kèm dòng tổng."""
    print(f"\n{title}")
    width = max((len(k) for k in counter), default=10)
    for k in sorted(counter):
        print(f"  {k:<{width}}  {counter[k]:>6,}")
    print(f"  {'TỔNG':<{width}}  {sum(counter.values()):>6,}")


def upload_one(s3, bucket, local_path, key):
    """Upload 1 file nguyên trạng (không giải nén, không sửa). Trả về số byte."""
    s3.upload_file(str(local_path), bucket, key, ExtraArgs={"ContentType": "application/gzip"})
    return local_path.stat().st_size


def upload_all(s3, bucket, files, workers):
    """
    Upload song song: thời gian chủ yếu là chờ mạng nên nhiều luồng nhanh hơn chạy lần lượt.
    File lỗi không làm dừng cả chương trình mà được ghi lại để chạy lại sau.
    Trả về (số file ok, tổng byte, danh sách (key, lỗi)).
    """
    ok, total_bytes, failed = 0, 0, []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(upload_one, s3, bucket, path, key): key for path, key in files}
        for i, fut in enumerate(as_completed(futures), start=1):
            key = futures[fut]
            try:
                total_bytes += fut.result()
                ok += 1
            except Exception as e:  # ghi lại mọi lỗi, không dừng giữa chừng
                failed.append((key, repr(e)))
            if i % PROGRESS_EVERY == 0 or i == len(files):
                print(f"  ... {i:,}/{len(files):,} file")
    return ok, total_bytes, failed


def list_landing_keys(s3, bucket, prefix=""):
    """
    Liệt kê MỌI object trong bucket. list_objects_v2 chỉ trả tối đa 1000 object mỗi lần gọi,
    bucket có hơn 6.000 object nên phải dùng paginator.
    """
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return keys


def verify(s3, bucket, local_keys):
    """
    So số file trên máy (lần chạy này) và trên MinIO theo từng source/entity.
    Đạt khi MinIO có ít nhất bằng số file trên máy (có thể nhiều hơn nếu lần này chỉ đẩy một phần).
    """
    local = count_by_entity(local_keys)
    remote = count_by_entity(list_landing_keys(s3, bucket))
    all_ok = True
    width = max(len(k) for k in local)
    print(f"\nKiểm tra landing (s3://{bucket})")
    print(f"  {'entity':<{width}}  {'local':>6}  {'landing':>7}")
    for k in sorted(local):
        status = "OK" if remote.get(k, 0) >= local[k] else "LỆCH"
        all_ok &= status == "OK"
        print(f"  {k:<{width}}  {local[k]:>6,}  {remote.get(k, 0):>7,}  {status}")
    print(f"  {'TỔNG trong bucket':<{width}}  {'':>6}  {sum(remote.values()):>7,}")
    return all_ok


def main():
    # In tiếng Việt an toàn cả khi chuyển hướng output ra file trên Windows
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    args = parse_args()
    files = discover_files(args.dataset, args.source, args.entity, args.start, args.end)
    if not files:
        sys.exit("Không có file nào khớp bộ lọc — kiểm tra --dataset/--source/--entity/--start/--end")

    keys = [k for _, k in files]
    size_mb = sum(p.stat().st_size for p, _ in files) / 1024 / 1024
    print_counts(count_by_entity(keys), f"Sẽ đẩy {len(files):,} file ({size_mb:,.1f} MB):")

    if args.dry_run:
        print("\n--dry-run: không upload. Ví dụ 5 key đầu:")
        for k in keys[:5]:
            print("  ", k)
        return

    s3, bucket = make_s3_client(args.endpoint)
    print(f"\nUpload lên s3://{bucket} qua {args.endpoint} với {args.workers} luồng...")
    t0 = time.perf_counter()
    ok, total_bytes, failed = upload_all(s3, bucket, files, args.workers)
    secs = time.perf_counter() - t0
    print(f"Xong: {ok:,} file, {total_bytes / 1024 / 1024:,.1f} MB, {secs:,.1f} giây, lỗi {len(failed)}")

    if failed:
        print("\nFile lỗi (chạy lại script là đủ, file đã có sẽ bị ghi đè):")
        for key, err in failed[:20]:
            print(f"  {key}: {err}")
        if len(failed) > 20:
            print(f"  ... và {len(failed) - 20} file khác")

    all_ok = verify(s3, bucket, keys)
    print("\nKẾT QUẢ:", "ĐẠT" if all_ok and not failed else "CHƯA ĐẠT")
    sys.exit(0 if all_ok and not failed else 1)


if __name__ == "__main__":
    main()
