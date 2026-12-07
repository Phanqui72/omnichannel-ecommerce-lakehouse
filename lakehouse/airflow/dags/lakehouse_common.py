"""
lakehouse_common.py — hàm dùng chung cho DAG lakehouse_pipeline (không phải DAG; Airflow bỏ qua file này
vì không có đối tượng DAG nào bên trong).

  run_in_container(): chạy một lệnh bên trong container khác (spark-master) qua Docker socket,
                      in log theo thời gian thực (đã lọc dòng INFO/WARN của Spark), lỗi nếu mã thoát ≠ 0.
  run_trino()       : chạy SQL trên Trino qua HTTP API (giống DAG smoke_test_lakehouse).
"""
from __future__ import annotations

import os
import re

import requests

TRINO_URI = os.getenv("TRINO_URI", "http://trino:8080")
HTTP_TIMEOUT = 60

# Dòng log Spark không cần xem trên Airflow: INFO/WARN, stack trace (bắt đầu bằng tab hoặc ≥ 4 dấu cách)
_NOISE = re.compile(r" (INFO|WARN) |^(\t|    )|^\s*\)\s*$")


def run_in_container(container: str, cmd: list[str], keep_noise: bool = False) -> None:
    """docker exec <container> <cmd>; stream log; raise nếu lệnh thất bại.

    Dùng API cấp thấp (exec_create / exec_start / exec_inspect) để vừa đọc log từng phần,
    vừa lấy được mã thoát của lệnh sau khi chạy xong.
    """
    import docker  # cài trong image tlcn/airflow (docker/airflow/Dockerfile)

    client = docker.from_env()                      # đọc /var/run/docker.sock
    target = client.containers.get(container)
    exec_id = client.api.exec_create(target.id, cmd, stdout=True, stderr=True)
    print(f"$ docker exec {container} {' '.join(cmd)}")

    buffer = ""
    for chunk in client.api.exec_start(exec_id, stream=True):
        buffer += chunk.decode("utf-8", errors="replace")
        *lines, buffer = buffer.split("\n")        # giữ phần dòng chưa xong cho lần sau
        for line in lines:
            if keep_noise or not _NOISE.search(line):
                if line.strip():
                    print(line)
    if buffer.strip():
        print(buffer)

    code = client.api.exec_inspect(exec_id)["ExitCode"]
    if code != 0:
        raise RuntimeError(f"Lệnh trong container {container} thất bại (mã thoát {code}): {' '.join(cmd)}")


def run_trino(sql: str, user: str = "airflow") -> list:
    """Chạy 1 câu SQL trên Trino, trả về mọi dòng; raise nếu Trino báo lỗi."""
    headers = {"X-Trino-User": user, "X-Trino-Catalog": "lakehouse"}
    resp = requests.post(f"{TRINO_URI}/v1/statement", data=sql.encode("utf-8"), headers=headers, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    payload = resp.json()
    rows: list = []
    while True:
        if "error" in payload:
            raise RuntimeError(f"Trino lỗi: {payload['error'].get('message')}\nSQL: {sql[:500]}")
        rows.extend(payload.get("data", []))
        next_uri = payload.get("nextUri")
        if not next_uri:
            return rows
        payload = requests.get(next_uri, headers=headers, timeout=HTTP_TIMEOUT).json()


def sql_str(value) -> str:
    """Giá trị Python → literal SQL an toàn (chuỗi được escape dấu nháy)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"
