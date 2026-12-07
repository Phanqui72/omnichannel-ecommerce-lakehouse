<#
reload_landing_bronze.ps1 — Nạp lại toàn bộ dataset: xoá landing → replay lên MinIO → Bronze cho mọi entity → đối chiếu số dòng.

Khi nào dùng: sau khi sinh lại dataset (ví dụ lên v2), vì file mới có tên batch khác nên phải xoá landing cũ.

Chạy (PowerShell, đứng ở thư mục lakehouse):
    .\scripts\reload_landing_bronze.ps1                      # làm cả 4 bước
    .\scripts\reload_landing_bronze.ps1 -SkipLanding         # chỉ chạy lại Bronze + đối chiếu
    .\scripts\reload_landing_bronze.ps1 -Only nhanh/orders   # chỉ 1 entity (Bronze + đối chiếu)
    .\scripts\reload_landing_bronze.ps1 -VerifyOnly          # chỉ đối chiếu số dòng

Nếu PowerShell báo "running scripts is disabled": Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
#>
param(
    [string]$Dataset = "D:\TLCN\dataset",
    [string]$LandingBucket = "landing",
    [switch]$SkipLanding,
    [switch]$VerifyOnly,
    [string[]]$Only
)

# Spark/Docker ghi log ra stderr; với "Stop", PowerShell 5.1 sẽ coi đó là lỗi và dừng.
# Vì vậy để "Continue" và tự kiểm tra $LASTEXITCODE sau mỗi lệnh.
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [Text.Encoding]::UTF8   # hiển thị đúng tiếng Việt từ log Spark/Trino
$Lakehouse = Split-Path $PSScriptRoot -Parent
Set-Location $Lakehouse

function Step($msg) { Write-Host "`n=== $msg ===" -ForegroundColor Cyan }

# --- Danh sách entity lấy từ summary.json của dataset (không ghi cứng) ---
$summaryPath = Join-Path $Dataset "_reference\summary.json"
if (-not (Test-Path $summaryPath)) { throw "Không thấy $summaryPath — kiểm tra -Dataset" }
$summary = Get-Content $summaryPath -Raw -Encoding UTF8 | ConvertFrom-Json
$expected = @{}
foreach ($p in $summary.tables.PSObject.Properties) { $expected[$p.Name] = [int64]$p.Value.rows }
$entities = if ($Only) { $Only } else { $expected.Keys | Sort-Object }
Write-Host "Dataset: $Dataset  ($($entities.Count) entity)"

# --- Bước 0: dịch vụ cần thiết đang chạy ---
Step "0. Kiểm tra MinIO, Spark, Trino"
$ps = docker compose ps --format "{{.Service}} {{.State}}"
foreach ($svc in "minio", "iceberg-rest", "spark-master", "spark-worker", "trino") {
    if (-not ($ps | Select-String "^$svc running")) { throw "Service $svc chưa chạy. Chạy: docker compose up -d" }
}
Write-Host "OK"

if (-not $VerifyOnly) {
    if (-not $SkipLanding -and -not $Only) {
        # --- Bước 1: xoá landing cũ ---
        Step "1. Xoá toàn bộ bucket landing cũ"
        # Chuỗi trong nháy đơn: PowerShell không thay $MINIO_*, shell trong container mới đọc biến môi trường
        $cmd = 'mc alias set me http://localhost:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && ' +
               "mc rm -r --force me/$LandingBucket/ >/dev/null; echo so_object_con_lai=`$(mc ls -r me/$LandingBucket/ | wc -l)"
        docker compose exec -T minio sh -c $cmd
        if ($LASTEXITCODE -ne 0) { throw "Xoá landing lỗi" }

        # --- Bước 2: replay dataset lên landing ---
        Step "2. Replay dataset lên landing"
        $py = Join-Path $Lakehouse ".venv\Scripts\python.exe"
        if (-not (Test-Path $py)) { $py = "python" }
        & $py pipelines\ingest\replay_landing.py --dataset $Dataset
        if ($LASTEXITCODE -ne 0) { throw "Replay chưa đạt — xem bảng kiểm tra phía trên" }
    }

    # --- Bước 3: Bronze cho từng entity ---
    Step "3. Nạp Bronze"
    $failed = @()
    foreach ($x in $entities) {
        $s, $e = $x.Split("/")
        $t0 = Get-Date
        Write-Host "`n--> $x" -ForegroundColor Yellow
        docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark/jobs/bronze_ingest.py --source $s --entity $e 2>&1 |
            Where-Object { $_ -notmatch "WARN|INFO" } | ForEach-Object { "$_" }
        if ($LASTEXITCODE -ne 0) { $failed += $x; Write-Host "LỖI: $x" -ForegroundColor Red }
        Write-Host ("    {0:N0} giây" -f ((Get-Date) - $t0).TotalSeconds)
    }
    if ($failed.Count) { Write-Host "`nEntity lỗi: $($failed -join ', ')" -ForegroundColor Red }
}

# --- Bước 4: đối chiếu số dòng Bronze với summary.json ---
Step "4. Đối chiếu số dòng Bronze"
$sql = ($entities | ForEach-Object {
    $t = $_.Replace("/", "_")
    "SELECT '$_' AS entity, count(*) AS n FROM lakehouse.bronze.$t"
}) -join " UNION ALL "
$out = docker compose exec -T trino trino --output-format TSV --execute "$sql ORDER BY 1"
if ($LASTEXITCODE -ne 0) { throw "Trino lỗi khi đếm (bảng nào chưa có?)" }
$bad = 0
"{0,-34} {1,10} {2,10}  {3}" -f "entity", "bronze", "mong đợi", ""
foreach ($line in $out) {
    if (-not $line.Trim()) { continue }
    $ent, $n = $line.Split("`t")
    $exp = $expected[$ent]
    $ok = ([int64]$n -eq $exp)
    if (-not $ok) { $bad++ }
    "{0,-34} {1,10:N0} {2,10:N0}  {3}" -f $ent, [int64]$n, $exp, $(if ($ok) { "OK" } else { "LỆCH" })
}
if ($bad -eq 0) { Write-Host "`nKẾT QUẢ: ĐẠT" -ForegroundColor Green; exit 0 }
Write-Host "`nKẾT QUẢ: $bad entity lệch" -ForegroundColor Red
exit 1
