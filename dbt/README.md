# Tầng marts với dbt

dbt dựng tầng marts bằng SQL từ kết quả Spark đã lưu trên MinIO. DuckDB (`dbt-duckdb`)
đọc thẳng Parquet qua S3, nên không cần Spark Thrift Server hay kho dữ liệu riêng.
Trên cụm, Airflow chạy dbt ngay sau hai job Spark batch (xem [Airflow](../deploy/k8s/README.md#airflow-và-dbt)).

dbt chỉ **đọc** dữ liệu gốc. Tài khoản MinIO `airtraffic-dbt` có các quyền sau:

| Bucket hoặc đường dẫn | Quyền |
| --- | --- |
| `airtraffic-states/analytics/*`, `history/*`, `milestone/*` | Liệt kê và đọc |
| `airtraffic-states/stream-v3/*`, `snapshots/*` và phần còn lại | Không đọc, không ghi |
| `airtraffic-marts/*` | Toàn quyền (đầu ra của dbt) |

## Nguồn, staging và marts

dbt chỉ đọc run Spark đã có `_SUCCESS`, không đọc sink streaming, để không gặp file
chưa commit. Hai biến `recent_run` và `history_run` chọn thư mục run.
`scripts/latest_runs.py` tìm run hoàn tất mới nhất. Hook `on-run-start` chặn lần chạy
khi thiếu biến hoặc đường dẫn không phải thư mục run Spark.

| Lớp | Model | Nội dung |
| --- | --- | --- |
| sources | `spark_recent.{density, quality_long, movement}` | Run `analytics/recent-*` |
| sources | `spark_history.{windows, cells, coverage}` | Run `history/history-*` (batch layer) |
| seed | `quality_status` | Mô tả và mức nghiêm trọng của từng nhãn chất lượng |
| staging (view) | `stg_*` | Ép kiểu, thêm cột thời gian UTC |
| marts (Parquet) | `fct_hourly_density` | Mật độ toàn vùng theo giờ từ batch layer |
| | `fct_cell_hotspots` | Ô 1° đông nhất và số cửa sổ vượt baseline (z-score ≥ 2) |
| | `fct_quality_hourly` | Tỷ lệ từng nhãn chất lượng theo giờ |
| | `fct_movement_hourly` | Số đoạn, khoảng trống, tốc độ trung vị và p95, quãng đường |
| | `rpt_lambda_reconciliation` | Đối chiếu speed layer với batch layer theo ô và cửa sổ |

Kiểm thử gồm 41 test:
- **Generic**: `not_null`, `unique`, `accepted_values`, `relationships` và hai test tự viết
  trong `tests/generic/` là `unique_combination` (khóa nhiều cột) và `value_between`.
- **Singular**:
  - cửa sổ batch căn 5 phút và nằm trong `coverage`;
  - tổng theo giờ khớp tổng các cửa sổ nguồn;
  - các tỷ lệ chất lượng trong một giờ cộng lại thành 100%;
  - mart rỗng làm build thất bại.

Xem đồ thị lineage bằng `dbt docs generate` rồi `dbt docs serve`.

## Chạy cục bộ bằng PowerShell

Credentials của `airtraffic-dbt` nằm trong `deploy/k8s/local/dbt-credentials.env`
(Git bỏ qua). Từ gốc repo, cài một lần:

```powershell
Set-Location dbt
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Mở MinIO ở một terminal khác bằng
`kubectl -n airtraffic port-forward service/minio 19000:9000`, rồi chạy trong `dbt`:

```powershell
Get-Content ..\deploy\k8s\local\dbt-credentials.env | ForEach-Object {
    $name, $value = $_ -split '=', 2; Set-Item "env:$name" $value }
$env:PYTHONUTF8 = '1'
.\.venv\Scripts\python.exe scripts\latest_runs.py --max-age-seconds 7200 | Set-Content -Encoding ascii runs.json
.\.venv\Scripts\dbt.exe build --profiles-dir . --vars (Get-Content runs.json -Raw)
```

Cục bộ, các mart được ghi ra `target/*.parquet`, không ghi lên MinIO. Airflow đặt
`DBT_EXTERNAL_ROOT=s3://airtraffic-marts/runs/<stamp>`. `PYTHONUTF8=1` chỉ cần trên
Windows, vì comment tiếng Việt không đọc được bằng bảng mã mặc định cp1252.

## Đọc kết quả trên MinIO

Airflow chỉ cập nhật `latest/` sau khi mọi test đạt (write, audit, publish):

| Đường dẫn | Nội dung |
| --- | --- |
| `airtraffic-marts/runs/<stamp>/*.parquet` | Mart của từng lần build, kể cả lần test thất bại |
| `airtraffic-marts/runs/<stamp>/run_results.json` | Kết quả từng model và test |
| `airtraffic-marts/latest/*.parquet` | Bản mới nhất đã qua kiểm thử |
| `airtraffic-marts/daily/*.json` | Tóm tắt phân tích theo ngày, do DAG `airtraffic_daily` ghi, không qua dbt |
| `airtraffic-marts/latest/_RUN.json` | Run Spark nguồn, tuổi dữ liệu, số test đạt, thời điểm công bố |

`fct_hourly_density` thay cho báo cáo `hourly_density` dựng từ JSON của API trước đây.
Giờ đầu và cuối có thể chỉ phủ một phần giờ. `observed_windows` tối đa là 12.
