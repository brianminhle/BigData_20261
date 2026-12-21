# Pipeline OpenSky

Pipeline theo dõi mật độ máy bay, chuyển động quan sát được và chất lượng bản ghi
trong vùng mặc định 8–24°N, 98–118°E. Xem [triển khai Kubernetes](../deploy/k8s/README.md).

Sơ đồ chỉnh sửa được gồm luồng dữ liệu và bố trí bốn node của `airtraffic-lab`.
[Mở sơ đồ draw.io](airtraffic-architecture.drawio).

```mermaid
flowchart LR
    opensky["OpenSky /states/all"] --> collector["Thu thập OpenSky"]
    collector --> snapshots["MinIO snapshots và receipts"]
    collector --> kafka["Kafka"]
    kafka --> bronze["Bronze"]
    bronze --> silver["Silver"]
    silver --> gold["Gold"]
    silver --> batch["Spark Batch"]
    gold --> batch
    snapshots --> history["Lớp lịch sử"]
    history --> publisher
    silver --> publisher["Công bố kết quả"]
    gold --> publisher
    batch --> publisher
    publisher --> mongo["MongoDB"]
    mongo --> api["API và dashboard"]
    batch -. chỉ đọc .-> dbt["dbt marts"]
    history -. chỉ đọc .-> dbt
    dbt --> marts["MinIO airtraffic-marts"]
    airflow["Airflow"] -. lịch, kiểm thử .-> dbt
    airflow -. theo dõi .-> api
```

Nét đứt là phần bổ sung: dbt chỉ đọc kết quả Spark, Airflow không điều khiển các
CronJob. Bỏ hai thành phần này thì pipeline vẫn chạy như cũ.

## Tên thành phần và cách chạy

| Tên trên sơ đồ | Tên trong Kubernetes | Cách chạy |
| --- | --- | --- |
| Thu thập OpenSky | `collect-opensky-states` | CronJob mỗi 2 phút |
| Spark Structured Streaming | `airtraffic-stream` | 1 pod, 2 luồng xử lý Spark |
| Spark Batch | `airtraffic-recent-analytics` | 1 pod driver điều phối và 2 pod executor chạy tác vụ trên hai worker |
| Lớp lịch sử | `airtraffic-history` | CronJob phút 3, 18, 33, 48, Spark `local[2]` |
| Công bố kết quả | `airtraffic-publisher` | 1 pod, 2 luồng xử lý Spark |
| API và dashboard | `airtraffic-api` | 1 pod phục vụ API và giao diện web |
| Kiểm tra độ mới | `airtraffic-freshness` | CronJob mỗi 5 phút, gọi `/freshnessz` |
| dbt marts | DAG `airtraffic_dbt_marts` | Airflow, phút 10, 25, 40, 55, namespace `airflow` |
| Theo dõi pipeline | DAG `airtraffic_pipeline_health` | Airflow, mỗi 5 phút, chỉ đọc |

`local[2]` là giá trị của tham số `--master`. Spark chạy tác vụ trên hai luồng
trong pod của ứng dụng. Spark Structured Streaming và Công bố kết quả mỗi bên
có một pod riêng. Với Spark Batch, driver giao tác vụ cho hai pod executor,
mỗi worker chạy một executor.

## Thu thập và phục hồi

CronJob Thu thập OpenSky chạy mỗi 2 phút. Mỗi snapshot JSON được lưu và kiểm tra
checksum trên MinIO trước khi gửi observations vào Kafka. Receipt chỉ được ghi
sau khi toàn bộ bản ghi của snapshot đã được Kafka ACK.

| Thành phần | Tên hoặc đường dẫn |
| --- | --- |
| Topic | `airtraffic.states.opensky.v1` |
| Bucket | `airtraffic-states` |
| Snapshot | `snapshots/opensky/<sha256>.json` |
| Receipt | `published/<hash-topic>/<sha256>.json` |
| Luồng Parquet | `s3a://airtraffic-states/stream-v2` |
| Kết quả batch | `s3a://airtraffic-states/analytics` |

Tác vụ thu thập gửi lại snapshot chưa có receipt khi khởi động và trước lần gọi API
tiếp theo. `airtraffic-collect-states --replay-pending` chỉ xử lý phần tồn đọng.
`--once` xử lý tồn đọng rồi lấy một snapshot mới. Với MinIO HTTP trong lab,
truyền `--insecure`. Secrets và cấu hình kết nối có trong
[hướng dẫn triển khai](../deploy/k8s/README.md#lần-đầu-triển-khai-trên-lab).

Nếu tiến trình dừng sau ACK nhưng trước receipt, Kafka có thể nhận bản ghi lặp.
Consumer dedup theo `observation_id`. ID gắn với thời điểm snapshot, vùng và nội
dung hàng nguồn. Hai snapshot khác thời điểm có thể ghi nhận cùng vị trí. Receipt
phân biệt topic nhưng không phân biệt Kafka cluster. Khi replay sang cluster mới,
dùng bucket hoặc topic khác. Chạy một tác vụ thu thập cho mỗi bucket.

Lịch định kỳ dùng OAuth. Khi Kafka hoặc backlog lỗi, tác vụ thu thập tạm ngừng gọi API.
Pipeline chưa tự bù các snapshot đã bỏ lỡ. Tham khảo
[API OpenSky](https://openskynetwork.github.io/opensky-api/rest.html) và
[điều khoản sử dụng](https://opensky-network.org/about/terms-of-use).

## Spark Structured Streaming

| Stage | Đọc | Ghi |
| --- | --- | --- |
| `archive` | Kafka | Bronze giữ payload, offset và lỗi validation |
| `dedup` | Bronze | Silver giữ observation chuẩn hóa, dedup theo ID với watermark 10 phút |
| `windows` | Silver | Gold đếm ICAO24 duy nhất theo vùng, ô 1° × 1° và cửa sổ 5 phút |

Mỗi stage có checkpoint riêng và ghi Parquet trên MinIO. Một pod Spark chạy cả ba
query, với trigger 30 giây. Dùng Spark đọc đúng thư mục dataset để tôn trọng
`_spark_metadata`. Khi đổi topic, broker, bbox hoặc watermark, dùng output root
mới. `--stage all --available-now` xử lý backlog rồi thoát. Dừng stream đang dùng
cùng output root trước khi chạy chế độ này.

Event time là timestamp snapshot. `time_position` dùng để tính tuổi của vị trí.
Giá trị thiếu hoặc sai được ghi null kèm cờ chất lượng. Gold chỉ xuất cửa sổ
đã chốt khi event mới đẩy watermark tiến lên. Bản ghi quá muộn vẫn có thể tra từ
Bronze hoặc snapshot. Tổng số máy bay của vùng được tính distinct riêng trên Silver
vì một ICAO có thể xuất hiện ở nhiều ô.

## Spark Batch

CronJob gọi `jobs/batch.py recent` mỗi 15 phút, phân tích 24 giờ tính theo snapshot mới nhất. Driver
Spark tạo hai executor pod. Chế độ phân tích khoảng riêng dùng
`src/airtraffic/jobs/batch.py` với `--start`, `--end` và `--output`.
Mốc thời gian là Unix UTC, căn theo 300 giây, khoảng `[start,end)`. Mỗi run ghi
vào một đường dẫn mới và có `_SUCCESS` ở gốc khi hoàn tất.

| Dataset | Nội dung |
| --- | --- |
| `movement` | Vị trí theo vùng và ICAO. Từ vị trí thứ hai, tính khoảng cách Haversine và tốc độ suy ra so với điểm trước |
| `gaps` | Khoảng giữa hai vị trí hợp lệ vượt ngưỡng, mặc định 600 giây |
| `density` | Mật độ theo ô, so với các cửa sổ đã xuất trong một giờ trước và xếp hạng trong cửa sổ |
| `quality` | Đếm observation theo nhãn chất lượng |
| `quality_wide`, `quality_long` | Các dạng pivot và unpivot của chất lượng dữ liệu |

Batch giữ phiên bản mới nhất khi cùng ICAO có nhiều observation với cùng
`time_position` trong một vùng. Khoảng trống giữa hai điểm cũng có thể phản ánh
khoảng thời gian hệ thống không thu thập. Output Parquet phân vùng theo `event_date`.

### Phân tích bổ sung

`src/airtraffic/jobs/batch.py --milestone` chạy trên một khoảng Silver/Gold cố
định, cùng tham số `--root`, `--output`, `--start`, `--end` như Spark Batch.

| Output | Nội dung |
| --- | --- |
| `cell_speeds` | Tốc độ trung bình theo ô, pandas UDF trọng số theo thời gian, bỏ đoạn gap và tốc độ bất thường |
| `cell_graph` | Đồ thị chuyển ô của máy bay, PageRank và bậc bằng GraphFrames |
| `bucketed_*`, `enriched_transitions` | Join chuyển ô với mật độ, so sánh bảng có và không bucket |
| `density_predictions`, `density_model` | Hồi quy tuyến tính dự báo mật độ cửa sổ kế tiếp, so với baseline giữ nguyên |
| `report.json` | Số liệu, kế hoạch join và RMSE của mô hình so với baseline |

Image `airtraffic-state-stream` kèm GraphFrames 0.12.3, pandas và pyarrow cho job này.

## Lớp lịch sử

Lớp lịch sử tính lại mật độ trực tiếp từ snapshot đã lưu trên MinIO, không phụ
thuộc Kafka hay checkpoint của stream. Mỗi snapshot được kiểm tra checksum, chuẩn
hóa như ở stream và dedup theo `observation_id`. Job chỉ phủ các cửa sổ 5 phút đã
đóng trong 24 giờ gần nhất. Cửa sổ đầu bắt đầu trước snapshot cũ nhất và cửa sổ
đang mở cuối cùng bị bỏ qua.

Mỗi run ghi vào `s3a://airtraffic-states/history/history-<uuid>` và có `_SUCCESS`
khi hoàn tất.

| Dataset | Nội dung |
| --- | --- |
| `coverage` | Khoảng `[start,end)` mà run phủ cho từng vùng |
| `windows` | Mật độ vùng theo cửa sổ, cùng schema với overview |
| `cells` | ICAO24 duy nhất theo ô 1° × 1°, chỉ tính vị trí nằm trong vùng |

Khi công bố, cửa sổ nằm trong `coverage` lấy số liệu từ lớp lịch sử. Phần sau
`end` vẫn lấy từ stream. Cột `density_source` cho biết nguồn của từng dòng là
`batch` hay `stream`.

## Công bố kết quả và dashboard

Tác vụ Công bố kết quả đọc Silver/Gold đã commit, run lịch sử và run batch hoàn tất gần nhất. Mỗi lần
công bố ghi đủ dữ liệu của generation mới rồi cập nhật `publications/active`.
Nếu lỗi trước bước cập nhật, API tiếp tục phục vụ generation cũ. Mỗi database
có một tác vụ công bố. Bảng chuyển động giữ 20.000 dòng mới nhất. Bảng mật độ vượt 100.000 dòng làm publication thất bại và giữ bản trước.

Dashboard làm mới overview mỗi 30 giây. API dùng tài khoản MongoDB chỉ đọc.

| Endpoint | Nội dung |
| --- | --- |
| `GET /api/overview?hours=24` | Mật độ, chất lượng và thời điểm snapshot |
| `GET /api/movement?icao24=040060&hours=24&limit=200&offset=0` | Vị trí và chuyển động, có phân trang |
| `GET /api/gaps?icao24=040060&hours=24` | Khoảng trống quan sát |
| `GET /livez`, `GET /readyz` | Tiến trình API và khả năng truy cập publication |
| `GET /freshnessz` | HTTP 200 khi snapshot mới nhất chưa quá 900 giây (`--freshness-limit`), ngược lại HTTP 503 |

Bộ lọc hỗ trợ `scope`, cùng `hours` hoặc cặp `start`/`end` căn theo 5 phút.
Tham số sai trả HTTP 400, backend chưa sẵn sàng trả HTTP 503.

## Tầng marts với dbt

dbt (`dbt-duckdb`) đọc Parquet của run `recent-*` và `history-*` đã có `_SUCCESS`,
rồi ghi mart thành Parquet vào bucket `airtraffic-marts`. Tầng này không thay cho
publisher hay dashboard. Nó tạo bảng tổng hợp có kiểm thử để phân tích và đưa vào
báo cáo. Model, test và cách chạy cục bộ có trong [dbt/README.md](../dbt/README.md).

| Mart | Nguồn | Nội dung |
| --- | --- | --- |
| `fct_hourly_density` | `history/windows` | Mật độ toàn vùng theo giờ, tỷ lệ có vị trí và vị trí cũ |
| `fct_cell_hotspots` | `analytics/density` | Ô đông nhất, số cửa sổ có z-score ≥ 2 |
| `fct_quality_hourly` | `analytics/quality_long` | Tỷ lệ từng nhãn chất lượng theo giờ |
| `fct_movement_hourly` | `analytics/movement` | Số đoạn, khoảng trống, tốc độ trung vị và p95 |
| `rpt_lambda_reconciliation` | `analytics/density`, `history/cells` | Số ô khớp giữa speed layer và batch layer trong khoảng cả hai cùng phủ |

`rpt_lambda_reconciliation` đo liên tục điều mà kiểm thử tích hợp của lớp lịch sử
chỉ kiểm một lần trên dữ liệu tổng hợp: Gold của stream và cells dựng lại từ
snapshot có cho cùng số máy bay trên từng ô và cửa sổ hay không.

## Điều phối với Airflow

Airflow 3 chạy trong namespace `airflow` với LocalExecutor (xem
[triển khai](../deploy/k8s/README.md#airflow-và-dbt)). CronJob vẫn lập lịch cho Spark.
Lớp lịch sử đọc thẳng snapshot nên không phụ thuộc phân tích recent, vì vậy không
cần một DAG điều khiển chúng.

`airtraffic_dbt_marts` theo mẫu write, audit, publish:

1. `resolve_runs` chọn run hoàn tất mới nhất của mỗi loại. Task thất bại khi run cũ
   hơn 2 giờ, bỏ qua khi marts đã dựng từ đúng các run này.
2. `dbt_build` chạy seed, model và 41 test, ghi vào `runs/<stamp>/` kèm `run_results.json`.
3. `publish` chép sang `latest/` và ghi `latest/_RUN.json` khi build đạt. Lần build lỗi
   để lại `runs/<stamp>/` làm bằng chứng, `latest/` giữ bản trước. Giữ 24 lần build gần nhất.

`airtraffic_pipeline_health` có ba task độc lập là `cronjobs`, `freshness` và `marts`,
nên lưới DAG cho thấy phần nào trễ. Task `cronjobs` đọc `lastSuccessfulTime` của
bốn CronJob qua Kubernetes API bằng Role chỉ đọc. Ngưỡng là khoảng ba chu kỳ lịch.

## Vị trí code

Trong `src/airtraffic/`, bắt đầu từ `jobs/` để xem từng bước chạy.

| Bước | File chính | Xử lý |
| --- | --- | --- |
| Thu thập | `jobs/collect.py` | `ingestion/opensky.py` gọi API, `ingestion/collector.py` lưu snapshot và gửi Kafka |
| Streaming | `jobs/stream.py` | `processing/states.py` chuẩn hóa dữ liệu, `processing/streaming.py` quản lý các stage và checkpoint |
| Phân tích | `jobs/batch.py` | `analytics/` tính mật độ, chuyển động và chất lượng |
| Phân tích bổ sung | `jobs/milestone.py` | `analytics/advanced.py` xử lý đồ thị, bucketing và dự báo |
| Tái tạo lịch sử | `jobs/history.py` | Đọc snapshot MinIO và tính các cửa sổ đã đóng |
| Công bố | `jobs/publish.py` | `serving/dashboard.py` tổng hợp dữ liệu, `storage/mongo.py` ghi MongoDB |

API chạy qua `serving/server.py`. Các công cụ khởi tạo, chuyển snapshot và
đối chiếu kết quả local nằm trong `scripts/` ở gốc repo.

Ngoài `src/airtraffic/`:

| Phần | Vị trí |
| --- | --- |
| Model, test và seed của dbt | `dbt/models/`, `dbt/tests/`, `dbt/seeds/` |
| Chọn run Spark mới nhất | `dbt/scripts/latest_runs.py`, dùng chung cho dbt và DAG |
| DAG Airflow | `airflow/dags/` |
| Image và manifest | `deploy/images/airflow/`, `deploy/k8s/airflow/` |
