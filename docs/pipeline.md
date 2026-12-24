# Pipeline OpenSky

Pipeline theo dõi mật độ máy bay, chuyển động quan sát được và chất lượng bản ghi
trên toàn thế giới, từ 17:52 ngày 24/12/2026 (giờ Việt Nam). Trước đó vùng thu thập là
8–24°N, 98–118°E, xem [quá trình mở rộng](#quá-trình-mở-rộng-vùng-thu-thập). Xem [triển khai Kubernetes](../deploy/k8s/README.md).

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
    batch --> dbt["dbt marts"]
    history --> dbt
    dbt --> marts["MinIO airtraffic-marts"]
    airflow["Airflow"] -. điều phối .-> batch
    airflow -. điều phối .-> history
    airflow -. điều phối .-> dbt
    silver --> daily["Phân tích theo ngày"]
    gold --> daily
    daily --> marts
    airflow -. điều phối .-> daily
    airflow -. theo dõi .-> api
```

Nét đứt là điều khiển, nét liền là dữ liệu. Airflow điều phối toàn bộ tầng batch.
Kubernetes giữ các thành phần chạy liên tục (streaming, publisher, API) và hai CronJob
ngắn (thu thập, kiểm tra độ mới), nên dữ liệu vẫn vào hệ thống khi Airflow dừng.

## Tên thành phần và cách chạy

| Tên trên sơ đồ | Tên trong Kubernetes | Cách chạy |
| --- | --- | --- |
| Thu thập OpenSky | `collect-opensky-states` | CronJob mỗi 2 phút |
| Spark Structured Streaming | `airtraffic-stream` | 1 pod, 2 luồng xử lý Spark |
| Spark Batch | `airtraffic-recent-analytics` | Airflow mỗi giờ, 1 pod driver điều phối và 2 pod executor chạy tác vụ trên `compute-01` |
| Lớp lịch sử | `airtraffic-history` | Airflow, ngay sau Spark Batch, Spark `local[2]` |
| Công bố kết quả | `airtraffic-publisher` | 1 pod, 2 luồng xử lý Spark |
| API và dashboard | `airtraffic-api` | 1 pod phục vụ API và giao diện web |
| Kiểm tra độ mới | `airtraffic-freshness` | CronJob mỗi 5 phút, gọi `/freshnessz` |
| Điều phối batch và dbt marts | DAG `airtraffic_batch` | Airflow, phút 5 mỗi giờ, namespace `airflow` |
| Phân tích theo ngày | DAG `airtraffic_daily` | Airflow, 01:20 mỗi ngày giờ Việt Nam |
| Theo dõi pipeline | DAG `airtraffic_pipeline_health` | Airflow, mỗi 5 phút, chỉ đọc |

`local[2]` là giá trị của tham số `--master`. Spark chạy tác vụ trên hai luồng
trong pod của ứng dụng. Spark Structured Streaming và Công bố kết quả mỗi bên
có một pod riêng. Với Spark Batch, driver giao tác vụ cho hai pod executor,
mỗi pod một luồng và 1,5 GB heap. Cả hai nằm trên `worker-compute-01` (12 GB RAM) từ 24/12/2026, vì
hai worker dữ liệu chỉ có 4 GB và đang chạy Kafka, MinIO, MongoDB.

## Thu thập và phục hồi

CronJob Thu thập OpenSky chạy mỗi 2 phút. Mỗi snapshot JSON được lưu và kiểm tra
checksum trên MinIO trước khi gửi observations vào Kafka. Receipt chỉ được ghi
sau khi toàn bộ bản ghi của snapshot đã được Kafka ACK.

| Thành phần | Tên hoặc đường dẫn |
| --- | --- |
| Topic | `airtraffic.states.opensky.v2` |
| Bucket | `airtraffic-states` |
| Snapshot | `snapshots/world/<sha256>.json` |
| Receipt | `published/<hash-topic>/<sha256>.json` |
| Luồng Parquet | `s3a://airtraffic-states/stream-v3` |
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

### Quá trình mở rộng vùng thu thập

| Từ | Vùng | Bản ghi mỗi snapshot | Credit mỗi lần gọi |
| --- | --- | ---: | ---: |
| 30/11/2026 | 8–24°N, 102–110°E | 8,2 | 3 |
| 20/12/2026, 22:51 | 8–24°N, 98–118°E | khoảng 184 | 3 |
| 24/12/2026, 17:52 | Toàn thế giới | 6.632 ở lượt đầu | 4 |

Với chu kỳ 2 phút, toàn thế giới dùng 2.880 trong 4.000 credit mỗi ngày. Mỗi vùng có thư mục
snapshot, topic và thư mục stream riêng, nên vùng mới không phát lại kho của vùng cũ. Số liệu
của hai vùng không cộng hay so trực tiếp với nhau.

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

Airflow chạy `jobs/batch.py recent` mỗi giờ, phân tích 24 giờ tính theo snapshot mới nhất. Driver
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
định, cùng tham số `--root`, `--output`, `--start`, `--end` như Spark Batch. DAG
`airtraffic_daily` chạy phần này cho từng ngày.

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
có một tác vụ công bố. Bảng chuyển động giữ 60.000 dòng mới nhất. Biểu đồ toàn vùng giữ 24 giờ, còn bản đồ
giữ 2 giờ gần nhất vì mỗi cửa sổ có khoảng 2.300 ô. Bảng mật độ vượt 120.000 dòng làm publication thất bại và giữ bản trước.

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
[triển khai](../deploy/k8s/README.md#airflow-và-dbt)). DAG
`airtraffic_batch` chạy mỗi giờ và điều phối toàn bộ tầng batch:

```mermaid
flowchart LR
    recent["spark_recent"] --> history["spark_history"] --> resolve["resolve_runs"]
    resolve --> build["dbt_build"] --> publish["publish"]
```

1. `spark_recent` và `spark_history` tạo Job Kubernetes từ khuôn của hai CronJob
   `airtraffic-recent-analytics` và `airtraffic-history`, chờ Job xong rồi chép log driver
   vào log task. Lịch riêng của hai CronJob được tắt. Hai job chạy nối tiếp để không cùng
   chiếm RAM của node compute. Lớp lịch sử đọc thẳng snapshot nên vẫn chạy khi
   `spark_recent` lỗi, nhưng dbt chỉ chạy khi cả hai thành công.
2. `resolve_runs` chọn run hoàn tất mới nhất của mỗi loại. Task thất bại khi run cũ
   hơn 3 giờ, bỏ qua khi marts đã dựng từ đúng các run này.
3. `dbt_build` chạy seed, model và 41 test, ghi vào `runs/<stamp>/` kèm `run_results.json`.
4. `publish` chép sang `latest/` và ghi `latest/_RUN.json` khi build đạt. Lần build lỗi
   để lại `runs/<stamp>/` làm bằng chứng, `latest/` giữ bản trước. Giữ 24 lần build gần nhất.

Task lỗi được thử lại một lần. Nếu Airflow khởi động lại giữa chừng, lần thử lại nhận
tiếp Job Spark đang chạy thay vì tạo thêm Job. Mỗi lúc chỉ có một lượt DAG, và các lượt
bị lỡ không chạy bù vì mỗi run luôn tính lại 24 giờ gần nhất.

`airtraffic_daily` phân tích một ngày trọn vẹn theo giờ Việt Nam, mặc định là hôm trước:

1. `pick_day` đổi ngày thành khoảng Unix `[start,end)`. Ngày chưa kết thúc bị từ chối.
2. `spark_milestone` chạy [phân tích bổ sung](#phân-tích-bổ-sung) với cấu hình Spark của
   `airtraffic-recent-analytics`, ghi vào `milestone/daily/<ngày>/<job>/`.
3. `verify` đối chiếu khoảng thời gian, kiểm tra đồ thị và dự báo đã được đánh giá. Mô hình
   kém baseline vẫn đạt, vì đó là kết quả phân tích chứ không phải lỗi pipeline.
4. `publish` ghi `airtraffic-marts/daily/<ngày>.json`. `daily/latest.json` chỉ đổi khi ngày đó
   không cũ hơn bản đang có.

Mỗi lượt gắn với một ngày và ghi vào thư mục riêng, nên chạy lại hoặc chạy bù ngày cũ không
ảnh hưởng ngày khác. Pool `spark_batch` có một chỗ, nên hai DAG không chạy Spark cùng lúc.

`airtraffic_pipeline_health` có bốn task độc lập là `cronjobs`, `freshness`, `marts` và `daily`,
nên lưới DAG cho thấy phần nào trễ. Task `cronjobs` đọc `lastSuccessfulTime` của
bốn CronJob qua Kubernetes API. Job do Airflow tạo vẫn thuộc CronJob gốc nên cũng cập
nhật mốc này. Ngưỡng là khoảng ba chu kỳ lịch.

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
