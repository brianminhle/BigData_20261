# Báo cáo Milestone: Hệ thống phân tích không lưu thời gian thực từ OpenSky

Môn Lưu trữ và xử lý dữ liệu lớn, HUST, học kỳ 2026.1.
Mã nguồn: `https://github.com/brianminhle/BigData_20261`.
Số liệu trong báo cáo được đo trên cụm Kubernetes `airtraffic-lab` từ 29/11 đến 12/12/2026.

## Tóm tắt

Hệ thống thu thập state vector của máy bay từ OpenSky Network mỗi 2 phút trong vùng
8–24°N, 102–110°E (Việt Nam và lân cận). Dữ liệu đi qua Kafka và Spark Structured
Streaming theo các lớp Bronze, Silver, Gold trên MinIO. Một lớp batch tính lại từ
snapshot gốc. Kết quả được công bố vào MongoDB và hiển thị trên dashboard web.
Hệ thống theo kiến trúc **Lambda** và chạy trên cụm Kubernetes ba node dựng bằng Hyper-V.

| Chỉ số | Giá trị |
| --- | --- |
| Snapshot OpenSky đã lưu | 2.652 (29/11–12/12). Ngày 11/12 đủ 720/720 lần thu |
| Bản ghi trong Kafka | 23.272 message trên 3 partition |
| Observation thật trong bài kiểm thử streaming | 17.192, cho 3.853 cửa sổ Gold đã chốt |
| Dữ liệu đang phục vụ trên MongoDB | 4.879 cửa sổ mật độ, 26.148 dòng theo ô, 62.865 điểm chuyển động |
| Mã nguồn | 94 file Python: 3.554 dòng ứng dụng, 1.836 dòng kiểm thử |

---

## 1. Định nghĩa bài toán

### 1.1. Bài toán được chọn

Bài toán là **theo dõi mật độ và chuyển động của máy bay trên vùng trời Việt Nam gần thời gian thực**,
đồng thời giữ được một bản phân tích lịch sử chính xác. Hệ thống trả lời các câu hỏi:

1. Trong mỗi cửa sổ 5 phút, có bao nhiêu máy bay khác nhau trên toàn vùng và trên từng ô lưới 1° × 1°?
2. Ô nào đang đông bất thường so với một giờ trước (z-score), và ô nào đông nhất trong cửa sổ (xếp hạng)?
3. Một máy bay di chuyển thế nào, tốc độ suy ra là bao nhiêu, và mất tín hiệu ở đâu (gap > 600 giây)?
4. Dữ liệu nguồn có chất lượng ra sao: vị trí thiếu, vị trí cũ, ICAO24 sai định dạng?
5. Máy bay chuyển giữa các ô theo luồng nào? Ô nào là đầu mối (PageRank)?
   Mật độ cửa sổ kế tiếp dự báo được không?

Nguồn dữ liệu là REST API `/states/all` của OpenSky Network. API trả về ảnh chụp
trạng thái của mọi máy bay trong một bounding box tại một thời điểm. Mỗi state vector
có 17 trường, gồm ICAO24, callsign, kinh độ, vĩ độ, độ cao khí áp và độ cao hình học,
vận tốc, hướng, tốc độ lên xuống, `time_position` và `last_contact`.

### 1.2. Mức độ phù hợp với dữ liệu lớn

| Đặc trưng | Biểu hiện trong bài toán |
| --- | --- |
| **Velocity** | Dữ liệu đến liên tục mỗi 2 phút, cả ngày lẫn đêm. Mật độ phải có trong vài phút, nên cần xử lý luồng có trạng thái, không thể chỉ chạy batch cuối ngày. |
| **Volume** | Một vùng nhỏ đã cho 720 snapshot mỗi ngày. Trên toàn cầu, OpenSky theo dõi khoảng 10.000 máy bay cùng lúc, cập nhật 5–10 giây một lần, tức hàng trăm triệu bản ghi mỗi ngày. Kiến trúc được thiết kế để mở rộng theo chiều ngang (Kafka partition, Spark executor, object storage) chứ không phụ thuộc vào kích thước vùng hiện tại. |
| **Variety** | Có hai nguồn với hai định dạng. Snapshot JSON của OpenSky API là nguồn chính. Bản ghi ADS-B thô dạng Avro của OpenSky ([raw-replay.md](raw-replay.md)) là nguồn phụ, chạy pipeline HDFS riêng. Kết quả được lưu ở các dạng Parquet phân vùng, bảng bucket, đồ thị và mô hình MLlib. |
| **Veracity** | Dữ liệu ADS-B có nhiều lỗi: vị trí null, `time_position` cũ hơn snapshot nhiều phút, ICAO24 sai, cùng một máy bay xuất hiện lặp lại. Mạng và producer gây thêm bản ghi đến trễ, đến không theo thứ tự hoặc gửi trùng. Vì vậy cần cờ chất lượng, dedup và watermark. |
| **Value** | Mật độ theo ô và dòng chuyển ô hữu ích cho giám sát không lưu, phân tích tắc nghẽn và lập kế hoạch. Dashboard đọc được kết quả trong vòng vài phút. |

Ngoài khối lượng, bài toán đặt ra các vấn đề điển hình của dữ liệu lớn: **at-least-once
delivery, dữ liệu đến trễ, phục hồi sau sự cố và tính lại toàn bộ lịch sử**. Đây là lý do
dùng Kafka, Spark và một kiến trúc nhiều lớp thay vì một script đơn lẻ.

### 1.3. Phạm vi và giới hạn

**Phạm vi:**

- Vùng mặc định 8–24°N, 102–110°E. Mọi job nhận vùng làm tham số `--bbox`. `scope_id` được băm từ vùng để không trộn dữ liệu của hai vùng khác nhau.
- Thu thập mỗi 2 phút bằng tài khoản OAuth của OpenSky.
- Có ba loại phân tích: mật độ (stream và batch), chuyển động và gap (batch 24 giờ), phân tích nâng cao (đồ thị, ML, bucketing) trên một khoảng thời gian chọn trước.
- Triển khai trên cụm Kubernetes ba node (1 control-plane, 1 worker dữ liệu, 1 worker tính toán).

**Giới hạn:**

| Giới hạn | Nguyên nhân và ảnh hưởng |
| --- | --- |
| Dữ liệu thực tế mới ở mức hàng chục nghìn bản ghi | Vùng nhỏ và giới hạn tần suất gọi API của OpenSky. Hệ thống được kiểm chứng về tính đúng đắn, chưa được benchmark ở tải lớn. |
| Không bù được khoảng mất dữ liệu | API chỉ trả trạng thái hiện tại. Thời gian collector không chạy được thì mất vĩnh viễn, như hai ngày 07–08/12 khi máy host bật Cloudflare WARP (xem Lesson 2). |
| Kafka 1 broker, MinIO 1 instance, MongoDB 1 node | Lab chạy trên một máy vật lý với 3 VM, nên phải ưu tiên RAM cho Spark. Dữ liệu giữ trên PV `Retain` gắn với node dữ liệu. Chưa có HA và chưa đo khả năng chịu lỗi khi mất đĩa. |
| Ô lưới thô 1° × 1° | Đủ để thấy luồng giao thông trong vùng, nhưng chưa đủ mịn cho phân tích ở cấp sân bay. |
| Tốc độ suy ra từ hai vị trí liên tiếp | Phụ thuộc chất lượng `time_position`. Đoạn có gap hoặc tốc độ vượt 400 m/s bị loại khỏi thống kê tốc độ. |

---

## 2. Kiến trúc và thiết kế

### 2.1. Lựa chọn kiến trúc: Lambda

Hệ thống chọn **Lambda Architecture**. Batch layer đọc thẳng snapshot gốc bất biến trên
MinIO và tính lại cửa sổ mật độ. Speed layer xử lý luồng Kafka để có số liệu trong vài phút.
Serving layer gộp hai nguồn theo khoảng phủ của batch.

| Tiêu chí | Lambda (đã chọn) | Kappa |
| --- | --- | --- |
| Dữ liệu gốc | Snapshot JSON bất biến trên MinIO, kèm checksum, giữ vô thời hạn | Phải giữ toàn bộ log trên Kafka. Lab chỉ giữ 7 ngày vì giới hạn đĩa. |
| Dữ liệu đến trễ hơn watermark | Stream bỏ qua, nhưng batch đọc snapshot gốc vẫn tính đủ, nên số liệu cuối cùng vẫn đúng | Phải tăng watermark (tốn state) hoặc replay lại topic |
| Sửa logic hoặc tính lại lịch sử | Chạy lại batch trên snapshot. Stream không bị ảnh hưởng. | Replay toàn bộ topic với output root mới |
| Độ phức tạp | Hai đường xử lý. Code chuẩn hóa dùng chung để hai đường cho cùng kết quả. | Một đường duy nhất |
| Nguồn không replay được | Phù hợp: OpenSky không có API lấy lại quá khứ, nên bản lưu gốc là nguồn sự thật duy nhất | Phụ thuộc hoàn toàn vào retention của Kafka |

Đặc điểm quyết định là **nguồn không phát lại được**. Snapshot nào đã bỏ lỡ hoặc đã bị
Kafka xóa thì không lấy lại được từ OpenSky. Vì vậy hệ thống lưu snapshot gốc trước khi
gửi vào Kafka (outbox pattern). Bản lưu đó trở thành *master dataset* cho batch layer,
đúng như mô hình Lambda. Để giảm nhược điểm "hai đường code", batch và stream dùng
chung hàm chuẩn hóa (`state_vectors.py`) và công thức `observation_id`. Bài kiểm thử
cũng đối chiếu Gold của stream với kết quả batch (mục 3.6).

### 2.2. Kiến trúc tổng thể

```mermaid
flowchart LR
    subgraph Ingestion
        opensky["OpenSky REST API<br/>/states/all"] --> collector["Collector<br/>CronJob 2 phút"]
    end
    subgraph Storage["MinIO (S3, tương đương HDFS)"]
        snapshots[("snapshots/opensky<br/>JSON + sha256")]
        receipts[("published/<br/>receipts")]
        bronze[("Bronze")]
        silver[("Silver")]
        gold[("Gold")]
        history[("history/")]
        analytics[("analytics/")]
    end
    collector -- "1. lưu + checksum" --> snapshots
    collector -- "2. publish acks=all" --> kafka[["Kafka<br/>3 partition"]]
    collector -- "3. receipt sau ACK" --> receipts
    subgraph Speed["Speed layer: Spark Structured Streaming"]
        kafka --> bronze --> silver --> gold
    end
    subgraph Batch["Batch layer: Spark"]
        snapshots --> hist["History<br/>15 phút"] --> history
        silver --> recent["Recent analytics<br/>15 phút, 2 executor"] --> analytics
        gold --> recent
        silver --> milestone["Milestone analytics<br/>GraphFrames, MLlib"]
    end
    subgraph Serving["Serving layer"]
        history --> publisher["Publisher<br/>merge theo coverage"]
        gold --> publisher
        silver --> publisher
        analytics --> publisher
        publisher --> mongo[("MongoDB<br/>generation + active")]
        mongo --> api["API + dashboard"]
    end
```

Sơ đồ draw.io có thể chỉnh sửa, kèm bố trí node, nằm ở [airtraffic-architecture.drawio](airtraffic-architecture.drawio).

### 2.3. Thành phần và vai trò

| Lớp | Thành phần | Công nghệ | Vai trò |
| --- | --- | --- | --- |
| Ingestion | `collect-opensky-states` | Python, OAuth, kafka-python | Gọi API, kiểm tra snapshot, lưu vào outbox trên MinIO, publish từng observation vào Kafka (`acks=all`, idempotent), ghi receipt sau khi Kafka ACK |
| Message queue | `kafka` | Apache Kafka 3.9.1 (KRaft) | Topic `airtraffic.states.opensky.v1`, 3 partition, key là `observation_id`, retention 7 ngày |
| Lưu trữ phân tán | `minio` | MinIO, giao thức S3 qua `s3a://` | Thay cho HDFS: lưu snapshot gốc, Bronze/Silver/Gold, checkpoint, kết quả batch |
| Speed layer | `airtraffic-stream` | Spark 3.5.7 Structured Streaming | Ba query có checkpoint: `archive` (Kafka → Bronze), `dedup` (Bronze → Silver, watermark 10 phút), `windows` (Silver → Gold, cửa sổ 5 phút) |
| Batch layer | `airtraffic-history` | Spark batch | Tính lại mật độ 24 giờ từ snapshot gốc, ghi `coverage`, `windows`, `cells` |
| Batch layer | `airtraffic-recent-analytics` | Spark on Kubernetes (driver + 2 executor pod) | Chuyển động, gap, mật độ có z-score, chất lượng (pivot/unpivot) trong 24 giờ |
| Batch layer | `analyze_milestone.py` | Spark, GraphFrames, MLlib, pandas UDF | Đồ thị chuyển ô, PageRank, so sánh bucketing, dự báo mật độ |
| Serving | `airtraffic-publisher` | Spark + PyMongo | Gộp batch và stream, ghi generation mới vào MongoDB rồi chuyển con trỏ `publications/active` |
| Database NoSQL | `mongo` | MongoDB 7 | Phục vụ truy vấn của API. Hai tài khoản: `publisher` (readWrite) và `reader` (read) |
| Visualization | `airtraffic-api` | Python HTTP server + JS | REST API và dashboard, làm mới 30 giây |
| Monitoring | `airtraffic-freshness`, Headlamp | CronJob, Headlamp | Kiểm tra độ mới dữ liệu 5 phút một lần, giao diện quản trị cụm |

### 2.4. Luồng dữ liệu và tương tác giữa các thành phần

**Thu thập với outbox, đảm bảo không mất snapshot:**

```mermaid
sequenceDiagram
    participant C as Collector
    participant O as OpenSky API
    participant M as MinIO
    participant K as Kafka
    C->>M: liệt kê snapshot chưa có receipt
    C->>K: publish lại phần tồn đọng (nếu có)
    C->>O: GET /states/all?bbox (OAuth)
    O-->>C: JSON snapshot
    C->>C: validate_snapshot (schema, kiểu, số trường)
    C->>M: PUT snapshots/opensky/<sha256>.json
    C->>M: đọc lại, xác minh sha256
    loop mỗi state vector
        C->>K: send(key=observation_id) acks=all
    end
    K-->>C: ACK toàn bộ
    C->>M: PUT published/<topic-hash>/<sha256>.json (receipt)
```

Nếu tiến trình chết sau khi Kafka ACK nhưng trước khi ghi receipt, lần chạy sau sẽ gửi lại
snapshot đó. Bản ghi bị lặp trong Kafka, nhưng `observation_id` tất định và bước dedup ở
Silver loại bỏ chúng. Kết hợp lại, hệ thống đạt **effectively-once** từ nguồn tới Silver.

**Speed layer:**

```text
Kafka ──archive──► Bronze (payload, offset, parsed.error) ──dedup──► Silver ──windows──► Gold
          UDF parse_envelope        withWatermark 10m             window 5m × ô 1°
          bản ghi lỗi giữ lại       dropDuplicatesWithinWatermark  append khi watermark vượt cửa sổ
```

**Serving:** publisher đọc Silver/Gold đã commit (theo `_spark_metadata`), run lịch sử và run
analytics mới nhất có `_SUCCESS`. Cửa sổ nằm trong khoảng `coverage` của batch lấy số liệu
batch, phần mới hơn lấy từ stream (cột `density_source`). Publisher ghi một generation mới
đầy đủ rồi mới chuyển con trỏ `active`, nên API không bao giờ đọc phải dữ liệu ghi dở.

### 2.5. Bố trí trên cụm

```mermaid
flowchart TB
    subgraph host["Máy vật lý Windows 11 + Hyper-V (NAT ra Internet)"]
        subgraph cp["airtraffic-control-01 · 10.77.10.11"]
            apiserver["kube-apiserver :6443<br/>etcd, scheduler"]
            headlamp["Headlamp"]
        end
        subgraph data["airtraffic-worker-data-01 · 10.77.10.21 · pool=data"]
            kafka["Kafka"]
            minio["MinIO"]
            mongo["MongoDB"]
            pv[("PV local Retain<br/>/srv/airtraffic/*")]
        end
        subgraph compute["airtraffic-worker-compute-01 · 10.77.10.22 · pool=compute"]
            stream["stream"]
            pub["publisher"]
            api["api"]
            jobs["CronJob: collector,<br/>history, analytics, freshness"]
        end
    end
    kafka --- pv
    minio --- pv
    mongo --- pv
```

Các thành phần có trạng thái được ghim vào node `data` bằng PV local, nên dữ liệu ở lại
trên đĩa khi pod khởi động lại. Thành phần tính toán chạy trên node `compute`. Riêng
executor của Spark batch được rải ra cả hai worker bằng anti-affinity.

---

## 3. Chi tiết triển khai

### 3.1. Tổ chức mã nguồn

| Thư mục | Nội dung |
| --- | --- |
| `src/airtraffic/ingestion/` | Client OpenSky có OAuth và xử lý HTTP 429, outbox, Kafka producer |
| `src/airtraffic/processing/` | Chuẩn hóa state vector, cờ chất lượng, `observation_id`, giải mã snapshot |
| `src/airtraffic/pipelines/` | Ghép các bước stream (`state_stream.py`), batch (`analytics_batch.py`, `history_batch.py`, `milestone.py`) |
| `src/airtraffic/analytics/` | Mật độ, chuyển động, chất lượng, đồ thị chuyển ô, dự báo |
| `src/airtraffic/storage/` | Đọc ghi S3A, dọn run cũ, so sánh bucketing, contract của stream, sink update |
| `src/airtraffic/serving/` | Đọc lake, gộp batch/stream, ghi MongoDB, HTTP server và dashboard |
| `src/airtraffic/jobs/` | Entrypoint CLI và Spark cho từng job |
| `tests/unit`, `tests/integration` | 11 file unit test, 10 file integration test (Spark, Kafka, MinIO, MongoDB) |
| `deploy/images/` | Dockerfile của 3 image: `states`, `state-stream` (có GraphFrames), `serving` |
| `deploy/k8s/` | Manifest Kubernetes và tài liệu triển khai |

Mỗi module có docstring nêu trách nhiệm. Tài liệu vận hành nằm trong
[pipeline.md](pipeline.md), [operations.md](operations.md) và
[deploy/k8s/README.md](../deploy/k8s/README.md).

### 3.2. Kỹ thuật Spark đã áp dụng

Bảng dưới ánh xạ từng yêu cầu Spark của đề bài vào vị trí cài đặt.

#### (1) Complex Aggregations

| Kỹ thuật | Cài đặt | Ý nghĩa nghiệp vụ |
| --- | --- | --- |
| Window function, `rangeBetween` | [density.py:7](../src/airtraffic/analytics/density.py#L7) | Baseline của mỗi ô là các cửa sổ trong 3.600 giây trước, khung theo thời gian chứ không theo số dòng |
| `stddev_samp`, z-score, `dense_rank` | [density.py:11-14](../src/airtraffic/analytics/density.py#L11-L14) | Phát hiện ô đông bất thường so với baseline và xếp hạng ô trong cửa sổ |
| `lag`/`lead` | [movement.py:14-18](../src/airtraffic/analytics/movement.py#L14-L18) | Ghép mỗi vị trí với điểm trước để tính khoảng cách Haversine, tốc độ và gap |
| `rowsBetween(unboundedPreceding, …)` | [observations.py:8-10](../src/airtraffic/processing/observations.py#L8-L10) | Pipeline ADS-B thô: lấy vị trí gần nhất trước đó của cùng máy bay |
| `pivot` / `unpivot` | [quality.py:22-24](../src/airtraffic/analytics/quality.py#L22-L24) | Bảng chất lượng dạng rộng (mỗi nhãn một cột) cho dashboard, và dạng dài cho phân tích |
| Custom aggregation (pandas UDF) | [traffic_cells.py:7-13](../src/airtraffic/analytics/traffic_cells.py#L7-L13) | `duration_weighted_speed`: tốc độ trung bình theo ô có trọng số thời gian, bỏ đoạn không hợp lệ |
| `countDistinct`, `collect_set` | [aircraft_density.py:25](../src/airtraffic/analytics/aircraft_density.py#L25), [state_stream.py:42-44](../src/airtraffic/pipelines/state_stream.py#L42-L44) | Đếm ICAO24 duy nhất, cả trong batch lẫn trong state của stream |

#### (2) Advanced Transformations

| Kỹ thuật | Cài đặt |
| --- | --- |
| Nhiều stage biến đổi | Kafka → Bronze → Silver → Gold, mỗi stage một query có checkpoint riêng ([state_stream.py:52-79](../src/airtraffic/pipelines/state_stream.py#L52-L79)) |
| Chuỗi phép biến đổi phức tạp | `history_batch`: đọc file nhị phân → UDF giải mã và kiểm tra sha256 → broadcast join `coverage` → `explode` → `from_json` → dedup → window aggregate ([history_batch.py:36-47](../src/airtraffic/pipelines/history_batch.py#L36-L47)) |
| UDF nghiệp vụ | `parse_envelope` kiểm tra và chuẩn hóa message Kafka, trả `observation` hoặc `error` ([state_stream.py:22](../src/airtraffic/pipelines/state_stream.py#L22)). `decode_snapshot` xác minh checksum snapshot ([history_batch.py:13](../src/airtraffic/pipelines/history_batch.py#L13)). UDF giải mã vị trí trong pipeline ADS-B ([observations.py:27](../src/airtraffic/processing/observations.py#L27)) |

#### (3) Join Operations

| Kỹ thuật | Cài đặt | Lý do |
| --- | --- | --- |
| Broadcast join | [quality.py:20](../src/airtraffic/analytics/quality.py#L20), [history_batch.py:42](../src/airtraffic/pipelines/history_batch.py#L42), [history.py:25](../src/airtraffic/serving/history.py#L25) | Bảng nhãn chất lượng và bảng `coverage` chỉ vài dòng, còn bảng observation lớn hơn nhiều bậc. Broadcast tránh shuffle bảng lớn. |
| Sort-merge join (hint `merge`) | [bucketed_traffic.py:13](../src/airtraffic/storage/bucketed_traffic.py#L13) | Join cạnh chuyển ô với số liệu hoạt động ở cả hai đầu cạnh, khi cả hai bảng đều lớn |
| Tối ưu nhiều join | [bucketed_traffic.py:26-48](../src/airtraffic/storage/bucketed_traffic.py#L26-L48) | Hai join liên tiếp trên bảng đã bucket theo khóa join, so sánh số shuffle với bảng không bucket |
| Anti join | [history.py:28](../src/airtraffic/serving/history.py#L28) | `left_anti` loại các cửa sổ stream đã được batch phủ trước khi `unionByName` |

#### (4) Performance Optimization

| Kỹ thuật | Cài đặt | Kết quả đo |
| --- | --- | --- |
| Partition theo `event_date` | Ghi: [analytics_batch.py:42-43](../src/airtraffic/pipelines/analytics_batch.py#L42-L43). Đọc với pruning: [lake_reader.py](../src/airtraffic/serving/lake_reader.py) `recent_movement` | Trên run analytics mới nhất, `movement` có 2 phân vùng ngày (11/12 và 12/12). Plan thực thi có `PartitionFilters: [isnotnull(event_date), (event_date >= 2026-12-12)]`, nên khi lấy 3 giờ gần nhất Spark chỉ đọc 1/2 phân vùng. `test_serving_lake` kiểm tra điều kiện này trong plan. |
| Bucketing | `bucketBy(n, 'src').sortBy('src')` và `bucketBy(n, 'cell')` ([bucketed_traffic.py:32-35](../src/airtraffic/storage/bucketed_traffic.py#L32-L35)) | Trên 12.742 vị trí: join có bucket dùng **1** `Exchange hashpartitioning`, không bucket dùng **4**. Tổng kết quả hai cách khớp nhau. |
| Caching / persistence | `MEMORY_AND_DISK` cho Silver và segments dùng lại nhiều lần ([analytics_batch.py:22,28](../src/airtraffic/pipelines/analytics_batch.py#L22)). `DISK_ONLY` cho pipeline ADS-B có dữ liệu lớn hơn RAM executor ([batch.py:48-89](../src/airtraffic/pipelines/batch.py#L48)). Luôn `unpersist` trong `finally`. | Executor chỉ có 768 MB heap, nên chọn `MEMORY_AND_DISK` để không bị OOM khi dữ liệu tăng |
| Execution plan | Mỗi output batch lưu `executedPlan` thành `*-plan.txt` ([analytics_batch.py:44-46](../src/airtraffic/pipelines/analytics_batch.py#L44-L46)). Báo cáo bucketing đếm `SortMergeJoin`, `Bucketed: true`, `Exchange` trong plan. | Plan được lưu cạnh dữ liệu để kiểm tra lại sau |
| Giảm shuffle partition | `spark.sql.shuffle.partitions=4` (mặc định 200) | Tránh 200 task rỗng mỗi micro-batch 30 giây |

#### (5) Streaming Processing

| Kỹ thuật | Cài đặt |
| --- | --- |
| Structured Streaming, output mode `append` | Bronze, Silver, Gold ghi Parquet file sink ([state_stream.py:75](../src/airtraffic/pipelines/state_stream.py#L75)). Gold chỉ ghi cửa sổ đã chốt. |
| Output mode `update` + `foreachBatch` | Stage `updates` xuất các cửa sổ vừa thay đổi, kể cả cửa sổ chưa chốt ([state_stream.py:72-73](../src/airtraffic/pipelines/state_stream.py#L72-L73), [stream_updates.py](../src/airtraffic/storage/stream_updates.py)). Kết quả chạy thật ở mục 3.6. |
| Watermark và dữ liệu đến trễ | `withWatermark('event_timestamp', '10 minutes')` ở Silver và Gold ([state_stream.py:33,41](../src/airtraffic/pipelines/state_stream.py#L33)). Bản ghi quá trễ bị loại khỏi Silver nhưng vẫn còn ở Bronze và snapshot, nên batch layer vẫn tính được. |
| State management | `dropDuplicatesWithinWatermark(['observation_id'])` và aggregate theo cửa sổ. State được dọn theo watermark: trên cụm, state dedup giữ khoảng 83 dòng (27 KB), state cửa sổ khoảng 17 dòng. |
| Exactly-once | Kafka offset và state lưu trong checkpoint. File sink ghi `_spark_metadata` theo batch nên idempotent. Sink `foreachBatch` bỏ qua `batch_id` đã có `_SUCCESS`. Reader chỉ đọc file đã commit. |
| Theo dõi query | Mỗi batch in `batch_id`, số dòng vào, watermark và metrics của state ([stream_states.py:62-72](../src/airtraffic/jobs/stream_states.py#L62-L72)) |

#### (6) Advanced Analytics

| Kỹ thuật | Cài đặt | Kết quả |
| --- | --- | --- |
| Spark MLlib | `VectorAssembler` + `LinearRegression(regParam=0.1)` dự báo số máy bay của ô ở cửa sổ kế tiếp từ hai cửa sổ trước ([density_forecast.py](../src/airtraffic/analytics/density_forecast.py)). Chia train/test theo thời gian bằng `approxQuantile` (80%). | RMSE **1,48** so với baseline "giữ nguyên" **1,57**, trên 1.690 dòng train và 421 dòng test (29/11–06/12) |
| GraphFrames | Đỉnh là ô lưới, cạnh là chuyển ô của máy bay (`lag` của ô). `pageRank(resetProbability=0.15, maxIter=5)` và bậc vào/ra ([traffic_cells.py:29-47](../src/airtraffic/analytics/traffic_cells.py#L29-L47)) | 18 ô, 31 cạnh chuyển ô có hướng |
| Thống kê | `stddev_samp`, z-score, `approxQuantile`, khoảng cách Haversine | Cột `density_zscore` trong output `density` |
| Chuỗi thời gian | Cửa sổ trượt 1 giờ theo thời gian, `lag`/`lead` theo quỹ đạo, phát hiện gap > 600 giây | Output `movement` và `gaps` |

### 3.3. Lưu trữ

**MinIO thay cho HDFS.** Đề bài cho phép dùng "HDFS hoặc tương đương". MinIO cung cấp
object storage tương thích S3. Spark đọc ghi qua connector `s3a://` của Hadoop, cùng lớp
`FileSystem` mà HDFS dùng. Repo vẫn giữ pipeline ADS-B chạy trên HDFS
(NameNode/DataNode trong Docker Compose, [raw-replay.md](raw-replay.md)), nên code xử lý
không phụ thuộc vào loại lưu trữ. Chọn MinIO cho cụm vì ba lý do:

- **Tách lưu trữ khỏi tính toán:** pod Spark không cần chạy cùng node với dữ liệu, phù hợp mô hình Kubernetes.
- **Gọn:** chỉ một tiến trình, so với NameNode và nhiều DataNode, nên vừa với RAM của lab.
- **Dùng được làm outbox:** collector Python ghi snapshot trực tiếp bằng SDK S3.

Nhược điểm là MinIO chạy một instance, không có erasure coding. Khi mở rộng có thể chuyển
sang MinIO phân tán (tối thiểu 4 ổ) mà không phải sửa code.

| Đường dẫn | Định dạng | Nội dung |
| --- | --- | --- |
| `snapshots/opensky/<sha256>.json` | JSON | Snapshot gốc kèm vùng, thời điểm thu, checksum |
| `published/<topic-hash>/<sha256>.json` | JSON | Receipt sau khi Kafka ACK |
| `stream-v1/{bronze,silver,gold}` | Parquet + `_spark_metadata` | Đầu ra của speed layer |
| `stream-v1/checkpoints/<stage>` | Offset, commit, state | Checkpoint của từng query |
| `history/history-<uuid>` | Parquet | `coverage`, `windows`, `cells` của batch layer |
| `analytics/recent-<uuid>` | Parquet phân vùng `event_date` | 6 dataset của batch 24 giờ, kèm plan |

**MongoDB** lưu dữ liệu phục vụ: các collection `windows`, `cells`, `movement` có index
`(generation, scope_id, window_start)` và `(generation, scope_id, icao24, …)`. Collection
`generations` và `publications` (con trỏ `active`) tạo thành cơ chế công bố kiểu
blue/green. Mô hình document phù hợp vì API đọc theo khóa (vùng, khoảng thời gian,
ICAO24) và schema mỗi loại kết quả khác nhau.

### 3.4. Cấu hình theo môi trường

| Môi trường | Cách chạy | Cấu hình |
| --- | --- | --- |
| Máy phát triển | `PYTHONPATH=src python3 -m ...`, `make test-lab` chạy trong image | Endpoint MinIO và Kafka qua biến môi trường |
| Docker Compose | `docker compose up` cho pipeline ADS-B (Kafka + HDFS) | [`.env.example`](../.env.example) |
| Kubernetes `airtraffic-lab` | `kubectl apply -f deploy/k8s/` | ConfigMap `airtraffic-states` và `airtraffic-serving`, Secret cho MinIO, OpenSky và MongoDB |

Các điểm cấu hình chính:

- **Endpoint:** đặt trong ConfigMap, dùng DNS nội bộ, ví dụ `kafka.airtraffic.svc.cluster.local:9092`, `minio.airtraffic.svc.cluster.local:9000`. Không hard-code trong code.
- **Bí mật:** OAuth của OpenSky, khóa MinIO và mật khẩu MongoDB nằm trong Secret, tạo từ file `.env` mà Git bỏ qua. API chỉ có tài khoản MongoDB chỉ đọc.
- **Tham số Spark theo vai trò:**
  - Stream và publisher chạy `local[2]` trong một pod, giới hạn 2 CPU và 3 GiB.
  - Batch 24 giờ dùng `k8s://` client mode với 2 executor (1 core, 768 MB + 384 MB overhead).
  - `spark.sql.streaming.checkpointFileManagerClass=FileSystemBasedCheckpointFileManager` để tránh rò bộ nhớ với S3A (Lesson 1).
- **Contract của stream:** topic, broker, bbox và watermark được ghi vào `_contract`. Khi cấu hình đổi, job dừng và yêu cầu output root mới thay vì trộn checkpoint cũ với dữ liệu mới ([stream_contract.py](../src/airtraffic/storage/stream_contract.py)).

### 3.5. Chiến lược triển khai

- **Image bất biến từ repo:** `make runtime-build` tạo 3 image. Image được nạp thẳng vào containerd của worker (`docker save | ctr images import`), dùng `imagePullPolicy: IfNotPresent`. Không nhúng code qua ConfigMap (xem Lesson 6).
- **Tách node theo vai trò:** nhãn `airtraffic.io/pool=data|compute` và `nodeSelector`. PV local có `reclaimPolicy: Retain`.
- **Deployment** cho thành phần chạy lâu (api, publisher, stream), với `strategy: Recreate` để không bao giờ có hai stream ghi cùng checkpoint.
- **CronJob** cho công việc định kỳ, với `concurrencyPolicy: Forbid`, `activeDeadlineSeconds` và `backoffLimit: 0`. Lần chạy tiếp theo là lần thử lại tự nhiên.
- **Mọi CronJob tạm dừng khi apply:** chỉ bật lịch sau khi Job tạo topic và bucket đã hoàn tất, nên lần triển khai đầu không chạy job trên hạ tầng chưa sẵn sàng.
- **Bảo mật pod:**
  - Chạy non-root, `readOnlyRootFilesystem`, bỏ mọi capability, seccomp `RuntimeDefault`.
  - Chỉ ghi vào `emptyDir` có `sizeLimit`.
  - Executor Spark dùng ServiceAccount riêng có quyền tối thiểu.
- **Dọn run cũ:** history và analytics giữ 4 run hoàn tất gần nhất (`--keep-runs`) và xóa run dở dang sau 1 giờ ([spark_files.py:24](../src/airtraffic/storage/spark_files.py#L24)).
- **Cập nhật an toàn:** chạy `kubectl diff` trước khi apply. Image cũ được gắn tag `:prev` để quay lại khi cần.

**Monitoring:**

| Công cụ | Theo dõi |
| --- | --- |
| Headlamp ([monitoring/headlamp.yaml](../deploy/k8s/monitoring/headlamp.yaml)) | Giao diện web cho pod, CronJob, Job, log, sự kiện và tài nguyên của cụm |
| `/freshnessz` + CronJob `airtraffic-freshness` | Job thất bại (hiện đỏ trên Headlamp) khi snapshot mới nhất cũ hơn 900 giây. Ngưỡng bằng tổng độ trễ thiết kế: thu 2 phút, stream khoảng 1 phút, chu kỳ publisher 3,5–7 phút, cộng biên an toàn |
| `livenessProbe`/`readinessProbe` | `/livez`, `/readyz` của API. Kafka và MinIO có probe theo cổng dịch vụ. |
| Log tiến độ của stream | Mỗi micro-batch có `batch_id`, `input_rows`, watermark, số dòng state và số dòng bị loại vì trễ (`numRowsDroppedByWatermark`) |
| `report.json` và `*-plan.txt` của batch | Số dòng từng dataset, plan thực thi, RMSE, số shuffle |
| `jcmd` trong pod | Heap và histogram đối tượng của JVM, dùng khi điều tra OOM |

### 3.6. Kiểm thử và kết quả chạy thật

**Kiểm thử tự động:**

- 11 file unit test, kiểm tra:
  - validate snapshot;
  - `scope_id` ổn định;
  - phát hiện snapshot bị sửa;
  - outbox với store giả lập;
  - `/freshnessz`.
- 10 file integration test chạy Spark thật. Lệnh `make test-lab` chạy chúng trong image `airtraffic-state-stream`, gồm:
  - `test_history`, `test_milestone`, `test_analytics`;
  - `test_dashboard_aggregate`, `test_serving_lake`;
  - `test_state_stream` (cần MinIO và Kafka).

**Bài kiểm thử late data và exactly-once trên cụm** ([test_state_stream.py](../tests/integration/test_state_stream.py)).
Bài này chạy như một Job trong namespace `airtraffic`, dùng snapshot thật đã lưu:

| Tình huống | Cách tạo | Kết quả |
| --- | --- | --- |
| Gửi trùng | Publish mọi event 2 lần | Bronze giữ đủ 2N + 1 message, Silver chỉ còn mỗi `observation_id` một dòng |
| Message hỏng | Gửi `{broken json` | Nằm ở Bronze với `parsed.error`, stream không dừng |
| Restart từ checkpoint | Dừng query, gửi lại event cũ, chạy tiếp | Số dòng Silver không đổi |
| Watermark chốt cửa sổ | Event mới hơn 30 phút | Gold xuất các cửa sổ đã chốt, khớp từng dòng với kết quả batch |
| Trễ nhưng trong watermark | Event cũ hơn watermark hiện tại 60 giây nhưng còn trong 10 phút | Được nhận vào Silver |
| Trễ quá watermark | Event cũ hơn 30 phút | Bị loại khỏi Silver, vẫn còn ở Bronze |

Kết quả: `PASS` trên **17.192 observation thật** và **3.853 cửa sổ** đã chốt, tất cả các cờ
`duplicate_restart`, `invalid_quarantined`, `out_of_order_accepted`, `late_dropped_from_silver`
đều đúng.

**Output mode `update` trên dữ liệu thật** (Job `report-evidence`, 12/12/2026):

Chạy stage `updates` (`outputMode('update')` + `foreachBatch`) hai lần với `--available-now` trên Silver thật, cách nhau 5 phút, rồi so với Gold (`append`):

| Chỉ số | `update` | `append` (Gold) |
| --- | --- | --- |
| Lần chạy đầu, toàn bộ Silver | 5.975 dòng ở batch 0, mất 142 giây | 5.966 cửa sổ đã chốt |
| Cửa sổ chưa chốt (sau cửa sổ Gold mới nhất) | Có xuất | Không xuất cho tới khi watermark vượt qua |
| Lần chạy sau 5 phút | Batch 2 chỉ có **10 dòng**, mất 13 giây. Cả 10 dòng thuộc cửa sổ còn mở. | Không đổi |
| Cửa sổ được xuất lại | 3/10 dòng của batch 2 đã có ở batch 0 và được xuất lại vì state của cửa sổ vừa được cập nhật | 0 khóa trùng: mỗi cửa sổ chỉ ghi một lần |

Phần chênh 9 dòng giữa hai mode ở lần chạy đầu là các cửa sổ chưa chốt. `update` cho số liệu tạm thời sớm, đổi lại sink phải chịu được việc một cửa sổ được ghi nhiều lần. Sink ở đây ghi theo `batch_id` và bỏ qua batch đã có `_SUCCESS`. `append` cho mỗi cửa sổ đúng một dòng cuối cùng, nhưng trễ thêm bằng độ dài watermark. Vì vậy Gold phục vụ dashboard dùng `append`, còn `update` được giữ làm stage tùy chọn cho hiển thị tức thời.

**Các kết quả nghiệm thu khác** (chi tiết trong [operations.md](operations.md)):

| Kiểm chứng | Kết quả |
| --- | --- |
| Spark batch `local[2]` so với 2 executor pod | Cùng 4.949 observation, 6 bảng khớp từng dòng (sai số 1e-9). Hai executor chạy 22 và 45 task. |
| Phân tích nâng cao trên 29/11–06/12 | 4 phút 48 giây cho 12.742 vị trí, 18 ô, 31 cạnh. Bucketing: 1 shuffle so với 4. RMSE 1,48 so với 1,57. |
| Lambda merge | API trả cửa sổ có `density_source` là `batch` cho phần đã được history phủ, `stream` cho phần mới hơn |
| Liên tục 24 giờ | Ngày 11/12: 720/720 snapshot, không thiếu lần thu nào |
| Phục hồi | Kafka và MinIO khởi động lại 6 lần, stream 1 lần (OOM) mà không mất dữ liệu: offset và checkpoint được giữ |
| Dọn run cũ | Xóa 193 run history và 685 run analytics, dung lượng từ khoảng 395 MB còn 1,5 MB |

---

## 4. Lessons Learned

### Lesson 1: Rò bộ nhớ khi Spark Structured Streaming chạy dài ngày trên S3A

#### Problem Description

- **Bối cảnh:** pod `airtraffic-stream` chạy liên tục ba query (archive, dedup, windows) với trigger 30 giây, ghi checkpoint lên MinIO qua `s3a://`. Driver chạy `local[2]` với heap mặc định 1 GB.
- **Thách thức:** sau khoảng 29 giờ, stream chết vì `java.lang.OutOfMemoryError: Java heap space`. Khoảng 1,5 giờ trước khi chết, CronJob freshness báo dữ liệu cũ hai lần dù collector vẫn ghi đủ snapshot. Heap gần đầy làm GC chạy liên tục và micro-batch chậm lại, cộng thêm ngưỡng freshness ban đầu quá sát (xem Lesson 2).
- **Ảnh hưởng:** dashboard trễ, sau đó stream dừng. Kubernetes tự khởi động lại pod và stream đọc tiếp từ checkpoint, nên không mất dữ liệu. Tuy vậy, lỗi sẽ lặp lại khoảng mỗi ngày một lần. State thực tế chỉ vài chục KB, nên đây không phải bài toán dữ liệu lớn hơn bộ nhớ.

#### Approaches Tried

1. **Tăng `--driver-memory`:** nhanh nhưng chỉ đẩy thời điểm OOM ra xa nếu đúng là rò bộ nhớ. Container còn giới hạn 3 GiB.
2. **Nghi ngờ metadata của file sink** (`_spark_metadata` của Silver đã 31 MB với khoảng 12.000 file): đo dung lượng thì thấy có tăng, nhưng không giải thích được tốc độ tăng heap.
3. **Phân tích heap bằng `jcmd GC.class_histogram`** trong pod đang chạy:
   - Sau 6 giờ, heap đã 500 MB.
   - Có **1.543 instance `S3AInstrumentation`**, cùng số lượng tương ứng `MetricsSourceAdapter` và `MBeanInfo`, và hàng trăm nghìn lambda của `DynamicIOStatisticsBuilder`.
   - Tốc độ khoảng 4 instance mỗi phút, khớp với số lần ghi checkpoint của ba query.

   Publisher cũng có 1.239 instance sau 36 giờ, vì nó đọc `_spark_metadata` qua cùng cơ chế.

#### Final Solution

- **Nguyên nhân gốc:**
  - Mặc định, Spark dùng `FileContextBasedCheckpointFileManager`. Với S3A, mỗi lần gọi `FileContext` tạo một `S3AFileSystem` mới, không qua cache của `FileSystem`.
  - Mỗi instance đăng ký một metrics source vào `MetricsSystem` của Hadoop.
  - Hadoop 3.3.4 (đi kèm Spark 3.5) không gỡ đăng ký khi instance bị bỏ (HADOOP-18526), nên các đối tượng không bao giờ được giải phóng.
- **Sửa:** đặt `spark.sql.streaming.checkpointFileManagerClass=org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager` cho stream và publisher ([pipeline.yaml](../deploy/k8s/pipeline.yaml)). Cơ chế này dùng `FileSystem.get`, có cache.
- **Triển khai:** chỉ apply hai Deployment, không apply cả file, để không làm CronJob collector bị tạm dừng.
- **Kết quả:** sau 7 phút, số `S3AInstrumentation` giữ ở **1** ở cả hai pod (trước đó tăng khoảng 4/phút). Stream đọc tiếp từ checkpoint với `batch_id` liên tục, publisher vẫn công bố bình thường.

#### Key Takeaways

- Với job streaming chạy lâu, cần theo dõi **xu hướng heap**, không chỉ trạng thái pod. OOM sau một ngày thường là rò bộ nhớ chứ không phải thiếu bộ nhớ.
- `jcmd <pid> GC.class_histogram` trong container là cách rẻ nhất để tìm đối tượng tích tụ. Nên làm bước này trước khi tăng RAM.
- Khi dùng object storage làm checkpoint, phải kiểm tra `CheckpointFileManager` và phiên bản `hadoop-aws`. Hai thứ này ảnh hưởng tới cả hiệu năng lẫn độ ổn định.
- Checkpoint và `Recreate` đã biến một sự cố OOM thành một lần khởi động lại không mất dữ liệu. Thiết kế phục hồi nên có trước khi gặp lỗi.

### Lesson 2: Nguồn dữ liệu bị chặn và dữ liệu không thể lấy lại

#### Problem Description

- **Bối cảnh:** collector trong VM đi ra Internet qua NAT của máy host Windows.
- **Thách thức:** từ 07/12, mọi lần gọi OpenSky đều timeout. Ngày 07/12 chỉ có 1 snapshot, ngày 08/12 có 2. Dashboard đứng yên ở dữ liệu cũ khoảng 47 giờ mà không ai được báo.
- **Ảnh hưởng:** OpenSky không cho lấy lại quá khứ, nên khoảng thời gian đó mất vĩnh viễn. Không có cảnh báo, nên lỗi chỉ được phát hiện khi có người mở dashboard.

#### Approaches Tried

1. **Kiểm tra từng tầng:** DNS và TCP từ pod, từ VM, rồi từ máy host. Host cũng không tới được OpenSky, còn các trang khác vẫn bình thường. Nguyên nhân là máy host bật **Cloudflare WARP**, và OpenSky từ chối IP của WARP.
2. **Loại riêng IP của OpenSky khỏi đường hầm WARP (split tunnel):** giữ được WARP cho các việc khác, nhưng phụ thuộc cấu hình trên từng máy host.
3. **Đường vòng khi lab không ra được Internet:** công cụ `transfer_snapshot`. `capture` lấy snapshot trên một máy có mạng. `archive` kiểm tra từng hàng rồi ghi vào outbox của lab, và collector phát snapshot đó vào Kafka ở lần chạy sau.
4. **Tắt WARP trên host:** đơn giản nhất và khôi phục ngay.

#### Final Solution

- **Khôi phục:** tắt WARP. Collector chạy lại ngay ở lần lịch kế tiếp và `/freshnessz` trả `fresh` (snapshot mới 184 giây).
- **Phát hiện sớm:** thêm endpoint `/freshnessz` (HTTP 503 khi snapshot cũ hơn ngưỡng) và CronJob `airtraffic-freshness` chạy 5 phút một lần, nên lỗi hiện ngay thành Job thất bại trên Headlamp.
- **Ngưỡng theo độ trễ thiết kế:** ngưỡng ban đầu 600 giây gây báo động giả khi batch analytics (driver và 2 executor) chiếm CPU của node compute. Đo bằng `kubectl logs --timestamps` cho thấy khoảng cách giữa hai lần công bố là 3,5–7 phút: thời gian xử lý cộng 120 giây chờ. Cộng thêm 2 phút thu và khoảng 1 phút của stream, độ trễ đầu-cuối có thể lên 9–10 phút, nên ngưỡng được nâng lên 900 giây (`--freshness-limit 900`).
- **Không đốt quota:** collector luôn phát phần tồn đọng trước khi gọi API mới ([state_outbox.py:29-34](../src/airtraffic/ingestion/state_outbox.py#L29-L34)). Khi gặp HTTP 429 thì chờ theo `X-Rate-Limit-Retry-After-Seconds`.
- **Ghi lại:** nguyên nhân và quy trình `transfer_snapshot` nằm trong [operations.md](operations.md).

#### Key Takeaways

- Với nguồn không phát lại được, **độ tươi của dữ liệu là chỉ số quan trọng nhất**. Phải kiểm tra nó tự động, không chỉ kiểm tra pod còn chạy.
- Lỗi mạng của VM có thể bắt nguồn từ máy host. Cần kiểm tra theo từng tầng: pod, node, host, Internet.
- Ngưỡng cảnh báo phải dựa trên **độ trễ đo được của cả pipeline**. Ngưỡng quá chặt tạo báo động giả, và người vận hành sẽ quen bỏ qua cảnh báo.
- Outbox giúp tách việc "lấy dữ liệu" khỏi việc "phát dữ liệu", nên có thể nhập snapshot thủ công mà không phải sửa pipeline.

### Lesson 3: At-least-once delivery và đảm bảo exactly-once từ đầu đến cuối

#### Problem Description

- **Bối cảnh:** collector là CronJob có thể bị dừng bất kỳ lúc nào (deadline 110 giây, node khởi động lại). Kafka producer có retry.
- **Thách thức:** có ba điểm gây trùng hoặc mất dữ liệu:
  - mất snapshot nếu Kafka lỗi đúng lúc gửi;
  - gửi lặp nếu tiến trình chết sau khi Kafka ACK nhưng trước khi ghi receipt;
  - xử lý lặp nếu stream khởi động lại giữa một micro-batch.
- **Ảnh hưởng:** đếm sai số máy bay, do đếm trùng hoặc thiếu cửa sổ. Người dùng không phát hiện được sai số này.

#### Approaches Tried

1. **Gửi thẳng từ API vào Kafka:** đơn giản, nhưng mất snapshot khi Kafka lỗi và không có bản gốc để tính lại.
2. **Kafka transaction:** đảm bảo mạnh hơn, nhưng thư viện `kafka-python` hỗ trợ hạn chế, và vẫn không giải quyết việc lưu bản gốc.
3. **Outbox + ID tất định + dedup có watermark:** lưu trước, gửi sau, chấp nhận gửi lặp và loại bỏ ở consumer.

#### Final Solution

- **Collector:**
  - Lưu snapshot vào MinIO và đọc lại để xác minh sha256.
  - Gửi với `acks=all`, `enable_idempotence=True`, `max_in_flight_requests_per_connection=1` ([kafka.py](../src/airtraffic/ingestion/kafka.py)).
  - Chỉ ghi receipt sau khi mọi message đã được ACK.
- **`observation_id`:** sha256 của vùng, thời điểm snapshot và nội dung hàng nguồn ([opensky_api.py:105-107](../src/airtraffic/ingestion/opensky_api.py#L105-L107)). Cùng một bản ghi luôn có cùng ID, dù được gửi bao nhiêu lần. ID cũng là key của Kafka, nên các bản lặp rơi vào cùng partition.
- **Stream:**
  - `dropDuplicatesWithinWatermark(['observation_id'])` với watermark 10 phút, nên state được dọn và không phình ra.
  - Checkpoint giữ offset và state.
  - File sink ghi `_spark_metadata` theo batch, nên batch chạy lại không tạo file trùng.
- **Sink `foreachBatch`:** ghi theo `batch_id` và bỏ qua batch đã có `_SUCCESS`.
- **Kiểm chứng:** gửi mọi event 2 lần, rồi khởi động lại và gửi lại event cũ. Số dòng Silver vẫn bằng số ID duy nhất (mục 3.6).

#### Key Takeaways

- Exactly-once trong thực tế là **at-least-once cộng với xử lý idempotent**. Cần một ID tất định gắn với nội dung, không phải ID ngẫu nhiên.
- Watermark vừa quyết định độ trễ chấp nhận được, vừa quyết định kích thước state. Nên đo `numRowsTotal` của state operator để chọn giá trị.
- Phải đọc file sink qua `_spark_metadata`. Đọc thẳng thư mục có thể gặp file của batch chưa commit.

### Lesson 4: Dữ liệu đến trễ, watermark và vai trò của batch layer

#### Problem Description

- **Bối cảnh:** event time là thời điểm snapshot. Gold đếm máy bay theo cửa sổ 5 phút và chỉ ghi cửa sổ khi watermark đã vượt qua nó (output mode `append`).
- **Thách thức:**
  - Watermark nhỏ thì cửa sổ chốt sớm nhưng bỏ sót bản ghi đến trễ.
  - Watermark lớn thì giữ nhiều state hơn, và dashboard chờ lâu hơn mới có số liệu.
  - Dữ liệu nhập thủ công bằng `transfer_snapshot` sau sự cố có thể trễ hàng giờ.
- **Ảnh hưởng:** số liệu của stream có thể thiếu so với thực tế, và không có cách sửa nếu chỉ có stream.

#### Approaches Tried

1. **Tăng watermark lên 30 phút:** vẫn không bao được dữ liệu trễ hàng giờ, lại tăng state và độ trễ của Gold.
2. **Output mode `update`:** cho số liệu tạm thời của cửa sổ đang mở. Phù hợp cho hiển thị nhanh, nhưng sink phải xử lý việc ghi đè, và dữ liệu quá watermark vẫn bị loại.
3. **Batch layer tính lại từ snapshot gốc rồi gộp ở serving:** đúng mô hình Lambda.

#### Final Solution

- **Giữ stream gọn:** watermark 10 phút, có thể chọn 5, 10 hoặc 30 phút qua `--watermark`.
- **Batch layer `airtraffic-history`:**
  - Chạy 15 phút một lần, đọc snapshot gốc và xác minh checksum.
  - Chuẩn hóa bằng cùng code với stream, dedup theo `observation_id`.
  - Chỉ tính các cửa sổ đã đóng trong 24 giờ, rồi ghi `coverage = [start, end)`.
- **Publisher:** dùng `merge_density` ([history.py:23-30](../src/airtraffic/serving/history.py#L23-L30)). Broadcast `coverage`, `left_anti` để bỏ các cửa sổ stream đã được batch phủ, rồi `unionByName` với số liệu batch, kèm cột `density_source`.
- **Kiểm chứng:**
  - Integration test với snapshot ở các thời điểm 250, 310, 420, 610, 720, 905 cho coverage `[300, 900)`. Cửa sổ 300 và 600 lấy từ batch, cửa sổ 900 lấy từ stream.
  - Trên cụm, API trả về cả hai nguồn.

#### Key Takeaways

- Watermark là một **đánh đổi**, không phải một giá trị đúng tuyệt đối. Kiến trúc nên có đường sửa cho dữ liệu trễ hơn watermark.
- Lambda đáng làm khi nguồn không phát lại được và cần số liệu cuối cùng chính xác. Batch đọc từ dữ liệu gốc bất biến, không đọc từ đầu ra của stream.
- Dùng chung code chuẩn hóa và có test so sánh Gold với batch, để hai lớp không lệch nhau.

### Lesson 5: Tích tụ file nhỏ và run cũ trên object storage

#### Problem Description

- **Bối cảnh:** history và analytics chạy mỗi 15 phút, mỗi lần ghi một thư mục run mới (để publisher luôn đọc được run hoàn tất gần nhất). Stream ghi file Parquet mỗi micro-batch 30 giây.
- **Thách thức:**
  - Sau khoảng 10 ngày có **193 run history và 685 run analytics**, chiếm khoảng 395 MB, phần lớn là run cũ không còn dùng.
  - Lớp stream có 7.222 file ở Bronze, 11.973 ở Silver, 7.630 ở Gold.
  - `_spark_metadata` của Silver đã 31 MB.
- **Ảnh hưởng:**
  - Mỗi lần publisher tìm run mới nhất phải liệt kê hàng trăm thư mục.
  - Đĩa PV 20 GiB sẽ đầy theo thời gian.
  - File nhỏ làm chậm việc đọc và tăng metadata của Spark.

#### Approaches Tried

1. **Xóa tay định kỳ:** dễ quên và dễ xóa nhầm run đang được phục vụ.
2. **Lifecycle rule của MinIO theo tuổi object:** không biết run nào hoàn tất, và có thể xóa mất run mới nhất khi job ngừng chạy lâu.
3. **Tự dọn trong job sau khi ghi thành công:** biết chính xác run nào đã có `_SUCCESS`.

#### Final Solution

- **`prune_runs`** ([spark_files.py:24](../src/airtraffic/storage/spark_files.py#L24)), được gọi sau mỗi run thành công:
  - Giữ `--keep-runs` (mặc định 4) run có `_SUCCESS` mới nhất, sắp theo thời điểm ghi marker.
  - Xóa run dở dang không có ghi mới trong 1 giờ.
  - Chỉ đụng tới thư mục có tiền tố `history-` hoặc `recent-`.
  - Lỗi khi dọn chỉ được ghi log, không làm hỏng job.
- **Kết quả:** lần chạy đầu xóa 193 + 685 run, dung lượng từ khoảng 395 MB còn **1,5 MB**.
- **Test:** `test_history` kiểm tra rằng với `keep=2`, run mới nhất được giữ, run cũ và run dở dang bị xóa, còn thư mục khác tiền tố thì không bị đụng tới.
- **Lớp stream:** file nhỏ ở đây là việc tiếp theo. Có thể tăng trigger, chạy compaction định kỳ, hoặc chuyển sang định dạng bảng có `OPTIMIZE` như Delta Lake hay Iceberg.

#### Key Takeaways

- Mô hình "mỗi run một thư mục mới + `_SUCCESS`" cho công bố nguyên tử, nhưng **luôn cần chính sách giữ lại** đi kèm.
- Thao tác xóa phải bị giới hạn chặt: chỉ một tiền tố, chỉ run đã hoàn tất, có thời gian ân hạn cho run đang ghi.
- File sink của Structured Streaming không tự gộp file. Với stream chạy lâu, nên tính compaction hoặc table format ngay từ thiết kế.

### Lesson 6: Lệch giữa code trên cụm và code trong repo

#### Problem Description

- **Bối cảnh:** trong quá trình phát triển, có lúc code mới được đưa lên cụm bằng ConfigMap chứa `application.tgz`, mount đè lên code trong image để thử nhanh.
- **Thách thức:**
  - Khi kiểm tra cụm, API và publisher đang chạy code có `/freshnessz`, lớp history và merge batch/stream. Trong khi đó repo **không có** 13 file mới và có 14 file khác với bản trên cụm.
  - ConfigMap đó là bản duy nhất của phần code này.
- **Ảnh hưởng:**
  - Không tái tạo được hệ thống từ repo.
  - Một lần `kubectl apply` từ repo sẽ âm thầm xóa tính năng đang chạy.
  - Rebuild image sẽ làm mất code.

#### Approaches Tried

1. **Viết lại các tính năng từ đầu theo hành vi quan sát được:** tốn thời gian và dễ sai khác.
2. **Tiếp tục dùng ConfigMap:** nhanh, nhưng ConfigMap giới hạn 1 MiB, không có lịch sử và không qua review.
3. **Lấy lại code từ ConfigMap, đưa vào repo, build image và bỏ ConfigMap.**

#### Final Solution

- **Đưa code về repo:** giải nén `application.tgz` từ ConfigMap, so sánh với repo, đưa 13 file mới và 14 file sửa vào `src/airtraffic/`, chuẩn hóa line ending theo cấu hình Git.
- **Thêm test:** viết test cho phần code mới (`test_opensky_history`, `test_history`, `test_milestone`), chạy trong image.
- **Thay ConfigMap bằng image:** rebuild 3 image, nạp vào containerd của hai worker và so khớp digest. Sau đó khởi động lại các thành phần, kiểm tra `/readyz`, `/api/overview`, rồi xóa ConfigMap code cũ.
- **Kiểm tra trước khi apply:** chạy `kubectl diff` để xác nhận chỉ có thay đổi mong muốn. Nhờ bước này mà sau đó phát hiện được việc apply cả `pipeline.yaml` sẽ tạm dừng collector, và đã tránh được.

#### Key Takeaways

- Repo phải là nguồn sự thật duy nhất. Image build từ commit cụ thể, không vá code trên cụm.
- `kubectl diff` trước mọi lần apply là bước rẻ nhưng tránh được nhiều sự cố.
- Thay đổi chỉ tồn tại trên cụm là nợ kỹ thuật nguy hiểm nhất, vì nó mất đi mà không ai biết.

### Lesson 7: Tối ưu join bằng bucketing trên tài nguyên hạn chế

#### Problem Description

- **Bối cảnh:** phân tích đồ thị chuyển ô cần join bảng cạnh `(src, dst, transitions)` với số liệu hoạt động của ô **hai lần**, một lần cho đầu `src` và một lần cho đầu `dst`. Executor chỉ có 768 MB.
- **Thách thức:** mỗi sort-merge join phải shuffle cả hai phía theo khóa join. Hai join liên tiếp trên hai khóa khác nhau tạo nhiều lần trao đổi dữ liệu qua mạng giữa các executor.
- **Ảnh hưởng:** thời gian chạy và lưu lượng mạng tăng theo kích thước dữ liệu, dễ tràn đĩa tạm (emptyDir 2 GiB).

#### Approaches Tried

1. **Broadcast join:** hiệu quả khi bảng hoạt động nhỏ, nhưng không mở rộng được khi số ô tăng (ô lưới mịn hơn) và chiếm bộ nhớ driver.
2. **Repartition theo khóa trước khi join:** vẫn phải shuffle mỗi lần chạy.
3. **Bucketing:** ghi bảng một lần với `bucketBy` theo khóa join, để các lần join sau không cần shuffle phía đã bucket.

#### Final Solution

- **Ghi bảng có bucket:** bảng cạnh ghi `bucketBy(n, 'src').sortBy('src')`, bảng hoạt động ghi `bucketBy(n, 'cell').sortBy('cell')`, lưu thành bảng Spark (`saveAsTable`) để giữ metadata bucket.
- **Ép sort-merge join:** dùng hint `merge` để so sánh công bằng giữa bảng có và không có bucket.
- **Đo trên chính plan thực thi:** đếm `Exchange hashpartitioning`, `SortMergeJoin`, `Bucketed: true` trong plan, và kiểm tra tổng kết quả của hai cách phải bằng nhau ([bucketed_traffic.py:26-48](../src/airtraffic/storage/bucketed_traffic.py#L26-L48)).
- **Kết quả trên dữ liệu 29/11–06/12:** bản có bucket chỉ cần **1 shuffle**, bản không bucket cần **4**. Shuffle còn lại là ở join thứ hai theo `dst`, vì bảng cạnh chỉ bucket theo `src`. Kết quả hai cách khớp nhau.

#### Key Takeaways

- Bucketing có lợi khi **cùng một khóa join được dùng lặp lại**. Chi phí ghi bucket một lần được bù qua nhiều lần đọc.
- Bucket chỉ bỏ được shuffle cho khóa đã bucket. Muốn bỏ shuffle cho join thứ hai thì cần thêm một bản bucket theo `dst`, tức là đánh đổi giữa dung lượng và thời gian.
- Nên chứng minh tối ưu bằng plan thực thi (`executedPlan`) và số liệu đo, không chỉ dựa vào lý thuyết.

---

## 5. Kết luận và hướng phát triển

Hệ thống đáp ứng các yêu cầu của milestone:

- Kiến trúc Lambda hoàn chỉnh từ ingestion tới visualization.
- Spark được dùng cho cả sáu nhóm kỹ thuật.
- Kafka làm message queue, MinIO làm lưu trữ phân tán, MongoDB làm database NoSQL.
- Toàn bộ chạy trên Kubernetes ba node, có monitoring.

Các đảm bảo quan trọng đã được kiểm chứng trên dữ liệu thật:

- không mất snapshot (outbox);
- không đếm trùng (dedup có watermark);
- dữ liệu trễ được batch layer sửa lại;
- phục hồi từ checkpoint sau sự cố.

Hướng phát triển:

1. **Hạ tầng có khả năng chịu lỗi:** Kafka 3 broker với `replication.factor=3`, MinIO phân tán, MongoDB replica set.
2. **Gộp file nhỏ của stream:** compaction hoặc chuyển sang Delta Lake/Iceberg.
3. **Cảnh báo chủ động** khi `/freshnessz` thất bại, qua Telegram hoặc Discord, và metrics Prometheus cho Spark.
4. **Mở rộng vùng và ô lưới mịn hơn** để benchmark ở tải lớn.
5. **Mô hình dự báo tốt hơn** (thêm đặc trưng giờ trong ngày và ô lân cận, Gradient-Boosted Trees).
