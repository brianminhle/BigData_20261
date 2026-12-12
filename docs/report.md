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
cũng đối chiếu Gold của stream với kết quả batch (mục 3.7).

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

Window function có khung theo thời gian, thống kê và xếp hạng
([density.py](../src/airtraffic/analytics/density.py)):

```python
history = (Window.partitionBy('scope_id', 'cell_lat_min', 'cell_lon_min')
           .orderBy('window_start').rangeBetween(-baseline_seconds, -1))   # 1 giờ trước, không gồm cửa sổ hiện tại
ranking = Window.partitionBy('scope_id', 'window_start').orderBy(F.col('distinct_aircraft').desc())
return (gold.withColumn('baseline_mean', F.avg('distinct_aircraft').over(history))
            .withColumn('baseline_stddev', F.stddev_samp('distinct_aircraft').over(history))
            .withColumn('density_rank', F.dense_rank().over(ranking))
            .withColumn('density_zscore', (F.col('distinct_aircraft') - F.col('baseline_mean'))
                                          / F.col('baseline_stddev')))
```

Pivot và unpivot, kèm broadcast join với bảng nhãn
([quality.py](../src/airtraffic/analytics/quality.py)):

```python
enriched = counts.join(F.broadcast(labels), 'quality_status', 'left')
wide = (counts.groupBy('scope_id', 'window_start').pivot('quality_status', statuses)
        .sum('count').fillna(0, subset=statuses))
long = wide.unpivot(['scope_id', 'window_start'], statuses, 'quality_status', 'observations')
```

Hàm tổng hợp tự định nghĩa bằng pandas UDF
([traffic_cells.py](../src/airtraffic/analytics/traffic_cells.py)):

```python
@F.pandas_udf(T.DoubleType())
def duration_weighted_speed(distance_m: pd.Series, elapsed_seconds: pd.Series) -> float:
    valid = distance_m.notna() & elapsed_seconds.notna() & (elapsed_seconds > 0)
    if not valid.any():
        return None
    return float(distance_m[valid].sum() / elapsed_seconds[valid].sum())

reliable.groupBy('cell').agg(duration_weighted_speed('distance_m', 'elapsed_seconds').alias('speed_mps'))
```

#### (2) Advanced Transformations

| Kỹ thuật | Cài đặt |
| --- | --- |
| Nhiều stage biến đổi | Kafka → Bronze → Silver → Gold, mỗi stage một query có checkpoint riêng ([state_stream.py:52-79](../src/airtraffic/pipelines/state_stream.py#L52-L79)) |
| Chuỗi phép biến đổi phức tạp | `history_batch`: đọc file nhị phân → UDF giải mã và kiểm tra sha256 → broadcast join `coverage` → `explode` → `from_json` → dedup → window aggregate ([history_batch.py:36-47](../src/airtraffic/pipelines/history_batch.py#L36-L47)) |
| UDF nghiệp vụ | `parse_envelope` kiểm tra và chuẩn hóa message Kafka, trả `observation` hoặc `error` ([state_stream.py:22](../src/airtraffic/pipelines/state_stream.py#L22)). `decode_snapshot` xác minh checksum snapshot ([history_batch.py:13](../src/airtraffic/pipelines/history_batch.py#L13)). UDF giải mã vị trí trong pipeline ADS-B ([observations.py:27](../src/airtraffic/processing/observations.py#L27)) |

Chuỗi biến đổi của batch layer: file nhị phân, UDF giải mã, broadcast join, explode, parse JSON, dedup
([history_batch.py](../src/airtraffic/pipelines/history_batch.py)):

```python
decode = F.udf(decode_snapshot, SNAPSHOT_SCHEMA)        # kiểm tra sha256, trả mảng observation JSON
observations = (snapshots.join(F.broadcast(coverage), 'scope_id')
                .select(F.explode('observations').alias('row'))
                .select(F.from_json('row', OBSERVATION_SCHEMA + ', inside_scope boolean').alias('observation'))
                .select('observation.*').dropDuplicates(['observation_id'])
                .persist(StorageLevel.MEMORY_AND_DISK))
```

#### (3) Join Operations

| Kỹ thuật | Cài đặt | Lý do |
| --- | --- | --- |
| Broadcast join | [quality.py:20](../src/airtraffic/analytics/quality.py#L20), [history_batch.py:42](../src/airtraffic/pipelines/history_batch.py#L42), [history.py:25](../src/airtraffic/serving/history.py#L25) | Bảng nhãn chất lượng và bảng `coverage` chỉ vài dòng, còn bảng observation lớn hơn nhiều bậc. Broadcast tránh shuffle bảng lớn. |
| Sort-merge join (hint `merge`) | [bucketed_traffic.py:13](../src/airtraffic/storage/bucketed_traffic.py#L13) | Join cạnh chuyển ô với số liệu hoạt động ở cả hai đầu cạnh, khi cả hai bảng đều lớn |
| Tối ưu nhiều join | [bucketed_traffic.py:26-48](../src/airtraffic/storage/bucketed_traffic.py#L26-L48) | Hai join liên tiếp trên bảng đã bucket theo khóa join, so sánh số shuffle với bảng không bucket |
| Anti join | [history.py:28](../src/airtraffic/serving/history.py#L28) | `left_anti` loại các cửa sổ stream đã được batch phủ trước khi `unionByName` |

Broadcast join và anti join khi gộp batch với stream
([history.py](../src/airtraffic/serving/history.py)):

```python
def merge_density(stream, batch, coverage):
    hot = stream.alias('hot')
    closed = F.broadcast(coverage).alias('closed')          # vài dòng: khoảng phủ của batch
    covered = ((hot.scope_id == closed.scope_id) & (hot.window_start >= closed.start)
               & (hot.window_start < closed.end))
    tail = hot.join(closed, covered, 'left_anti').withColumn('density_source', F.lit('stream'))
    return tail.unionByName(batch.withColumn('density_source', F.lit('batch')))
```

Hai sort-merge join liên tiếp trên bảng đã bucket
([bucketed_traffic.py](../src/airtraffic/storage/bucketed_traffic.py)):

```python
edges.write.option('path', edge_path).bucketBy(buckets, 'src').sortBy('src').saveAsTable(edge_table, format='parquet')
activity.write.option('path', activity_path).bucketBy(buckets, 'cell').sortBy('cell').saveAsTable(activity_table, format='parquet')
enriched = (edges.hint('merge').join(source.hint('merge'), 'src')
                 .join(destination.hint('merge'), 'dst'))
```

#### (4) Performance Optimization

| Kỹ thuật | Cài đặt | Kết quả đo |
| --- | --- | --- |
| Partition theo `event_date` | Ghi: [analytics_batch.py:42-43](../src/airtraffic/pipelines/analytics_batch.py#L42-L43). Đọc với pruning: [lake_reader.py](../src/airtraffic/serving/lake_reader.py) `recent_movement` | Trên run analytics mới nhất, `movement` có 2 phân vùng ngày (11/12 và 12/12). Plan thực thi có `PartitionFilters: [isnotnull(event_date), (event_date >= 2026-12-12)]`, nên khi lấy 3 giờ gần nhất Spark chỉ đọc 1/2 phân vùng. `test_serving_lake` kiểm tra điều kiện này trong plan. |
| Bucketing | `bucketBy(n, 'src').sortBy('src')` và `bucketBy(n, 'cell')` ([bucketed_traffic.py:32-35](../src/airtraffic/storage/bucketed_traffic.py#L32-L35)) | Trên 12.742 vị trí: join có bucket dùng **1** `Exchange hashpartitioning`, không bucket dùng **4**. Tổng kết quả hai cách khớp nhau. |
| Caching / persistence | `MEMORY_AND_DISK` cho Silver và segments dùng lại nhiều lần ([analytics_batch.py:22,28](../src/airtraffic/pipelines/analytics_batch.py#L22)). `DISK_ONLY` cho pipeline ADS-B có dữ liệu lớn hơn RAM executor ([batch.py:48-89](../src/airtraffic/pipelines/batch.py#L48)). Luôn `unpersist` trong `finally`. | Executor chỉ có 768 MB heap, nên chọn `MEMORY_AND_DISK` để không bị OOM khi dữ liệu tăng |
| Execution plan | Mỗi output batch lưu `executedPlan` thành `*-plan.txt` ([analytics_batch.py:44-46](../src/airtraffic/pipelines/analytics_batch.py#L44-L46)). Báo cáo bucketing đếm `SortMergeJoin`, `Bucketed: true`, `Exchange` trong plan. | Plan được lưu cạnh dữ liệu để kiểm tra lại sau |
| Giảm shuffle partition | `spark.sql.shuffle.partitions=4` (mặc định 200) | Tránh 200 task rỗng mỗi micro-batch 30 giây |

Partition pruning khi publisher đọc kết quả batch
([lake_reader.py](../src/airtraffic/serving/lake_reader.py)):

```python
def recent_movement(spark, run, cutoff):
    first_day = F.to_date(F.timestamp_seconds(F.lit(cutoff)))
    return (spark.read.parquet(run + '/movement')
            .where((F.col('event_date') >= first_day) & (F.col('snapshot_time') >= cutoff))
            .drop('event_date'))
# Plan: PartitionFilters: [isnotnull(event_date#223), (event_date#223 >= 2026-12-12)]
```

#### (5) Streaming Processing

| Kỹ thuật | Cài đặt |
| --- | --- |
| Structured Streaming, output mode `append` | Bronze, Silver, Gold ghi Parquet file sink ([state_stream.py:75](../src/airtraffic/pipelines/state_stream.py#L75)). Gold chỉ ghi cửa sổ đã chốt. |
| Output mode `update` + `foreachBatch` | Stage `updates` xuất các cửa sổ vừa thay đổi, kể cả cửa sổ chưa chốt ([state_stream.py:72-73](../src/airtraffic/pipelines/state_stream.py#L72-L73), [stream_updates.py](../src/airtraffic/storage/stream_updates.py)). Kết quả chạy thật ở mục 3.7. |
| Watermark và dữ liệu đến trễ | `withWatermark('event_timestamp', '10 minutes')` ở Silver và Gold ([state_stream.py:33,41](../src/airtraffic/pipelines/state_stream.py#L33)). Bản ghi quá trễ bị loại khỏi Silver nhưng vẫn còn ở Bronze và snapshot, nên batch layer vẫn tính được. |
| State management | `dropDuplicatesWithinWatermark(['observation_id'])` và aggregate theo cửa sổ. State được dọn theo watermark: trên cụm, state dedup giữ khoảng 83 dòng (27 KB), state cửa sổ khoảng 17 dòng. |
| Exactly-once | Kafka offset và state lưu trong checkpoint. File sink ghi `_spark_metadata` theo batch nên idempotent. Sink `foreachBatch` bỏ qua `batch_id` đã có `_SUCCESS`. Reader chỉ đọc file đã commit. |
| Theo dõi query | Mỗi batch in `batch_id`, số dòng vào, watermark và metrics của state ([stream_states.py:62-72](../src/airtraffic/jobs/stream_states.py#L62-L72)) |

Ba stage của speed layer, mỗi stage một query có checkpoint riêng
([state_stream.py](../src/airtraffic/pipelines/state_stream.py)):

```python
# Silver: dedup có watermark, state được dọn khi watermark vượt qua
observations.withWatermark('event_timestamp', '10 minutes').dropDuplicatesWithinWatermark(['observation_id'])

# Gold: đếm máy bay duy nhất theo cửa sổ 5 phút và ô 1°
(valid.withWatermark('event_timestamp', watermark)
      .groupBy(F.window('event_timestamp', '5 minutes'), 'scope_id',
               F.floor('latitude').alias('cell_lat_min'), F.floor('longitude').alias('cell_lon_min'))
      .agg(F.size(F.collect_set('icao24')).alias('distinct_aircraft')))

writer = frame.writeStream.option('checkpointLocation', f'{root}/checkpoints/{args.stage}')
if args.stage == 'updates':
    writer = writer.outputMode('update').foreachBatch(update_sink(spark, root))
else:
    writer = writer.format('parquet').outputMode('append').option('path', f'{root}/{destination}')
writer.trigger(processingTime='30 seconds').start()
```

Sink `foreachBatch` idempotent theo `batch_id`
([stream_updates.py](../src/airtraffic/storage/stream_updates.py)):

```python
def write_batch(frame, batch_id):
    destination = f'{root}/density-updates/batch_id={batch_id}'
    if filesystem.exists(Path(destination + '/_SUCCESS')):
        frame.count()            # batch đã ghi: vẫn phải tiêu thụ để query stateful tiến lên
        return
    frame.write.mode('overwrite').parquet(destination)
```

#### (6) Advanced Analytics

| Kỹ thuật | Cài đặt | Kết quả |
| --- | --- | --- |
| Spark MLlib | `VectorAssembler` + `LinearRegression(regParam=0.1)` dự báo số máy bay của ô ở cửa sổ kế tiếp từ hai cửa sổ trước ([density_forecast.py](../src/airtraffic/analytics/density_forecast.py)). Chia train/test theo thời gian bằng `approxQuantile` (80%). | RMSE **1,48** so với baseline "giữ nguyên" **1,57**, trên 1.690 dòng train và 421 dòng test (29/11–06/12) |
| GraphFrames | Đỉnh là ô lưới, cạnh là chuyển ô của máy bay (`lag` của ô). `pageRank(resetProbability=0.15, maxIter=5)` và bậc vào/ra ([traffic_cells.py:29-47](../src/airtraffic/analytics/traffic_cells.py#L29-L47)) | 18 ô, 31 cạnh chuyển ô có hướng |
| Thống kê | `stddev_samp`, z-score, `approxQuantile`, khoảng cách Haversine | Cột `density_zscore` trong output `density` |
| Chuỗi thời gian | Cửa sổ trượt 1 giờ theo thời gian, `lag`/`lead` theo quỹ đạo, phát hiện gap > 600 giây | Output `movement` và `gaps` |

Đồ thị chuyển ô và PageRank bằng GraphFrames
([traffic_cells.py](../src/airtraffic/analytics/traffic_cells.py)):

```python
track = Window.partitionBy('scope_id', 'icao24').orderBy('time_position')
edges = (located.select(F.lag('cell').over(track).alias('src'), F.col('cell').alias('dst'),
                        'observation_gap', 'implausible_speed')
         .where((F.col('src') != F.col('dst')) & ~F.col('observation_gap') & ~F.col('implausible_speed'))
         .groupBy('src', 'dst').agg(F.count('*').alias('transitions')))
graph = GraphFrame(activity.select(F.col('cell').alias('id')), edges)
ranked = graph.pageRank(resetProbability=0.15, maxIter=5)
metrics = ranked.vertices.join(graph.degrees, 'id', 'left')
```

Dự báo mật độ bằng MLlib, chia train/test theo thời gian
([density_forecast.py](../src/airtraffic/analytics/density_forecast.py)):

```python
features = VectorAssembler(inputCols=['previous_aircraft', 'distinct_aircraft'], outputCol='features')
cutoff = int(examples.select('target_time').distinct().approxQuantile('target_time', [0.8], 0.0)[0])
training = examples.where(F.col('target_time') < cutoff)      # 80% thời gian đầu
testing = examples.where(F.col('target_time') >= cutoff)      # 20% sau, không rò rỉ tương lai
model = LinearRegression(labelCol='target_aircraft', regParam=0.1).fit(training)
# so sánh RMSE với baseline "giữ nguyên số máy bay của cửa sổ hiện tại"
```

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

- **Image bất biến từ repo:** `make runtime-build` tạo 3 image. Image được nạp thẳng vào containerd của worker (`docker save | ctr images import`), dùng `imagePullPolicy: IfNotPresent`. Không nhúng code qua ConfigMap (xem Lesson 11).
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

### 3.6. Lớp hiển thị: API và dashboard

Pod `airtraffic-api` vừa phục vụ REST API vừa phục vụ dashboard tĩnh
([static/](../src/airtraffic/serving/static/)). API chỉ đọc MongoDB bằng tài khoản `reader` và chỉ đọc
generation mà con trỏ `publications/active` đang trỏ tới.

| Thành phần trên dashboard | Nội dung | Nguồn |
| --- | --- | --- |
| Bộ chọn vùng và khoảng thời gian | Vùng quan sát (`scope_id`), 1–24 giờ | `GET /api/overview?scope=&hours=` |
| 4 ô chỉ số | Số observation, đỉnh máy bay trong một cửa sổ 5 phút, tỷ lệ có tọa độ, tỷ lệ vị trí cũ hơn 15 giây | `summary` của overview |
| Lưới mật độ theo kinh độ và vĩ độ | Bản đồ nhiệt SVG các ô 1° × 1° của cửa sổ được chọn | `cells` (Gold hoặc history, có `density_source`) |
| Biểu đồ máy bay theo thời gian | Số máy bay duy nhất trên toàn vùng theo từng cửa sổ | `windows` |
| Bảng chuyển động và khoảng mất quan sát | Quỹ đạo của một ICAO24, khoảng cách và tốc độ suy ra, các gap trên 600 giây, có phân trang | `GET /api/movement`, `GET /api/gaps` |
| Dòng trạng thái | Thời điểm snapshot mới nhất, cảnh báo khi dữ liệu cũ hơn 5 phút, thời điểm công bố | `latest_snapshot`, `published_at` |

| Endpoint | Ý nghĩa |
| --- | --- |
| `GET /api/overview`, `/api/movement`, `/api/gaps` | Dữ liệu cho dashboard. Tham số sai trả HTTP 400, backend chưa sẵn sàng trả HTTP 503. |
| `GET /livez`, `/readyz` | Probe của Kubernetes. `/readyz` chỉ đạt khi đọc được publication đã hoàn tất. |
| `GET /freshnessz` | HTTP 200 khi snapshot mới nhất chưa quá 900 giây, ngược lại HTTP 503 |

Dashboard tự làm mới mỗi 30 giây và xóa bảng chuyển động khi thấy generation mới, để không trộn hai
lần công bố. Truy cập qua `kubectl port-forward service/airtraffic-api 18081:18080`.

### 3.7. Kiểm thử và kết quả chạy thật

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

Mỗi bài học theo cấu trúc của đề. Ở mục *Approaches Tried*, mỗi phương án được ghi rõ là
**đã thử** (đã chạy hoặc triển khai thật) hay **cân nhắc** (đã phân tích nhưng không triển khai), kèm trade-off.

**Đối chiếu với các nhóm bài học của đề:**

| Nhóm của đề | Chủ đề con được đề cập | Bài học |
| --- | --- | --- |
| Data Ingestion | Nhiều nguồn, chất lượng, dữ liệu trễ, trùng lặp và phiên bản | 2, 3, 4, 10 |
| Data Processing with Spark | Tối ưu job, quản lý bộ nhớ, partition tuning | 1, 6, 7 |
| Stream Processing | Exactly-once, windowing, state, phục hồi | 3, 4, 13 |
| Data Storage | Định dạng, phân vùng, nén, hot/cold | 5, 6 |
| System Integration | Service discovery, xử lý lỗi, circuit breaker, cân bằng tải | 9 |
| Performance Optimization | Caching, tối ưu truy vấn, cấp phát tài nguyên, điểm nghẽn | 6, 7, 8 |
| Monitoring & Debugging | Metrics, cảnh báo, log, tìm nguyên nhân gốc | 1, 2 |
| Scaling | Ngang và dọc, lập kế hoạch tài nguyên | 8 |
| Data Quality & Testing | Kiểm tra dữ liệu, unit/integration test | 10 |
| Security & Governance | Phân quyền, mã hóa, truy vết, quản lý thay đổi | 11, 12 |
| Fault Tolerance | Phục hồi, nhân bản, sao lưu | 13 |

Hai chủ đề con chưa được áp dụng nên không có bài học riêng:

- *Cost-based optimization:* Spark CBO cần thống kê bảng (`ANALYZE TABLE`), không phù hợp với dữ liệu ghi thành từng run mới mỗi 15 phút. Hệ thống dựa vào Adaptive Query Execution mặc định của Spark 3.5.
- *Auto-scaling:* cụm có số VM cố định.

### Lesson 1: Rò bộ nhớ khi Spark Structured Streaming chạy dài ngày trên S3A

*Nhóm: Data Processing (memory management), Monitoring & Debugging (root cause analysis).*

#### Problem Description

- **Context and background:** pod `airtraffic-stream` chạy liên tục ba query (archive, dedup, windows) với trigger 30 giây, ghi checkpoint lên MinIO qua `s3a://`. Driver chạy `local[2]` với heap mặc định 1 GB.
- **Challenges encountered:** sau khoảng 29 giờ, stream chết vì `java.lang.OutOfMemoryError: Java heap space`. Trước đó khoảng 1,5 giờ, CronJob freshness báo dữ liệu cũ hai lần dù collector vẫn ghi đủ snapshot. Heap gần đầy làm GC chạy liên tục nên micro-batch chậm lại.
- **System impact:** dashboard bị trễ, rồi stream dừng hẳn. Kubernetes tự khởi động lại pod và stream đọc tiếp từ checkpoint, nên không mất dữ liệu, nhưng lỗi sẽ lặp lại khoảng mỗi ngày. State thực tế chỉ vài chục KB, nên đây không phải chuyện dữ liệu lớn hơn bộ nhớ.

#### Approaches Tried

1. **Đo metadata của file sink (đã thử):**
   - Silver có khoảng 12.000 file, `_spark_metadata` 31 MB. Spark đọc lại log metadata đã gộp ở mỗi batch, nên đây là nghi phạm hợp lý.
   - **Trade-off:** đo rất rẻ, nhưng con số không giải thích được việc heap tăng 500 MB trong 6 giờ.
2. **Phân tích heap bằng `jcmd GC.class_histogram` ngay trong pod (đã thử):**
   - Sau 6 giờ có **1.543 instance `S3AInstrumentation`**, cùng số lượng tương ứng `MetricsSourceAdapter` và `MBeanInfo`.
   - Tốc độ khoảng 4 instance mỗi phút, khớp với số lần ghi checkpoint của ba query.
   - Publisher cũng có 1.239 instance sau 36 giờ.
   - **Trade-off:** cần JDK trong image và hiểu nội bộ của Hadoop, nhưng chỉ ra đúng đối tượng bị rò.
3. **Tăng `--driver-memory` lên 2 GB (cân nhắc):**
   - **Trade-off:** chỉ một dòng cấu hình, nhưng với lỗi rò thì chỉ dời thời điểm OOM ra xa. Container còn giới hạn 3 GiB.

#### Final Solution

- **Nguyên nhân gốc:**
  - Mặc định Spark dùng `FileContextBasedCheckpointFileManager`. Với S3A, mỗi lần gọi `FileContext` tạo một `S3AFileSystem` mới, không qua cache của `FileSystem`.
  - Mỗi instance đăng ký một metrics source.
  - Hadoop 3.3.4 (đi kèm Spark 3.5) không gỡ đăng ký khi instance bị bỏ (HADOOP-18526), nên các đối tượng không bao giờ được giải phóng.
- **Sửa:** thêm `--conf spark.sql.streaming.checkpointFileManagerClass=org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager` cho stream và publisher. Cơ chế này dùng `FileSystem.get`, có cache.
- **Triển khai:** chỉ apply hai Deployment này. `kubectl diff` cho thấy apply cả file sẽ tạm dừng CronJob collector.
- **Kết quả:** sau 7 phút, số `S3AInstrumentation` giữ ở **1** ở cả hai pod, trong khi trước đó tăng khoảng 4/phút. Stream đọc tiếp từ checkpoint với `batch_id` liên tục.

#### Key Takeaways

- OOM sau một ngày chạy thường là rò bộ nhớ chứ không phải thiếu bộ nhớ. Cần theo dõi **xu hướng heap**, không chỉ trạng thái pod.
- `jcmd <pid> GC.class_histogram` là cách rẻ nhất để tìm đối tượng tích tụ. Nên làm bước này trước khi tăng RAM.
- Khi dùng object storage cho checkpoint, phải kiểm tra `CheckpointFileManager` và phiên bản `hadoop-aws`.

### Lesson 2: Nguồn dữ liệu bị chặn và cảnh báo độ tươi

*Nhóm: Data Ingestion, Monitoring & Debugging (alerts).*

#### Problem Description

- **Context and background:** collector trong VM đi ra Internet qua NAT của máy host Windows. OpenSky không có API lấy lại quá khứ.
- **Challenges encountered:** từ 07/12, mọi lần gọi OpenSky đều timeout. Ngày 07/12 chỉ có 1 snapshot, ngày 08/12 có 2. Dashboard đứng yên ở dữ liệu cũ khoảng 47 giờ mà không có cảnh báo nào.
- **System impact:** khoảng thời gian đó mất vĩnh viễn. Lỗi chỉ được phát hiện khi có người mở dashboard.

#### Approaches Tried

1. **Chẩn đoán theo từng tầng (đã thử):**
   - Kiểm tra DNS và TCP từ pod, từ VM, rồi từ máy host. Host cũng không tới được OpenSky, nguyên nhân là host bật Cloudflare WARP và OpenSky từ chối IP của WARP.
   - **Trade-off:** mất thời gian, nhưng tránh được việc sửa nhầm chỗ, như sửa NetworkPolicy hay DNS của cụm.
2. **Loại riêng IP của OpenSky khỏi đường hầm WARP (đã thử, không áp dụng được):**
   - Thay đổi cấu hình split tunnel của WARP cần quyền quản trị cấu hình trên host, nên không áp dụng được.
   - **Trade-off:** nếu làm được thì giữ được WARP cho các việc khác, nhưng phải cấu hình lại trên mỗi máy chạy lab.
3. **Công cụ `transfer_snapshot` (đã xây dựng):**
   - `capture` lấy snapshot trên một máy có mạng. `archive` kiểm tra từng hàng rồi ghi vào outbox của lab, và collector phát snapshot đó vào Kafka ở lần chạy sau.
   - **Trade-off:** dùng được cả khi lab không ra được Internet, nhưng phải làm thủ công và không bù được dữ liệu đã lỡ.
4. **Tắt WARP trên host (đã thử, chọn):**
   - **Trade-off:** khôi phục ngay, nhưng phụ thuộc vào việc người dùng host không bật lại.

#### Final Solution

- **Khôi phục:** tắt WARP. Collector chạy lại ở lần lịch kế tiếp, và `/freshnessz` trả `fresh` với snapshot mới 184 giây.
- **Cảnh báo:** thêm endpoint `/freshnessz` và CronJob `airtraffic-freshness` chạy 5 phút một lần. Job thất bại sẽ hiện đỏ trên Headlamp.
- **Ngưỡng theo độ trễ đo được:**
  - Ngưỡng ban đầu 600 giây gây báo động giả khi batch analytics chiếm CPU của node compute.
  - `kubectl logs --timestamps` cho thấy khoảng cách giữa hai lần công bố là 3,5–7 phút. Cộng 2 phút thu và khoảng 1 phút stream, độ trễ đầu-cuối có thể tới 9–10 phút.
  - Ngưỡng được nâng lên **900 giây** (`--freshness-limit 900`).
- **Không đốt quota:**
  - Collector phát phần tồn đọng trước khi gọi API mới.
  - Gặp HTTP 429 thì chờ theo `X-Rate-Limit-Retry-After-Seconds`.

#### Key Takeaways

- Với nguồn không phát lại được, **độ tươi là chỉ số quan trọng nhất** và phải được kiểm tra tự động.
- Ngưỡng cảnh báo phải dựa trên độ trễ đo được của cả pipeline. Ngưỡng quá chặt tạo báo động giả, và người vận hành sẽ quen bỏ qua cảnh báo.
- Lỗi mạng của VM có thể bắt nguồn từ máy host. Cần kiểm tra theo từng tầng: pod, node, host, Internet.

### Lesson 3: Trùng lặp và exactly-once từ nguồn tới Silver

*Nhóm: Data Ingestion (duplicates, versioning), Stream Processing (exactly-once).*

#### Problem Description

- **Context and background:** collector là CronJob có thể bị dừng bất kỳ lúc nào, vì deadline 110 giây hoặc vì node khởi động lại. Kafka producer có retry. Stream có thể khởi động lại giữa một micro-batch.
- **Challenges encountered:** có ba điểm gây trùng hoặc mất dữ liệu:
  - mất snapshot nếu Kafka lỗi đúng lúc gửi;
  - gửi lặp nếu tiến trình chết sau khi Kafka ACK nhưng trước khi ghi receipt;
  - xử lý lặp nếu stream khởi động lại giữa một micro-batch.

  Ngoài ra, OpenSky đôi khi trả cùng `time` nhưng nội dung khác, tức là cùng phiên bản thời gian mà dữ liệu đã đổi.
- **System impact:** đếm sai số máy bay, và người dùng không nhìn ra sai số này.

#### Approaches Tried

1. **Gửi thẳng từ API vào Kafka (cân nhắc):**
   - **Trade-off:** đơn giản nhất, nhưng mất snapshot khi Kafka lỗi và không có bản gốc để tính lại.
2. **Kafka transaction (cân nhắc):**
   - **Trade-off:** đảm bảo mạnh ở phía producer, nhưng `kafka-python` hỗ trợ hạn chế, và vẫn không có bản lưu gốc.
3. **Outbox + ID tất định + dedup có watermark (đã triển khai):**
   - **Trade-off:** chấp nhận gửi lặp và loại bỏ ở consumer. Thêm một lần ghi MinIO cho mỗi snapshot và một state dedup trong stream.

#### Final Solution

**Collector** lưu trước, gửi sau:
- Lưu snapshot vào MinIO và đọc lại để xác minh sha256.
- Gửi với `acks=all`, `enable_idempotence=True`, `max_in_flight_requests_per_connection=1`.
- Chỉ ghi receipt sau khi mọi message đã được ACK.

```python
def collect_once(client, producer, box, topic, store):
    recovered = publish_pending(store, producer, topic)   # phát tồn đọng trước; Kafka lỗi thì dừng, không gọi API
    snapshot = client.snapshot(box)
    store.save(snapshot, box, time.time())                # outbox: lưu + checksum
    return recovered + publish_pending(store, producer, topic)   # receipt chỉ ghi sau ACK
```

**`observation_id`** là sha256 của vùng, thời điểm snapshot và nội dung hàng nguồn
([opensky_api.py:105-107](../src/airtraffic/ingestion/opensky_api.py#L105-L107)):
- Gửi lại bao nhiêu lần thì vẫn cùng một ID.
- Nội dung đổi dưới cùng một `time` thì ra ID mới, nên phiên bản dữ liệu được giữ lại.
- ID cũng là key Kafka, nên các bản lặp rơi vào cùng một partition.

**Stream:**
- `dropDuplicatesWithinWatermark(['observation_id'])` với watermark 10 phút.
- Checkpoint giữ offset và state.
- File sink ghi `_spark_metadata` theo batch.
- Sink `foreachBatch` bỏ qua `batch_id` đã có `_SUCCESS`.

**Kết quả:** bài kiểm thử trên cụm gửi mọi event 2 lần, rồi khởi động lại và gửi lại event cũ. Số dòng Silver vẫn bằng số ID duy nhất, trên 17.192 observation thật.

#### Key Takeaways

- Exactly-once trong thực tế là **at-least-once cộng với xử lý idempotent**. Cần ID tất định gắn với nội dung, không dùng ID ngẫu nhiên.
- Watermark vừa quyết định độ trễ chấp nhận được, vừa quyết định kích thước state. Trên cụm, state dedup chỉ khoảng 83 dòng (27 KB).
- Phải đọc file sink qua `_spark_metadata`. Đọc thẳng thư mục có thể gặp file của batch chưa commit.

### Lesson 4: Dữ liệu đến trễ, watermark và vai trò của batch layer

*Nhóm: Data Ingestion (late-arriving data), Stream Processing (windowing, state).*

#### Problem Description

- **Context and background:** event time là thời điểm snapshot. Gold đếm máy bay theo cửa sổ 5 phút và chỉ ghi cửa sổ khi watermark đã vượt qua nó.
- **Challenges encountered:**
  - Watermark nhỏ thì cửa sổ chốt sớm nhưng bỏ sót bản ghi đến trễ.
  - Watermark lớn thì giữ nhiều state hơn và dashboard chờ lâu hơn.
  - Snapshot nhập thủ công bằng `transfer_snapshot` có thể trễ hàng giờ.
- **System impact:** nếu chỉ có stream thì số liệu có thể thiếu so với thực tế mà không có cách sửa.

#### Approaches Tried

1. **Tăng watermark (cân nhắc):**
   - Code cho chọn 5, 10 hoặc 30 phút qua `--watermark`.
   - **Trade-off:** 30 phút vẫn không bao được dữ liệu trễ hàng giờ, lại làm state và độ trễ của Gold tăng gấp ba.
2. **Output mode `update` (đã thử trên dữ liệu thật):**
   - Lần chạy đầu cho 5.975 dòng so với 5.966 cửa sổ Gold. Lần chạy sau 5 phút chỉ có 10 dòng, đều của cửa sổ còn mở.
   - **Trade-off:** có số liệu tạm thời sớm, nhưng một cửa sổ bị ghi nhiều lần nên sink phải xử lý ghi đè. Dữ liệu quá watermark vẫn bị loại.
3. **Batch layer tính lại từ snapshot gốc và gộp ở serving (đã triển khai):**
   - **Trade-off:** có thêm một đường xử lý cần giữ nhất quán với stream, nhưng sửa được mọi dữ liệu trễ trong 24 giờ.

#### Final Solution

- **Stream:** giữ watermark 10 phút. Gold phục vụ dashboard dùng `append`, và `updates` là stage tùy chọn.
- **Batch layer `airtraffic-history`:**
  - Chạy 15 phút một lần, đọc snapshot gốc và xác minh checksum.
  - Chuẩn hóa bằng cùng code với stream, dedup theo `observation_id`.
  - Chỉ tính các cửa sổ đã đóng trong 24 giờ, rồi ghi `coverage = [start, end)`.
- **Publisher:** `merge_density` dùng broadcast `coverage` và `left_anti` để bỏ các cửa sổ stream đã được batch phủ, rồi `unionByName` với số liệu batch, kèm cột `density_source`.
- **Kiểm chứng:**
  - Integration test với snapshot ở các thời điểm 250, 310, 420, 610, 720, 905 cho coverage `[300, 900)`. Cửa sổ 300 và 600 lấy từ batch, cửa sổ 900 lấy từ stream.
  - Trên cụm, API trả về cả hai nguồn.

#### Key Takeaways

- Watermark là một **đánh đổi** giữa độ đầy đủ, độ trễ và bộ nhớ. Kiến trúc cần có đường sửa cho dữ liệu trễ hơn watermark.
- Lambda đáng làm khi nguồn không phát lại được. Batch phải đọc từ dữ liệu gốc bất biến, không đọc từ đầu ra của stream.
- Dùng chung code chuẩn hóa và có test so sánh Gold với batch, để hai lớp không lệch nhau.

### Lesson 5: Tổ chức lưu trữ: định dạng, nén, hot/cold và file nhỏ

*Nhóm: Data Storage (storage formats, partitioning, compression, hot/cold data).*

#### Problem Description

- **Context and background:** cùng một dữ liệu đi qua nhiều nơi lưu: snapshot JSON, Kafka, Parquet trên MinIO, MongoDB. History và analytics mỗi 15 phút ghi một thư mục run mới. Stream ghi file Parquet mỗi micro-batch 30 giây.
- **Challenges encountered:**
  - Sau khoảng 10 ngày có **193 run history và 685 run analytics** (khoảng 395 MB), phần lớn không còn dùng.
  - Lớp stream có 7.222 file ở Bronze, 11.973 ở Silver, 7.630 ở Gold.
- **System impact:**
  - Publisher phải liệt kê hàng trăm thư mục mỗi chu kỳ.
  - PV 20 GiB sẽ đầy dần.
  - File nhỏ làm tăng metadata và làm chậm việc đọc.

#### Approaches Tried

1. **Chọn định dạng theo vai trò (đã triển khai):**
   - JSON cho snapshot gốc, vì giữ nguyên byte để kiểm tra checksum.
   - Kafka nén gzip.
   - Parquet (cột, nén snappy mặc định) cho mọi lớp phân tích.
   - MongoDB cho dữ liệu phục vụ.
   - **Trade-off:** JSON tốn chỗ hơn Parquet nhưng là bằng chứng bất biến của nguồn. Parquet đọc nhanh theo cột nhưng không sửa được từng dòng.
2. **Phân tầng hot/cold (đã triển khai):**
   - Hot: MongoDB, mỗi generation chỉ chứa 24 giờ gần nhất.
   - Warm: Kafka giữ 7 ngày.
   - Cold: MinIO giữ snapshot gốc vô thời hạn.
   - **Trade-off:** truy vấn ngoài 24 giờ phải chạy Spark trên MinIO thay vì đọc MongoDB.
3. **Lifecycle rule của MinIO theo tuổi object (cân nhắc):**
   - **Trade-off:** không cần code, nhưng không biết run nào hoàn tất và có thể xóa mất run mới nhất khi job ngừng lâu.
4. **Tự dọn trong job sau khi ghi thành công (đã triển khai):**
   - **Trade-off:** phải viết và test code xóa, nhưng biết chính xác run nào an toàn để xóa.

#### Final Solution

- **`prune_runs`** ([spark_files.py:24](../src/airtraffic/storage/spark_files.py#L24)), được gọi sau mỗi run thành công:
  - Giữ `--keep-runs` (mặc định 4) run có `_SUCCESS` mới nhất.
  - Xóa run dở dang không có ghi mới trong 1 giờ.
  - Chỉ đụng tới tiền tố `history-` hoặc `recent-`.
  - Lỗi khi dọn chỉ được ghi log.
- **Kết quả:** lần chạy đầu xóa 193 + 685 run, dung lượng từ khoảng 395 MB còn **1,5 MB**. `test_history` kiểm tra rằng run mới nhất được giữ, run cũ và run dở dang bị xóa, thư mục khác tiền tố không bị đụng.
- **Kết quả batch:** phân vùng theo `event_date`. Cách đọc có pruning ở Lesson 6.
- **File nhỏ của stream:** chưa xử lý. Hướng tiếp theo là compaction định kỳ, hoặc chuyển sang Delta Lake hay Iceberg (có `OPTIMIZE`).

#### Key Takeaways

- Mỗi lớp lưu trữ nên có định dạng và thời gian giữ riêng: bằng chứng gốc giữ lâu, dữ liệu phục vụ giữ ngắn.
- Mô hình "mỗi run một thư mục + `_SUCCESS`" cho công bố nguyên tử, nhưng luôn cần chính sách giữ lại đi kèm. Thao tác xóa phải bị giới hạn chặt.
- File sink của Structured Streaming không tự gộp file. Với stream chạy lâu, nên tính compaction hoặc table format ngay từ thiết kế.

### Lesson 6: Phân vùng có nhưng partition pruning không có tác dụng

*Nhóm: Performance Optimization (query optimization, execution plans), Data Processing (partition tuning).*

#### Problem Description

- **Context and background:** batch 24 giờ ghi `movement` và 5 dataset khác bằng `partitionBy('event_date')`. Publisher đọc `movement` mỗi chu kỳ để lấy các điểm trong `hours` giờ gần nhất.
- **Challenges encountered:** khi rà lại plan thực thi, `FileScan` của publisher có `PartitionFilters: []`. Bộ lọc chỉ dùng `snapshot_time`, và Spark không suy ra được điều kiện trên cột phân vùng `event_date` từ đó.
- **System impact:** mỗi chu kỳ đều quét mọi phân vùng. Run hiện tại chỉ có 2 ngày nên chưa chậm thấy rõ, nhưng chi phí sẽ tăng tuyến tính nếu khoảng phân tích dài hơn.

#### Approaches Tried

1. **Giữ nguyên, chỉ lọc theo `snapshot_time` (trạng thái ban đầu):**
   - **Trade-off:** code gọn, Parquet vẫn đẩy được bộ lọc xuống row group (`PushedFilters`), nhưng vẫn phải mở mọi file.
2. **Đọc thẳng đường dẫn phân vùng `movement/event_date=...` (cân nhắc):**
   - **Trade-off:** chắc chắn chỉ đọc đúng ngày, nhưng mất cột phân vùng, phải tự liệt kê ngày, và dễ sai ở ranh giới nửa đêm.
3. **Thêm vế lọc tương đương trên cột phân vùng (đã triển khai):**
   - **Trade-off:** thêm một điều kiện thừa về mặt logic, nhưng Spark tự prune và kết quả không đổi.

#### Final Solution

- **Sửa:** hàm `recent_movement` lọc `event_date >= to_date(cutoff)` cùng với `snapshot_time >= cutoff` (code ở mục 3.2 phần 4). Session dùng múi giờ UTC, giống lúc ghi.
- **Kiểm chứng trên cụm:** plan có `PartitionFilters: [isnotnull(event_date), (event_date >= 2026-12-12)]`. Với 3 giờ gần nhất, Spark chỉ đọc 1 trên 2 phân vùng.
- **Chống tái diễn:** `test_serving_lake` tạo dữ liệu 2 ngày, rồi kiểm tra plan phải có `PartitionFilters` theo `event_date` và kết quả đúng 18 dòng.

#### Key Takeaways

- Phân vùng chỉ có ích khi **truy vấn lọc trực tiếp trên cột phân vùng**. Phải kiểm tra bằng plan thực thi, không suy đoán.
- Đưa điều kiện kiểm tra plan vào test, để tối ưu không bị mất khi người khác sửa code.

### Lesson 7: Tối ưu nhiều join bằng bucketing

*Nhóm: Performance Optimization, Data Processing (job optimization).*

#### Problem Description

- **Context and background:** phân tích đồ thị cần join bảng cạnh `(src, dst, transitions)` với số liệu hoạt động của ô **hai lần**, cho đầu `src` và đầu `dst`. Executor chỉ có 768 MB heap.
- **Challenges encountered:** mỗi sort-merge join phải shuffle cả hai phía theo khóa. Hai join trên hai khóa khác nhau tạo nhiều lần trao đổi dữ liệu giữa các executor.
- **System impact:** thời gian chạy và lưu lượng mạng tăng theo dữ liệu, dễ tràn `emptyDir` 2 GiB khi shuffle.

#### Approaches Tried

1. **Broadcast join (cân nhắc):**
   - **Trade-off:** không shuffle khi bảng hoạt động nhỏ, nhưng không mở rộng được khi ô lưới mịn hơn, và tốn bộ nhớ driver.
2. **`repartition` theo khóa trước khi join (cân nhắc):**
   - **Trade-off:** chủ động được số partition, nhưng vẫn shuffle ở mỗi lần chạy.
3. **Bucketing và so sánh trên plan thực thi (đã thử):**
   - **Trade-off:** tốn thêm một lần ghi bảng có bucket, nhưng các lần join sau không phải shuffle phía đã bucket.

#### Final Solution

- **Ghi bảng có bucket:** bảng cạnh `bucketBy(n, 'src').sortBy('src')`, bảng hoạt động `bucketBy(n, 'cell')`, lưu bằng `saveAsTable` để giữ metadata bucket.
- **So sánh công bằng:** ép sort-merge join bằng hint `merge` cho cả bản có và không có bucket.
- **Đo trên plan:** đếm `Exchange hashpartitioning` và `Bucketed: true`, và kiểm tra tổng của hai cách phải bằng nhau.
- **Kết quả trên dữ liệu 29/11–06/12 (12.742 vị trí):** có bucket cần **1 shuffle**, không bucket cần **4**. Shuffle còn lại nằm ở join thứ hai theo `dst`, vì bảng cạnh chỉ bucket theo `src`.

#### Key Takeaways

- Bucketing có lợi khi cùng một khóa join được dùng lặp lại. Chi phí ghi bucket một lần được bù qua nhiều lần đọc.
- Bucket chỉ bỏ được shuffle cho khóa đã bucket. Muốn bỏ thêm shuffle ở join thứ hai thì phải có thêm một bản bucket theo `dst`, tức là đổi dung lượng lấy thời gian.

### Lesson 8: Tranh chấp tài nguyên trên cụm nhỏ và lập kế hoạch mở rộng

*Nhóm: Scaling (horizontal vs vertical, resource planning), Performance Optimization (resource allocation, bottlenecks).*

#### Problem Description

- **Context and background:** node compute có 4 vCPU và khoảng 8 GB RAM, chạy cùng lúc:
  - stream (request 1 CPU, giới hạn 2 CPU / 3 GiB);
  - publisher;
  - API;
  - collector mỗi 2 phút;
  - history mỗi 15 phút;
  - batch analytics mỗi 15 phút (driver và 2 executor).
- **Challenges encountered:**
  - Tổng CPU request lên tới **80%** của node, tổng giới hạn **175%**.
  - Khi analytics và một Job kiểm chứng chạy cùng lúc, pod history bị `FailedScheduling: Insufficient cpu`.
  - Độ trễ công bố tăng tới mức `/freshnessz` vượt 600 giây.
- **System impact:** job bị dời lịch, dashboard trễ, và có báo động giả.

#### Approaches Tried

1. **Mở rộng dọc trong một pod: Spark `local[2]` (đã triển khai cho stream và publisher):**
   - **Trade-off:** đơn giản, không có chi phí điều phối executor, nhưng bị giới hạn bởi một node và một JVM.
2. **Mở rộng ngang bằng Spark on Kubernetes: driver và 2 executor, anti-affinity rải ra 2 worker (đã thử):**
   - So sánh với `local[2]` trên cùng 4.949 observation: 6 bảng khớp từng dòng, hai executor chạy 22 và 45 task.
   - **Trade-off:** dùng được CPU của cả hai worker, nhưng tốn thời gian tạo pod executor và chịu shuffle qua mạng.
3. **Giảm chu kỳ publisher xuống 30 giây (cân nhắc):**
   - **Trade-off:** dữ liệu tươi hơn, nhưng publisher chiếm CPU gần như liên tục, làm tranh chấp nặng hơn.
4. **Đặt ngưỡng theo độ trễ đo được (đã triển khai):** nâng `/freshnessz` lên 900 giây.

#### Final Solution

- **Phân việc theo đặc điểm tải:**
  - Tải liên tục, nhỏ (stream, publisher) chạy `local[2]` với request và limit rõ ràng.
  - Tải theo đợt, nặng hơn (analytics) chạy executor rải trên hai worker.
  - Thành phần có trạng thái ghim vào node `data`.
- **Không chạy chồng:** CronJob dùng `concurrencyPolicy: Forbid` và `activeDeadlineSeconds`, để job chậm không chồng lên lần chạy sau.
- **Ngưỡng cảnh báo:** đặt bằng tổng độ trễ thiết kế cộng biên an toàn: thu 2 phút, stream khoảng 1 phút, publisher 3,5–7 phút.
- **Kế hoạch mở rộng:** thêm worker compute rồi tăng `spark.executor.instances`. Kafka thêm partition và broker. MinIO chuyển sang chế độ phân tán.

#### Key Takeaways

- Trên cụm nhỏ, **CPU request** quyết định pod có được xếp lịch hay không, còn limit chỉ là trần. Cần cộng tổng request của mọi job có thể chạy cùng lúc.
- Chọn ngang hay dọc theo dạng tải: stream nhỏ và liên tục hợp với dọc, batch theo đợt hợp với ngang.
- Kiểm chứng mở rộng ngang bằng cách so kết quả `local` với kết quả nhiều executor trên cùng đầu vào.

### Lesson 9: Tích hợp dịch vụ và xử lý lỗi giữa các thành phần

*Nhóm: System Integration (service discovery, error handling, circuit breaker, load balancing).*

#### Problem Description

- **Context and background:** các thành phần tìm nhau bằng DNS của Kubernetes (`kafka.airtraffic.svc.cluster.local:9092`, `minio...:9000`, `mongo:27017`). MongoDB dùng headless Service trỏ thẳng vào pod `mongo-0`.
- **Challenges encountered:**
  - Khi rollout MongoDB, pod `mongo-0` khởi động lại. Trong lúc đó tên `mongo` không phân giải được, vì headless Service không có endpoint sẵn sàng.
  - Publisher gặp lỗi DNS và **khởi động lại 2 lần**.
  - Collector có thể gặp Kafka lỗi giữa lúc gửi.
- **System impact:** nếu không có biện pháp, lỗi của một dịch vụ sẽ lan sang các dịch vụ khác: API đọc phải dữ liệu ghi dở, collector đốt quota API khi Kafka đang lỗi.

#### Approaches Tried

1. **Để Kubernetes khởi động lại tiến trình lỗi (đã xảy ra thực tế):**
   - **Trade-off:** không cần code, và publisher tự hồi phục khi `mongo-0` sẵn sàng, nhưng có log lỗi và chu kỳ công bố bị lỡ.
2. **Retry có backoff trong code publisher (cân nhắc):**
   - **Trade-off:** ít restart hơn, nhưng làm chậm việc phát hiện lỗi thật và trùng lặp với cơ chế restart của Kubernetes.
3. **Công bố nguyên tử và cầu dao ở collector (đã triển khai):**
   - **Trade-off:** phải ghi đủ một generation trước khi chuyển con trỏ, nên MongoDB tạm thời chứa hai bản dữ liệu.

#### Final Solution

- **Service discovery:** mọi endpoint lấy từ ConfigMap theo tên DNS, không dùng IP của pod. Pod đổi IP khi khởi động lại mà không phải sửa cấu hình.
- **Công bố nguyên tử:**
  - Publisher ghi đủ generation mới, kiểm tra giới hạn 20.000 dòng, rồi mới cập nhật `publications/active`.
  - Lỗi ở bất kỳ bước nào thì API vẫn phục vụ generation cũ, dashboard không thấy dữ liệu dở.
- **Kiểu circuit breaker ở collector:**
  - Phần tồn đọng được phát trước. Nếu Kafka lỗi, lần chạy dừng **trước khi gọi API**, nên không mất thêm quota.
  - Lần lịch kế tiếp sau 2 phút là lần thử lại.
  - Với OpenSky, HTTP 429 thì chờ theo header `X-Rate-Limit-Retry-After-Seconds`.
- **API báo trạng thái rõ ràng:** `/readyz` trả 503 khi chưa đọc được publication, nên Kubernetes không chuyển request tới pod chưa sẵn sàng. Tham số sai trả 400.
- **Cân bằng tải:** Kafka chia theo key `observation_id` vào 3 partition. Service của Kubernetes cân bằng giữa các pod. Executor Spark được rải trên hai worker.
- **Kết quả:** trong lần rollout MongoDB, publisher tự hồi phục sau 2 lần restart, và API không trả dữ liệu dở.

#### Key Takeaways

- Headless Service không có endpoint khi pod chưa sẵn sàng. Client của dịch vụ có trạng thái phải chịu được lỗi phân giải tên.
- Mẫu "ghi đủ rồi chuyển con trỏ" là cách đơn giản để tách lỗi phía ghi khỏi phía đọc.
- Với nguồn trả phí theo quota, phải kiểm tra đầu ra (Kafka) trước khi lấy dữ liệu mới. Đó là một dạng circuit breaker.

### Lesson 10: Kiểm tra chất lượng dữ liệu và chiến lược kiểm thử

*Nhóm: Data Quality & Testing, Data Ingestion (data quality).*

#### Problem Description

- **Context and background:** dữ liệu ADS-B có vị trí null, `time_position` cũ, ICAO24 sai định dạng, và message có thể hỏng. Test cần PySpark, fastavro, MinIO SDK và cả dịch vụ Kafka, MinIO.
- **Challenges encountered:**
  - Trên máy Windows của nhóm, 5 module test lỗi ngay khi import vì thiếu `pyspark`, `fastavro`, `minio`.
  - `test_configuration` chỉ chạy được qua `spark-submit`.
  - Khi viết `test_milestone`: đặt `spark.sql.warehouse.dir` sau khi session đã tạo thì báo lỗi, vì đây là cấu hình tĩnh. Số ô và số cạnh kỳ vọng ban đầu cũng sai.
  - `test_state_stream` cần Kafka và MinIO thật.
- **System impact:** test không chạy được thì không tin được kết quả. Dữ liệu bẩn lọt qua sẽ làm sai mật độ và tốc độ.

#### Approaches Tried

1. **Cài đủ thư viện trên từng máy phát triển (cân nhắc):**
   - **Trade-off:** chạy nhanh tại chỗ, nhưng mỗi máy một môi trường và dễ lệch phiên bản với cụm.
2. **Chạy test trong chính image runtime (đã triển khai, `make test-lab`):**
   - **Trade-off:** chậm hơn vì phải khởi động Spark trong container, nhưng cùng phiên bản Spark, Python và thư viện với cụm.
3. **Chạy integration test cần dịch vụ như một Job trên cụm (đã thử):**
   - **Trade-off:** dùng Kafka và MinIO thật, nhưng phải ghi vào output root riêng để không ảnh hưởng dữ liệu đang chạy.

#### Final Solution

**Chất lượng dữ liệu, kiểm tra ở nhiều tầng:**
- `validate_snapshot` kiểm tra schema và số trường trước khi lưu.
- `parse_envelope` đưa message hỏng vào Bronze với `parsed.error`, không làm dừng stream.
- Chuẩn hóa gắn cờ `invalid_icao24` và `stale_position` (vị trí cũ hơn 15 giây), giá trị ngoài miền thành null.
- Batch loại đoạn có gap hoặc tốc độ vượt 400 m/s khỏi thống kê tốc độ.
- Bảng `quality_wide` và `quality_long` theo dõi tỷ lệ từng loại lỗi theo cửa sổ.

**Kiểm thử:**
- 11 file unit test (34 test OpenSky đạt trong image).
- 10 file integration test với Spark thật. Một số kiểm tra cả plan thực thi, như `PartitionFilters` và số shuffle khi bucket.
- `test_state_stream` chạy trên cụm: đạt với 17.192 observation thật, đủ 6 tình huống trùng, hỏng, restart, trễ.

**Sửa các test sai:** bỏ cấu hình tĩnh khỏi `test_milestone`, và tính lại kỳ vọng thành 8 ô và 6 cạnh từ dữ liệu sinh ra.

#### Key Takeaways

- Kiểm tra chất lượng nên **giữ lại bản ghi lỗi kèm lý do** (quarantine) thay vì bỏ đi, để tra lại và đo được tỷ lệ lỗi.
- Test Spark nên chạy trong cùng image với môi trường thật. Lỗi kiểu "cấu hình tĩnh" chỉ hiện ra khi chạy đúng cách.
- Integration test có dịch vụ thật nên chạy được trên cụm, với output tách riêng.

### Lesson 11: Code trên cụm lệch với repo

*Nhóm: Security & Governance (change management, auditability).*

#### Problem Description

- **Context and background:** trong quá trình phát triển, code mới từng được đưa lên cụm bằng ConfigMap chứa `application.tgz`, mount đè lên code trong image để thử nhanh.
- **Challenges encountered:**
  - API và publisher đang chạy code có `/freshnessz`, lớp history và merge batch/stream, nhưng repo **không có** 13 file mới và có 14 file khác bản trên cụm.
  - ConfigMap là bản duy nhất của phần code đó.
- **System impact:**
  - Không tái tạo được hệ thống từ repo.
  - Một lần apply từ repo sẽ âm thầm xóa tính năng đang chạy.
  - Không truy vết được thay đổi nào đang chạy trên cụm.

#### Approaches Tried

1. **Viết lại tính năng theo hành vi quan sát được (cân nhắc):**
   - **Trade-off:** sạch, nhưng tốn thời gian và dễ sai khác.
2. **Tiếp tục dùng ConfigMap (cân nhắc):**
   - **Trade-off:** nhanh, nhưng ConfigMap giới hạn 1 MiB, không có lịch sử và không qua review.
3. **Lấy lại code từ ConfigMap, đưa vào repo, build image và bỏ ConfigMap (đã triển khai):**
   - **Trade-off:** phải so sánh và test lại toàn bộ phần code mới.

#### Final Solution

- **Đưa code về repo:** giải nén `application.tgz`, so với repo, đưa 13 file mới và 14 file sửa vào `src/airtraffic/`, chuẩn hóa line ending.
- **Thêm test:** viết `test_opensky_history`, `test_history`, `test_milestone` và chạy trong image.
- **Thay ConfigMap bằng image:** rebuild 3 image, nạp vào containerd của hai worker và so khớp digest. Sau đó kiểm tra `/readyz` và `/api/overview`, rồi xóa ConfigMap code.
- **Quy trình từ đó về sau:**
  - Mọi thay đổi đi qua commit và image.
  - Chạy `kubectl diff` trước khi apply.
  - Image cũ gắn tag `:prev` để quay lại khi cần.

#### Key Takeaways

- Repo phải là nguồn sự thật duy nhất. Image build từ commit cụ thể, không vá code trên cụm.
- Thay đổi chỉ tồn tại trên cụm là nợ kỹ thuật nguy hiểm nhất, vì nó mất đi mà không ai biết.

### Lesson 12: Phân quyền và truy cập từ xa an toàn

*Nhóm: Security & Governance (access control, encryption, audit logging).*

#### Problem Description

- **Context and background:** thành viên nhóm cần xem MongoDB bằng Compass, xem dashboard và Headlamp từ máy khác. Mọi Service đều là `ClusterIP`, chỉ truy cập được trong cụm.
- **Challenges encountered:**
  - Cần truy cập từ xa mà không mở dịch vụ dữ liệu ra mạng.
  - Chứng chỉ của API server chỉ có IP `10.77.10.11` và các tên nội bộ, không có IP Tailscale, nên đổi địa chỉ trong kubeconfig sẽ báo lỗi TLS.
  - Kubeconfig hiện có và token Headlamp đều mang quyền `cluster-admin`.
- **System impact:** mở sai cách thì MongoDB hoặc toàn bộ cụm bị lộ ra ngoài.

#### Approaches Tried

1. **NodePort cho MongoDB và dashboard (cân nhắc):**
   - **Trade-off:** tiện, không cần lệnh nào, nhưng mở cổng dữ liệu ra cả mạng của node.
2. **SSH tunnel tới node (cân nhắc):**
   - **Trade-off:** không phải sửa cụm, nhưng phải cấp SSH vào VM, tức là quyền lớn hơn mức cần.
3. **Tailscale tới control-plane, dùng `kubectl port-forward` qua API server (đã triển khai):**
   - Kubeconfig dùng `server: https://<IP Tailscale của control-plane>:6443` và `tls-server-name: kubernetes`, nên vẫn kiểm tra chứng chỉ đầy đủ.
   - **Trade-off:** mỗi người phải giữ một cửa sổ port-forward, nhưng không mở thêm cổng nào và mọi truy cập đi qua xác thực của Kubernetes.

#### Final Solution

**Phân quyền tối thiểu:**
- MongoDB có tài khoản `reader` (chỉ đọc, dùng cho API và Compass) và `publisher` (readWrite).
- Executor Spark dùng ServiceAccount riêng.
- Pod chạy non-root, `readOnlyRootFilesystem`, bỏ mọi capability.

**Bí mật:**
- OAuth của OpenSky, khóa MinIO và mật khẩu MongoDB nằm trong Secret, tạo từ file `.env` mà Git bỏ qua.
- `deploy/k8s/kubeconfig*` cũng được Git bỏ qua.
- Token Headlamp tạo theo yêu cầu, hết hạn sau 8 giờ.

**Truy vết:**
- Mỗi observation mang `source_object` (bucket, key, sha256) của snapshot gốc.
- Receipt ghi lại snapshot nào đã vào topic nào.
- MongoDB giữ lịch sử generation.
- Nhờ vậy, mọi số liệu trên dashboard truy ngược được về snapshot nguồn.

**Đã kiểm chứng:** API server trả lời trên IP Tailscale (`/livez` 200). Kubeconfig với `tls-server-name` đọc được pod mà không lỗi TLS.

**Giới hạn còn lại:**
- MinIO và Kafka trong lab chạy HTTP và PLAINTEXT, chưa mã hóa đường truyền.
- Kubeconfig dùng để truy cập từ xa vẫn là quyền admin. Nên tạo thêm một tài khoản chỉ được `port-forward` trong namespace `airtraffic`.

#### Key Takeaways

- Ưu tiên đưa người dùng vào trong mạng (VPN, port-forward qua API server) thay vì đưa dịch vụ dữ liệu ra ngoài.
- Không tắt kiểm tra TLS để "cho chạy được". Dùng `tls-server-name` khớp với tên có trong chứng chỉ.
- Dữ liệu có checksum và receipt là nền tảng cho audit: biết chính xác số liệu đến từ đâu.

### Lesson 13: Chịu lỗi khi hạ tầng không có nhân bản

*Nhóm: Fault Tolerance (failure recovery, replication, backup), Stream Processing (recovery).*

#### Problem Description

- **Context and background:** Kafka 1 broker (`replication.factor=1`), MinIO 1 instance, MongoDB 1 node, cùng chạy trên một máy vật lý. Máy host khởi động lại ngày 07/12. Stream bị OOM ngày 11/12.
- **Challenges encountered:** không có bản sao nào để chuyển sang khi một thành phần chết. Dữ liệu nằm trên đĩa của một node.
- **System impact:** mất node dữ liệu đồng nghĩa mất Kafka, MinIO và MongoDB. Mỗi lần khởi động lại, pipeline phải tự tiếp tục đúng chỗ.

#### Approaches Tried

1. **Nhân bản: Kafka 3 broker, MinIO phân tán, MongoDB replica set (cân nhắc):**
   - **Trade-off:** chịu được mất node, nhưng cần ít nhất 3 node dữ liệu và gấp 3 lần RAM và đĩa, vượt khả năng của lab.
2. **Phục hồi từ trạng thái bền vững (đã triển khai):**
   - PV local `Retain` gắn với node, checkpoint cho mọi query, receipt cho collector.
   - **Trade-off:** chịu được restart của pod và node, nhưng không chịu được mất đĩa.
3. **Dữ liệu gốc bất biến để dựng lại (đã triển khai):**
   - Snapshot trên MinIO, `--stage rebuild --bronze-source` dựng lại Silver và Gold từ Bronze, history tính lại từ snapshot.
   - **Trade-off:** phục hồi được lỗi logic hoặc checkpoint hỏng, nhưng tốn thời gian tính lại.

#### Final Solution

**Chuỗi phục hồi đã kiểm chứng:**
- *27/11:* reboot VM. Ba PVC vẫn Bound, Kafka tiếp tục tăng offset, Spark đọc tiếp từ checkpoint.
- *07/12:* host khởi động lại. Kafka và MinIO đã khởi động lại tổng cộng 6 lần, 3 VM tự chạy lại.
- *11/12:* stream OOM. Pod khởi động lại và chạy tiếp với `batch_id` liên tục, không mất snapshot.

**Bảo vệ tính đúng khi phục hồi:**
- Kafka source đặt `failOnDataLoss=true`, để không âm thầm bỏ qua offset đã mất.
- `_contract` chặn việc dùng checkpoint cũ với cấu hình mới.
- Deployment dùng `Recreate`, nên không có hai stream cùng ghi một checkpoint.

**Chưa có:** sao lưu sang đĩa khác và diễn tập khôi phục sau thảm họa. Đây là việc ưu tiên khi chuyển khỏi môi trường lab.

#### Key Takeaways

- Khi chưa có nhân bản, **trạng thái bền vững + dữ liệu gốc bất biến + xử lý idempotent** vẫn cho phục hồi đúng sau restart.
- Phải ghi rõ ranh giới chịu lỗi: hệ thống chịu được restart, chưa chịu được mất đĩa. Ranh giới đó quyết định ưu tiên đầu tư tiếp theo: backup, rồi mới tới replication.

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
