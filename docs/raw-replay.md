# Raw ADS-B replay

Compose ở gốc repo chạy pipeline lịch sử trên một máy. File Avro mẫu chứa khoảng
5 phút dữ liệu ngày 21/04/2015. Pipeline OpenSky đang dùng nguồn riêng. Xem
[pipeline hiện tại](pipeline.md).

```text
Avro → producer → Kafka → archive → HDFS Bronze → batch → HDFS Silver
                                         └→ streaming epochs trên HDFS
```

## Chạy bằng Docker Compose

Chạy từ gốc repo.

```bash
mkdir -p data/raw
curl --fail --location \
  'https://raw.githubusercontent.com/openskynetwork/osky-sample/1b179c1c541b178944010a2eb6fa5189a4f9193d/avro/raw20150421_sample.avro' \
  -o data/raw/raw20150421_sample.avro

docker compose up -d --build
RUN_ID="raw-$(date +%s)"
docker compose run --rm producer --run-id "$RUN_ID" \
  --max-rows 1000 --events-per-second 100
docker compose run --rm inspect --run-id "$RUN_ID" --expect-rows 1000
docker compose run --rm batch --run-id "$RUN_ID" \
  --output "hdfs://namenode:9000/airtraffic/silver/${RUN_ID}-v1"
```

Producer kiểm tra SHA-256 của mẫu. Nếu archive chưa commit đủ dòng khi chạy
`inspect`, đợi rồi chạy lại bước kiểm tra. Mỗi batch cần output path mới.
Dùng `docker compose stop` để dừng mà vẫn giữ volumes Kafka/HDFS.

Mẫu biến môi trường nằm trong [`.env.example`](../.env.example). Địa chỉ phải
truy cập được từ container, ví dụ `kafka:9092`. Giá trị CLI ưu tiên hơn biến
môi trường và default trong package. Nếu đổi Kafka topic, cập nhật cả producer
và consumer để cùng dùng topic đó.

## Importer Avro vào MinIO

Importer là CLI riêng, dùng Python 3.10 trở lên. Nó lưu Avro nguyên bản và
manifest vào MinIO. Producer replay hiện đọc file local.

```bash
pip install .
airtraffic-import-raw --source opensky-sample --discover-only
```

Khi chạy import thật, cấu hình `AIRTRAFFIC_MINIO_ENDPOINT` (`host:port`),
`AIRTRAFFIC_MINIO_BUCKET`, `AIRTRAFFIC_MINIO_ACCESS_KEY` và
`AIRTRAFFIC_MINIO_SECRET_KEY` trong môi trường. Bucket cần tồn tại trước.
CLI mặc định dùng HTTPS, thêm `--insecure` cho MinIO HTTP trong lab.

```bash
airtraffic-import-raw --source opensky-sample --once
```

Các nguồn khác gồm `opensky-raw` và S3 công khai qua `--source s3`,
`--source-endpoint`, `--source-bucket` và `--source-prefix`. Chu kỳ polling
mặc định 300 giây. Tần suất file mới phụ thuộc nguồn.

Importer xác nhận Avro có `rawMessage`, `timeAtServer` và `sensorSerialNumber`.
Event time lấy từ `timeAtServer`. Sau khi tải và kiểm tra file, importer ghi
raw object tại `raw/<dataset>/sha256/<sha256>.avro` rồi công bố
`manifests/<dataset>/<source-id>.json`. Manifest là checkpoint theo phiên bản
nguồn. Nếu lần ghi manifest thất bại, lần sau tái sử dụng raw object đã upload.
