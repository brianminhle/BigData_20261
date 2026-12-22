# Air Traffic Analytics

Phân tích mật độ máy bay, chuyển động quan sát được và chất lượng dữ liệu từ
OpenSky state vectors. Kafka và Spark xử lý dữ liệu, MinIO lưu kết quả, MongoDB
phục vụ dashboard.

## Triển khai OpenSky

Để kiểm tra lab đang chạy, dùng lệnh sau từ gốc repo.

```bash
kubectl --kubeconfig deploy/k8s/kubeconfig.yaml -n airtraffic get pods,cronjobs
```

Khi triển khai lại trên lab đã có namespace và Secret, lệnh dưới đây sẽ
tạm dừng cả bốn CronJob. Bật lại lịch thu thập và kiểm tra độ mới theo hướng dẫn
triển khai sau khi kiểm tra các Job khởi tạo. Hai job Spark batch do Airflow chạy.

```bash
kubectl --kubeconfig deploy/k8s/kubeconfig.yaml apply -k deploy/k8s/
```

Xem [hướng dẫn triển khai](deploy/k8s/README.md) để tạo Secret, bật lịch và
mở dashboard.

## Tài liệu

- [Pipeline OpenSky](docs/pipeline.md) gồm sơ đồ, xử lý dữ liệu và API.
- [Tầng marts với dbt](dbt/README.md) dựng bảng tổng hợp và kiểm thử chất lượng từ kết quả Spark trên MinIO, chỉ đọc dữ liệu gốc.
- [Airflow](deploy/k8s/README.md#airflow-và-dbt) điều phối tầng batch: chạy Spark, dbt build và test, công bố marts, phân tích đồ thị và dự báo theo ngày, đồng thời theo dõi độ mới dữ liệu.
- [Vận hành và nghiệm thu](docs/operations.md) gồm cách truy cập, phục hồi và kết quả chạy thật.

## Kiểm thử

Chạy `make test` để build image, chạy unit test và năm bài kiểm thử Spark local.
Khi đã có image mới nhất, dùng `make test-lab` để chạy lại hoặc `make test-unit`
để chỉ chạy unit test. Các bài cần Kafka, MinIO hoặc MongoDB thật chạy riêng.

Để mở dashboard ngoài cụm, đặt `AIRTRAFFIC_MONGO_URI` cho tài khoản đọc MongoDB
và chạy `make dashboard-serve` trong môi trường Python đã cài package.
