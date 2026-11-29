# Air Traffic Analytics

Phân tích mật độ máy bay, chuyển động quan sát được và chất lượng dữ liệu từ
OpenSky state vectors. Kafka và Spark xử lý dữ liệu, MinIO lưu kết quả, MongoDB
phục vụ dashboard.

## Triển khai OpenSky

Trên lab đã có namespace và Secret, chạy từ gốc repo.

```bash
kubectl --kubeconfig deploy/k8s/kubeconfig apply -f deploy/k8s/
```

Xem [hướng dẫn triển khai](deploy/k8s/README.md) để tạo Secret, bật lịch và
mở dashboard.

## Tài liệu

- [Pipeline OpenSky](docs/pipeline.md) gồm sơ đồ, xử lý dữ liệu và API.
- [Vận hành và nghiệm thu](docs/operations.md) gồm cách truy cập, phục hồi và kết quả chạy thật.
- [Raw ADS-B replay](docs/raw-replay.md) gồm lệnh Compose và importer Avro.
