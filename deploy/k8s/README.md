# Triển khai OpenSky trên Kubernetes

Chạy từ gốc repo. Các manifest dùng cụm `airtraffic-lab` ba node.

| File | Nội dung |
| --- | --- |
| `init.yaml` | Namespace và StorageClass |
| `storage.yaml` | Ổ đĩa cho Kafka, MinIO và MongoDB |
| `services.yaml` | Kafka, MinIO, MongoDB và Job tạo topic/bucket |
| `pipeline.yaml` | Collector, streaming, publisher và dashboard |
| `batch.yaml` | Batch định kỳ với hai Spark executor, lớp lịch sử và kiểm tra độ mới |
| `monitoring/headlamp.yaml` | Giao diện Headlamp để theo dõi cụm, apply riêng |

## Cụm đã có Secret

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig"
kubectl apply -f deploy/k8s/
```

Mỗi lần apply, bốn CronJob về trạng thái tạm dừng. Khi Job tạo topic và bucket
đã hoàn tất, bật lịch và mở dashboard ở `http://localhost:18081/`.

```bash
for job in collect-opensky-states airtraffic-recent-analytics airtraffic-history airtraffic-freshness; do
  kubectl -n airtraffic patch cronjob "$job" --type=merge -p '{"spec":{"suspend":false}}'
done
kubectl -n airtraffic port-forward service/airtraffic-api 18081:18080
```

## Lần đầu triển khai trên lab

Trên cụm Kubernetes đã dựng, tạo các thư mục PV trong `storage.yaml` trên
`airtraffic-worker-data-01`. Chạy `make runtime-build` rồi nạp ba image
`:local` vào containerd trên các worker. Đặt kubeconfig cùng các file Secret
trong vùng được Git bỏ qua.

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig"
kubectl label node airtraffic-worker-data-01 airtraffic.io/pool=data --overwrite
kubectl label node airtraffic-worker-compute-01 airtraffic.io/pool=compute --overwrite
kubectl apply -f deploy/k8s/init.yaml
mkdir -p deploy/k8s/local
```

Tạo các file dưới đây trong `deploy/k8s/local/`, mỗi dòng theo dạng `KEY=value`.

| File | Biến |
| --- | --- |
| `minio-root.env` | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` |
| `states-credentials.env` | `AIRTRAFFIC_MINIO_ACCESS_KEY`, `AIRTRAFFIC_MINIO_SECRET_KEY`, `AIRTRAFFIC_OPENSKY_CLIENT_ID`, `AIRTRAFFIC_OPENSKY_CLIENT_SECRET` |
| `mongo-bootstrap.env` | `MONGO_INITDB_ROOT_USERNAME`, `MONGO_INITDB_ROOT_PASSWORD`, `MONGO_PUBLISHER_PASSWORD`, `MONGO_READER_PASSWORD` |
| `serving-credentials.env` | `MONGO_PUBLISHER_URI`, `MONGO_READER_URI` |

Dùng URI Mongo dạng `mongodb://<user>:<password>@mongo.airtraffic.svc.cluster.local:27017/airtraffic`.
User là `publisher` hoặc `reader`. Percent-encode mật khẩu khớp với file
bootstrap. Dùng credentials MinIO root cho lần tạo bucket hoặc cấp quyền tương
ứng cho tài khoản MinIO của pipeline.

```bash
kubectl -n airtraffic create secret generic airtraffic-minio-root --from-env-file=deploy/k8s/local/minio-root.env
kubectl -n airtraffic create secret generic airtraffic-states-credentials --from-env-file=deploy/k8s/local/states-credentials.env
kubectl -n airtraffic create secret generic airtraffic-mongo-bootstrap --from-env-file=deploy/k8s/local/mongo-bootstrap.env
kubectl -n airtraffic create secret generic airtraffic-serving-credentials --from-env-file=deploy/k8s/local/serving-credentials.env
```

Sau khi tạo Secret, chạy các lệnh ở mục trên.

## Theo dõi cụm bằng Headlamp

`kubectl apply -f deploy/k8s/` không đọc thư mục con, nên Headlamp được apply riêng.
Token đăng nhập có quyền `cluster-admin` và hết hạn sau 8 giờ, không chia sẻ token.

```bash
kubectl apply -f deploy/k8s/monitoring/headlamp.yaml
kubectl -n headlamp create token headlamp-login-admin --duration=8h
kubectl -n headlamp port-forward service/headlamp 4466:80
```

Mở `http://localhost:4466/`, dán token và chọn namespace `airtraffic` để xem pod,
CronJob, Job, log và sự kiện. CronJob `airtraffic-freshness` bổ sung kiểm tra độ
mới của dữ liệu: Job thất bại khi snapshot mới nhất cũ hơn 15 phút.
