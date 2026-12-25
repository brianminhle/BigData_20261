# Triển khai OpenSky trên Kubernetes

Chạy từ gốc repo. Các manifest dùng cụm `airtraffic-lab` bốn node:
một control-plane và ba worker `data-01`, `data-02`, `compute-01`.

Manifest được nhóm theo thành phần. Kafka và MinIO có `services.yaml` cho cả
Service thường và headless, `storage.yaml` cho các PV của từng cụm.
Khi thêm file, cập nhật `kustomization.yaml` tương ứng.

| Thư mục | Nội dung |
| --- | --- |
| `cluster/` | Namespace và StorageClass |
| `kafka/` | StatefulSet, hai Service, ba PV và Job tạo topic |
| `minio/` | StatefulSet, hai Service, sáu PV và Job tạo bucket |
| `mongodb/` | StatefulSet, Service, PV và ConfigMap khởi tạo |
| `pipeline/` | Cấu hình chung, collector, streaming, publisher, API và kiểm tra độ mới |
| `spark-batch/` | Tài khoản, phân quyền, cấu hình Spark và hai CronJob phân tích, lịch sử làm khuôn cho Airflow |
| `headlamp/` | Giao diện theo dõi cụm, triển khai riêng |
| `airflow/` | Airflow, Postgres metadata và tài khoản MinIO cho dbt, triển khai riêng |

Dùng `kubectl kustomize deploy/k8s/` để xem manifest trước khi triển khai.
Sau khi chọn kubeconfig, dùng `kubectl apply -f deploy/k8s/kafka/services.yaml`
để cập nhật cả hai Service của Kafka.

Khi nâng cấp từ cấu trúc cũ, chạy `make runtime-build` và nạp lại các image
`:local` trên worker trước khi apply. Các manifest Spark dùng đường dẫn mới
trong `jobs/`. Image `states` giữ tên module cũ cho Job khởi tạo đã tồn tại.

### Đóng gói và cập nhật riêng collector

CronJob dùng `airtraffic-states:world-v1`. Job khởi tạo bucket vẫn dùng
`airtraffic-states:local`. Cả hai tag được tạo từ cùng Dockerfile khi chạy
`make runtime-build`. Chỉ cần build collector khi sửa mã thu thập.

```bash
make collector-test
mkdir -p artifacts/images
docker save airtraffic-states:world-v1 | gzip > artifacts/images/airtraffic-states-world-v1.tar.gz
(cd artifacts/images && sha256sum airtraffic-states-world-v1.tar.gz > airtraffic-states-world-v1.tar.gz.sha256)
```

Chuyển file nén và file SHA-256 đến worker có nhãn `airtraffic.io/pool=compute`.
Trong thư mục chứa hai file trên worker, xác minh rồi nạp image vào containerd.

```bash
sha256sum -c airtraffic-states-world-v1.tar.gz.sha256 &&
  gzip -dc airtraffic-states-world-v1.tar.gz | sudo ctr -n k8s.io images import -
sudo ctr -n k8s.io images ls | grep airtraffic-states
```

Khi phát hành mã mới, đổi tag trong Makefile và `pipeline/collector.yaml` vì
`IfNotPresent` có thể dùng lại image cũ. Sau khi nạp đúng tag, cập nhật riêng
CronJob từ máy quản trị để giữ nguyên lịch và trạng thái bật/tắt.

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig.yaml"
kubectl -n airtraffic set image cronjob/collect-opensky-states collector=airtraffic-states:world-v1
kubectl -n airtraffic get jobs --sort-by=.metadata.creationTimestamp | tail
```

Đối chiếu image của pod tạo sau khi cập nhật và kiểm tra log
`Outbox checked`, `OpenSky snapshot received`, `Snapshot processing finished`.
Nếu có snapshot mới, `Published snapshot` ghi số bản ghi Kafka đã xác nhận.
Giữ image trước trên worker để có thể quay lại tag cũ.

## Cụm đã có Secret

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig.yaml"
kubectl apply -k deploy/k8s/
```

Mỗi lần apply, bốn CronJob về trạng thái tạm dừng. Khi Job tạo topic và bucket
đã hoàn tất, bật lịch thu thập và kiểm tra độ mới. Hai CronJob Spark giữ trạng thái tạm
dừng vì [Airflow](#airflow-và-dbt) tạo Job từ khuôn của chúng. Nếu không cài Airflow, bật cả
`airtraffic-recent-analytics` và `airtraffic-history`. Sau đó mở dashboard ở `http://localhost:18081/`.

```bash
for job in collect-opensky-states airtraffic-freshness; do
  kubectl -n airtraffic patch cronjob "$job" --type=merge -p '{"spec":{"suspend":false}}'
done
kubectl -n airtraffic port-forward service/airtraffic-api 18081:18080
```

## Lần đầu triển khai trên lab

Tạo các thư mục theo `spec.local.path` trong các file `storage.yaml` của
`kafka/`, `minio/` và `mongodb/`, mỗi thư mục trên node ghi ở `nodeAffinity` của PV đó.
Thư mục của Kafka thuộc UID/GID 1000, của MinIO thuộc 1001. Chạy `make runtime-build` rồi nạp các image
`:local` vào containerd trên các worker và tag collector trên worker compute. Đặt kubeconfig cùng các file Secret
trong vùng được Git bỏ qua.

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig.yaml"
kubectl label node airtraffic-worker-data-01 airtraffic.io/pool=data --overwrite
kubectl label node airtraffic-worker-data-02 airtraffic.io/pool=data --overwrite
kubectl label node airtraffic-worker-compute-01 airtraffic.io/pool=compute --overwrite
kubectl apply -f deploy/k8s/cluster/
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

Danh sách triển khai chính không bao gồm Headlamp. Chỉ triển khai riêng khi cần.
Token đăng nhập có quyền `cluster-admin` và hết hạn sau 8 giờ, không chia sẻ token.

```bash
kubectl apply -k deploy/k8s/headlamp/
kubectl -n headlamp create token headlamp-login-admin --duration=8h
kubectl -n headlamp port-forward service/headlamp 4466:80
```

Mở `http://localhost:4466/`, dán token và chọn namespace `airtraffic` để xem pod,
CronJob, Job, log và sự kiện. CronJob `airtraffic-freshness` bổ sung kiểm tra độ
mới của dữ liệu: Job thất bại khi snapshot mới nhất cũ hơn 15 phút.

## Xem Kafka bằng Kafka UI

`deploy/k8s/kafka-ui/` triển khai riêng, không nằm trong danh sách chính. Giao diện
không cần đăng nhập và ở chế độ chỉ đọc. Pod chạy trên worker compute với độ ưu tiên
thấp hơn pipeline, nên bị dừng trước khi node thiếu tài nguyên.

```bash
kubectl apply -k deploy/k8s/kafka-ui/
kubectl -n kafka-ui port-forward service/kafka-ui 18082:8080
```

Mở `http://localhost:18082/` để xem broker, topic, partition và message. Gỡ bỏ bằng
`kubectl delete -k deploy/k8s/kafka-ui/`.

## Prometheus và Grafana

`deploy/k8s/monitoring/` triển khai riêng, không nằm trong danh sách chính:
metrics-server (cho `kubectl top`), node-exporter trên cả bốn node, kube-state-metrics,
Prometheus và Grafana. Trừ node-exporter, mọi pod chạy trên `data-01`. Prometheus
giữ 48 giờ (tối đa 3 GB) trong `/srv/airtraffic/prometheus` của `data-01`.
Cả bộ dùng khoảng 250 MiB RAM.

```bash
kubectl create namespace monitoring
kubectl -n monitoring create secret generic grafana-admin --from-literal=password='<mật khẩu>'
kubectl apply -k deploy/k8s/monitoring/
kubectl -n monitoring port-forward service/grafana 3000:3000        # tài khoản admin
kubectl -n monitoring port-forward service/prometheus 9090:9090     # tùy chọn
```

Dashboard `Airtraffic cluster` có đĩa, RAM và CPU theo node, RAM và CPU theo pod,
thời gian từ lần chạy thành công gần nhất của từng CronJob, số lần restart và
cảnh báo đang bật. Các rule trong `alerts.yaml`: đĩa gốc trên 80%, RAM node trên 90%,
target không scrape được, pod restart hơn 2 lần trong 30 phút, pod kẹt Pending,
CronJob quá khoảng ba chu kỳ không thành công, đĩa gốc sẽ quá 85% trong 3 ngày, Job Spark batch
thất bại, marts công bố quá 80 phút trước và Job freshness thất bại.
Chưa có Alertmanager nên cảnh báo chỉ hiện trên Prometheus và Grafana.

## Airflow và dbt

Airflow điều phối tầng batch: chạy hai job Spark, dựng và kiểm thử marts bằng
[dbt](../../dbt/README.md), công bố kết quả, phân tích đồ thị và dự báo theo ngày, đồng thời theo dõi sức khỏe pipeline. Triển khai
riêng, sau `kubectl apply -k deploy/k8s/`. Thu thập, streaming, publisher và API không phụ
thuộc Airflow:

| Ranh giới | Cách bảo đảm |
| --- | --- |
| Dữ liệu gốc | Tài khoản MinIO `airtraffic-dbt` chỉ đọc `analytics/`, `history/` và `milestone/`, chỉ ghi bucket `airtraffic-marts` |
| Job Spark | Airflow tạo Job từ khuôn CronJob, không sửa hay xóa. Job kẹt bị `activeDeadlineSeconds` (2.400 giây) dừng |
| Kubernetes | Role `airflow-pipeline-runner` trong `airtraffic`: đọc CronJob, Job, Pod, log và tạo Job. Quyền tạo Job cho phép chạy Pod bất kỳ trong namespace, nên chỉ quản trị viên được sửa DAG |
| Tài nguyên | Namespace `airflow`, đặt trên `data-02`, có giới hạn CPU và RAM |

| Tài nguyên | Nội dung |
| --- | --- |
| `minio-dbt.yaml` | ConfigMap policy và Job `airtraffic-dbt-minio-setup` (namespace `airtraffic`) tạo bucket, policy, user. Chạy lại không đổi kết quả |
| `rbac.yaml` | ServiceAccount `airflow` và Role đọc, tạo Job trong `airtraffic` |
| `postgres.yaml` | Postgres 17 cho metadata, PV local 5 GiB tại `/srv/airtraffic/airflow-postgres` trên `data-02` |
| `airflow.yaml` | Một Pod gồm `api-server`, `scheduler` (LocalExecutor) và `dag-processor` |
| `marts-freshness.yaml` | CronJob mỗi 10 phút, thất bại khi marts công bố quá 80 phút trước để Prometheus báo `MartsStale` |

Image `airtraffic-airflow:world-v2` dựa trên `apache/airflow:3.4.1`, cài dbt trong venv
`/opt/dbt` và chứa sẵn `dbt/` cùng `airflow/dags/`. dbt chạy trong container `scheduler` (giới hạn
1536 MiB), nên `dbt/profiles.yml` đặt `memory_limit` 400 MB cho DuckDB. Phần vượt được ghi tạm ra đĩa.
Đổi mức này bằng biến `DBT_DUCKDB_MEMORY_LIMIT`.

| DAG | Lịch | Việc làm |
| --- | --- | --- |
| `airtraffic_batch` | Phút 5 mỗi giờ | Chạy Spark recent rồi Spark history, chọn run mới nhất có `_SUCCESS`, `dbt build` ghi `airtraffic-marts/runs/<stamp>/`, chỉ chép sang `latest/` khi mọi test đạt |
| `airtraffic_daily` | 01:20 giờ Việt Nam | Phân tích đồ thị chuyển ô, PageRank và dự báo cho ngày hôm trước, kiểm tra báo cáo rồi ghi `airtraffic-marts/daily/`. Chạy lại được cho từng ngày |
| `airtraffic_pipeline_health` | Mỗi 5 phút | Kiểm tra lần thành công gần nhất của bốn CronJob, `/freshnessz` của API, tuổi của marts và của phân tích theo ngày |

Pool `spark_batch` (một chỗ, tạo khi Pod khởi động) giữ cho mỗi lúc chỉ có một ứng dụng Spark batch.

### Triển khai lần đầu

Trên máy quản trị, tạo các file sau trong `deploy/k8s/local/`:

| File | Nội dung |
| --- | --- |
| `dbt-credentials.env` | `DBT_S3_ACCESS_KEY_ID=airtraffic-dbt`, `DBT_S3_SECRET_ACCESS_KEY` |
| `airflow-secrets.env` | `POSTGRES_PASSWORD`, `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`, `AIRFLOW__API_AUTH__JWT_SECRET`, `AIRFLOW__API__SECRET_KEY`, `AIRFLOW__CORE__FERNET_KEY` |
| `airflow-passwords.json` | `{"admin": "<mật khẩu>"}` cho tài khoản UI |

URI Postgres có dạng
`postgresql+psycopg2://airflow:<mật khẩu percent-encode>@airflow-postgres.airflow.svc.cluster.local:5432/airflow`.

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig"
# Thư mục PV trên data-02, thuộc UID/GID 70 của image postgres:alpine.
ssh airtraffic@10.77.10.23 'sudo install -d -m 700 -o 70 -g 70 /srv/airtraffic/airflow-postgres'

# Build và nạp image vào containerd trên data-02.
make airflow-test
docker save airtraffic-airflow:world-v2 | gzip -1 | ssh airtraffic@10.77.10.23 'gzip -dc | sudo ctr -n k8s.io images import -'

kubectl -n airtraffic create secret generic airtraffic-dbt-credentials --from-env-file=deploy/k8s/local/dbt-credentials.env
kubectl apply -f deploy/k8s/airflow/namespace.yaml
kubectl -n airflow create secret generic airtraffic-dbt-credentials --from-env-file=deploy/k8s/local/dbt-credentials.env
kubectl -n airflow create secret generic airflow-secrets --from-env-file=deploy/k8s/local/airflow-secrets.env
kubectl -n airflow create secret generic airflow-auth --from-file=passwords.json=deploy/k8s/local/airflow-passwords.json
kubectl apply -k deploy/k8s/airflow/
kubectl -n airflow rollout status deployment/airflow
kubectl -n airflow port-forward service/airflow-api-server 18090:8080
```

Mở `http://localhost:18090/` và đăng nhập `admin`. Ba DAG được bật ngay khi nạp
(`DAGS_ARE_PAUSED_AT_CREATION=False`).

Khi sửa DAG hoặc model dbt, build lại image, nạp lại vào `data-02` rồi chạy
`kubectl -n airflow rollout restart deployment/airflow`. Log task nằm trong `emptyDir`
của Pod, nên mất khi Pod được tạo lại. `run_results.json` của từng lần build vẫn còn
trên MinIO.

### Gỡ bỏ

```bash
kubectl delete -k deploy/k8s/airflow/          # Namespace airflow, Role, PV và Job thiết lập
kubectl -n airtraffic delete secret airtraffic-dbt-credentials
```

PV dùng `Retain`, nên dữ liệu Postgres vẫn nằm trên `data-02` cho đến khi xóa thư mục.
User, policy và bucket `airtraffic-marts` trên MinIO còn lại. Xóa bằng
`mc admin user remove`, `mc admin policy remove` và `mc rb --force` với tài khoản root.
Pipeline không phụ thuộc vào bất kỳ thành phần nào trong số này.
