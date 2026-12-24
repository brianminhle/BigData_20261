# Vận hành và nghiệm thu

Các lệnh dưới đây dùng kubeconfig của lab hiện tại. Xem
[hướng dẫn triển khai](../deploy/k8s/README.md) để tạo Secret, apply manifest và bật lịch.

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig.yaml"
kubectl -n airtraffic get pods,pvc,cronjob
kubectl -n airtraffic port-forward service/airtraffic-api 18081:18080
```

Dashboard mở tại `http://localhost:18081/`. Khi cần kiểm tra Spark stream, dùng
`kubectl -n airtraffic logs deployment/airtraffic-stream --tail=100`.
`/readyz` trả HTTP 200 khi API đọc được publication đã hoàn tất.

CronJob `airtraffic-freshness` gọi `/freshnessz` mỗi 5 phút. Job thất bại khi
snapshot trên dashboard cũ hơn 15 phút. Kiểm tra thời gian chạy và log
collector, sau đó đối chiếu với log Spark và publisher. Nếu Job đã bị dừng
vì `DeadlineExceeded`, pod có thể đã bị xóa nhưng sự kiện vẫn còn.

```bash
kubectl -n airtraffic get jobs --sort-by=.metadata.creationTimestamp | tail
kubectl -n airtraffic get events --field-selector type=Warning --sort-by=.lastTimestamp | tail
collector=$(kubectl -n airtraffic get jobs --sort-by=.metadata.creationTimestamp -o name | grep '/collect-opensky-states-' | tail -1)
if [ -n "$collector" ]; then kubectl -n airtraffic logs "$collector" --tail=30; fi
kubectl -n airtraffic logs deployment/airtraffic-publisher --tail=5
kubectl get --raw /api/v1/namespaces/airtraffic/services/airtraffic-api:http/proxy/freshnessz
```

Trong log collector, `Outbox checked` đo thời gian đối chiếu MinIO và gửi
lại snapshot còn tồn. `OpenSky snapshot received` đo thời gian gọi nguồn.
`Published snapshot` ghi số bản ghi Kafka đã xác nhận. Đối chiếu thời điểm
lỗi với log từng pod MinIO nếu có cảnh báo thiếu quorum. Nếu OpenSky trả
về danh sách rỗng, collector lưu snapshot với `acknowledged=0`. Dashboard
vẫn hiển thị mốc quan sát gần nhất có dữ liệu.

### Khi lab không gọi được OpenSky

OpenSky từ chối kết nối từ IP của Cloudflare WARP. Lab Hyper-V đi ra Internet
qua máy host, nên khi host bật WARP thì cả collector cũng không tới được OpenSky.
Tắt WARP hoặc loại `opensky-network.org` (`194.209.200.34`) khỏi đường hầm WARP.

Nếu mạng của lab vẫn không tới được OpenSky, lấy snapshot từ một máy có mạng rồi
đưa vào outbox của lab. `capture` cần OAuth của OpenSky. `archive` kiểm tra
từng hàng trước khi ghi và đọc lại snapshot đã lưu để xác minh checksum.

```bash
# Trên máy gọi được OpenSky, credentials dạng {"clientId": "...", "clientSecret": "..."}
PYTHONPATH=src python3 -m scripts.transfer_snapshot capture \
  --credentials-file ~/opensky.json > snapshot.json

# Trên máy quản trị lab
kubectl -n airtraffic port-forward service/minio 19000:9000 &
AIRTRAFFIC_MINIO_ENDPOINT=localhost:19000 \
AIRTRAFFIC_MINIO_ACCESS_KEY=<key> AIRTRAFFIC_MINIO_SECRET_KEY=<secret> \
PYTHONPATH=src python3 -m scripts.transfer_snapshot archive --insecure < snapshot.json
```

Lần chạy kế tiếp của `collect-opensky-states` phát snapshot chưa có receipt vào
Kafka trước khi gọi API. Lớp lịch sử đọc thẳng snapshot từ MinIO.

### Airflow và dbt

```bash
kubectl -n airflow get pods
kubectl -n airflow port-forward service/airflow-api-server 18090:8080   # UI, tài khoản admin
kubectl -n airflow logs deployment/airflow -c scheduler --tail=50
```

DAG `airtraffic_batch` chạy hai job Spark rồi đến dbt. Khi DAG thất bại, `latest/` của `airtraffic-marts` vẫn là bản trước.
Mở `runs/<stamp>/run_results.json` để xem model hoặc test lỗi. Nếu `resolve_runs` báo
run quá cũ, xem log của `spark_recent` và `spark_history` trước. Job Spark tương ứng có
nhãn `airtraffic.io/started-by=airflow` trong namespace `airtraffic`. Task đỏ trong `airtraffic_pipeline_health` cho
biết phần nào trễ: CronJob, độ mới của API hay marts.

Nếu pod Airflow khởi động lại khi task đang chạy, scheduler đánh dấu task lỗi và
lần chạy theo lịch kế tiếp làm lại từ đầu. Mart ghi vào thư mục mới theo `stamp`,
nên không có file dở dang trong `latest/`. Nếu Job Spark vẫn đang chạy, lần thử lại nhận
tiếp Job đó.

Khi Airflow ngừng lâu, chạy Spark bằng lịch CronJob như trước (dashboard vẫn cập nhật,
marts dừng ở bản cuối). Tắt lịch lại trước khi bật DAG:

```bash
kubectl -n airflow exec deployment/airflow -c scheduler -- airflow dags pause airtraffic_batch
for job in airtraffic-recent-analytics airtraffic-history; do
  kubectl -n airtraffic patch cronjob "$job" --type=merge -p '{"spec":{"suspend":false}}'
done
```

Chạy phân tích cho một ngày, hoặc chạy bù nhiều ngày (lượt của ngày D phân tích ngày D-1):

```bash
kubectl -n airflow exec deployment/airflow -c scheduler -- airflow dags trigger airtraffic_daily --conf '{"day": "2026-12-21"}'
kubectl -n airflow exec deployment/airflow -c scheduler -- airflow backfill create --dag-id airtraffic_daily --from-date 2026-12-21 --to-date 2026-12-22
```

Job của DAG này có nhãn `airtraffic.io/day` và tự bị xóa sau 3 ngày. Kết quả trên MinIO được giữ lại.

### Dọn run cũ

`airtraffic-recent-analytics` và `airtraffic-history` giữ 4 run hoàn tất mới
nhất (`--keep-runs`). Run thiếu `_SUCCESS` bị xóa sau 1 giờ không có ghi mới.
Chỉ các thư mục có tiền tố `recent-` hoặc `history-` bị xóa.

## Lưu trữ và phục hồi

| PVC | Node | Đường dẫn | Dung lượng khai báo |
| --- | --- | --- | ---: |
| `data-kafka-N` | 0: `data-01`, 1: `data-02`, 2: `compute-01` | `/srv/airtraffic/kafka-N` | 3 × 10 GiB |
| `disk0-minio-N`, `disk1-minio-N` | như trên | `/srv/airtraffic/minio-N-disk{0,1}` | 6 × 10 GiB |
| `database-mongo-0` | `data-01` | `/srv/airtraffic/mongo` | 10 GiB |
| `data-airflow-postgres-0` (namespace `airflow`) | `data-02` | `/srv/airtraffic/airflow-postgres` | 5 GiB |

PV local có `Retain` và gắn với hostname. Pod có thể khởi động lại trên node chứa
đĩa. Kafka (RF 3, `min.insync.replicas` 2) và MinIO (EC:3) tiếp tục đọc ghi khi
mất một node. MongoDB chỉ có một bản, nên mất `data-01` thì dashboard ngừng. Giữ receipts, dữ liệu Kafka và checkpoint
để pipeline tiếp tục từ trạng thái cũ. Lệnh `--replay-pending` của collector chỉ
phát lại snapshot chưa có receipt.

Với cụm một node đã nghiệm thu, dùng kubeconfig riêng. Nếu triển khai lại trên
cụm đó, đặt hostname PV theo node hiện có, bỏ `nodeSelector` theo pool và bỏ
`affinity` trong mẫu executor để hai executor dùng chung node. Cụm một node từng
dùng `deploy/k8s/local/admin-tailscale.conf` với context `airtraffic-tailscale`
để quản trị qua Tailscale. Địa chỉ mạng nội bộ của VM vẫn cần ổn định để kubeadm
và etcd hoạt động. VM ngủ có thể bỏ qua lịch batch theo thời hạn khởi chạy 120 giây.

## Kết quả nghiệm thu

| Ngày | Phạm vi | Kết quả |
| --- | --- | --- |
| 23/11/2026 | Thu thập và streaming local trong 1 giờ | 33 snapshot, 407 observation duy nhất trong Silver, 85 dòng Gold đã chốt. Gold khớp phép đếm batch. |
| 23/11/2026 | MongoDB và dashboard local | Tiếp tục phục vụ generation cũ khi ghi gián đoạn. API chỉ đọc, tự nhận publication mới và hiển thị kết quả trên desktop/mobile. |
| 27/11/2026 | Kubernetes trên một VM | Ba PVC ứng dụng vẫn Bound sau khi reboot. Kafka tiếp tục tăng offset và Spark đọc tiếp từ checkpoint. |
| 27/11/2026 | Spark batch trên một VM | So sánh `local[2]` với hai executor pod trên cùng 4.949 observation. Cả sáu bảng khớp. Job từ CronJob chạy tiếp trên 4.956 observation và API trả run mới. |
| 29/11/2026 | Demo qua Tailscale trên cụm một VM | Job lịch chạy với hai executor. Snapshot và analytics run trên API đều cập nhật. Dashboard 24 giờ có 5.522 observation và 1.111 dòng Gold. |
| 10/12/2026 | Cụm `airtraffic-lab` ba node, triển khai từ repo | Ba PVC Bound, Spark batch có executor trên cả hai worker. Lớp lịch sử ghi run hoàn tất và API trả cửa sổ từ cả `batch` và `stream`. `/freshnessz` báo `stale` vì collector không kết nối được OpenSky từ 08/12. |
| 10/12/2026 | Dọn run cũ trên cụm ba node | Lần chạy đầu xóa 193 run lịch sử và 685 run analytics, mỗi loại giữ 4 run. Dung lượng hai thư mục giảm từ khoảng 395 MB xuống 1,5 MB. |
| 10/12/2026 | Phân tích bổ sung trên dữ liệu 29/11–06/12 | Job hoàn tất trong 4 phút 48 giây trên 12.742 vị trí, 18 ô và 31 cạnh chuyển ô. Join có bucket dùng 1 shuffle thay vì 4. Dự báo mật độ có RMSE 1,48, thấp hơn baseline giữ nguyên 1,57, trên 421 dòng kiểm tra. |
| 12/12/2026 | Stream chạy liên tục nhiều ngày | Stream hết heap (`OutOfMemoryError`) sau khoảng 29 giờ: mỗi lần ghi checkpoint qua `FileContext` tạo một S3AFileSystem mới mà Hadoop 3.3.4 không gỡ metrics (1.543 instance sau 6 giờ). Đổi `spark.sql.streaming.checkpointFileManagerClass` sang `FileSystemBasedCheckpointFileManager` cho stream và publisher; sau 7 phút số instance giữ ở 1. Kubernetes tự khởi động lại pod và stream tiếp tục từ checkpoint, không mất snapshot nào. |
| 12/12/2026 | Partition pruning, output mode `update`, ngưỡng độ mới | Publisher đọc `movement` với `PartitionFilters` theo `event_date` (1/2 phân vùng khi lấy 3 giờ). Stage `updates` trên Silver thật: 5.975 dòng ở lần đầu so với 5.966 cửa sổ Gold đã chốt, lần sau 5 phút chỉ 10 dòng của cửa sổ còn mở. Chu kỳ publisher đo được 3,5–7 phút, nên ngưỡng `/freshnessz` được nâng từ 600 lên 900 giây. |
| 12/12/2026 | Kafka 3 broker, MinIO phân tán trên ba worker | Chép 23.945 message Kafka (offset và sha256 khớp) và 35.833 object MinIO (key, kích thước, etag khớp). Stream tiếp tục từ checkpoint cũ. Xóa `kafka-1` và `minio-1` khi chặn lập lịch lên `data-02`: collector và stream vẫn ghi, MinIO còn 4/6 ổ. Khi node trở lại, stream khởi động lại 2 lần rồi tự chạy tiếp, không mất dữ liệu. Readiness của MinIO được đổi sang `/minio/health/cluster`. |
| 12/12/2026 | Tắt hẳn VM `data-01` trong 4 phút, giảm RAM từ 6 xuống 4 GB | Offset Kafka tăng từ 24.328 lên 24.333, ISR còn 2, MinIO còn 4/6 ổ, stream không restart. API ngừng và publisher lỗi 2 lượt vì MongoDB nằm trên node này. Mọi pod sẵn sàng khoảng 49 giây sau khi VM bật lại. |
| 12/12/2026 | Bỏ qua file cũ khi đọc Silver và Gold | Cửa sổ 24 giờ khớp số dòng và hash với cách đọc toàn bộ, mở 5.179 thay vì 20.749 file. Cùng với nâng CPU limit của MinIO từ 1 lên 3, chu kỳ công bố giảm từ hơn 10 phút còn khoảng 3 phút, analytics từ 14 phút còn 2 phút 41 giây. |
| 21/12/2026 | Thêm dbt và Airflow mà không đổi pipeline | Tài khoản `airtraffic-dbt` nhận `AccessDenied` khi ghi vào `analytics/`, `stream-v2/` và khi đọc `stream-v2/`. Trên cụm, `dbt build` đạt 54/54 (13 node, 41 test) trong 8,6 giây, cả DAG khoảng 10 giây. Giờ đủ 12 cửa sổ của `fct_hourly_density` khớp `/api/overview` về số quan sát, đỉnh và số cửa sổ. `rpt_lambda_reconciliation` khớp 13.136/13.136 ô-cửa sổ trong 21 giờ chung của hai lớp. Một test cố ý lỗi làm DAG thất bại sau 1 lần thử lại và `latest/` giữ bản trước. So với trước khi triển khai, các pod của `airtraffic` không khởi động lại và lịch CronJob không đổi. |
| 22/12/2026 | Airflow điều phối tầng batch | `airtraffic_batch` chạy Spark recent, Spark history, dbt rồi publish trong 4 phút 51 giây, dbt đạt 54/54. Tắt pod Airflow khi Spark đang chạy: Job không dừng, lần thử 2 nhận lại đúng Job đó và lượt chạy hoàn tất, không có Job trùng. `airtraffic_daily` cho ngày 21/12 xử lý 110.101 vị trí, 127 ô và 434 cạnh trong 6 phút 22 giây, RMSE 2,02 so với baseline 2,36. Lượt batch 16:00 UTC chờ pool `spark_batch` 4 phút 21 giây rồi bắt đầu ngay khi phân tích theo ngày xong. Airflow có quyền tạo Job nhưng không xóa được. |
| 24/12/2026 | Mở rộng vùng thu thập ra toàn thế giới | Từ 17:52 mỗi snapshot có khoảng 6.600–6.900 máy bay, 4 credit. Topic, thư mục snapshot và thư mục stream mới, vùng cũ dừng thu từ 17:51. Lượt batch đầy đủ đầu tiên lúc 18:16 chạy 1 phút 22 giây trên dữ liệu khoảng 20 phút, dbt đạt 54/54. Stream và batch khớp 2.868/2.868 ô của cửa sổ 17:55. Hai lượt trước đó bị test `marts_not_empty` chặn vì hai lớp chưa có cửa sổ chung. Chưa đo với đủ 24 giờ dữ liệu. |
| 24/12/2026 | Tăng `worker-compute-01` lên 12 GB RAM và 60 GB đĩa | Dừng stream và lịch thu, tắt VM từ bên trong lúc 18:11, bật lại lúc 18:13. Kafka đủ ba bản sao, stream tiếp tục từ checkpoint. Hai snapshot 18:12 và 18:14 được lấy bù bằng tham số `time` của OpenSky trước khi chạy lại stream. |

Lần đối chiếu Spark kiểm tra schema, từng dòng và số thực với sai số tuyệt đối
và tương đối `1e-9`. Hai executor hoàn thành lần lượt 22 và 45 task. Kết quả
khớp theo thứ tự `movement`, `gaps`, `density`, `quality`, `quality_wide`,
`quality_long` là 3.677, 452, 1.051, 348, 174 và 696 dòng. Thời gian chạy trên
mẫu nhỏ dùng để kiểm chứng chức năng. Chưa thử mất điện đột ngột, khôi phục
sang đĩa khác hoặc benchmark tải lớn.

### Bằng chứng theo máy

- Log phiên local và báo cáo dữ liệu ở `data/state-reports/live-hour/`.
- Log Spark, Job và executor của lần đối chiếu ở `deploy/k8s/local/batch-check-20261127161308/` trên máy nghiệm thu. Input và event log nằm trong `s3a://airtraffic-states/acceptance/batch-check-20261127161308`.
- Kết quả demo và ảnh dashboard ngày 29/11 mang dấu thời gian `20261129T152548Z` trong `deploy/k8s/local/`.

Các đường dẫn local trên được Git bỏ qua.

## Bài học vận hành trên cụm bốn node

### Lesson 1: Giảm thời gian đối chiếu snapshot giữa MinIO và Kafka

#### Problem Description

Ngày 13/12/2026, collector chạy mỗi 120 giây nhưng Kubernetes dừng một số
Job sau 110 giây. Trong hai lần chạy lúc 17:06 và 17:10 (UTC+7), log của
`minio-0` cho thấy chỉ 2 ổ khả dụng trong khi đọc cần 3 và ghi cần 4.
Việc hai lỗi trùng thời gian chưa đủ để xác định nguyên nhân của từng lần
timeout. Nếu Job dừng trước khi lưu snapshot, hệ thống có thể thiếu mẫu.

#### Approaches Tried

Ban đầu, mỗi chu kỳ duyệt lịch sử hai lần và kiểm tra từng biên nhận bằng
`stat_object`. Với 3.491 snapshot, riêng phần này cần khoảng 6.982 lần
kiểm tra. Khi thử liệt kê hai tập khóa theo trang trên cụm, đối chiếu
3.491 snapshot và 3.491 biên nhận mất 1,41 giây. Cách này giảm số yêu cầu
mạng nhưng cần giữ tập tên biên nhận trong bộ nhớ và vẫn đọc danh sách
theo kích thước lịch sử.

#### Final Solution

Collector đối chiếu hai danh sách một lần trước khi gọi OpenSky. Sau khi lưu
snapshot mới, collector chỉ kiểm tra biên nhận của khóa đó. Kafka phải xác nhận
toàn bộ bản ghi trước khi collector ghi biên nhận. Nhóm tăng giới hạn RAM
MinIO từ 768 lên 1.280 MiB mỗi pod và giữ nguyên deadline 110 giây.

Trong giai đoạn chạy bản sửa qua ConfigMap, cả 13 lượt từ 17:54 đến 18:18
đều hoàn thành trong 5–7 giây. Có 46 unit test đạt trong image
`airtraffic-states:outbox-v2`. Kiểm thử trên worker compute đối chiếu SHA-256
của hai module đã cài với mã nguồn trước khi chuyển CronJob sang image mới.

Lúc 18:20, Job `collect-opensky-states-29952680` chạy image mới mà không
gắn mã từ ConfigMap. Job hoàn tất trong 6 giây, gồm 0,37 giây đối chiếu
lịch sử, 2,74 giây gọi OpenSky và 0,05 giây xử lý snapshot. Kafka xác nhận
6 bản ghi. Đây là kết quả một lần chạy sau khi chuyển image.

#### Key Takeaways

Theo dõi riêng thời gian đối chiếu MinIO, gọi OpenSky và gửi Kafka giúp
khoanh vùng bước chậm. So sánh số snapshot với biên nhận chỉ phát hiện
dữ liệu đã lưu mà chưa gửi. Để phát hiện mẫu chưa thu thập, cần đối chiếu
thêm các mốc thời gian với lịch chạy. Khi Kafka đã ACK nhưng ghi biên nhận
thất bại, lần chạy sau có thể gửi lặp và Spark cần khử trùng theo
`observation_id` trong phạm vi watermark.
