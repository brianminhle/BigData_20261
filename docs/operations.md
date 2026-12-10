# Vận hành và nghiệm thu

Các lệnh dưới đây dùng kubeconfig của lab hiện tại. Xem
[hướng dẫn triển khai](../deploy/k8s/README.md) để tạo Secret, apply manifest và bật lịch.

```bash
export KUBECONFIG="$PWD/deploy/k8s/kubeconfig"
kubectl -n airtraffic get pods,pvc,cronjob
kubectl -n airtraffic port-forward service/airtraffic-api 18081:18080
```

Dashboard mở tại `http://localhost:18081/`. Khi cần kiểm tra Spark stream, dùng
`kubectl -n airtraffic logs deployment/airtraffic-stream --tail=100`.
`/readyz` trả HTTP 200 khi API đọc được publication đã hoàn tất.

CronJob `airtraffic-freshness` gọi `/freshnessz` mỗi 5 phút. Job thất bại khi
snapshot mới nhất cũ hơn 10 phút, thường do collector không gọi được OpenSky.
Xem log của Job collector gần nhất để biết nguyên nhân.

```bash
kubectl -n airtraffic get jobs --sort-by=.metadata.creationTimestamp | tail
kubectl -n airtraffic logs job/<tên-job-collector> --tail=30
```

## Lưu trữ và phục hồi

| PVC | Đường dẫn trên node dữ liệu | Dung lượng khai báo |
| --- | --- | ---: |
| `kafka-data` | `/srv/airtraffic/kafka` | 10 GiB |
| `minio-data` | `/srv/airtraffic/minio` | 20 GiB |
| `database-mongo-0` | `/srv/airtraffic/mongo` | 10 GiB |

PV local có `Retain` và gắn với hostname. Pod có thể khởi động lại trên node chứa
đĩa. Mất đĩa làm mất bản lưu tại node đó. Giữ receipts, dữ liệu Kafka và checkpoint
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

Lần đối chiếu Spark kiểm tra schema, từng dòng và số thực với sai số tuyệt đối
và tương đối `1e-9`. Hai executor hoàn thành lần lượt 22 và 45 task. Kết quả
khớp theo thứ tự `movement`, `gaps`, `density`, `quality`, `quality_wide`,
`quality_long` là 3.677, 452, 1.051, 348, 174 và 696 dòng. Thời gian chạy trên
mẫu nhỏ dùng để kiểm chứng chức năng. Chưa có kết quả đo HA, khôi phục sang đĩa
khác hoặc benchmark tải lớn.

### Bằng chứng theo máy

- Log phiên local và báo cáo dữ liệu ở `data/state-reports/live-hour/`.
- Log Spark, Job và executor của lần đối chiếu ở `deploy/k8s/local/batch-check-20261127161308/` trên máy nghiệm thu. Input và event log nằm trong `s3a://airtraffic-states/acceptance/batch-check-20261127161308`.
- Kết quả demo và ảnh dashboard ngày 29/11 mang dấu thời gian `20261129T152548Z` trong `deploy/k8s/local/`.

Các đường dẫn local trên được Git bỏ qua.
