# Trạng thái bàn giao FinStream

Hướng dẫn triển khai và chạy: [README](../README.md). Giao thức đo: [BENCHMARK](BENCHMARK.md). Kiến trúc và ngữ
nghĩa: [ARCHITECTURE](ARCHITECTURE.md).

## Đã hoàn thiện trong mã nguồn (chưa chạy trên cụm remote)

| Yêu cầu | Hiện thực |
|---|---|
| Kubernetes/cloud | `deploy/k8s`: Kafka 3 broker KRaft, Flink JobManager/TaskManager, MinIO phân tán, ClickHouse, runner + API, Prometheus/Grafana/kafka-exporter; overlay `kind` và `gke`; script `up-kind.sh`, `up-gke.sh`, `remote.sh`, `down-gke.sh` |
| Scalability | Scale 1/2/4 TaskManager (mỗi worker một node riêng), kiểm tra số partition ≥ parallelism, throughput steady-state (warm-up + cửa sổ đo cố định) theo records/s và GB/s, Kafka lag (`pendingRecords`, committed offset), busy/backpressure từng vertex, CPU/RAM từng pod |
| Producer | Giới hạn tốc độ theo tỉ lệ năng lực đo được (`rate: {of, fraction}`), producer idempotent `acks=all`, timeout ở mọi pha, kiểm tra dung lượng đĩa (`preflight`), dọn topic/DB/checkpoint sau mỗi lượt PASS |
| Fault injection | Kill TaskManager khi checkpoint đang chạy / vừa xong, SIGKILL sink consumer, kill pod ClickHouse, kill một broker Kafka; đo thời gian phát hiện / khôi phục / bắt kịp, số record xử lý lại, offset ghi trùng ở sink; kết quả cuối so khớp oracle (không mất, không trùng logic) |
| Burst baseline | Baseline tích lũy nhân quả từ đầu dữ liệu replay, không cố định số ngày; trả `baseline_not_ready` khi < 8 cửa sổ lịch sử hoặc cửa sổ hiện tại < 10 bài / < 3 nguồn; so sánh API với tính toán batch độc lập |
| Latency | Source-to-processed cho từng record thô được lấy mẫu (Kafka CreateTime → Flink đọc → xử lý xong), tách riêng latency hiển thị cửa sổ cuối ở ClickHouse |
| Lake | `lake-load` toàn bộ Bronze (ZIP, kiểm sha256/kích thước) và Silver (Iceberg, đối chiếu số dòng), song song và tiếp tục được; Gold (`finstream gold RUN_ID`) vào Iceberg và ClickHouse |
| Full data | Cửa sổ exact dạng incremental (trạng thái không nhân theo 96 cửa sổ chồng nhau), oracle dạng khoảng chạy được trên toàn bộ dữ liệu, digest verification cho các lượt lặp |

Toàn bộ quy ước "28 ngày" / số ngày cố định đã bị loại bỏ khỏi mã nguồn, API, dashboard và cấu hình; thời gian
warm-up feature lấy từ cửa sổ dài nhất (1440 phút), chia train/validation/test theo tỉ lệ số ngày có sẵn.

## Chưa có kết quả

Chưa chạy benchmark nào với mã mới. Các bảng số liệu của báo cáo được sinh tự động từ
`results/suite_*/report.json` (`scripts/graphs.py`, `scripts/report.py` → `artifacts/report_tables/*.tex`) sau khi
chạy `remote.sh suite configs/remote.yaml`. Kết quả chạy cũ trong `results/` thuộc mã và cấu hình trước đây, không
dùng cho báo cáo mới.
