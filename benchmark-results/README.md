# Kết quả thí nghiệm trên GKE (08–10/12/2026)

Bằng chứng của bộ thí nghiệm cuối cùng (mã định danh `b88ac0467404`, 34 lượt chạy, tất cả `PASS`), tải về từ cụm
bằng `deploy/k8s/scripts/remote.sh fetch`. Các tệp Parquet (dữ liệu đầu vào, kết quả bộ đối chứng, mẫu độ trễ thô)
không được đưa vào; các tệp mẫu lớn (`*.jsonl`, `*.csv`) được nén gzip.

| Đường dẫn | Nội dung |
|---|---|
| `results/suite_b88ac0467404/summary.csv` | Mỗi lượt chạy một dòng: thông lượng, lag, mức nghẽn, độ trễ, thời gian phục hồi, kết quả kiểm chứng |
| `results/suite_b88ac0467404/report.html`, `report.json`, `aggregates.json` | Báo cáo tổng hợp tự sinh: trung vị, nhỏ nhất, lớn nhất, hệ số tăng tốc |
| `results/suite_b88ac0467404/<lượt chạy>/` | `throughput.json`, `metrics.jsonl.gz` (mẫu mỗi 2 giây), `resources.jsonl.gz` (CPU, bộ nhớ từng pod), `checkpoints.json`, `latency_source.json`, `latency_final.json`, `final_latency_a1.csv.gz`, `semantics.json`, `fault_timeline.json`, `fault_report.json`, kết quả so khớp |
| `results/api/` | Kết quả hàm chủ đề nổi lên và các truy vấn API của lượt chạy trên toàn bộ dữ liệu |
| `results/gold.log` | Số dòng các bảng Gold trên ClickHouse và Iceberg |
| `results/suite.log` | Log của chương trình điều khiển |
| `artifacts/` | Kiểm kê dữ liệu, kết quả nạp Bronze/Silver, chỉ số của mô hình dự báo |
| `screenshots/` | Ảnh các dashboard Grafana chụp trong cụm, theo từng lượt chạy |

Sinh lại toàn bộ bảng và hình của báo cáo từ thư mục này:

```bash
.venv/bin/python doc/report_final/figures/make_tables.py benchmark-results
.venv/bin/python doc/report_final/figures/make_figures.py benchmark-results
.venv/bin/python doc/report_final/figures/make_shots.py benchmark-results
```
