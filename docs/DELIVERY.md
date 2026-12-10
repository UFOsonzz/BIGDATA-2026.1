# Trạng thái bàn giao FinStream

Hướng dẫn triển khai và chạy: [README](../README.md). Giao thức đo: [BENCHMARK](BENCHMARK.md). Kiến trúc và ngữ
nghĩa: [ARCHITECTURE](ARCHITECTURE.md). Demo: [DEMO](DEMO.md). Báo cáo: [`doc/report_final/main.pdf`](../doc/report_final/main.pdf).

## Kết quả đã chạy

Toàn bộ thí nghiệm đã chạy trên GKE từ 08 đến 10/12/2026: 1 máy hạ tầng `n2-highmem-16` và 4 máy worker
`e2-standard-4`, tập dữ liệu 11 ngày (01–11/06/2025), 24,56 GB, 89.228.661 bản ghi. Bộ thí nghiệm cuối (mã
`b88ac0467404`) gồm 34 lượt, tất cả `PASS`. Cụm, đĩa và kho image đã được xoá sau khi tải kết quả về.

Bằng chứng: [`benchmark-results/`](../benchmark-results/README.md). Bảng và hình của báo cáo được sinh lại từ thư mục
này bằng `doc/report_final/figures/make_tables.py` và `make_figures.py`.

| Yêu cầu | Kết quả | Trong báo cáo |
|---|---|---|
| Thu nạp tự động GDELT vào Kafka | Tải có kiểm tra MD5/SHA-256/CRC, 3.201 tệp, không thiếu lát nào; phát lại vào Kafka 3 broker, 16 partition | Chương 2, 4 |
| Bronze/Silver/Gold | Bronze 6,41 GB tệp gốc trên MinIO; Silver Parquet/Iceberg 0,93 GB, 0 dòng lỗi; 4 bảng Gold khớp số dòng giữa Iceberg và ClickHouse | Mục 2.4, Bảng 6.1 |
| Xử lý luồng nhiều cửa sổ | Flink, cửa sổ chính xác 15/60/1440 phút trượt 15 phút; 123.205.132 khoá khớp bộ đối chứng ở cả ClickHouse và Iceberg | Chương 4, Mục 6.1 |
| Phân tích bắt buộc | Sự kiện theo quốc gia/thời gian, loại CAMEO, chủ đề/thực thể, mức độ chú ý, HHI và ô địa lý, phát hiện bùng nổ, `top_emerging_topics` | Mục 4.4, 6.8 |
| Thông lượng theo tốc độ phát | 50/80/100% năng lực: lag, độ trễ p50/p95/p99, mức nghẽn, CPU/bộ nhớ | Mục 6.3 |
| Độ trễ đầu–cuối | Từ bản ghi cuối của cửa sổ tới khi hiển thị trên ClickHouse, theo độ dài cửa sổ | Mục 6.4 |
| Độ dài cửa sổ | Thông lượng, state, checkpoint và độ trễ hiển thị theo 15/60/1440 phút | Mục 6.4, 6.5 |
| Mở rộng | 1/2/4 worker: 5.629 → 13.864 → 29.713 bản ghi/s; trên cùng đoạn dữ liệu tăng tốc 2,2–2,6 và 4,3–5,8 lần | Mục 6.2 |
| Chịu lỗi | 5 kiểu sự cố × 2 lượt, thời gian phát hiện/khôi phục/bắt kịp, xử lý lại, bản trùng, offset ghi lặp; cả 10 lượt khớp bộ đối chứng | Mục 5.4, 6.7 |
| Dashboard | Grafana: tin tức toàn cầu (có bảng chủ đề nổi lên cập nhật trực tiếp), thị trường, hệ thống, thí nghiệm | Mục 6.8 |
| Demo phát lại | Cấu hình `configs/demo.yaml` và hướng dẫn chạy trên kind | [DEMO](DEMO.md) |

## Còn lại

- Slide thuyết trình 15–20 phút.
- Chạy tập dượt demo trên kind trước buổi bảo vệ. Bảng chủ đề nổi lên cập nhật trực tiếp trên dashboard được thêm
  sau khi cụm GKE đã xoá, nên chưa được chạy trên ClickHouse thật; hàm API `top_emerging_topics` dùng cùng cách tính
  đã được kiểm chứng trên toàn bộ dữ liệu.
