# Bàn giao FinStream — 08/12/2026

Project đã triển khai và kiểm thử trên máy hiện tại bằng Docker. Mã nguồn, cấu hình triển khai, báo cáo, slide và bằng chứng kiểm tra nằm trong repository này. Hướng dẫn chạy và chuyển máy: [README](../README.md).

## Dữ liệu đã có

| Nội dung | Kết quả thực tế |
|---|---|
| Khoảng thời gian chung | 01/06/2025 00:00 đến 12/06/2025 00:00 UTC, cận cuối loại trừ |
| GDELT | Events, Mentions, GKG: mỗi loại đủ 1.056 slot 15 phút |
| Binance | 33 file ngày Spot Trades: BTCUSDT, ETHUSDT, SOLUSDT |
| Tổng | 3.201 ZIP; 6.408.302.270 byte nén |
| Sau giải nén | **24.558.487.402 byte = 24,558 GB = 22,872 GiB** |
| Silver Parquet | 89.228.661 dòng, 3.201 file; không loại dòng khi chuẩn hóa |

ZIP được kiểm checksum nhà cung cấp, CRC và SHA256 khi tải/giải nén. Manifest ghi rõ từng file và các hash. `artifacts/data_audit.json` xác nhận số lượng, kích thước và đầy đủ slot; lần audit bàn giao không đọc lại toàn bộ hash. Có thể chạy chế độ `full_hash=True` trong README để kiểm lại sau chuyển máy.

Đồng bộ ở đây nghĩa là cùng toàn bộ các ngày UTC và không thiếu slot lưu trữ. Timestamp sự kiện, thời điểm quan sát và thời điểm dữ liệu có thể sử dụng được giữ riêng; không giả định bài báo và giao dịch có cùng độ trễ. News dùng độ trễ khả dụng bảo thủ 15 phút. Dữ liệu gốc nằm trong `data/raw/` và `data/extracted/`, Silver trong `data/silver/`. Các thư mục này được chuyển riêng, không nhét vào ZIP mã nguồn.

## Kết quả đã chạy

- Sáu kiểm tra ngữ nghĩa Python PASS (`artifacts/tests-final.log`), gồm distinct/dedup, OHLC microsecond, oracle bắt lỗi, checksum/resume, ZipSlip, schema Mentions và feature theo thời gian khả dụng.
- Suite nhẹ `results/suite_bf667b04a268`: golden naive, blackhole diagnostic và cascading đều PASS. Lượt acceptance cuối `results/suite_4355e97dfd0f/golden_4355e9` cũng PASS.
- Mỗi lượt full sink xử lý mẫu thực 4.992 record trong 26 giờ, có 24 giờ warm-up. Oracle độc lập xác nhận **110.976 khóa kết quả** trên cả ClickHouse và Iceberg, không khóa thừa/thiếu/trùng và không sai giá trị. Kiểm tra online xác nhận **312 signals + 633 outcomes = 945 record**, sai lệch bằng 0.
- Naive ở suite nhẹ: 259,50 giây xử lý, 19,24 input record/s; cascading: 128,09 giây, 38,97 input record/s. Đây là mỗi cấu hình một lần chạy bounded trên máy hiện tại, bao gồm overhead; chưa đủ để kết luận mức tăng tốc hoặc năng lực tải bền vững. Lượt acceptance riêng: 290,66 giây, 17,17 record/s.
- Docker API: 10 endpoint trả 200; Chromium mở giao diện không lỗi JavaScript/HTTP. Ảnh tại `artifacts/ui-overview.png` và `artifacts/ui-geography.png`.
- Chín truy vấn panel ClickHouse và một truy vấn qua backend datasource Grafana PASS; năm dashboard được provision. Prometheus và Grafana đang chạy.
- Cleanup namespace diagnostic đã chạy hai lần liên tiếp thành công, không xóa dataset hoặc bằng chứng cục bộ.
- Pilot lake đã đẩy một ngày BTC đầy đủ vào MinIO và Iceberg: hash ZIP khớp, snapshot Silver có 1.939.359 dòng và scan schema thành công. Toàn bộ dữ liệu thô/Silver vẫn nằm trên host; dùng `./run.sh lake-load` để đưa toàn bộ vào lake khi chuyển máy chủ. Cold Gold của các lượt full-sink ở trên đã được kiểm chứng thật.

Các lần debug FAIL/INVALID trước khi sửa lỗi được giữ nguyên trong `results/`, tách khỏi bảng kết quả đã xác nhận. Không đổi nhãn hoặc xóa các lần lỗi.

## Nghiên cứu và giới hạn thực nghiệm

OHLCV và feature nghiên cứu đã tính trên toàn bộ 11 ngày; M0–M3 dùng scaler fit train, alpha chọn trên validation, chia theo ngày UTC và purge horizon. Test nằm ở 09–11/06. M3 không cải thiện MAE 15 phút so với M1 ở cả ba tài sản trong phép thử này. Không có tuyên bố lợi nhuận hoặc tác động nhân quả.

Giới hạn 20–30 GB người dùng yêu cầu thay thế phạm vi thu thập sáu tháng trong proposal. 11 ngày không đủ baseline 28 ngày; API emerging topics mặc định trả trạng thái thiếu lịch sử, chỉ dùng baseline ngắn khi gọi rõ `allow_partial=true`. Chưa chạy ma trận tải đầy đủ, scale-out, paced replay dài hoặc fault/recovery trên máy hiện tại. Các cấu hình và cơ chế thu bằng chứng đã có trong `configs/server.yaml`; kết quả của chúng chỉ được xác nhận sau khi chạy thực tế trên máy chủ. Không suy diễn p99 provisional dưới hai giây từ latency final hiện có.

## Chạy và triển khai tiếp

```bash
# Stack đang có, xem giao diện http://localhost:8000 và Grafana http://localhost:3000
docker compose ps

# Kiểm tra/chạy lại suite nhẹ theo đúng fingerprint
./run.sh --config configs/light.yaml --resume

# Trên máy chủ: chuyển source + data, tạo .env mới, kiểm tra budget CPU/RAM rồi chạy
./run.sh --config configs/server.yaml --resume

# Dừng an toàn, giữ volume và dữ liệu
docker compose stop
```

Muốn chuyển ít hơn, chỉ copy `data/raw/` và `data/manifest.json`, chạy `python3 scripts/restore_data.py --root data`, rồi `./run.sh prepare`. `.env` chứa mật khẩu riêng, không được đưa vào ZIP. `artifacts/image-lock.json` ghi lại image ID/digest đã dùng. Bản ZIP gồm source và bằng chứng nhỏ được chọn; toàn bộ log và snapshot đầy đủ vẫn ở `results/` trên máy hiện tại.

Tài liệu bàn giao: `artifacts/FinStream_Report.pdf`, `artifacts/FinStream_Slides.pptx`, `FinStream_Source.zip`. Phạm vi và các quyết định triển khai chi tiết: [ARCHITECTURE](ARCHITECTURE.md), [BENCHMARK](BENCHMARK.md).
