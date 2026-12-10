# Demo: chủ đề nổi lên xuất hiện trên dashboard trong lúc phát lại

Demo chạy toàn bộ hệ thống trên một cụm Kubernetes cục bộ (kind): phát lại hai ngày dữ liệu GDELT và Binance
thật vào Kafka theo đồng hồ ảo, Flink xử lý trong lúc dữ liệu đang được phát, kết quả được ghi vào ClickHouse, và
dashboard Grafana cập nhật bảng chủ đề nổi lên mỗi 10 giây.

Cấu hình demo: [`configs/demo.yaml`](../configs/demo.yaml).
- Dữ liệu: 2 ngày đầu của tập dữ liệu, mỗi phút giữ tối đa 5 giao dịch mỗi cặp tiền và 30 bản ghi tin tức mỗi loại.
- Tốc độ phát: 180 lần thời gian thực. Cứ 5 giây phát được 15 phút dữ liệu, nên hai ngày dữ liệu phát xong trong
  khoảng 16 phút.
- Bảng chủ đề nổi lên với cửa sổ 60 phút có kết quả từ khoảng giây thứ 30, sau khi đã có đủ 8 cửa sổ lịch sử.
- Sau khi phát xong, kết quả được so khớp từng khoá với bộ đối chứng DuckDB. Database của lượt chạy được giữ lại
  để xem tiếp trên dashboard.

## Yêu cầu

- Docker với ít nhất 8 GB RAM và 30 GB đĩa trống, cùng `kind`, `kubectl` và `uv`.
- Khoảng 1 giờ cho lần chuẩn bị đầu tiên: tải dữ liệu, build image, dựng các lớp Bronze/Silver. Phần demo trước
  người xem chỉ mất khoảng 20 phút.

## Chuẩn bị (làm trước buổi demo)

1. Tạo tệp bí mật cục bộ `.env`:

   ```bash
   scripts/bootstrap.sh
   ```

2. Tạo cụm kind, build image và triển khai toàn bộ dịch vụ:

   ```bash
   deploy/k8s/scripts/up-kind.sh
   ```

3. Tải khoảng 2 ngày dữ liệu (dừng khi vượt 4 GB sau giải nén). Thư mục `data/` của repo được gắn vào cụm,
   nên dữ liệu nằm ngay trên máy:

   ```bash
   TARGET_GB=4 deploy/k8s/scripts/remote.sh download
   deploy/k8s/scripts/remote.sh logs download
   ```

4. Chuẩn hoá Silver, kiểm kê dữ liệu, huấn luyện mô hình dự báo và nạp Bronze/Silver lên MinIO:

   ```bash
   deploy/k8s/scripts/remote.sh prepare
   deploy/k8s/scripts/remote.sh logs prepare
   deploy/k8s/scripts/remote.sh preflight configs/demo.yaml
   ```

5. Chạy thử một lần để tập dữ liệu demo được cắt sẵn và kiểm tra toàn bộ đường chạy. Lượt chạy thử phải kết thúc
   với trạng thái `PASS`:

   ```bash
   deploy/k8s/scripts/remote.sh suite configs/demo.yaml
   deploy/k8s/scripts/remote.sh logs suite
   ```

   Chạy lại cấu hình này sẽ tạo một lượt mới với thư mục kết quả và database riêng, lượt cũ được giữ nguyên.

## Trong buổi demo

1. Mở cổng tới API, Grafana, Prometheus và giao diện Flink (để chạy trong một terminal riêng):

   ```bash
   deploy/k8s/scripts/remote.sh ui
   ```

2. Bắt đầu phát lại:

   ```bash
   deploy/k8s/scripts/remote.sh suite configs/demo.yaml --only demo_replay
   deploy/k8s/scripts/remote.sh logs suite
   ```

3. Mở Grafana tại `http://localhost:3000`, dashboard **Global News**:
   - `Run database`: chọn database `bench_demo_replay_…` của lượt đang chạy.
   - `window`: chọn `60`; `Hours before latest window`: chọn `24`.
   - Bảng **Emerging topics now (live, cumulative baseline)** cho thấy 10 chủ đề có mức bùng nổ cao nhất ở cửa sổ
     vừa đóng, kèm số bài, số nguồn, số cửa sổ lịch sử, điểm bùng nổ và hệ số tăng. Bảng làm mới mỗi 10 giây,
     cột `window_end` tăng dần theo thời gian dữ liệu, và một chủ đề mới bùng nổ sẽ nhảy lên đầu bảng.
   - Các bảng còn lại (sự kiện theo quốc gia, loại sự kiện, chủ đề, thực thể, mức độ chú ý, ô địa lý) cập nhật
     cùng lúc.

4. Cùng kết quả có thể lấy qua API, dùng hàm `top_emerging_topics`:

   ```bash
   curl 'http://localhost:8000/api/top-emerging-topics/RUN_ID?window_size=60&k=5'
   ```

   `RUN_ID` là tên thư mục lượt chạy trong log, ví dụ `demo_replay_ab12cd`. Giao diện web của API ở
   `http://localhost:8000` cũng hiển thị bảng này.

5. Dashboard **System Monitoring** cho thấy thông lượng của TaskManager, lag của Kafka, checkpoint và mức nghẽn
   trong lúc phát. Giao diện Flink ở `http://localhost:8081` cho thấy đồ thị job.

6. Khi phát xong, log in kết quả so khớp với bộ đối chứng và trạng thái `PASS`.

## Dọn dẹp

```bash
kind delete cluster --name finstream
```
