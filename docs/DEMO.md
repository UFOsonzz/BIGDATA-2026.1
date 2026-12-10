# Demo: tin tức và phân tích định lượng cập nhật trong lúc phát lại

Demo chạy toàn bộ hệ thống trên một cụm GKE nhỏ (hoặc cụm kind trên máy, chậm hơn nhiều): phát lại dữ liệu GDELT
và Binance thật vào Kafka theo đồng hồ ảo, Flink xử lý trong lúc dữ liệu đang được phát, kết quả được ghi vào ClickHouse, và hai dashboard
Grafana cập nhật mỗi 10 giây:

- **Global News**: số bài mỗi 15 phút, biểu đồ và bảng chủ đề nổi lên ở cửa sổ vừa đóng, bản đồ vị trí sự kiện,
  cùng các thống kê theo quốc gia, chủ đề, thực thể.
- **Quant Research**: mỗi 15 phút thời gian dữ liệu, với mỗi đồng BTC, ETH, SOL, hệ thống tính đặc trưng tin tức
  và thị trường, áp mô hình đã huấn luyện để dự báo lợi suất 15 phút tới, quyết định vị thế, rồi điền lợi suất thực
  tế khi 15 phút tiếp theo đã được phát. Dashboard có đường giá của ba đồng, số bài nhắc tới từng đồng, và đường
  dự báo đặt cạnh lợi suất thực tế với dải ngưỡng chi phí.

**Video demo** (75 giây, kiểu bản tin trực tiếp, ghép từ ảnh Grafana chụp trong lúc một lượt phát lại đang chạy trên GKE; mỗi phần phóng to các biểu đồ chính và đánh dấu chỗ cần nhìn):
[`demo/demo.mp4`](demo/demo.mp4), bản GIF nhỏ: [`demo/demo.gif`](demo/demo.gif).

![Demo](demo/demo.gif)

Cấu hình demo: [`configs/demo.yaml`](../configs/demo.yaml).
- Dữ liệu tải từ ngày 08/06/2025, khoảng 2 ngày. Phát lại tin tức đầy đủ từ 00:00 ngày 08/06 tới 06:00 ngày 09/06,
  và giao dịch Binance đầy đủ từ 22:45 ngày 08/06. Ngày 08/06 là lịch sử 24 giờ cho đặc trưng tin tức và cho
  bảng chủ đề nổi lên; đặc trưng thị trường chỉ cần 60 phút nến đã đóng.
- Mô hình là mô hình M3 đã huấn luyện trong lượt chạy trên GKE, trên dữ liệu 01/06–06/06 và chọn tham số trên
  07–08/06. Các quyết định từ 00:15 ngày 09/06 trở đi là dự báo trên dữ liệu mô hình chưa thấy.
- Tốc độ phát: 120 lần thời gian thực, tối đa 3.000 bản ghi/s; 1,9 triệu bản ghi được đưa hết vào Kafka trong
  khoảng 15 phút.
- Đo trong buổi tập dượt trên GKE (1 node hạ tầng n2-highmem-8, 1 worker e2-standard-4): cả lượt mất 17 phút,
  Flink xử lý trung bình 1.870 bản ghi/s, kết quả `PASS` (khớp với bộ đối chứng cả kết quả nóng lẫn bảng chủ đề
  nổi lên). Dashboard tin tức có bảng chủ đề nổi lên từ khoảng phút thứ 8, dự báo của ngày 09/06 xuất hiện từ
  khoảng phút thứ 11 ([tóm tắt lượt chạy](demo/demo_run_summary.json)).
- Trên Docker Desktop 8 GB (kind, một TaskManager, độ song song 2), Flink chỉ xử lý khoảng 450 bản ghi/s vì bước
  tính cửa sổ trượt chính xác cho tin tức không lấy mẫu là nút thắt; cả lượt mất khoảng 70 phút.
- Sau khi phát xong, kết quả được so khớp từng khoá với bộ đối chứng DuckDB. Database của lượt chạy được giữ lại
  để xem tiếp trên dashboard.

## Yêu cầu

- GKE: `gcloud` (kèm `gke-gcloud-auth-plugin`) và `kubectl`, project có quota 12 vCPU. Dựng cụm, build image trên
  Cloud Build, tải và chuẩn bị dữ liệu mất khoảng 45 phút; nên dựng trước buổi demo khoảng 1 giờ và xoá ngay sau đó.
- Kind (thay thế, không tốn phí): Docker với ít nhất 8 GB RAM và 30 GB đĩa trống, cùng `kind`, `kubectl` và `uv`.

## Chuẩn bị (làm trước buổi demo)

1. Tạo tệp bí mật cục bộ `.env`:

   ```bash
   scripts/bootstrap.sh
   ```

2. Tạo cụm GKE nhỏ, build image trên Cloud Build và triển khai toàn bộ dịch vụ với overlay `gke-demo`
   (`FINSTREAM_SKIP_BUILD=1` dùng lại image đã build lần trước trên Artifact Registry):

   ```bash
   GCP_PROJECT=bigdata20261 INFRA_MACHINE=n2-highmem-8 FLINK_NODES=1 GKE_OVERLAY=gke-demo deploy/k8s/scripts/up-gke.sh
   ```

   Hoặc tạo cụm kind trên máy. `FINSTREAM_DATA` là thư mục chứa dữ liệu được gắn vào cụm; nên đặt ngoài các thư mục
   đồng bộ đám mây (mặc định là `data/` trong repo):

   ```bash
   FINSTREAM_DATA=$HOME/finstream-data deploy/k8s/scripts/up-kind.sh
   ```

3. Tải dữ liệu từ ngày 08/06, dừng sau ngày đầu tiên làm tổng dung lượng giải nén vượt 4 GB:

   ```bash
   START=2025-06-08 TARGET_GB=4 deploy/k8s/scripts/remote.sh download
   deploy/k8s/scripts/remote.sh logs download
   ```

4. Chuẩn hoá Silver, kiểm kê dữ liệu và nạp Bronze/Silver lên MinIO. Bỏ bước huấn luyện vì hai ngày dữ liệu không
   đủ để huấn luyện, rồi cài mô hình đã huấn luyện trên GKE:

   ```bash
   SKIP_RESEARCH=1 deploy/k8s/scripts/remote.sh prepare
   deploy/k8s/scripts/remote.sh logs prepare
   deploy/k8s/scripts/remote.sh model benchmark-results/artifacts/research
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

3. Mở Grafana tại `http://localhost:3000`, dashboard **Global News** ([ảnh chụp](demo/global_news.png)):
   - `Run database`: chọn database `bench_demo_replay_…` của lượt đang chạy.
   - `window`: chọn `60`; `Hours before latest window`: chọn `24`.
   - Biểu đồ **Articles per 15 minutes** dài dần theo thời gian dữ liệu; bản đồ **Where events happen** cho thấy vị
     trí các sự kiện ở cửa sổ vừa đóng.
   - Biểu đồ **Emerging topics now: burst score** và bảng **Emerging topics now (live, cumulative baseline)** cho thấy 10 chủ đề có mức bùng nổ cao nhất ở cửa sổ
     vừa đóng, kèm số bài, số nguồn, số cửa sổ lịch sử, điểm bùng nổ và hệ số tăng. Bảng làm mới mỗi 10 giây,
     cột `window_end` tăng dần theo thời gian dữ liệu, và một chủ đề mới bùng nổ sẽ nhảy lên đầu bảng.
   - Các bảng còn lại (sự kiện theo quốc gia, loại sự kiện, chủ đề, thực thể, mức độ chú ý, ô địa lý) cập nhật
     cùng lúc.

4. Khi Flink đã xử lý qua 00:00 ngày 09/06, mở dashboard **Quant Research** với cùng database
   ([ảnh chụp trong lúc phát lại](demo/quant_live.png)):
   - **Price index**: giá đóng cửa nến 1 phút của BTC, ETH, SOL, quy về 100 ở nến đầu tiên.
   - **Articles mentioning each coin**: số bài nhắc trực tiếp tới từng đồng trong 60 phút trước mỗi quyết định.
   - **forecast vs realized 15-minute return**: dự báo của mô hình (xanh) và lợi suất thực tế (xám) cho đồng chọn ở
     ô `Coin`, cùng ngưỡng chi phí ±0,24% (đỏ). Đường dự báo nằm sát 0, trong dải ngưỡng, nên không mở vị thế.
   - **Online signals (latest decisions)**: mỗi dòng là một quyết định, gồm thời điểm, đồng tiền, số bài nhắc trực
     tiếp tới đồng tiền và tổng số bài trong 60 phút, sắc thái tin, lợi suất 15 phút vừa qua, dự báo lợi suất 15 phút
     tới, lợi suất thực tế 15 phút tới (điền sau 15 phút dữ liệu) và vị thế. Vị thế là `Long` chỉ khi dự báo vượt
     ngưỡng chi phí 0,24%; trên dữ liệu này dự báo luôn nhỏ hơn ngưỡng nên vị thế là `Flat`.
   - **Decisions by status**: số quyết định theo trạng thái. Các quyết định của ngày 08/06 ở trạng thái
     `feature_warmup` (chưa đủ 24 giờ lịch sử), các quyết định từ 09/06 ở trạng thái `predicted`.

5. Cùng kết quả có thể lấy qua API:

   ```bash
   curl 'http://localhost:8000/api/top-emerging-topics/RUN_ID?window_size=60&k=5'
   curl 'http://localhost:8000/api/online/RUN_ID'
   ```

   `RUN_ID` là tên thư mục lượt chạy trong log, ví dụ `demo_replay_ab12cd`. Giao diện web của API ở
   `http://localhost:8000` cũng hiển thị các bảng này.

6. Dashboard **System Monitoring** cho thấy thông lượng của TaskManager, lag của Kafka, checkpoint và mức nghẽn
   trong lúc phát. Giao diện Flink ở `http://localhost:8081` cho thấy đồ thị job.

7. Khi phát xong, log in kết quả so khớp với bộ đối chứng và trạng thái `PASS`.

## Quay lại video

Trong lúc lượt phát lại đang chạy, chụp liên tục ba dashboard bằng renderer của Grafana trong cụm (mỗi dashboard
khoảng 15 giây một ảnh), rồi ghép thành video có chú thích:

```bash
deploy/k8s/scripts/record-demo.sh RUN_ID results/demo_frames
kubectl -n finstream exec deploy/finstream-runner -c runner -- sh -c 'cat /app/results/suite_*/RUN_ID/summary.json' > results/demo_frames/summary.json
uv run python scripts/make_demo_video.py results/demo_frames results/demo_frames/summary.json docs/demo
```

## Dọn dẹp

```bash
deploy/k8s/scripts/down-gke.sh --yes        # GKE: xoá cụm và ổ đĩa, giữ image trên Artifact Registry
kind delete cluster --name finstream        # kind
rm -rf ~/finstream-data
```
