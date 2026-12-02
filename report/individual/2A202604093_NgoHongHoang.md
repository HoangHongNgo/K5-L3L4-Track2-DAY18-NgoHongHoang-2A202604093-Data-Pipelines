# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin

- Họ và tên: Ngô Hồng Hoàng (theo tên repo `NgoHongHoang`).
- MSSV: 2A202604093.
- Lớp: K5, L3/L4, Track2, Day18.
- Repo: [bài Lab 18](https://github.com/HoangHongNgo/K5-L3L4-Track2-DAY18-NgoHongHoang-2A202604093-Data-Pipelines).
- Mốc Git trước khi hoàn thiện: `a48b062`. Phiên bản báo cáo này mô tả working tree đã kiểm tra; chưa xác nhận commit nộp/LMS.
- Môi trường: Windows 11, Python 3.13.17, pytest 8.4.2 trong `.venv`.
- Lần kiểm tra: 03/12/2026, GMT+7; thời điểm đầy đủ, lệnh và SHA-256 code ở [environment.json](../../lab/results/environment.json).

## 2. Tóm tắt cách làm

[Code](../../lab/src/template.py) triển khai đủ 7 hàm cho M1–M5. Nguồn SQLite ghi các thay đổi vào WAL mô phỏng; replication slot xác định vị trí đọc CDC. Shipment và outbox được ghi trong một transaction. Router chuyển outbox thành message có topic theo aggregate type và key theo shipment. Consumer ghi sink trước khi commit offset của các partition đã chạm tới.

M3 dùng bốn broker/sink độc lập: merge không crash, merge có replay, append không crash và append có replay. Crash xảy ra sau lần xử lý thứ 4, trước commit offset. Khi chạy lại cùng consumer group, các message chưa commit được đọc lại.

Đây là các drill độc lập dùng chung khái niệm pipeline. M3 đọc file CDC được cấp, không phải lượt triển khai nối trực tiếp M1 → M2 → M3 trên một cụm thật. SQLite, broker, registry và WAL cục bộ không thay thế Postgres/Kafka/Debezium production.

## 3. Kết quả và bằng chứng

Các log bên dưới được tạo từ lệnh chạy thực tế, lưu nguyên output. Mọi lệnh trong [environment.json](../../lab/results/environment.json) đều trả exit code 0.

| Kiểm tra | Kết quả | Bằng chứng |
|---|---|---|
| FROZEN | 17/17 file khớp | [frozen.txt](../../lab/results/frozen.txt) |
| Smoke và số liệu M1/M3/M4/M5 | Không crash | [smoke-run.txt](../../lab/results/smoke-run.txt) |
| Core M1–M5 | 10 passed | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| Edge cases và FROZEN | 18 passed | [pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| Toàn bộ test, gồm nội dung gói bài | 33 passed | [pytest-all.txt](../../lab/results/pytest-all.txt) |

### M1 — Delete Visibility

Tạo slot ở LSN 0 trước khi insert seed. Sau đó cập nhật `LX-HOP-001` qua `IN_TRANSIT`, `DELIVERY_FAILED`, `COD_COLLECTED` và hard-delete `LX-DEL-001`.

Batch còn 9 shipment, không chứa shipment đã xóa và không thấy trạng thái `DELIVERY_FAILED`. CDC có một delete event với `before` là shipment bị xóa, `after=null`, cùng một tombstone `value=null`. Chuỗi trạng thái CDC của shipment chuyển trạng thái là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

Batch chỉ đọc trạng thái hiện tại, nên không tái dựng được dòng đã xóa hoặc các trạng thái đã bị cập nhật đè. CDC giữ lịch sử thay đổi. Tombstone phải được kiểm tra trước khi đọc `op` hay `after`. Bằng chứng: log smoke và hai test M1 trong log core.

### M2 — Transactional Outbox

`write_order_and_outbox_atomic` bao cả `insert_shipment` và `insert_outbox_event` bằng `with db.transaction()`. Tiêm `RuntimeError` sau khi ghi shipment khiến transaction ngoài rollback. Test xác nhận lượt thành công có một dòng ở mỗi bảng; lượt lỗi không có dòng ở cả hai bảng.

Router tạo topic `logix.outbox.event.Shipment`, key bằng `aggregateid`, giải mã payload JSON và đặt headers `event_id`, `event_type`. Ba sự kiện cùng shipment vào một partition, giữ thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`. Bằng chứng: ba test M2 trong log core; test router kiểm topic/key/partition/thứ tự, headers được đặt trực tiếp trong code.

Transaction bảo vệ cặp ghi trong database; việc publish qua broker vẫn có thể cần retry. Key giữ thứ tự theo shipment trong partition, không tạo thứ tự toàn cục giữa mọi shipment.

### M3 — Crash-and-Replay Proof

| Lượt chạy | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash sau 4 message rồi replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash sau 4 message rồi replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge replay khớp golden cả count, tổng tiền và checksum. Consumer dùng upsert/delete theo LSN; engine chặn cập nhật cũ và giữ watermark của delete để tránh hồi sinh dòng đã xóa. Tombstone không ghi sink nhưng vẫn được tính là message đã xử lý và được commit khi batch hoàn tất.

Append đã khác golden ngay khi không crash: thêm 7 dòng và 5.200.000 đồng do giữ các phiên bản cập nhật, đồng thời không xóa dòng cũ khi gặp delete. Riêng replay làm append tăng thêm **4 dòng và 3.050.000 đồng** so với append baseline. Vì vậy không quy toàn bộ sai lệch append/golden cho crash. `append_corrupted` so sánh với golden; `replay_extra_rows` so sánh với append baseline.

Offset tiếp theo lớn nhất của từng partition được giữ trong bộ nhớ. Chỉ commit sau khi toàn bộ batch ghi sink thành công. Khi crash, chưa offset nào được commit nên lượt sau đọc lại phần đã ghi. Merge lặp lại an toàn trong mô hình này; append thêm dòng trùng. Bằng chứng: log smoke, hai test M3 trong core và các test replay/append/tombstone/LSN trong log edge. Test crash ở mốc 2 và 8 là hai lượt proof độc lập, không phải bằng chứng hai lần crash liên tiếp trên cùng broker.

### M4 — Replication Slot Hygiene

Dừng connector, ghi 12 noise event rồi đo lag: **50.918 byte**, vượt ngưỡng 32.768 byte. Sau resume và heartbeat, lag bằng **0**. Drop slot rồi reclaim đưa retained WAL về **0**. Bằng chứng: log smoke và test M4 trong log core.

Noise nằm ngoài publication nhưng vẫn tạo WAL trong cùng nguồn. Slot chưa tiến lên làm WAL bị giữ lại. Heartbeat mô phỏng việc xác nhận vị trí mới khi connector hoạt động lại. Chỉ drop slot khi bỏ lượt CDC đó; production cần cân nhắc mất vị trí đọc và nhu cầu snapshot lại. Số byte là phép tính mô phỏng, không phải đo dung lượng WAL Postgres thật.

### M5 — Schema Evolution BACKWARD

| Schema thử | Tương thích | Version đăng ký | Lý do |
|---|---|---|---|
| v1 baseline | Có | 1 | Subject chưa có schema |
| v2 thêm `cod_fee_vnd`, default 0 | Có | 2 | Có default để đọc dữ liệu cũ |
| v3 thêm `customs_clearance_code` bắt buộc | Không | Không đăng ký | Không có default |
| v4 đổi type `cod_amount_vnd` từ int sang string | Không | Không đăng ký | Đổi type trường hiện có |

Chỉ gọi `register_raw` khi không có breaking field. Schema bị từ chối không làm tăng version; sau các lượt thử registry vẫn có hai version. Đây là tập quy tắc BACKWARD giản lược của đề, không phải đầy đủ quy tắc Avro hoặc kiểm tra transitive. Bằng chứng: log smoke ghi tên trường/lý do và hai test M5 trong log core.

### Tham khảo Docker/dbt

Không thực hiện phần stretch; chưa chạy cụm Docker/Postgres/Kafka/Debezium hoặc dbt thật.

## 4. Quyết định kỹ thuật

Chọn ghi sink trước và commit offset sau cả batch. Nếu commit trước khi ghi sink, crash có thể khiến message bị bỏ qua dù dữ liệu chưa được lưu. Thứ tự đã chọn tránh khoảng mất dữ liệu đó nhưng cho phép đọc trùng, vì vậy merge cần idempotent theo shipment/LSN. Batch lớn làm tăng lượng replay khi crash.

Sink và offset không nằm trong một distributed transaction. Kết quả khớp golden chứng minh tính lặp lại an toàn trên workload mô phỏng, không chứng minh end-to-end exactly-once trên hệ thống production. Registry và delete watermark cũng chỉ được giữ trong tiến trình mô phỏng.

## 5. Khó khăn và cách xử lý

Python hệ thống không tìm thấy pytest khi chạy `python -m pip show pytest`. Môi trường `.venv` của repo đã có đúng pytest 8.4.2; dùng `.venv/Scripts/python.exe` để chạy nhất quán thay vì thay dependency hoặc test.

Smoke ban đầu chỉ in cờ tóm tắt và thử schema v1 nên chưa đủ số liệu cho báo cáo. Đã bổ sung output JSON của M1/M3/M4 và chạy cả bốn schema trong smoke runner, sau đó chạy lại core, edge/FROZEN và toàn bộ test. Không phát hiện lỗi chức năng trong các lượt kiểm tra này.

## 6. Tự đánh giá và sử dụng AI

CP0–CP5 đạt các kiểm tra cục bộ được cấp. M3 có đủ bốn đối chứng và phân biệt phần sai lệch do append với phần tăng thêm do replay. Không tự quy đổi 33 test thành điểm chính thức; TA còn kiểm tra code và phần giải thích. Chưa có bằng chứng push/LMS hoặc vấn đáp.

Sử dụng OpenAI Codex để rà soát và hoàn thiện code, mở rộng smoke output, chạy kiểm thử, thu log và soạn báo cáo từ số liệu chạy thật. Code triển khai M1–M5 đã tồn tại trong working tree khi bắt đầu lượt hoàn thiện này. Kiểm chứng trong phiên hỗ trợ gồm FROZEN, smoke, core, edge và toàn bộ test; không tuyên bố người học đã tự chạy hoặc tự giải thích toàn bộ nội dung.

Thay đổi `docs/RULES.md` đã có sẵn và được giữ nguyên theo xác nhận của người dùng rằng đây là cập nhật chung. Không sửa engine, raw-data, test, checker hoặc manifest FROZEN. Bằng chứng được tạo ngày 03/12/2026, sau hạn mặc định ghi trong đề; chưa có thông tin gia hạn hoặc xác nhận phiên bản được chấm.

## 7. Tài liệu tham khảo

Chỉ dùng tài liệu và code trong repo: [checkpoint](../../docs/CHECKPOINTS.md), [bài tập](../../docs/exercises.md), [rubric](../../docs/RUBRIC.md), [quy định](../../docs/RULES.md), [cách nộp](../../docs/SUBMISSION.md), [engine mô phỏng](../../lab/src/pipeline_engine.py), [core test](../../lab/tests/autograder/test_lab.py) và [edge test](../../lab/tests/test_edge_cases.py). Không tham khảo lời giải supporter hoặc tài liệu web trong lượt hoàn thiện này.
