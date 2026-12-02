# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trần Thanh Long
- MSSV: 2A202603674
- Lớp: L3 Track 2
- Repo bài nộp: https://github.com/Monstucture/K5-L3L4-Track2-DAY18-TranThanhLong-2A202603674-Data-Pipelines
- Commit được nộp: 
- Python, hệ điều hành và phiên bản dependency thực tế: python 3.12.10, Windows 11, dependency pytest-8.4.2, pluggy-1.7.0

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 2 test M1 (8 deselected): **2 passed** 
- Log: [`../../lab/results/pytest-m1.txt`](../../lab/results/pytest-m1.txt)
- Commit: `dc46579b046c6132065ffc0f21f56bee636d513b`

Tạo slot `logix_m1_slot` tại LSN 0 trước khi nạp dữ liệu, insert 10 vận đơn seed, cập nhật `LX-HOP-001` qua `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, rồi hard-delete `LX-DEL-001` (ts `1764664000000`). Sau đó đọc hai luồng: `extract_nightly_batch(since_ts_ms=0)` và `read_cdc_events("logix_m1_slot", include_tombstones=True)`.

- Batch là một lần `SELECT` trạng thái hiện tại của bảng. Dòng `LX-DEL-001` đã bị `DELETE` vật lý nên không còn để đọc; downstream chỉ dùng batch sẽ giữ mãi vận đơn này. Ba lần cập nhật của `LX-HOP-001` ghi đè lên cùng một dòng, nên batch chỉ thấy `COD_COLLECTED` và mất hẳn trạng thái `DELIVERY_FAILED` (lần giao thất bại, quan trọng với đối soát COD).
- CDC đọc WAL theo thứ tự LSN từ slot, nên mỗi thay đổi là một sự kiện riêng: có đủ 4 trạng thái của `LX-HOP-001` theo đúng thứ tự, có sự kiện delete mang ảnh `before` của dòng bị xóa, và theo sau là tombstone (`value=None`) để Kafka log compaction xóa key `LX-DEL-001`.
- Khi lọc, phải kiểm tra `isinstance(e["value"], dict)` trước khi đọc `e["value"]["op"]` vì tombstone có `value=None`.

### M2 — Transactional Outbox

Hàm `write_order_and_outbox_atomic` ghi vận đơn vào `cod_shipments` và bản ghi sự kiện vào `outbox_events` trong cùng một khối `with db.transaction():`. Hàm `route_outbox_event` mô phỏng Debezium Outbox Event Router: đọc bản ghi outbox và produce sang Kafka.

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 3 test M2 (7 deselected): **3 passed** 
- Log: [`../../lab/results/pytest-m2.txt`](../../lab/results/pytest-m2.txt)
- Commit: `3dc289e929c146e6a418633fe76bd73892357603`

- Ghi song song ghi order và gửi sự kiện là hai thao tác tách rời, crash ở giữa sẽ để lại order mà không có sự kiện, khiến downstream (đối soát COD) không biết vận đơn tồn tại. Outbox đặt sự kiện thành một dòng trong cùng database, cùng transaction với order, nên hai lần ghi cùng commit hoặc cùng rollback. Test rollback chứng minh điều này: lỗi xảy ra sau khi order đã insert nhưng cả hai bảng vẫn rỗng.
- Transaction lồng nhau `insert_shipment` và `insert_outbox_event` tự mở `with self.transaction()` bên trong; khi đã có transaction ngoài, chúng tham gia transaction đó thay vì tự commit. Vì vậy bắt buộc phải bọc bằng `with db.transaction():` ở ngoài. Nếu gọi `db.transaction()` mà không dùng `with`, `insert_shipment` sẽ tự commit và order vẫn còn sau lỗi (lỗi tôi đã gặp ở bản đầu: `assert 1 == 0`).
- Kafka chỉ đảm bảo thứ tự trong một partition, và partition được chọn bằng hash của key. Dùng `aggregateid` (mã vận đơn) làm key nên mọi sự kiện của một vận đơn vào cùng partition, consumer không bao giờ thấy `COD_COLLECTED` trước `CREATED`. Nếu dùng `event_id` làm key, 3 sự kiện sẽ rải ra nhiều partition và có thể bị đảo thứ tự.

### M3 — Crash-and-Replay Proof



- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 3 test M2 (7 deselected): **3 passed** 
- Log: [`../../lab/results/pytest-m3.txt`](../../lab/results/pytest-m3.txt)
- Commit: `3dc289e929c146e6a418633fe76bd73892357603`

### M4 — Replication Slot Hygiene

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Lag vượt 32.768 byte; heartbeat đưa lag về 0; drop slot và reclaim đưa retained WAL về 0.

### M5 — Schema Evolution BACKWARD

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: v1 và v2 được chấp nhận; v3 và v4 bị từ chối với lý do và tên trường cụ thể.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Nếu đọc phần tham khảo, giải thích publication, replication slot, Outbox Event Router và dbt đối chiếu với engine của Lab 18. Không cần nộp log pytest stretch; nếu bỏ qua, ghi rõ.

## 4. Quyết định kỹ thuật

Chọn một quyết định ảnh hưởng kết quả, giải thích đầu vào/đầu ra và đánh đổi. Phân biệt khái niệm production với phần engine mô phỏng.

## 5. Khó khăn và cách xử lý

Ghi lỗi thực tế, cách tái hiện, sửa đổi và kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt. Ghi công cụ AI, mục đích sử dụng và việc bạn đã tự kiểm chứng.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
