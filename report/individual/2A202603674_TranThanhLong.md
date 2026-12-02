# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Trần Thanh Long
- MSSV: 2A202603674
- Lớp: L3 Track 2
- Repo bài nộp: https://github.com/Monstucture/K5-L3L4-Track2-DAY18-TranThanhLong-2A202603674-Data-Pipelines
- Commit được nộp: `9b4adfbc5926e7667486b2b69d4a11ded34ba50f`
- Python, hệ điều hành và phiên bản dependency thực tế: python 3.12.10, Windows 11, dependency pytest-8.4.2, pluggy-1.7.0

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 2 test M1 (8 deselected): **2 passed** 
- Log: [`../../lab/results/pytest-m1.txt`](../../lab/results/pytest-m1.txt)
- Commit: `9b4adfbc5926e7667486b2b69d4a11ded34ba50f`

Tạo slot `logix_m1_slot` tại LSN 0 trước khi nạp dữ liệu, insert 10 vận đơn seed, cập nhật `LX-HOP-001` qua `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, rồi hard-delete `LX-DEL-001` (ts `1764664000000`). Sau đó đọc hai luồng: `extract_nightly_batch(since_ts_ms=0)` và `read_cdc_events("logix_m1_slot", include_tombstones=True)`.

- Batch là một lần `SELECT` trạng thái hiện tại của bảng. Dòng `LX-DEL-001` đã bị `DELETE` vật lý nên không còn để đọc; downstream chỉ dùng batch sẽ giữ mãi vận đơn này. Ba lần cập nhật của `LX-HOP-001` ghi đè lên cùng một dòng, nên batch chỉ thấy `COD_COLLECTED` và mất hẳn trạng thái `DELIVERY_FAILED` (lần giao thất bại, quan trọng với đối soát COD).
- CDC đọc WAL theo thứ tự LSN từ slot, nên mỗi thay đổi là một sự kiện riêng: có đủ 4 trạng thái của `LX-HOP-001` theo đúng thứ tự, có sự kiện delete mang ảnh `before` của dòng bị xóa, và theo sau là tombstone (`value=None`) để Kafka log compaction xóa key `LX-DEL-001`.
- Khi lọc, phải kiểm tra `isinstance(e["value"], dict)` trước khi đọc `e["value"]["op"]` vì tombstone có `value=None`.

### M2 — Transactional Outbox

Hàm `write_order_and_outbox_atomic` ghi vận đơn vào `cod_shipments` và bản ghi sự kiện vào `outbox_events` trong cùng một khối `with db.transaction():`. Hàm `route_outbox_event` mô phỏng Debezium Outbox Event Router: đọc bản ghi outbox và produce sang Kafka.

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 3 test M2 (7 deselected): **3 passed** 
- Log: [`../../lab/results/pytest-m2.txt`](../../lab/results/pytest-m2.txt)
- Commit: `9b4adfbc5926e7667486b2b69d4a11ded34ba50f`

- Ghi song song ghi order và gửi sự kiện là hai thao tác tách rời, crash ở giữa sẽ để lại order mà không có sự kiện, khiến downstream (đối soát COD) không biết vận đơn tồn tại. Outbox đặt sự kiện thành một dòng trong cùng database, cùng transaction với order, nên hai lần ghi cùng commit hoặc cùng rollback. Test rollback chứng minh điều này: lỗi xảy ra sau khi order đã insert nhưng cả hai bảng vẫn rỗng.
- Transaction lồng nhau `insert_shipment` và `insert_outbox_event` tự mở `with self.transaction()` bên trong; khi đã có transaction ngoài, chúng tham gia transaction đó thay vì tự commit. Vì vậy bắt buộc phải bọc bằng `with db.transaction():` ở ngoài. Nếu gọi `db.transaction()` mà không dùng `with`, `insert_shipment` sẽ tự commit và order vẫn còn sau lỗi (lỗi tôi đã gặp ở bản đầu: `assert 1 == 0`).
- Kafka chỉ đảm bảo thứ tự trong một partition, và partition được chọn bằng hash của key. Dùng `aggregateid` (mã vận đơn) làm key nên mọi sự kiện của một vận đơn vào cùng partition, consumer không bao giờ thấy `COD_COLLECTED` trước `CREATED`. Nếu dùng `event_id` làm key, 3 sự kiện sẽ rải ra nhiều partition và có thể bị đảo thứ tự.

### M3 — Crash-and-Replay Proof

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 2 test M3 (8 deselected): **2 passed** 
- Log: [`../../lab/results/pytest-m3.txt`](../../lab/results/pytest-m3.txt)
- Commit: `9b4adfbc5926e7667486b2b69d4a11ded34ba50f`

- Theo luật at least 1 ghi sink trước rồi mới commit offset, crash giữa chừng không làm mất sự kiện, nhưng các sự kiện đã ghi mà chưa commit sẽ được đọc lại. Đảo thứ tự ghi có thể gây mất dữ liệu
- Merge sink chịu được replay `upsert_shipment` ghi đè theo `shipment_id` với điều kiện LSN tăng dần, và `delete_shipment` lưu watermark LSN xóa. Replay 4 sự kiện đầu chỉ ghi lại đúng giá trị cũ, không làm sự kiện cũ đè sự kiện mới, cũng không làm sống lại `LX-2003` đã bị xóa. Kết quả giống golden cả số dòng, tổng COD và SHA-256.
- Append sink bị hỏng `append_shipment` là INSERT mù, mỗi lần replay thêm một dòng mới. 4 thông điệp replay tạo ra đúng 4 dòng trùng làm tổng COD tăng thêm 3.050.000 đồng.
- Tombstone (`value=None`) được bỏ qua khi ghi sink nhưng vẫn được đếm và commit offset, nên không bị đọc lại mãi.


### M4 — Replication Slot Hygiene

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 1 test M4 (9 deselected): **1 passed** 
- Log: [`../../lab/results/pytest-m4.txt`](../../lab/results/pytest-m4.txt)
- Commit: `9b4adfbc5926e7667486b2b69d4a11ded34ba50f`

Tạo slot `logix_cod_slot` tại LSN 0, `pause_connector` (slot vẫn tồn tại nhưng không ai đọc), rồi `write_noise_events(12)` ghi 12 dòng vào bảng `audit_noise` — bảng ko nằm trong publication CDC nhưng vẫn sinh WAL trên cùng cluster.
Đo lag bằng `get_slot_lag_bytes`, so với ngưỡng cảnh báo 32.768 byte. Sau đó thử hai cách phục hồi.

- WAL phình replication slot giữ `confirmed_flush_lsn`; server không được xóa WAL sau vị trí đó vì slot có thể còn cần. Khi connector dừng, LSN không tiến, nên mọi WAL mới bị giữ lại. 12 lần ghi khoảng 4 KB mỗi lần đẩy lag lên 50.918 byte, vượt ngưỡng 32.768. Ở production, tình trạng này kéo dài có thể làm đầy ổ đĩa và dừng database nguồn.
- Phục hồi A — heartbeat khi connector chạy lại nhưng bảng được theo dõi không có thay đổi, slot vẫn không tiến được qua đoạn WAL nhiễu. `emit_heartbeat` ghi vào bảng `debezium_heartbeat` (thuộc publication) và đẩy `confirmed_flush_lsn` lên LSN của heartbeat, nên lag về 0. Đây là vai trò của `heartbeat.action.query` trong Debezium.
- Phục hồi B khi connector dừng lâu dài, cách an toàn là xóa slot để không còn gì giữ WAL, dọn WAL cũ: 13 bản ghi WAL (12 noise + 1 heartbeat) được thu hồi, retained WAL từ 51.087 byte về 0. Đánh đổi: khi bật lại connector phải tạo slot mới và snapshot lại vì phần lịch sử đã mất.

### M5 — Schema Evolution BACKWARD

- Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v`
- Kết quả: pytest thu thập 10 item trong `test_lab.py`, chọn 2 test M5 (8 deselected): **2 passed** (`test_m5_schema_backward_accepts_additive_column_with_default`, `test_m5_schema_backward_rejects_required_column_without_default_and_type_change`)
- Log: [`../../lab/results/pytest-m5.txt`](../../lab/results/pytest-m5.txt)
- Commit: `9b4adfbc5926e7667486b2b69d4a11ded34ba50f`

Sau 4 lần kiểm tra, registry chỉ có 2 phiên bản (v1, v2); v3 và v4 bị từ chối, không được đăng ký.

- BACKWARD nghĩa là consumer dùng schema **mới** phải đọc được dữ liệu do producer ghi bằng schema **cũ**. Dữ liệu cũ trong Kafka không được ghi lại, nên mọi thay đổi phải để consumer mới tự xử lý được bản ghi cũ.
- V2 Bản ghi cũ không có `cod_fee_vnd`, consumer mới điền `default = 0`.
- V3 bị từ chối bản ghi cũ không có `customs_clearance_code`, trường lại bắt buộc và không có default, nên consumer mới không có giá trị để điền và giải mã thất bại.
- V4 bị từ chối  dữ liệu cũ lưu `cod_amount_vnd` dạng `int`, consumer mới chờ `string`; đổi kiểu làm hỏng việc đọc, đặc biệt nguy hiểm vì đây là số tiền thu hộ.
- Schema bị từ chối không được đăng ký, nên lần kiểm tra sau vẫn so với phiên bản hợp lệ cuối cùng (v2), không bị một schema hỏng làm lệch.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua

## 4. Quyết định kỹ thuật

**Quyết định: consumer ghi sink trước, commit offset sau (at-least-once) và dựa vào sink idempotent (merge/upsert theo LSN) để chịu replay.**

- **Đầu vào:** 14 thông điệp CDC trong `logix_cod_events.jsonl` (6 `c`, 6 `u`, 1 `d`, 1 tombstone), đọc theo thứ tự LSN bằng `poll_ordered_by_lsn`.
- **Cách làm:** trong `consume_batch_with_sink`, mỗi thông điệp được ghi vào sink trước; chỉ khi cả batch xong mới `commit_offset(offset + 1)` cho từng partition. Crash giả lập (`SimulatedCrashError`) xảy ra **trước** khi commit, nên lần chạy sau đọc lại từ offset cũ.
- **Đầu ra:** merge sink sau crash + replay khớp golden (5 dòng, 2.650.000 đồng, cùng SHA-256); append sink tăng từ 12 lên 16 dòng (+3.050.000 đồng).
- **Đánh đổi:**
  - Commit trước, ghi sau (at-most-once) thì không trùng nhưng crash sẽ **mất** sự kiện — với tiền thu hộ COD, mất sự kiện tệ hơn trùng sự kiện vì khó phát hiện.
  - At-least-once không mất dữ liệu nhưng **chắc chắn có trùng** khi replay, nên sink bắt buộc phải idempotent. Merge sink làm được nhờ khóa `shipment_id`, điều kiện LSN tăng dần và watermark xóa (không làm sống lại `LX-2003`). Append sink không làm được nên bị hỏng.
  - Exactly-once (transaction Kafka + ghi sink và offset trong cùng transaction) loại bỏ trùng lặp nhưng phức tạp và phụ thuộc hạ tầng; với sink upsert thì at-least-once + idempotent đã cho kết quả cuối đúng.
- **Production và mô phỏng:**
  - Production: Debezium đọc WAL Postgres qua replication slot, Kafka thật với consumer group commit offset lên broker, sink là kho dữ liệu dùng `MERGE`/upsert.
  - Lab: `SourceDatabase` (SQLite) mô phỏng WAL bằng bảng `wal_log`; `LocalKafkaBroker` là broker trong bộ nhớ, partition theo hash của key, offset lưu trong dict; `CodSinkTable` là SQLite in-memory. Crash là exception do code ném ra, không phải tiến trình chết thật; không có mạng, không có rebalance consumer group, không có transaction Kafka.

## 5. Khó khăn và cách xử lý

| # | Lỗi thực tế | Cách tái hiện | Sửa | Kiểm tra lại |
|---|---|---|---|---|
| 1 | TODO 2 gọi `transaction = db.transaction()` không dùng `with`, rồi `transaction.commit()`. `transaction()` là context manager nên không có `BEGIN`; `insert_shipment` tự commit order. | `-k m2`: test rollback lỗi `assert 1 == 0` (order vẫn còn sau lỗi). | Bọc hai lần ghi trong `with db.transaction():`; transaction con bên trong tham gia transaction ngoài nên cùng rollback. | 2 test outbox atomic PASSED. |
| 2 | TODO 2 gọi `insert_outbox_event(event_id=..., aggregate_type=...)` nhưng engine nhận **một dict** với khóa `id`, `aggregatetype`, `aggregateid`, `type`, `payload`. | `TypeError: unexpected keyword argument 'event_id'`. | Truyền dict đúng khóa. | Test commit PASSED. |
| 3 | TODO 3 vẫn là placeholder `placeholder.topic`. | Test router lỗi `assert all(m.topic == ...)` tại dòng 74. | `broker.produce` tới `{prefix}.outbox.event.{aggregatetype}`, key = `aggregateid`, value = `json.loads(payload)`, headers `event_id`/`event_type`. | 3/3 test M2 PASSED. |
| 4 | TODO 4 truyền cả dict `after` vào `upsert_shipment`/`append_shipment` (hàm nhận 5 tham số riêng) và gọi `broker.commit_offsets` (không tồn tại, engine chỉ có `commit_offset` cho từng partition). Ngoài ra tombstone `continue` trước bước kiểm tra crash. | `TypeError` ở thông điệp đầu tiên; sau đó `AttributeError` khi commit. | Tách `shipment_id, depot_id, cod_amount_vnd, status, lsn`; commit từng partition; đếm và kiểm tra crash cho mọi thông điệp kể cả tombstone. | `-k m3` 2 passed; edge test tombstone-only và multiple-crashes PASSED. |
| 5 | TODO 6 gọi `pause_connector()`, `resume_connector()`, `emit_heartbeat()` thiếu `slot_name`, và dùng `measure_wal_lag_bytes` (không tồn tại). Sau khi drop slot lại đo lag của slot — luôn ra 0 vì slot không còn, không chứng minh WAL đã được thu hồi. | `TypeError: pause_connector() missing 1 required positional argument: 'slot_name'`. | Truyền `"logix_cod_slot"`, dùng `get_slot_lag_bytes`; sau drop + reclaim đo `total_retained_wal_bytes()`. | `-k m4` 1 passed (lag 50.918 → 0, retained WAL 0). |
| 6 | Log lưu bằng `Tee-Object` trên Windows PowerShell 5.1 được ghi dạng UTF-16, Git coi là file nhị phân (`Bin`). | `git show --stat` hiện `Bin 0 -> 1484 bytes`. | Chạy lại toàn bộ lệnh test với `Out-File -Encoding utf8` (commit `9b4adfb`); nội dung log không bị sửa tay. | Log m1–m5, core, edge đều là UTF-8; dòng cuối lần lượt 2/3/2/1/2 passed, core `10 passed`, edge `18 passed`. |

## 6. Tự đánh giá và sử dụng AI

**Đối chiếu với `docs/RUBRIC.md`:**

| CP | Điểm tối đa | Bằng chứng | Tự đánh giá |
|---|---:|---|---|
| CP1 / M1 — Delete Visibility | 15 | `pytest-m1.txt` (2 passed); batch không thấy `LX-DEL-001` và `DELIVERY_FAILED`; CDC có 1 delete, 1 tombstone, đủ 4 trạng thái | Đạt |
| CP2 / M2 — Transactional Outbox | 20 | `pytest-m2.txt` (3 passed); commit ghi cả hai bảng, lỗi thì cả hai rỗng, routing đúng topic/key/headers | Đạt |
| CP3 / M3 — Crash-and-Replay | 35 | `pytest-m3.txt` (2 passed); merge khớp golden 5 dòng / 2.650.000 đồng / cùng SHA-256; append 12 → 16 | Đạt (cả hai tiêu chí crash/replay) |
| CP4 / M4 — Slot Hygiene | 15 | `pytest-m4.txt` (1 passed); lag 50.918 > 32.768, heartbeat → 0, drop + reclaim → 0 | Đạt |
| CP5 / M5 — Schema BACKWARD | 15 | `pytest-m5.txt` (2 passed); v1, v2 chấp nhận; v3 từ chối `customs_clearance_code`, v4 từ chối `cod_amount_vnd` | Đạt |

Toàn bộ ([`pytest-core.txt`](../../lab/results/pytest-core.txt), [`pytest-edge.txt`](../../lab/results/pytest-edge.txt)): `lab/tests/autograder` **10 passed**; `test_edge_cases.py` + `test_frozen.py` **18 passed**; `check_frozen.py`: `FROZEN OK: 17/17`. Không sửa engine, raw-data, test hay checksum.

**Sử dụng AI:**

- **Công cụ:** Claude Code (model Claude Opus 5.5) trong ứng dụng Claude desktop.
- **Mục đích:**
  - Viết TODO 1 (`run_delete_visibility_drill`) và TODO 3 (`route_outbox_event`).
  - Review và chỉ ra lỗi trong code tôi viết cho TODO 2, 4, 6 (bảng ở mục 5), đề xuất bản sửa.
  - Gợi ý code cho TODO 5 (`run_crash_and_replay_proof`) và TODO 7 (`check_schema_evolution_backward`).
  - Giải thích các test M2, M3 và soạn nháp phần giải thích trong báo cáo.
- **Tự kiểm chứng:**
  - Chạy lại từng milestone bằng `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "mX" -v` và lưu log vào `lab/results`.
  - Chạy bộ test tổng, test biên và `check_frozen.py` trước khi nộp.
  - Đối chiếu các số trong báo cáo (lag, số dòng, tổng COD, SHA-256, lý do từ chối schema) với output thật của hàm, không chép số mẫu của đề.

## 7. Tài liệu tham khảo
