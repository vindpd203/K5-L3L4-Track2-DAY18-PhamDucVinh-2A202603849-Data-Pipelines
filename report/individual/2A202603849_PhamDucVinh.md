# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox, Crash/Replay)

## 1. Thông tin

- Họ và tên: Phạm Đức Vinh
- MSSV: 2A202603849
- Lớp: K5-L3L4
- Repo bài nộp: `K5-L3L4-Track2-DAY18-PhamDucVinh-2A202603849-Data-Pipelines`
- Commit được nộp: <!-- TODO: điền hash sau khi commit -->
- Môi trường: Windows 10 Pro (10.0.19045), Python 3.13.12, pytest 8.4.2 (venv `.venv`, cài từ `lab/config/requirements.txt`)

## 2. Tóm tắt cách làm

Toàn bộ code nằm trong `lab/src/template.py` (TODO 1–7); không sửa `pipeline_engine.py`, raw-data hay test. `check_frozen.py` báo `FROZEN OK: 17/17` trước và sau khi làm.

Luồng dữ liệu của bài:

1. **Nguồn (SourceDatabase, SQLite in-memory)** ghi `cod_shipments` và mỗi thay đổi được thêm vào bảng `wal_log` (mô phỏng WAL).
2. **CDC**: replication slot đọc WAL từ `confirmed_flush_lsn`, phát Debezium envelope (`op`, `before`, `after`, `lsn`) và tombstone (`value=None`) sau mỗi delete.
3. **Outbox**: ghi nghiệp vụ và `outbox_events` trong cùng một transaction; router chuyển bản ghi outbox thành message Kafka theo `aggregatetype`/`aggregateid`.
4. **Sink**: consumer đọc từ `LocalKafkaBroker` theo LSN, ghi vào `CodSinkTable` (merge = upsert idempotent có LSN guard; append = INSERT mù), rồi mới commit offset (at-least-once).

M3 dùng bốn lượt đối chứng: merge không crash (golden), merge crash + replay, append không crash (baseline), append crash + replay.

**Giới hạn mô phỏng:** WAL, replication slot, Kafka broker và Schema Registry đều là mô hình Python/SQLite trong RAM. Không có Postgres logical decoding, Debezium connector hay Kafka thật; partition chọn bằng MD5 của key, offset lưu trong dict. Các con số dưới đây chứng minh *logic* chứ không đo hiệu năng hay hành vi mạng thật.

## 3. Kết quả và bằng chứng

Code: [`lab/src/template.py`](../../lab/src/template.py). Log:

- [`lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) — `python lab/tools/test_lab.py lab/tests/autograder -q` → **10 passed**
- [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) — `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` → **18 passed**

Số liệu dưới đây lấy từ việc gọi trực tiếp các hàm trong `template.py` trên máy.

### M1 — Delete Visibility

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (nằm trong 10 passed).

Quan sát:

- Nightly batch (`extract_nightly_batch(since_ts_ms=0)`) trả về 9 vận đơn: `LX-1001…LX-1008` và `LX-HOP-001`. **Không có `LX-DEL-001`** → `batch_saw_delete = False`.
- Trong batch, `LX-HOP-001` chỉ còn trạng thái cuối `COD_COLLECTED` → `batch_saw_intermediate_failed = False`.
- CDC (`read_cdc_events("logix_m1_slot", include_tombstones=True)`) cho chuỗi trạng thái của `LX-HOP-001`: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`, có **1 sự kiện `op="d"`** và **1 tombstone** `{"key": "LX-DEL-001", "value": None}` cho vận đơn bị xóa.

Giải thích: batch là ảnh chụp trạng thái hiện tại, dòng đã xóa không còn để SELECT và các trạng thái trung gian bị ghi đè. CDC đọc log thay đổi nên giữ được cả lịch sử lẫn delete. Slot phải được tạo **trước** khi insert, nếu không các sự kiện insert ban đầu nằm trước vị trí slot. Khi lọc sự kiện phải kiểm `isinstance(e["value"], dict)` trước khi đọc `op`, vì tombstone có `value=None`.

### M2 — Transactional Outbox

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`.

Quan sát:

- Ghi thành công: `cod_shipments` có 1 dòng, `outbox_events` có 1 dòng, hàm trả `True`.
- `fail_after_order=True`: ném `RuntimeError("Simulated mid-tx failure")` sau khi insert vận đơn; **cả hai bảng đều 0 dòng** vì `db.transaction()` ROLLBACK toàn bộ.
- Routing: bản ghi outbox của `LX-T-1` đi vào topic `logix.outbox.event.Shipment`, key `LX-T-1`, headers `{"event_id": "evt-1", "event_type": "ShipmentCreated"}`; payload được `json.loads` lại thành dict.

Giải thích: `insert_shipment` và `insert_outbox_event` bên trong engine cũng mở `transaction()`, nhưng engine nhận ra đang ở trong transaction (`_in_tx`) nên không mở/commit lồng nhau — vì vậy cả hai lệnh thuộc cùng một transaction ngoài. Dùng `aggregateid` làm key giúp mọi sự kiện của một vận đơn rơi vào cùng partition, giữ thứ tự theo từng vận đơn.

### M3 — Crash-and-Replay Proof

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`. Dữ liệu: `lab/raw-data/logix_cod_events.jsonl` (14 dòng, gồm 1 delete + 1 tombstone của `LX-2003` và 1 bản retry trùng của `LX-2002`), topic `logix.public.cod_shipments` 6 partition, `crash_after_n = 4`.

| Lượt | Sink | Crash? | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden | merge | không | 5 | 2.650.000 | `f5f29671…98fa56` |
| 2. Merge replay | merge | sau 4 msg, replay | 5 | 2.650.000 | `f5f29671…98fa56` |
| 3. Append baseline | append | không | 12 | 7.850.000 | `36500a95…b17a9` |
| 4. Append replay | append | sau 4 msg, replay | 16 | 10.900.000 | `dee53df5…4b65b` |

- `merge_matches_golden = True`: số dòng, tổng tiền và SHA-256 trùng khớp hoàn toàn với golden.
- `append_corrupted = True`, `replay_extra_rows = 4`.

**Phân biệt hai nguồn sai số:**

- *Sai số do kiểu sink append* (lượt 3 so với lượt 1): 12 − 5 = **7 dòng thừa**, +5.200.000 VND. Append ghi mọi lần cập nhật thành dòng mới và không xử lý được delete, nên lệch ngay cả khi không crash.
- *Sai số tăng thêm do replay* (lượt 4 so với lượt 3): 16 − 12 = **4 dòng**, +3.050.000 VND. Đây đúng là 4 thông điệp đã ghi vào sink trước khi crash nhưng chưa commit offset, nên được đọc lại và ghi lần nữa.

Nếu chỉ so lượt 4 với golden (16 so với 5) sẽ quy nhầm cả 11 dòng cho replay.

Merge chịu được replay vì `upsert_shipment` là idempotent theo `shipment_id` và có LSN guard (`WHERE excluded.last_lsn >= last_lsn`), còn `delete_shipment` lưu delete watermark để sự kiện cũ được replay không làm “sống lại” dòng đã xóa.

### M4 — Replication Slot Hygiene

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`.

Quan sát (`noise_writes=12`, mỗi lần 4096 byte, ngưỡng 32.768 byte):

- Tạm dừng connector rồi ghi tải ngoài publication: `lag_while_paused_bytes = 50.918` > 32.768 → `alert_triggered = True`.
- Phục hồi A: `resume_connector` + `emit_heartbeat` → `lag_after_heartbeat_bytes = 0`.
- Phục hồi B: `drop_replication_slot` + `reclaim_wal` → `retained_wal_after_drop_bytes = 0`.

Giải thích: slot tạm dừng vẫn giữ `confirmed_flush_lsn` cũ nên WAL phía sau không được giải phóng. Tải ghi vào bảng không thuộc publication làm WAL tăng nhưng connector không có sự kiện nào để xác nhận; heartbeat tạo một sự kiện thuộc publication giúp đẩy `confirmed_flush_lsn` lên. Drop slot chỉ dùng khi dừng CDC lâu dài, vì sau đó connector mất vị trí đọc và cần snapshot lại.

### M5 — Schema Evolution BACKWARD

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`. Dữ liệu: `lab/raw-data/schema_versions.json`.

| Schema | compatible | registered_version | breaking_fields | Lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | – | subject chưa có schema |
| v2_additive_with_default | True | 2 | – | trường mới có default |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | trường bắt buộc mới không có default |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | đổi type `int` → `string` |

Version chỉ tăng khi schema được chấp nhận (sau v3, v4 registry vẫn ở version 2). Đây là bộ quy tắc BACKWARD giản lược của lab, không bao gồm các quy tắc Avro khác (xóa trường, union, alias, promotion kiểu…).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Chỉ đọc cấu hình trong `docs/references/docker`, không chạy cụm thật.

- `docker-compose.yml`: Postgres 18 bật `wal_level=logical` (bắt buộc cho logical decoding) và `max_slot_wal_keep_size=2GB` — giới hạn WAL một slot được giữ, là lớp bảo vệ production cho đúng sự cố mô phỏng ở M4. Kafka `apache/kafka:4.3.0` chạy KRaft, không có ZooKeeper.
- `debezium-postgres-connector.json`: `topic.prefix=logix` (tạo topic `logix.public.cod_shipments` như M3), `plugin.name=pgoutput`, `slot.name=logix_cod_slot`, `publication.name=logix_pub`; `tombstones.on.delete=true` tương ứng tombstone ở M1; `heartbeat.action.query` ghi vào `debezium_heartbeat` tương ứng `emit_heartbeat` ở M4; `signal.data.collection` dùng cho incremental snapshot (DBLog). SMT `EventRouter` dùng `aggregateid` làm key, route theo `aggregatetype` sang `logix.outbox.event.${routedByValue}` — giống `route_outbox_event` ở M2.
- `dbt_fct_cod_settlement.sql`: incremental `merge` với `unique_key='shipment_id'` là phiên bản warehouse của merge sink M3. Model lọc `where op is not null` để bỏ tombstone trước `row_number()`, nếu không dòng tombstone (không có LSN/op) có thể làm sai xếp hạng hoặc ghi đè dữ liệu. `on_schema_change='append_new_columns'` chỉ thêm cột mới mà không xóa/đổi cột cũ, khớp với kiểu tiến hóa schema an toàn ở M5 (v2).

## 4. Quyết định kỹ thuật

**Commit offset chỉ sau khi cả batch đã ghi xong vào sink, không đặt trong `finally`.**

- Đầu vào: danh sách message chưa commit theo thứ tự LSN; đầu ra: số message đã xử lý, sink đã cập nhật, offset mới cho mỗi partition đã chạm (`max_offset + 1`).
- Nếu commit trong `finally` hoặc trước khi ghi sink, khi crash ở message thứ 4 offset sẽ vượt qua các message chưa ghi xong → mất dữ liệu (at-most-once). Đặt commit sau vòng lặp chấp nhận đọc lại (at-least-once), và trả giá đó bằng sink idempotent (merge). Đánh đổi: append sink bị nhân dòng như M3 cho thấy.
- Production: Kafka consumer thường dùng `enable.auto.commit=false` và commit thủ công sau khi ghi sink; exactly-once thật cần transaction Kafka hoặc sink idempotent/upsert như dbt merge. Trong engine mô phỏng, offset chỉ là một dict và crash là exception, nên không thể hiện được các lỗi như rebalance hay commit thất bại.

Ngoài ra, `run_crash_and_replay_proof` tạo broker và sink **mới cho từng lượt** để bốn lượt không dùng chung offset hay dữ liệu sink, đảm bảo phép so sánh là công bằng.

## 5. Khó khăn và cách xử lý

<!-- TODO: tự ghi lỗi thực tế bạn gặp (nếu có) khi đọc/chạy lại code. -->

Các điểm dễ sai đã được kiểm tra khi làm:

- Tombstone `value=None`: kiểm tra trước khi đọc `op` ở cả M1 và consumer M3; test edge chạy qua tombstone của `LX-2003` không lỗi.
- Transaction lồng nhau ở M2: đọc `SourceDatabase.transaction()` để xác nhận các lệnh insert bên trong không tự commit riêng; kiểm lại bằng trường hợp `fail_after_order=True` cho 0 dòng ở cả hai bảng.
- Append và delete: append sink không gọi `delete_shipment` (engine sẽ báo lỗi nếu mode không phải merge), nên sự kiện `op="d"` được bỏ qua ở mode append.

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Trạng thái | Bằng chứng |
|---|---:|---|---|
| M1 Delete Visibility | 15 | Đạt | test m1 pass, số liệu mục 3 |
| M2 Transactional Outbox | 20 | Đạt | test m2 pass, rollback 0/0 dòng |
| M3 Crash-and-Replay | 35 | Đạt cả hai tiêu chí | merge = golden (5 / 2.650.000 / cùng SHA-256); append 12 → 16 |
| M4 Slot Hygiene | 15 | Đạt | lag 50.918 > 32.768; 0; 0 |
| M5 Schema BACKWARD | 15 | Đạt | v1, v2 nhận; v3, v4 từ chối có tên trường |

Tổng 10/10 autograder và 18/18 test biên/FROZEN. Chưa đạt: không có (phần Docker/dbt chỉ đọc, không chạy).

 <!-- TODO: ghi những gì bạn tự đọc lại, tự chạy lại và tự giải thích được (ví dụ chạy lại từng lệnh -k m1..m5, đối chiếu số liệu bảng M3 với output). -->

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/RUBRIC.md`, `docs/references/README.md`, `docs/references/docker/*`.
- PostgreSQL — Logical Decoding Concepts: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
- Debezium — Outbox Event Router: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
