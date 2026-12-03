# Báo cáo cá nhân — Lab 19: Lakehouse và quản lý dữ liệu AI có phiên bản

## 1. Thông tin

- **Họ và tên:** Phạm Nguyên Vũ
- **MSSV:** 2A202603436
- **Lớp:** K5 · L3/L4 · Track 2 · Day 19
- **Repo bài nộp:** `https://github.com/phamvu65/K5-L3L4-Track2-DAY19-PhamNguyenVu-2A202603436-Lakehouse-AI-Data`
- **Commit được nộp:** Nhánh `main` (commit hoàn thiện bài làm kế tiếp commit starter `928a42e`)
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Python: `3.14.0` (chạy trong `.venv`)
  - Hệ điều hành: `Windows-11-10.0.26300-SP0`
  - Dependency: `numpy==2.0.2`, `pytest==8.4.2`

---

## 2. Tóm tắt cách làm

Trong Lab 19, tôi hoàn thiện đủ 7 hàm TODO (5 Milestone Core + Stretch S1) trong [`lab/src/template.py`](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN mà không chỉnh sửa bất kỳ file khóa nào trong `lab/config/FROZEN.sha256`:

- **Ghim hợp đồng tái lập & Time Travel (M1):** Tạo `run_manifest.json` ghim đồng thời `run_id`, `table`, `snapshot_id`, `model_id`, `dimension`, `prompt_version`, `index_version`; nạp corpus v1, cập nhật v2 rồi đọc lại `snap_v1` từ manifest trên đĩa mà không rollback con trỏ `current_snapshot_id`.
- **Phân tách Direct Path và Catalog (M2):** Đối chiếu `DirectPathTableReader` (chỉ đọc từ `metadata.json`, ném `PermissionError` khi ghi) với `LocalIcebergCatalog` (điều phối commit nguyên tử qua khóa file `_catalog_lock`, `compare_and_swap` và `os.replace`).
- **Xóa logic vs. xóa vật lý (M3):** Tách chunk thu hồi `CHUNK-RECALL-01` thành commit riêng để quan sát rõ 3 pha: `logical_delete` → `expire_snapshots(keep_last=1)` → `remove_orphan_files()`.
- **Cập nhật embedding gia tăng theo content hash (M4):** Dùng khóa tổng hợp `(chunk_hash, model_id, dimension)` để chỉ gọi `embedder.embed()` cho các chunk mới/thay đổi nội dung và giữ nguyên các hàng vector cũ khi nâng cấp chiều MRL (`64d → 128d`).
- **Partition Pruning (M5):** Phân vùng bảng theo `bucket(4, depot_id)` và `truncate(2, region)`, ghi riêng 4 data file theo bưu cục để kiểm chứng bỏ qua file không liên quan ở tầng Manifest.
- **Nâng cấp Iceberg v2 → v3 (Stretch S1):** Nâng bảng từ `format-version: 2` lên `3`, kích hoạt `_row_id` và xóa logic tạo sidecar JSON mô phỏng Deletion Vector (`puffin/dv-*.json`), đồng thời giữ khả năng Time Travel xuyên phiên bản v2 và v3.

**Giới hạn mô phỏng của Lab 19:**
- `lakehouse_engine.py` mô phỏng kiến trúc Apache Iceberg bằng các file JSON/JSONL trên filesystem cục bộ (không tạo bảng Iceberg Parquet/Avro hay file nhị phân Puffin chuẩn để DuckDB/Spark mở trực tiếp).
- `DeterministicMrlEmbedder` là test double tạo vector tất định từ mã băm token (SHA-256 + RNG) để đếm chính xác số lần gọi, không tải model Qwen thật và không mang ngữ nghĩa semantic.
- Hàm `bucket_transform` dùng MD5 cục bộ để minh họa cơ chế partition pruning, không phải hàm Murmur3 tương thích Iceberg production.

---

## 3. Kết quả và bằng chứng

- **Code bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Kiểm tra file khóa:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Log chạy thật:**
  - Core (8/8 passed): [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
  - Edge cases & Frozen (20/20 passed): [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)
  - Stretch S1 (2/2 passed): [`../../lab/results/pytest-stretch.txt`](../../lab/results/pytest-stretch.txt)
  - Run manifest thật từ M1: [`../../lab/results/run_manifest.json`](../../lab/results/run_manifest.json)

### M1 — Time Travel và Run Manifest
- **Hàm triển khai:** `build_run_manifest`, `run_time_travel_proof` trong [`../../lab/src/template.py`](../../lab/src/template.py).
- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -m "not stretch"` (log tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)) và xuất manifest tại [`../../lab/results/run_manifest.json`](../../lab/results/run_manifest.json).
- **Hành vi quan sát được:**
  - `run_manifest.json` ghim `snapshot_id: 1001`, `table: "logix.policy_chunks"`, `model_id: "Qwen3-Embedding-0.6B-LocalZeroKey"`, `dimension: 64`, `prompt_version: "ops-assistant-v2.3"`, `index_version: "cosine-mrl64-v1"`.
  - Sau khi cập nhật v2 (`snap_v2 > snap_v1`), đọc Time Travel theo `snapshot_id` từ manifest trả về đúng `CHUNK-COD-01A` bản cũ chứa `1.5%` và đủ 8 `chunk_hash` của v1.
  - Đọc bản mới nhất trả về `2.0%`; `table.current_snapshot_id` vẫn bằng `snap_v2` (`read_did_not_rollback=True`), chứng minh Time Travel là thao tác đọc lịch sử và không rollback bảng hiện tại.

### M2 — Direct Path và Catalog
- **Hàm triển khai:** `run_direct_vs_catalog_drill` trong [`../../lab/src/template.py`](../../lab/src/template.py).
- **Lệnh kiểm tra:** thuộc bộ test Core trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
- **Hành vi quan sát được:**
  - `DirectPathTableReader(table.metadata_path)` đọc đúng 8 dòng (`direct_read_count=8`), khi gọi `write_rows(...)` bị chặn ngay bằng `PermissionError` (`direct_write_blocked=True`).
  - Mở bảng qua `catalog.load_table("logix.policy_chunks")` và `append_rows` thêm 1 chunk mới thành công: tổng số dòng tăng lên 9 (`catalog_count_after_write=9`) và snapshot tiến lên (`snap_after > snap_before`, `catalog_snapshot_advanced=True`).

### M3 — Delete-But-Still-There
- **Hàm triển khai:** `run_delete_but_still_there_drill` trong [`../../lab/src/template.py`](../../lab/src/template.py).
- **Lệnh kiểm tra:** thuộc bộ test Core trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) và smoke run `lab/src/template.py` (`exists_after_delete=True | exists_after_purge=False`).
- **Hành vi quan sát được:**
  - **Sau `logical_delete(["CHUNK-RECALL-01"])`:** `present_in_latest=False` (ẩn khỏi bản mới nhất), nhưng `present_in_prior_snapshot=True` (vẫn đọc được ở `snap_before_delete`) và `physical_file_exists_after_delete=True` (file vật lý trên đĩa vẫn còn).
  - **Sau `expire_snapshots(keep_last=1)`:** Đọc `snap_before_delete` qua API ném `KeyError` (`prior_snapshot_readable_after_expire=False`), nhưng `physical_file_exists_after_expire_before_orphan=True` (file vật lý vẫn chưa bị xóa vì đã trở thành orphan file).
  - **Sau `remove_orphan_files()`:** File thu hồi mới thật sự bị xóa khỏi ổ đĩa (`physical_file_exists_after_orphan_cleanup=False`, `len(removed_orphan_files) >= 1`).

### M4 — Hash-Keyed Incremental Re-Embed
- **Hàm triển khai:** `reembed_incremental` (và harness `run_hash_keyed_reembed_drill`) trong [`../../lab/src/template.py`](../../lab/src/template.py).
- **Lệnh kiểm tra:** thuộc bộ test Core trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
- **Hành vi quan sát được:**
  - Lượt 1 (v1, 64d): `initial_embed_calls=8`.
  - Lượt 2 (v2, 64d — chỉ 2/8 chunk thay đổi nội dung): tái sử dụng 6 vector cũ nhờ khóa `(chunk_hash, model_id, dimension)`, chỉ gọi embedder `incremental_embed_calls=2`.
  - Lượt 3 (cutover 64d → 128d): gọi `cutover_dim128_calls=8`, giữ nguyên các dòng 64d cũ → tổng `total_embedding_rows=18` (`8 + 2 + 8`) và `has_both_dim64_and_dim128=True` (hai chiều vector tồn tại song song).

### M5 — Partition Pruning
- **Hàm triển khai:** `run_partition_pruning_drill` trong [`../../lab/src/template.py`](../../lab/src/template.py).
- **Lệnh kiểm tra:** thuộc bộ test Core trong [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) và smoke run (`files_pruned=3`).
- **Hành vi quan sát được:**
  - Chia 8 chunk thành 4 file theo `depot_id` (`DN-HC`, `HN-CG`, `HN-DD`, `SG-Q1`) với `partition_spec={"depot_buckets": 4, "region_truncate": 2}`.
  - Khi gọi `explain_pruning(region_prefix="HN", depot_id="HN-CG")`: `total_files=4`, `files_scanned=1`, `files_pruned=3` (≥ 2), trả đúng `matched_chunk_ids=["CHUNK-COD-01A", "CHUNK-COD-01B"]`.

### Stretch S1: v2→v3 (tùy chọn, +5)
- **Hàm triển khai:** `run_v2_to_v3_upgrade_drill` trong [`../../lab/src/template.py`](../../lab/src/template.py).
- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -m stretch` → **`2 passed, 8 deselected`** (log tại [`../../lab/results/pytest-stretch.txt`](../../lab/results/pytest-stretch.txt)).
- **Hành vi quan sát được:**
  - Bảng khởi tạo ở v2 (`snap_v2` có 8 dòng), sau `upgrade_to_v3()` metadata lên `format_version_after_upgrade=3`.
  - Gọi `logical_delete(["CHUNK-SLA-04B"])` tạo `snap_v3` và sinh file sidecar JSON `puffin/dv-*.json` (`puffin_dv_created=True`).
  - Time Travel đọc được cả `snap_v2` (8 dòng) lẫn `snap_v3` (7 dòng, tất cả đều có `_row_id`, `row_ids_present=True`, hiệu số đúng bằng 1 chunk bị xóa).

---

## 4. Quyết định kỹ thuật

- **Quyết định trọng tâm — Giữ nguyên các hàng embedding cũ (`output = list(existing_embeddings)`) và định danh bằng khóa tổng hợp `(chunk_hash, model_id, dimension)` trong M4:**
  - *Đầu vào / Đầu ra:* Nhận danh sách chunk mới + bảng embedding hiện có; chỉ tính vector cho các khóa chưa từng xuất hiện và trả về danh sách hợp nhất chứa cả bản cũ lẫn bản mới.
  - *Đánh đổi:* Tăng nhẹ dung lượng lưu trữ tạm thời (18 hàng thay vì 8 hàng trong giai đoạn chuyển đổi 64d → 128d), đổi lại loại bỏ hoàn toàn downtime khi nâng cấp model/dimension và tránh lãng phí tính toán (chỉ re-embed 2/8 chunk khi sửa 1 tài liệu).
- **Phân biệt production với engine mô phỏng:**
  - Ở production, Iceberg dùng REST/Glue/BigLake Catalog, file dữ liệu Parquet, manifest Avro, deletion vector nhị phân Puffin và Murmur3 bucket; còn trong Lab 19, `LocalIcebergCatalog` dùng khóa file cục bộ + `os.replace` trên `catalog.json` và định dạng JSON/JSONL để dễ kiểm tra trực tiếp trên máy cá nhân.

---

## 5. Khó khăn và cách xử lý

- **Khó khăn 1 — Nhầm tên khóa `"table_name"` thay vì `"table"` trong `TODO 1`:**
  - *Cách phát hiện & xử lý:* Đối chiếu lại contract trong `docs/student_guide.md`, sửa khóa trả về trong `build_run_manifest` thành `"table"` và chạy lại test M1 (`2/2 PASSED`).
- **Khó khăn 2 — Lỗi `RecursionError` khi đặt `--basetemp` bên trong thư mục gốc repo lúc chạy `test_frozen.py`:**
  - *Cách tái hiện:* `test_frozen.py` sao chép toàn bộ `ROOT` vào `tmp_path / "release"` bằng `shutil.copytree`. Nếu thư mục tạm pytest nằm ngay trong `ROOT`, `copytree` sẽ copy đệ quy chính nó.
  - *Cách xử lý:* Xóa thư mục tạm bên trong repo và chạy pytest với thư mục tạm nằm ngoài `ROOT`, sau đó xác nhận `20 passed in 6.22s` trong [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) và `FROZEN OK: 17/17`.

---

## 6. Tự đánh giá và sử dụng AI

### Tự đối chiếu theo `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Tự đánh giá | Bằng chứng |
|---|---:|---:|---|
| CP1 / M1 — Time Travel & Run Manifest | 25 | 25/25 | `pytest-core.txt` (2/2 M1 pass), `run_manifest.json` |
| CP2 / M2 — Direct Path & Catalog | 10 | 10/10 | `pytest-core.txt` (1/1 M2 pass) |
| CP3 / M3 — Delete-But-Still-There | 25 | 25/25 | `pytest-core.txt` (2/2 M3 pass) |
| CP4 / M4 — Hash-Keyed Incremental Re-Embed | 25 | 25/25 | `pytest-core.txt` (2/2 M4 pass) |
| CP5 / M5 — Partition Pruning | 15 | 15/15 | `pytest-core.txt` (1/1 M5 pass) |
| **Tổng điểm chính (Core)** | **100** | **100/100** | **8/8 Core pass + 20/20 Edge/Frozen pass** |
| Stretch S1 — Iceberg v2 → v3 (Bonus riêng) | +5 | +5/5 | `pytest-stretch.txt` (2/2 Stretch pass) |

### Minh bạch sử dụng AI & cách tự kiểm tra
- **Công cụ AI đã sử dụng:** Antigravity (trợ lý lập trình AI tích hợp trong IDE).
- **Mục đích sử dụng:** Giải thích khái niệm từng Milestone (Time Travel, Run Manifest, Catalog CAS, Delete-But-Still-There, Incremental Re-Embed, Partition Pruning), hướng dẫn và hỗ trợ hoàn thiện các hàm TODO 1–7 trong `lab/src/template.py`, hỗ trợ gỡ lỗi chạy pytest và tổng hợp dàn ý/báo cáo từ số liệu chạy thật.
- **Cách tự kiểm chứng:** Mọi kết quả trong báo cáo đều lấy từ các lệnh chạy thật trên máy (`check_frozen.py` báo `FROZEN OK: 17/17`, `template.py` smoke test, `pytest-core.txt`, `pytest-edge.txt`, `pytest-stretch.txt` và `run_manifest.json`); không sửa bất kỳ file khóa hay chỉnh tay log kiểm thử nào.

---

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn nội bộ của môn học trong repo: `README.md`, `docs/student_guide.md`, `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`, `docs/references/README.md`.
- Không sử dụng thêm nguồn code hoặc dữ liệu bên ngoài repo đề bài.
