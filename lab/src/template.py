"""LAB 19 Starter Template — Day 19: Lakehouse & AI Data Management (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones + Stretch v2->v3:
- Milestone 1 (Core — Primary Grading Proof): build_run_manifest, run_time_travel_proof
- Milestone 2 (Core): run_direct_vs_catalog_drill
- Milestone 3 (Core — Primary Grading Proof): run_delete_but_still_there_drill
- Milestone 4 (Core — Primary Grading Proof): reembed_incremental, run_hash_keyed_reembed_drill
- Milestone 5 (Core): run_partition_pruning_drill
- Stretch S1 (Integrated Drill): run_v2_to_v3_upgrade_drill

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from lakehouse_engine import (
    DeterministicMrlEmbedder,
    DirectPathTableReader,
    LocalIcebergCatalog,
    compute_chunk_hash,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 25m — Primary Grading Proof): Time-Travel Proof & Run Manifest
# =============================================================================
def build_run_manifest(
    run_id: str,
    table_name: str,
    snapshot_id: int,
    model_id: str = "Qwen3-Embedding-0.6B-LocalZeroKey",
    dimension: int = 64,
    prompt_version: str = "ops-assistant-v2.3",
    index_version: str = "cosine-mrl64-v1",
) -> Dict[str, Any]:
    """TODO 1: Construct the reproducibility contract JSON object pinning
    snapshot_id alongside model_id, dimension, prompt_version, and index_version.
    """
    return {
        "run_id": run_id,
        "table": table_name,
        "snapshot_id": int(snapshot_id),
        "model_id": model_id,
        "dimension": int(dimension),
        "prompt_version": prompt_version,
        "index_version": index_version,
    }


def run_time_travel_proof(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 2: Reconstruct the exact historical index input of an older agent answer
    using `run_manifest.json` after the policy corpus has been updated to v2.

    Steps:
        1. Create LocalIcebergCatalog(base_dir) and table 'logix.policy_chunks'.
        2. Load `raw-data/logix_corpus_v1.json` (attach chunk_hash to each chunk) and append -> snap_v1.
        3. Build & write `run_manifest.json` inside `base_dir` pinning `snap_v1`.
        4. Load `raw-data/logix_corpus_v2_update.json` (POL-COD-01 updated 1.5% -> 2.0%),
           commit via `table.replace_rows_by_key(...)` -> snap_v2.
        5. Reload `run_manifest.json` from disk and Time-Travel read `table.read_rows(snapshot_id=manifest['snapshot_id'])`.
        6. Also read latest rows `table.read_rows()` and confirm `table.current_snapshot_id == snap_v2`
           (proving Time Travel read does NOT rollback the table!).

    Expected return keys:
        - manifest_path: str
        - snap_v1: int
        - snap_v2: int
        - current_snapshot_after_time_travel: int
        - historical_cod_text: str   (text of CHUNK-COD-01A at snap_v1 — must contain '1.5%')
        - latest_cod_text: str       (text of CHUNK-COD-01A at snap_v2 — must contain '2.0%')
        - historical_chunk_hashes: List[str]
        - read_did_not_rollback: bool
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m1_"))
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)

    v1_rows = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for r in v1_rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
    snap_v1, _ = table.append_rows(v1_rows)

    manifest = build_run_manifest(
        run_id="run-20261202-1610-001",
        table_name="logix.policy_chunks",
        snapshot_id=snap_v1,
    )
    manifest_path = base_dir / "run_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    v2_rows = json.loads((RAW_DATA_DIR / "logix_corpus_v2_update.json").read_text(encoding="utf-8"))
    for r in v2_rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
    snap_v2 = table.replace_rows_by_key(v2_rows, key_field="chunk_id")

    loaded_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    historical_rows = table.read_rows(snapshot_id=loaded_manifest["snapshot_id"])
    latest_rows = table.read_rows()

    historical_cod_text = next(r["text"] for r in historical_rows if r["chunk_id"] == "CHUNK-COD-01A")
    latest_cod_text = next(r["text"] for r in latest_rows if r["chunk_id"] == "CHUNK-COD-01A")
    current_snap = table.current_snapshot_id

    return {
        "manifest_path": str(manifest_path),
        "snap_v1": snap_v1,
        "snap_v2": snap_v2,
        "current_snapshot_after_time_travel": current_snap,
        "historical_cod_text": historical_cod_text,
        "latest_cod_text": latest_cod_text,
        "historical_chunk_hashes": [r["chunk_hash"] for r in historical_rows],
        "read_did_not_rollback": (current_snap == snap_v2),
    }


# =============================================================================
# MILESTONE 2 (Core · 15m): Direct Path (Read-Only) vs. Catalog Read/Write
# =============================================================================
def run_direct_vs_catalog_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 3: Contrast reading directly by file path (read-only) vs. reading & writing
    atomically through LocalIcebergCatalog.

    Expected return keys:
        - direct_read_count: int
        - direct_write_blocked: bool
        - catalog_count_after_write: int
        - catalog_snapshot_advanced: bool
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m2_"))
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)

    v1_rows = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for r in v1_rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
    snap_before, _ = table.append_rows(v1_rows)

    direct_reader = DirectPathTableReader(table.metadata_path)
    direct_rows = direct_reader.read_rows()
    direct_write_blocked = False
    try:
        direct_reader.write_rows([{"chunk_id": "X", "text": "fail"}])
    except PermissionError:
        direct_write_blocked = True

    cat_table = catalog.load_table("logix.policy_chunks")
    extra_chunk = {
        "chunk_id": "CHUNK-CATALOG-09",
        "doc_id": "POL-CAT-09",
        "region": "HN-NORTH",
        "depot_id": "HN-CG",
        "text": "Chinh sach ghi atomic qua Catalog.",
        "chunk_hash": compute_chunk_hash("Chinh sach ghi atomic qua Catalog."),
    }
    snap_after, _ = cat_table.append_rows([extra_chunk])
    after_rows = cat_table.read_rows()

    return {
        "direct_read_count": len(direct_rows),
        "direct_write_blocked": direct_write_blocked,
        "catalog_count_after_write": len(after_rows),
        "catalog_snapshot_advanced": (snap_after > snap_before),
    }


# =============================================================================
# MILESTONE 3 (Core · 20m — Primary Grading Proof): Delete-But-Still-There
# =============================================================================
def run_delete_but_still_there_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 4: Prove that logical DELETE only hides a recalled chunk from the latest snapshot
    while keeping it readable in prior snapshots and physically on disk until BOTH
    `expire_snapshots(keep_last=1)` AND `remove_orphan_files()` run.

    Steps:
        1. Create table 'logix.policy_chunks', append `logix_corpus_v1.json`.
        2. Append `logix_recalled_chunk.json` (`CHUNK-RECALL-01`) in its own commit -> `(snap_before_delete, recall_file)`.
        3. Call `table.logical_delete(['CHUNK-RECALL-01'])` -> `snap_after_delete`.
        4. Verify:
           - `present_in_latest` is False
           - `present_in_prior_snapshot` is True (via Time Travel on `snap_before_delete`)
           - `physical_file_exists_after_delete` is True (`recall_file.exists()`)
        5. Call `table.expire_snapshots(keep_last=1)` -> check reading `snap_before_delete` raises KeyError
           (`prior_snapshot_readable_after_expire == False`), and verify `recall_file.exists()` is STILL True!
        6. Call `table.remove_orphan_files()` -> verify `physical_file_exists_after_orphan_cleanup == False`.
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m3_"))
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_chunks", format_version=2)

    v1_rows = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for r in v1_rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
    table.append_rows(v1_rows)

    recalled_rows = json.loads((RAW_DATA_DIR / "logix_recalled_chunk.json").read_text(encoding="utf-8"))
    for r in recalled_rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
    snap_before_delete, recall_file = table.append_rows(recalled_rows)

    table.logical_delete(["CHUNK-RECALL-01"])
    latest_ids = {r["chunk_id"] for r in table.read_rows()}
    prior_ids = {r["chunk_id"] for r in table.read_rows(snapshot_id=snap_before_delete)}

    present_in_latest = "CHUNK-RECALL-01" in latest_ids
    present_in_prior_snapshot = "CHUNK-RECALL-01" in prior_ids
    physical_file_exists_after_delete = recall_file.exists()

    table.expire_snapshots(keep_last=1)
    prior_snapshot_readable_after_expire = True
    try:
        table.read_rows(snapshot_id=snap_before_delete)
    except KeyError:
        prior_snapshot_readable_after_expire = False
    physical_file_exists_after_expire_before_orphan = recall_file.exists()

    removed_orphans = table.remove_orphan_files()
    physical_file_exists_after_orphan_cleanup = recall_file.exists()

    return {
        "present_in_latest": present_in_latest,
        "present_in_prior_snapshot": present_in_prior_snapshot,
        "physical_file_exists_after_delete": physical_file_exists_after_delete,
        "prior_snapshot_readable_after_expire": prior_snapshot_readable_after_expire,
        "physical_file_exists_after_expire_before_orphan": physical_file_exists_after_expire_before_orphan,
        "physical_file_exists_after_orphan_cleanup": physical_file_exists_after_orphan_cleanup,
        "removed_orphan_files": removed_orphans,
    }


# =============================================================================
# MILESTONE 4 (Core · 25m — Primary Grading Proof): Hash-Keyed Incremental Re-Embed
# =============================================================================
def reembed_incremental(
    chunks: List[Dict[str, Any]],
    existing_embeddings: List[Dict[str, Any]],
    embedder: DeterministicMrlEmbedder,
    model_id: str,
    dimension: int,
) -> List[Dict[str, Any]]:
    """TODO 5: Incrementally embed ONLY chunks whose composite key
    `(chunk_hash, model_id, dimension)` does not yet exist in `existing_embeddings`.

    CRITICAL: Preserve ALL prior rows in `existing_embeddings` so old and new vectors
    coexist on separate rows during model/dimension cutover!
    """
    seen_keys = {
        (str(row["chunk_hash"]), str(row["model_id"]), int(row["dimension"]))
        for row in existing_embeddings
    }
    output = list(existing_embeddings)
    dim = int(dimension)

    for chunk in chunks:
        c_hash = chunk.get("chunk_hash") or compute_chunk_hash(chunk["text"])
        key = (str(c_hash), str(model_id), dim)
        if key in seen_keys:
            continue
        vec = embedder.embed(chunk["text"], dimension=dim)
        output.append(
            {
                "chunk_id": chunk.get("chunk_id", ""),
                "chunk_hash": str(c_hash),
                "model_id": str(model_id),
                "dimension": dim,
                "vector": vec,
            }
        )
        seen_keys.add(key)

    return output


def run_hash_keyed_reembed_drill() -> Dict[str, Any]:
    """Run incremental re-embedding on v1 (8 chunks) -> v2 (2 changed chunks) -> MRL dim cutover (64 -> 128).

    Expected return keys:
        - initial_embed_calls: int          (should be 8)
        - incremental_embed_calls: int      (should be 2 — ONLY changed chunks!)
        - cutover_dim128_calls: int         (should be 8)
        - total_embedding_rows: int         (8 initial + 2 changed at dim64 + 8 at dim128 = 18)
        - has_both_dim64_and_dim128: bool   (True — vector coexistence!)
    """
    embedder = DeterministicMrlEmbedder()
    v1_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    v2_chunks = json.loads((RAW_DATA_DIR / "logix_corpus_v2_update.json").read_text(encoding="utf-8"))
    for c in v1_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])
    for c in v2_chunks:
        c["chunk_hash"] = compute_chunk_hash(c["text"])

    embedder.reset_counter()
    embs_v1 = reembed_incremental(v1_chunks, [], embedder, embedder.model_id, dimension=64)
    initial_calls = embedder.call_count

    embedder.reset_counter()
    embs_v2 = reembed_incremental(v2_chunks, embs_v1, embedder, embedder.model_id, dimension=64)
    incremental_calls = embedder.call_count

    embedder.reset_counter()
    embs_cutover = reembed_incremental(v2_chunks, embs_v2, embedder, embedder.model_id, dimension=128)
    cutover_calls = embedder.call_count

    dims_present = {int(r["dimension"]) for r in embs_cutover}
    return {
        "initial_embed_calls": initial_calls,
        "incremental_embed_calls": incremental_calls,
        "cutover_dim128_calls": cutover_calls,
        "total_embedding_rows": len(embs_cutover),
        "has_both_dim64_and_dim128": (64 in dims_present and 128 in dims_present),
    }


# =============================================================================
# MILESTONE 5 (Core · 10m): Partition Pruning (bucket + truncate)
# =============================================================================
def run_partition_pruning_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 6: Create a partitioned table with `bucket(4, depot_id)` and `truncate(2, region)`,
    append each document's chunks into separate data files by depot/region, and verify
    `explain_pruning(region_prefix='HN', depot_id='HN-CG')` skips non-matching files (`files_pruned >= 2`).
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_m5_"))
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table(
        "logix.policy_chunks_partitioned",
        format_version=2,
        partition_spec={"depot_buckets": 4, "region_truncate": 2},
    )

    v1_rows = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    by_depot: Dict[str, List[Dict[str, Any]]] = {}
    for r in v1_rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
        by_depot.setdefault(r["depot_id"], []).append(r)

    for depot_id in sorted(by_depot.keys()):
        table.append_rows(by_depot[depot_id])

    plan = table.explain_pruning(region_prefix="HN", depot_id="HN-CG")
    matched_ids = sorted(r["chunk_id"] for r in plan["matched_rows"])

    return {
        "total_files": plan["total_files"],
        "files_scanned": plan["files_scanned"],
        "files_pruned": plan["files_pruned"],
        "matched_chunk_ids": matched_ids,
    }


# =============================================================================
# STRETCH S1 (Bonus / Integrated): Iceberg v2 -> v3 Upgrade Drill (Puffin DV + _row_id)
# =============================================================================
def run_v2_to_v3_upgrade_drill(warehouse_dir: Optional[Path] = None) -> Dict[str, Any]:
    """TODO 7: Start with a format-version=2 table, commit snap_v2, upgrade to format-version=3,
    perform a logical delete (writing a JSON sidecar simulating a deletion vector) creating snap_v3,
    and verify Time Travel works across BOTH v2 and v3 snapshots.
    """
    base_dir = Path(warehouse_dir) if warehouse_dir is not None else Path(tempfile.mkdtemp(prefix="lab19_s1_"))
    catalog = LocalIcebergCatalog(base_dir)
    table = catalog.create_table("logix.policy_v2_to_v3", format_version=2)

    v1_rows = json.loads((RAW_DATA_DIR / "logix_corpus_v1.json").read_text(encoding="utf-8"))
    for r in v1_rows:
        r["chunk_hash"] = compute_chunk_hash(r["text"])
    snap_v2, _ = table.append_rows(v1_rows)

    format_version_after_upgrade = table.upgrade_to_v3()
    snap_v3 = table.logical_delete(["CHUNK-SLA-04B"])

    v2_rows = table.read_rows(snapshot_id=snap_v2)
    v3_rows = table.read_rows(snapshot_id=snap_v3)
    puffin_files = list((table.table_dir / "puffin").glob("dv-*.json")) if (table.table_dir / "puffin").exists() else []
    row_ids_present = bool(v3_rows) and all("_row_id" in r for r in v3_rows)

    return {
        "format_version_after_upgrade": format_version_after_upgrade,
        "v2_snapshot_count": len(v2_rows),
        "v3_snapshot_count": len(v3_rows),
        "puffin_dv_created": len(puffin_files) >= 1,
        "row_ids_present": row_ids_present,
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 19 Smoke Run (Starter Template) ===")
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        m1 = run_time_travel_proof(base / "m1")
        print(f"[M1 Time Travel]        read_did_not_rollback={m1['read_did_not_rollback']}")
        m2 = run_direct_vs_catalog_drill(base / "m2")
        print(f"[M2 Direct vs Catalog]  direct_write_blocked={m2['direct_write_blocked']}")
        m3 = run_delete_but_still_there_drill(base / "m3")
        print(
            f"[M3 Delete-Still-There] exists_after_delete={m3['physical_file_exists_after_delete']} "
            f"| exists_after_purge={m3['physical_file_exists_after_orphan_cleanup']}"
        )
        m4 = run_hash_keyed_reembed_drill()
        print(
            f"[M4 Hash Re-Embed]      initial={m4['initial_embed_calls']} "
            f"| incremental={m4['incremental_embed_calls']}"
        )
        m5 = run_partition_pruning_drill(base / "m5")
        print(f"[M5 Partition Pruning]  files_pruned={m5['files_pruned']}")
        s1 = run_v2_to_v3_upgrade_drill(base / "s1")
        print(f"[S1 Iceberg v2 -> v3]   format_version={s1['format_version_after_upgrade']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
