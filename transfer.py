import hashlib
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import yaml
from azure.storage.blob import BlobServiceClient
from google.api_core import exceptions as gcp_exceptions
from google.cloud import storage
from tqdm import tqdm

GCS_COMPOSE_LIMIT = 32
CHECKPOINT_VERSION = 1
VALIDATION_CHUNK_SIZE_MB_DEFAULT = 64


class ReadableStreamAdapter:
    """Wrap a read-only stream so GCS upload_from_file can call tell()."""

    def __init__(self, stream):
        self._stream = stream
        self._position = 0

    def read(self, size=-1):
        data = self._stream.read(size)
        self._position += len(data)
        return data

    def tell(self):
        return self._position

    def seek(self, offset, whence=0):
        raise OSError("stream is not seekable")


def load_config():
    with open("config.yaml", "r") as f:
        return yaml.safe_load(f)


def checkpoint_path(checkpoint_dir, destination_name):
    digest = hashlib.sha256(destination_name.encode()).hexdigest()[:16]
    return Path(checkpoint_dir) / f"{digest}.json"


def load_checkpoint(path):
    if not path.exists():
        return None
    with open(path, "r") as f:
        return json.load(f)


def save_checkpoint(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    tmp.replace(path)


def part_name(destination_name, index):
    return f"{destination_name}.parts/{index:08d}"


def part_byte_range(source_size, chunk_size, index):
    start = index * chunk_size
    end = min(start + chunk_size, source_size)
    return start, end - start


def total_parts(source_size, chunk_size):
    return (source_size + chunk_size - 1) // chunk_size


def transfer_part(
    blob_client,
    bucket,
    destination_name,
    index,
    source_size,
    chunk_size,
    max_retries,
):
    start, length = part_byte_range(source_size, chunk_size, index)
    name = part_name(destination_name, index)
    part_blob = bucket.blob(name)

    for attempt in range(max_retries):
        try:
            raw_stream = blob_client.download_blob(
                offset=start,
                length=length,
                max_concurrency=1,
            )
            stream = ReadableStreamAdapter(raw_stream)
            part_blob.upload_from_file(stream, size=length, rewind=False)
            part_blob.reload()
            if part_blob.size != length:
                raise RuntimeError(
                    f"Part {index} size mismatch: expected {length}, got {part_blob.size}"
                )
            return index, length
        except Exception:
            try:
                part_blob.delete()
            except gcp_exceptions.NotFound:
                pass
            if attempt == max_retries - 1:
                raise
            time.sleep(2**attempt)


def part_exists(bucket, name, expected_size):
    part_blob = bucket.blob(name)
    if not part_blob.exists():
        return False
    part_blob.reload()
    return part_blob.size == expected_size


def compose_batch(bucket, source_names, dest_name):
    if len(source_names) == 1:
        source = bucket.blob(source_names[0])
        bucket.copy_blob(source, bucket, dest_name)
        return

    sources = [bucket.blob(name) for name in source_names]
    bucket.blob(dest_name).compose(sources)


def compose_parts_tree(bucket, part_names, destination_name):
    if not part_names:
        raise ValueError("No parts to compose")

    if len(part_names) == 1:
        compose_batch(bucket, part_names, destination_name)
        return

    work = list(part_names)
    compose_temps = []

    while len(work) > GCS_COMPOSE_LIMIT:
        next_work = []
        for i in range(0, len(work), GCS_COMPOSE_LIMIT):
            batch = work[i : i + GCS_COMPOSE_LIMIT]
            if len(batch) == 1:
                next_work.append(batch[0])
                continue
            temp_name = f"{destination_name}.__compose_{len(compose_temps):06d}__"
            compose_batch(bucket, batch, temp_name)
            compose_temps.append(temp_name)
            next_work.append(temp_name)
        work = next_work

    compose_batch(bucket, work, destination_name)

    for name in compose_temps:
        try:
            bucket.blob(name).delete()
        except gcp_exceptions.NotFound:
            pass


def cleanup_orphan_parts(bucket, destination_name, part_count):
    for index in range(part_count):
        try:
            bucket.blob(part_name(destination_name, index)).delete()
        except gcp_exceptions.NotFound:
            pass


def validate_checkpoint(checkpoint, blob_name, destination_name, source_size, chunk_size):
    if checkpoint.get("version") != CHECKPOINT_VERSION:
        return False
    return (
        checkpoint.get("blob_name") == blob_name
        and checkpoint.get("destination_name") == destination_name
        and checkpoint.get("source_size") == source_size
        and checkpoint.get("chunk_size") == chunk_size
    )


def format_duration(seconds):
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes, secs = divmod(seconds, 60)
    if minutes < 60:
        return f"{int(minutes)}m {secs:.0f}s"
    hours, minutes = divmod(minutes, 60)
    return f"{int(hours)}h {int(minutes)}m {secs:.0f}s"


def format_throughput_mbps(size_bytes, duration_seconds):
    if duration_seconds <= 0:
        return 0.0
    return (size_bytes * 8) / duration_seconds / 1_000_000


def transfer_log_path(checkpoint_dir):
    return Path(checkpoint_dir) / "transfer_times.json"


def append_transfer_record(checkpoint_dir, record):
    path = transfer_log_path(checkpoint_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    entries = []
    if path.exists():
        with open(path, "r") as f:
            entries = json.load(f)
    entries.append(record)
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w") as f:
        json.dump(entries, f, indent=2)
    tmp.replace(path)


def skipped_validation_fields(error_message=None):
    return {
        "destination_size_bytes": None,
        "destination_size_gb": None,
        "source_sha256": None,
        "destination_sha256": None,
        "validation_status": "skipped",
        "size_match": None,
        "checksum_match": None,
        "validated_at": None,
        "validation_duration_seconds": None,
        "error_message": error_message,
    }


def build_transfer_record(
    blob_name,
    destination_name,
    source_size,
    duration_seconds,
    status,
    started_at,
    validation=None,
):
    record = {
        "blob_name": blob_name,
        "destination_name": destination_name,
        "source_size_bytes": source_size,
        "source_size_gb": round(source_size / (1024**3), 3),
        "duration_seconds": round(duration_seconds, 2),
        "duration_human": format_duration(duration_seconds),
        "throughput_mbps": round(format_throughput_mbps(source_size, duration_seconds), 2),
        "status": status,
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    record.update(validation or skipped_validation_fields())
    return record


def log_transfer_record(record):
    print(
        f"Time: {record['duration_human']} "
        f"({record['throughput_mbps']:.2f} Mbps) — {record['status']}"
    )
    validation_status = record.get("validation_status")
    if validation_status and validation_status != "skipped":
        print(f"Validation: {validation_status}")


def calculate_azure_sha256(blob_client, source_size, chunk_size):
    hasher = hashlib.sha256()
    offset = 0
    while offset < source_size:
        length = min(chunk_size, source_size - offset)
        stream = blob_client.download_blob(
            offset=offset,
            length=length,
            max_concurrency=1,
        )
        for chunk in stream.chunks():
            hasher.update(chunk)
        offset += length
    return hasher.hexdigest()


def calculate_gcs_sha256(destination_blob, chunk_size):
    hasher = hashlib.sha256()
    with destination_blob.open("rb") as gcs_file:
        while True:
            chunk = gcs_file.read(chunk_size)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def validate_transfer(
    blob_client,
    destination_blob,
    source_size,
    validation_chunk_size,
):
    validation_start = time.perf_counter()
    print("Validation started")

    if not destination_blob.exists():
        duration = time.perf_counter() - validation_start
        return {
            "destination_size_bytes": None,
            "destination_size_gb": None,
            "source_sha256": None,
            "destination_sha256": None,
            "validation_status": "failed",
            "size_match": False,
            "checksum_match": None,
            "validated_at": datetime.now(timezone.utc).isoformat(),
            "validation_duration_seconds": round(duration, 2),
            "error_message": "Destination object not found",
        }

    destination_blob.reload()
    destination_size = destination_blob.size
    size_match = destination_size == source_size

    if not size_match:
        duration = time.perf_counter() - validation_start
        print("Validation failed")
        return {
            "destination_size_bytes": destination_size,
            "destination_size_gb": round(destination_size / (1024**3), 3),
            "source_sha256": None,
            "destination_sha256": None,
            "validation_status": "failed",
            "size_match": False,
            "checksum_match": None,
            "validated_at": datetime.now(timezone.utc).isoformat(),
            "validation_duration_seconds": round(duration, 2),
            "error_message": (
                f"Size mismatch: Azure={source_size}, GCS={destination_size}"
            ),
        }

    source_sha256 = calculate_azure_sha256(blob_client, source_size, validation_chunk_size)
    print("Source checksum completed")

    destination_sha256 = calculate_gcs_sha256(destination_blob, validation_chunk_size)
    print("Destination checksum completed")

    checksum_match = source_sha256 == destination_sha256
    duration = time.perf_counter() - validation_start
    validated_at = datetime.now(timezone.utc).isoformat()

    if checksum_match:
        print("Validation passed")
        return {
            "destination_size_bytes": destination_size,
            "destination_size_gb": round(destination_size / (1024**3), 3),
            "source_sha256": source_sha256,
            "destination_sha256": destination_sha256,
            "validation_status": "passed",
            "size_match": True,
            "checksum_match": True,
            "validated_at": validated_at,
            "validation_duration_seconds": round(duration, 2),
            "error_message": None,
        }

    print("Validation failed")
    return {
        "destination_size_bytes": destination_size,
        "destination_size_gb": round(destination_size / (1024**3), 3),
        "source_sha256": source_sha256,
        "destination_sha256": destination_sha256,
        "validation_status": "failed",
        "size_match": True,
        "checksum_match": False,
        "validated_at": validated_at,
        "validation_duration_seconds": round(duration, 2),
        "error_message": "SHA256 checksum mismatch",
    }


def finalize_transfer_record(
    checkpoint_dir,
    blob_name,
    destination_name,
    source_size,
    duration_seconds,
    status,
    started_at,
    validation,
):
    record = build_transfer_record(
        blob_name,
        destination_name,
        source_size,
        duration_seconds,
        status,
        started_at,
        validation=validation,
    )
    append_transfer_record(checkpoint_dir, record)
    log_transfer_record(record)
    return record


def transfer_file(config, blob_name):
    azure_cfg = config["azure"]
    gcp_cfg = config["gcp"]
    transfer_cfg = config["transfer"]

    chunk_size = transfer_cfg["chunk_size_mb"] * 1024 * 1024
    max_workers = transfer_cfg.get("max_workers", 8)
    max_retries = transfer_cfg.get("max_retries", 5)
    checkpoint_dir = transfer_cfg.get("checkpoint_dir", ".checkpoints")
    validation_chunk_size = (
        transfer_cfg.get("validation_chunk_size_mb", VALIDATION_CHUNK_SIZE_MB_DEFAULT)
        * 1024
        * 1024
    )

    blob_service = BlobServiceClient(
        account_url=azure_cfg["account_url"],
        credential=azure_cfg["sas_token"],
    )
    container_client = blob_service.get_container_client(azure_cfg["container_name"])
    blob_client = container_client.get_blob_client(blob_name)
    source_size = blob_client.get_blob_properties().size

    gcs_client = storage.Client()
    bucket = gcs_client.bucket(gcp_cfg["bucket_name"])
    destination_name = f'{gcp_cfg["destination_prefix"]}{blob_name}'
    destination_blob = bucket.blob(destination_name)

    parts = total_parts(source_size, chunk_size)
    ckpt_file = checkpoint_path(checkpoint_dir, destination_name)
    started_at = datetime.now(timezone.utc).isoformat()
    timer_start = time.perf_counter()

    print(f"Transfer started: {blob_name}")
    print(f"Transferring: {blob_name}")
    print(f"Size: {source_size / (1024 ** 2):.2f} MB")
    print(f"Parts: {parts} x {transfer_cfg['chunk_size_mb']} MB, workers: {max_workers}")

    try:
        if destination_blob.exists():
            destination_blob.reload()
            if destination_blob.size == source_size:
                print(f"Already complete: {blob_name}")
                cleanup_orphan_parts(bucket, destination_name, parts)
                if ckpt_file.exists():
                    ckpt_file.unlink()
                transfer_duration = time.perf_counter() - timer_start
                print(f"Transfer completed: {blob_name}")
                validation = validate_transfer(
                    blob_client,
                    destination_blob,
                    source_size,
                    validation_chunk_size,
                )
                record = finalize_transfer_record(
                    checkpoint_dir,
                    blob_name,
                    destination_name,
                    source_size,
                    transfer_duration,
                    "skipped",
                    started_at,
                    validation,
                )
                if validation["validation_status"] == "failed":
                    raise RuntimeError(validation["error_message"])
                return record
            destination_blob.delete()

        checkpoint = load_checkpoint(ckpt_file)
        completed = set()
        if checkpoint and validate_checkpoint(
            checkpoint, blob_name, destination_name, source_size, chunk_size
        ):
            for index in checkpoint.get("completed_parts", []):
                _, length = part_byte_range(source_size, chunk_size, index)
                if part_exists(bucket, part_name(destination_name, index), length):
                    completed.add(index)
            if completed:
                print(f"Resuming from checkpoint: {len(completed)}/{parts} parts done")
        elif checkpoint:
            print("Checkpoint settings changed — starting fresh")
            cleanup_orphan_parts(bucket, destination_name, parts)
            ckpt_file.unlink(missing_ok=True)

        pending = [i for i in range(parts) if i not in completed]
        if not pending and completed:
            print("All parts uploaded — composing final object...")
        elif pending:
            bytes_done = sum(
                part_byte_range(source_size, chunk_size, i)[1] for i in completed
            )
            lock = threading.Lock()
            progress = tqdm(
                total=source_size,
                initial=bytes_done,
                unit="B",
                unit_scale=True,
            )

            def mark_complete(index, length):
                nonlocal completed
                with lock:
                    completed.add(index)
                    save_checkpoint(
                        ckpt_file,
                        {
                            "version": CHECKPOINT_VERSION,
                            "blob_name": blob_name,
                            "destination_name": destination_name,
                            "source_size": source_size,
                            "chunk_size": chunk_size,
                            "completed_parts": sorted(completed),
                        },
                    )
                progress.update(length)

            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {
                    executor.submit(
                        transfer_part,
                        blob_client,
                        bucket,
                        destination_name,
                        index,
                        source_size,
                        chunk_size,
                        max_retries,
                    ): index
                    for index in pending
                }
                try:
                    for future in as_completed(futures):
                        index, length = future.result()
                        mark_complete(index, length)
                except Exception:
                    progress.close()
                    print(
                        f"Transfer interrupted. Re-run to resume — "
                        f"{len(completed)}/{parts} parts saved in checkpoint."
                    )
                    raise
                progress.close()

        compose_parts_tree(
            bucket,
            [part_name(destination_name, i) for i in range(parts)],
            destination_name,
        )

        destination_blob.reload()
        if destination_blob.size != source_size:
            raise RuntimeError(
                f"Size mismatch for {blob_name}. "
                f"Azure={source_size}, GCS={destination_blob.size}"
            )

        cleanup_orphan_parts(bucket, destination_name, parts)
        ckpt_file.unlink(missing_ok=True)
        transfer_duration = time.perf_counter() - timer_start
        print(f"Transfer completed: {blob_name}")
        print(f"SUCCESS: {blob_name}")

        validation = validate_transfer(
            blob_client,
            destination_blob,
            source_size,
            validation_chunk_size,
        )
        record = finalize_transfer_record(
            checkpoint_dir,
            blob_name,
            destination_name,
            source_size,
            transfer_duration,
            "success",
            started_at,
            validation,
        )
        if validation["validation_status"] == "failed":
            raise RuntimeError(validation["error_message"])
        return record
    except Exception as exc:
        record = finalize_transfer_record(
            checkpoint_dir,
            blob_name,
            destination_name,
            source_size,
            time.perf_counter() - timer_start,
            "failed",
            started_at,
            skipped_validation_fields(str(exc)),
        )
        raise


def main():
    config = load_config()
    checkpoint_dir = config["transfer"].get("checkpoint_dir", ".checkpoints")
    results = []
    batch_start = time.perf_counter()

    for file_name in config["transfer"]["files"]:
        results.append(transfer_file(config, file_name))

    if len(results) > 1:
        total_bytes = sum(r["source_size_bytes"] for r in results if r["status"] == "success")
        total_duration = time.perf_counter() - batch_start
        print(
            f"\nBatch summary: {len(results)} files, "
            f"{format_duration(total_duration)} total, "
            f"{format_throughput_mbps(total_bytes, total_duration):.2f} Mbps avg"
        )
        print(f"Timing log: {transfer_log_path(checkpoint_dir)}")


if __name__ == "__main__":
    main()
