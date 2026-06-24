# Azure Blob to GCS Transfer — Installation Guide

This guide explains how to set up and run the transfer tool on a new machine. All project files live in the `**azure-gcs-transfer-script**` directory. It covers what the code does, prerequisites, configuration, and two run options: **Docker** (recommended) and **native Python**.

---

## What the code does

### `transfer.py`

The script transfers files from **Azure Blob Storage** to **Google Cloud Storage (GCS)** without writing them to local disk. Large files (e.g. 500 GB) are split into parallel parts for speed; progress is checkpointed so interrupted transfers resume without re-uploading completed parts.

Flow for each file listed in `config.yaml`:

1. Load settings from `config.yaml`.
2. Connect to Azure using the storage account URL and SAS token.
3. Split the blob into fixed-size parts (default 256 MB).
4. Upload parts in parallel (default 8 workers) as temporary GCS objects.
5. Save a checkpoint after each part completes (`.checkpoints/`).
6. On failure, re-run the script — only missing parts are transferred.
7. Compose all parts into the final GCS object, verify size, and clean up temp objects.
8. **Post-transfer validation** — stream SHA256 checksums from Azure and GCS (64 MB chunks) and compare sizes; results are appended to `transfer_times.json`.

Dependencies:


| Package                | Purpose                      |
| ---------------------- | ---------------------------- |
| `azure-storage-blob`   | Read blobs from Azure        |
| `google-cloud-storage` | Write objects to GCS         |
| `PyYAML`               | Parse `config.yaml`          |
| `tqdm`                 | Progress bar during transfer |


### `config.yaml`


| Section    | Keys                 | Description                                                              |
| ---------- | -------------------- | ------------------------------------------------------------------------ |
| `azure`    | `account_url`        | Azure storage account URL (e.g. `https://account.blob.core.windows.net`) |
|            | `container_name`     | Source blob container                                                    |
|            | `sas_token`          | Shared Access Signature with **read** permission on the container        |
| `gcp`      | `bucket_name`        | Destination GCS bucket                                                   |
|            | `destination_prefix` | Path prefix in the bucket (e.g. `vhd-test/`)                             |
| `transfer` | `chunk_size_mb`      | Part size in MB (default 256 for large files)                            |
|            | `max_workers`        | Parallel upload workers (default 8)                                      |
|            | `max_retries`          | Retries per failed part (default 5, exponential backoff)                 |
|            | `checkpoint_dir`     | Directory for resume checkpoints (default `.checkpoints`)                |
|            | `validation_chunk_size_mb` | SHA256 streaming chunk size in MB (default 64)                     |
|            | `files`              | List of blob names to transfer                                           |


---

## Prerequisites

Before you start, ensure you have:

1. **Network access** to Azure Blob Storage and Google Cloud Storage.
2. **Azure SAS token** with read (`r`) permission on the source container.
3. **GCP credentials** with permission to write to the destination bucket — either via `gcloud auth application-default login` (recommended for local dev) or a service account JSON key.
4. **Google Cloud SDK (`gcloud`)** if using Application Default Credentials.
5. **Docker** (for the Docker path) or **Python 3.11+** (for the native path).

---

## Step 1 — Get the project files

Clone or copy the project to the new machine:

```bash
git clone <YOUR_REPO_URL> azure-gcs-transfer-script
cd azure-gcs-transfer-script
```

If you are copying files manually, place at least these in the `azure-gcs-transfer-script` folder:

- `transfer.py`
- `config.yaml` (or copy from `config.example.yaml`)
- `requirements.txt`
- `Dockerfile`
- `docker-compose.yml`

---

## Step 2 — Configure Azure and GCS settings

From the `azure-gcs-transfer-script` directory, copy the example config and edit it:

```bash
cp config.example.yaml config.yaml
```

Edit `config.yaml` with your values:

```yaml
azure:
  account_url: "https://YOUR_STORAGE_ACCOUNT.blob.core.windows.net"
  container_name: "YOUR_CONTAINER"
  sas_token: "YOUR_SAS_TOKEN"

gcp:
  bucket_name: "your-gcs-bucket"
  destination_prefix: "vhd-test/"

transfer:
  chunk_size_mb: 64
  files:
    - "test-100mb.vhd"
    - "another-file.vhd"
```

**Important:** Do not commit `config.yaml` if it contains secrets. Keep SAS tokens and credentials out of version control.

---

## Step 3 — Authenticate with Google Cloud

The script uses **Application Default Credentials (ADC)**. You do not need to change `transfer.py` — the Google client library picks up credentials automatically.

### Option 1 — gcloud login (recommended for local dev)

Install the [Google Cloud SDK](https://cloud.google.com/sdk/docs/install) if you do not have it:

**macOS:**

```bash
brew install --cask google-cloud-sdk
```

**Ubuntu/Debian:**

```bash
curl https://sdk.cloud.google.com | bash
exec -l $SHELL
```

Log in and store Application Default Credentials:

```bash
gcloud auth login
gcloud auth application-default login
gcloud config set project YOUR_GCP_PROJECT_ID
```

This writes credentials to:

```
~/.config/gcloud/application_default_credentials.json
```

Your Google account (or the account you choose during login) must have write access to the GCS bucket in `config.yaml` (e.g. `roles/storage.objectAdmin` on the bucket).

Verify ADC is working:

```bash
gcloud auth application-default print-access-token
```

No `GOOGLE_APPLICATION_CREDENTIALS` export is required for native Python — the client library finds the file above automatically. Docker Compose mounts this same file into the container (see Option A below).

### Option 2 — Service account JSON key (for CI/CD or servers)

If you cannot use interactive gcloud login, use a service account key file instead:

```bash
mkdir -p secrets
cp /path/to/your-service-account-key.json secrets/gcp-credentials.json
chmod 600 secrets/gcp-credentials.json
export GOOGLE_APPLICATION_CREDENTIALS="$(pwd)/secrets/gcp-credentials.json"
```

For Docker with a service account key, set `GCP_ADC_FILE` when running:

```bash
GCP_ADC_FILE="$(pwd)/secrets/gcp-credentials.json" docker compose run --rm transfer
```

---

## Option A — Run with Docker (recommended)

### A1. Install Docker

**macOS (Homebrew):**

```bash
brew install --cask docker
open -a Docker
```

**Ubuntu/Debian:**

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
sudo chmod a+r /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker $USER
newgrp docker
```

Verify:

```bash
docker --version
docker compose version
```

### A2. Authenticate with gcloud (if not done in Step 3)

Docker cannot use your browser login directly. Run this on the **host machine** before starting the container:

```bash
gcloud auth application-default login
```

Confirm the credentials file exists:

```bash
ls ~/.config/gcloud/application_default_credentials.json
```

### A3. Build the image

From the `azure-gcs-transfer-script` directory (where you cloned or copied the project in Step 1):

```bash
docker compose build
```

### A4. Run the transfer

`docker-compose.yml` automatically mounts your gcloud ADC file into the container:

```
~/.config/gcloud/application_default_credentials.json  →  /secrets/gcp-credentials.json
```

Run:

```bash
docker compose run --rm transfer
```

To use a service account key instead of gcloud ADC:

```bash
GCP_ADC_FILE="$(pwd)/secrets/gcp-credentials.json" docker compose run --rm transfer
```

Expected output:

```
Transferring: test-100mb.vhd
Size: 100.00 MB
100%|██████████| 100M/100M ...
SUCCESS: test-100mb.vhd
```

### A5. Run without docker-compose (alternative)

From the `azure-gcs-transfer-script` directory:

```bash
docker build -t azure-gcs-transfer .

docker run --rm \
  -v "$(pwd)/config.yaml:/app/config.yaml:ro" \
  -v "$HOME/.config/gcloud/application_default_credentials.json:/secrets/gcp-credentials.json:ro" \
  -e GOOGLE_APPLICATION_CREDENTIALS=/secrets/gcp-credentials.json \
  azure-gcs-transfer
```

---

## Option B — Run with native Python

### B1. Install Python

**macOS:**

```bash
brew install python@3.13
```

**Ubuntu/Debian:**

```bash
sudo apt-get update
sudo apt-get install -y python3 python3-venv python3-pip
```

Verify:

```bash
python3 --version
```

### B2. Create a virtual environment

```bash
cd /path/to/azure-gcs-transfer-script
python3 -m venv .venv
source .venv/bin/activate
```

On Windows (PowerShell):

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### B3. Install dependencies

```bash
pip install --upgrade pip
pip install -r requirements.txt
```

### B4. Authenticate with gcloud (if not done in Step 3)

```bash
gcloud auth login
gcloud config set project YOUR_GCP_PROJECT_ID
gcloud auth application-default login
```

If you use a service account JSON key instead, export its path:

```bash
export GOOGLE_APPLICATION_CREDENTIALS="$(pwd)/secrets/gcp-credentials.json"
```

With gcloud ADC, no export is needed — the client library reads `~/.config/gcloud/application_default_credentials.json` automatically.

### B5. Run the transfer

```bash
python transfer.py
```

---

## Post-transfer validation

After a successful upload (or when the destination already exists), the script validates integrity **without downloading the full file to disk**.

### SHA256 validation process

1. Confirm the destination GCS object exists.
2. Compare Azure source size vs GCS destination size.
3. Stream the Azure blob in 64 MB chunks and compute **SHA256** (`source_sha256`).
4. Stream the GCS object in 64 MB chunks and compute **SHA256** (`destination_sha256`).
5. Compare checksums and record results in `transfer_times.json`.

Console output during validation:

```
Validation started
Source checksum completed
Destination checksum completed
Validation passed
```

### Additional validation time

Validation reads the full file twice (once from Azure, once from GCS) over the network. For large VHDs this adds significant time on top of the transfer itself — expect roughly **2× the transfer duration** for the validation pass alone at similar bandwidth. `validation_duration_seconds` is recorded separately; `duration_seconds` and `throughput_mbps` reflect **transfer time only**.

### `transfer_times.json`

Every transfer attempt appends a new record. Previous attempts are never overwritten. Older records without validation fields remain valid; new records include the extra fields below.

| Field | Meaning |
|-------|---------|
| `status` | Transfer outcome: `success`, `failed`, or `skipped` (already in GCS) |
| `validation_status` | `passed`, `failed`, or `skipped` (transfer did not complete) |
| `size_match` | `true` if Azure and GCS byte counts match |
| `checksum_match` | `true` if `source_sha256` equals `destination_sha256` |
| `validation_duration_seconds` | Time spent on validation only |
| `error_message` | Failure reason, or `null` on success |

### Example entries

**Successful transfer with validation passed:**

```json
{
  "blob_name": "test-1gb.vhd",
  "destination_name": "vhd-test/test-1gb.vhd",
  "source_size_bytes": 1073741824,
  "source_size_gb": 1.0,
  "duration_seconds": 83.08,
  "duration_human": "1m 23s",
  "throughput_mbps": 103.39,
  "status": "success",
  "started_at": "2026-06-23T12:19:14.329869+00:00",
  "finished_at": "2026-06-23T12:20:37.411110+00:00",
  "destination_size_bytes": 1073741824,
  "destination_size_gb": 1.0,
  "source_sha256": "8f7ab2c4e1d09f3a6b5c8d2e7f0a1b3c5d6e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2",
  "destination_sha256": "8f7ab2c4e1d09f3a6b5c8d2e7f0a1b3c5d6e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2",
  "validation_status": "passed",
  "size_match": true,
  "checksum_match": true,
  "validated_at": "2026-06-23T12:20:50.000000+00:00",
  "validation_duration_seconds": 12.58,
  "error_message": null
}
```

**Failed transfer (validation skipped):**

```json
{
  "blob_name": "test-1gb.vhd",
  "status": "failed",
  "validation_status": "skipped",
  "size_match": null,
  "checksum_match": null,
  "error_message": "Connection reset by peer"
}
```

**Checksum mismatch detected:**

```json
{
  "validation_status": "failed",
  "size_match": true,
  "checksum_match": false,
  "error_message": "SHA256 checksum mismatch"
}
```

---

## Verify the transfer in GCS

List uploaded objects:

```bash
gcloud storage ls gs://YOUR_BUCKET/vhd-test/
```

Or with the Google Cloud Console: open **Cloud Storage → Buckets → your bucket → vhd-test/**.

---

## Troubleshooting


| Error                                            | Likely cause                      | Fix                                                                                                                    |
| ------------------------------------------------ | --------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `AuthenticationError` / 403 from Azure           | Expired or invalid SAS token      | Generate a new SAS token with read permission                                                                          |
| `google.auth.exceptions.DefaultCredentialsError` | GCP credentials not found         | Run `gcloud auth application-default login`, or set `GOOGLE_APPLICATION_CREDENTIALS` to a service account JSON         |
| Docker mount error / empty credentials           | ADC file missing on host          | Run `gcloud auth application-default login` and confirm `~/.config/gcloud/application_default_credentials.json` exists |
| `403 Forbidden` from GCS                         | Account lacks bucket write access | Grant your user or service account `storage.objectCreator` or `storage.objectAdmin` on the bucket                      |
| `BlobNotFound`                                   | Wrong blob name in `config.yaml`  | Confirm the file name exists in the Azure container                                                                    |
| `Size mismatch`                                  | Incomplete compose or corrupt part | Re-run the script; completed parts are resumed from checkpoint                                                         |
| `SHA256 checksum mismatch`                       | Corruption during transfer         | Re-transfer the file; inspect network stability                                                                        |
| `validation_status: failed` in log             | Size or checksum mismatch          | Check `error_message` in `transfer_times.json` and re-run transfer                                                     |


---

## File layout after setup

```
azure-gcs-transfer-script/
├── config.yaml              # Your Azure/GCP settings (not for git)
├── config.example.yaml      # Template
├── transfer.py              # Main script
├── requirements.txt         # Python dependencies
├── Dockerfile
├── docker-compose.yml       # Auto-mounts gcloud ADC into container
├── INSTALLATION.md          # This guide
├── .checkpoints/            # Resume state and transfer timing log (not for git)
│   └── transfer_times.json  # Per-file duration and throughput history
└── secrets/                 # Optional — only if using service account key
    └── gcp-credentials.json # GCP service account key (not for git)

~/.config/gcloud/
└── application_default_credentials.json  # Created by gcloud auth application-default login
```

---

## Security notes

- Rotate Azure SAS tokens before they expire.
- ADC tokens from `gcloud auth application-default login` expire and may need re-login.
- Restrict GCP access to the minimum bucket permissions required.
- Never commit `config.yaml`, ADC files, or `secrets/gcp-credentials.json` to git.

