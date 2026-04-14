# dev-briteverify_integration

AWS Lambda pipeline that validates large email lists via the **BriteVerify Bulk API** and delivers the validated output to **Salesforce Marketing Cloud (SFMC)** via SFTP.

## Architecture

The job runs as three Node.js 20+ ES-module Lambda functions, chained via S3 event triggers:

```
Input CSV (S3)
     │
     ▼
┌──────────────┐    chunks     ┌──────────────┐   results    ┌──────────────┐
│  Splitter    │ ────────────► │  Processor   │ ───────────► │  Aggregator  │
└──────────────┘   to S3       └──────────────┘   to S3      └──────────────┘
                                                                    │
                                                                    ▼
                                                         SFMC SFTP + Output S3
```

| Function | Role |
|---|---|
| **Splitter** | Streams the input CSV from S3 and splits it into fixed-size chunks (default 4000 rows) under `BriteVerifyValidationLatest/Processing/<jobId>/`. Writes a `job_meta.json` describing total chunks. |
| **Processor** | Triggered per chunk. Uploads the chunk to BriteVerify's Bulk Email Verification API, polls until complete, fetches results, and writes them to `BriteVerifyValidationLatest/Completed/<jobId>/`. |
| **Aggregator** | Triggered when each completed result lands. Waits until all chunks are done (`job_meta.totalChunks`), combines results into a single CSV in `BriteVerifyValidationLatest/Output/`, uploads it to SFMC via SFTP, and writes a log. |

## S3 layout

```
s3://<S3_BUCKET>/BriteVerifyValidationLatest/
  ├── Processing/<jobId>/chunk_NNN.json
  ├── Processing/<jobId>/job_meta.json
  ├── Completed/<jobId>/chunk_NNN_result.json
  ├── Output/<jobId>.csv
  └── Logs/<jobId>.log
```

## Environment variables

Configured per Lambda (never committed to git):

### Splitter
| Var | Description |
|---|---|
| `S3_BUCKET` | Working bucket for chunks and results |

### Processor
| Var | Description |
|---|---|
| `S3_BUCKET` | Same bucket as Splitter |
| `BRITEVERIFY_API_KEY` | BriteVerify Bulk API key |

### Aggregator
| Var | Description |
|---|---|
| `S3_BUCKET` | Same bucket as Splitter |
| `SFMC_SFTP_HOST` | SFMC SFTP host |
| `SFMC_SFTP_PORT` | SFMC SFTP port (default `22`) |
| `SFMC_SFTP_USER` | SFMC SFTP username |
| `SFMC_SFTP_PASS` | SFMC SFTP password |
| `SFMC_REMOTE_DIR` | Remote import dir (default `/Import/`) |

## Local setup

Each function is independent — install its dependencies from its own folder:

```bash
cd Splitter && npm install
cd ../Processor && npm install
cd ../Aggregator && npm install
```

## Deployment

`node_modules/` and `*.zip` are git-ignored. A CI/CD workflow (GitHub Actions) will be added to package each function and deploy to AWS Lambda.

## Repository layout

```
.
├── Splitter/
│   ├── index.mjs
│   ├── package.json
│   └── package-lock.json
├── Processor/
│   ├── index.mjs
│   ├── package.json
│   └── package-lock.json
├── Aggregator/
│   ├── index.mjs
│   ├── package.json
│   └── package-lock.json
├── .gitignore
└── README.md
```
