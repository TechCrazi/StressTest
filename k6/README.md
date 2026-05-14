## K6 Testing
- Update full-loadtest.js file

  - Test intensity
     - `const VUS` → 50                    `number of concurrent virtual users`
     - `const TEST_DURATION` → "1h"        `how long to run the test`

  - Common size units
    - `const KB` → 1024 `file size in KB`
    - `const MB` → 1024 * 1024 `file size in MB`

  - File size buckets (in bytes)
    - `const SMALL_MIN`  → 1 * KB
    - `const SMALL_MAX`  → 100 * KB
    - `const MED_MIN`    → 100 * KB
    - `const MED_MAX`    → 1 * MB
    - `const LARGE_MIN`  → 1 * MB
    - `const LARGE_MAX`  → 10 * MB
    - `const HUGE_MIN`   → 10 * MB
    - `const HUGE_MAX`   → 50 * MB

  - Bucket distribution (must roughly sum to 1.0)
    - `const P_SMALL` → 0.45   `45% of messages in 1–100 KB`
    - `const P_MED`   → 0.45   `45% in 100 KB–1 MB`
    - `const P_LARGE` → 0.05   `05% in 1–10 MB`
    - `const P_HUGE`  → 0.05   `05% in 10–50 MB`

  - Protocol split
    - `const GRPC_RATIO` → 0.8; `0.8 → 80% gRPC, 20% HTTP`

  - Endpoint configuration - Point this to the right ingest FQDN
    - `const BASE_HOST` → "stresstest.mc.dev.testme.com"


- Run K6 load test:
  - .\k6.exe run full-loadtest.js
  - .\k6.exe cloud run full-loadtest.js

## LKTransfer gRPC testing
- New script: `lktransfer-loadtest.js`
  - gRPC-only. It does not send HTTP traffic.
  - Uses `Protos/lktransferws.proto`, which is a minimal LKTransfer proto subset rebuilt from the generated files in `Protos-LKTransfer`.
  - The script resolves its proto import from `../Protos` relative to the `k6` folder.

- Supported methods via `LK_METHOD`
  - `ValidateAccount`
  - `RegisterAccount`
  - `FileRequest`
  - `FileRequestCmp`
  - `FileSubmitCmp`
  - `FileSubmitJava`
  - `TestInterfaces`

- Common environment variables
  - `LK_GRPC_TARGET` example: `host.example.com:443`
  - `LK_PLAINTEXT` example: `false`
  - `LK_VERIFY_SSL_CERT` example: `true`
  - `LK_INSECURE_SKIP_TLS_VERIFY` example: `true`
  - `LK_VUS` example: `10`
  - `LK_DURATION` example: `1m`
  - `LK_ACCOUNT_NO`
  - `LK_PASSWORD`
  - `LK_TASK_ID`

- TLS behavior
  - Set `LK_VERIFY_SSL_CERT=true` to enforce certificate validation.
  - `LK_INSECURE_SKIP_TLS_VERIFY` remains available for backward compatibility.

- Method-specific variables
  - `RegisterAccount`: `LK_MACHINE_KEY`, `LK_MACHINE_NAME`, `LK_TRANSFER_TYPE_ID`
  - `FileSubmitCmp` and `FileSubmitJava`: `LK_ACCOUNT_ID`, `LK_SERVER_KEY`, `LK_FILE_NAME`, `LK_SOURCE_LOCATION`, `LK_FILE_SIZE_BYTES`
  - `TestInterfaces`: `LK_ASSEMBLY_NAME`, `LK_PROCESS_ARGS`, `LK_FILE_SIZE_BYTES`

- Optional request override
  - `LK_REQUEST_JSON` accepts a flat JSON object that is merged onto the generated request body.

- Example commands
  - `k6 run -e LK_GRPC_TARGET=host.example.com:443 -e LK_METHOD=ValidateAccount -e LK_ACCOUNT_NO=acct -e LK_PASSWORD=secret k6/lktransfer-loadtest.js`
  - `k6 run -e LK_GRPC_TARGET=host.example.com:443 -e LK_METHOD=FileSubmitCmp -e LK_ACCOUNT_NO=acct -e LK_PASSWORD=secret -e LK_ACCOUNT_ID=1 -e LK_TASK_ID=7 -e LK_SERVER_KEY=server-a -e LK_FILE_SIZE_BYTES=65536 k6/lktransfer-loadtest.js`

- Docker Compose
  - Compose file: `docker-compose.lktransfer-k6.yaml`
  - Runs the gRPC-only LKTransfer script.
  - Run with shell env overrides:
    - `LK_GRPC_TARGET=host.example.com:443 LK_METHOD=ValidateAccount LK_VERIFY_SSL_CERT=true LK_ACCOUNT_NO=acct LK_PASSWORD=secret docker compose -f docker-compose.lktransfer-k6.yaml run --rm lktransfer-k6`
  - Windows PowerShell:
    - `$env:LK_GRPC_TARGET = "host.example.com:443"`
    - `$env:LK_METHOD = "ValidateAccount"`
    - `$env:LK_VERIFY_SSL_CERT = "true"`
    - `$env:LK_ACCOUNT_NO = "acct"`
    - `$env:LK_PASSWORD = "secret"`
    - `docker compose -f docker-compose.lktransfer-k6.yaml run --rm lktransfer-k6`
  - Windows CMD:
    - `set LK_GRPC_TARGET=host.example.com:443`
    - `set LK_METHOD=ValidateAccount`
    - `set LK_VERIFY_SSL_CERT=true`
    - `set LK_ACCOUNT_NO=acct`
    - `set LK_PASSWORD=secret`
    - `docker compose -f docker-compose.lktransfer-k6.yaml run --rm lktransfer-k6`
  - Override method-specific values the same way, for example:
    - `LK_GRPC_TARGET=host.example.com:443 LK_METHOD=FileSubmitCmp LK_ACCOUNT_NO=acct LK_PASSWORD=secret LK_ACCOUNT_ID=1 LK_TASK_ID=7 LK_SERVER_KEY=server-a LK_FILE_SIZE_BYTES=65536 docker compose -f docker-compose.lktransfer-k6.yaml run --rm lktransfer-k6`
