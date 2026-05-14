import grpc from "k6/net/grpc";
import encoding from "k6/encoding";
import { check, sleep } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";

// LKTransfer load generation is gRPC-only. This script does not send HTTP traffic.
const VUS = Number(__ENV.LK_VUS || 1);
const TEST_DURATION = __ENV.LK_DURATION || "30s";
const GRPC_TARGET = __ENV.LK_GRPC_TARGET || "localhost:5001";
const METHOD = __ENV.LK_METHOD || "ValidateAccount";
const PLAINTEXT = parseBoolean(__ENV.LK_PLAINTEXT, false);
const VERIFY_SSL_CERT = parseBoolean(__ENV.LK_VERIFY_SSL_CERT, false);
const INSECURE_SKIP_TLS_VERIFY = VERIFY_SSL_CERT
  ? false
  : parseBoolean(__ENV.LK_INSECURE_SKIP_TLS_VERIFY, true);
const DEBUG_RESPONSE = parseBoolean(__ENV.LK_DEBUG_RESPONSE, false);
const SLEEP_SECONDS = Number(__ENV.LK_SLEEP_SECONDS || 0);
const CONNECT_TIMEOUT = __ENV.LK_CONNECT_TIMEOUT || "10s";

const ACCOUNT_NO = __ENV.LK_ACCOUNT_NO || "";
const PASSWORD = __ENV.LK_PASSWORD || "";
const TASK_ID = Number(__ENV.LK_TASK_ID || 1);
const MACHINE_KEY = __ENV.LK_MACHINE_KEY || "k6-machine";
const MACHINE_NAME = __ENV.LK_MACHINE_NAME || "k6-runner";
const TRANSFER_TYPE_ID = Number(__ENV.LK_TRANSFER_TYPE_ID || 1);
const ACCOUNT_ID = __ENV.LK_ACCOUNT_ID || "1";
const SERVER_KEY = __ENV.LK_SERVER_KEY || "";
const FILE_NAME = __ENV.LK_FILE_NAME || "k6-test.bin";
const SOURCE_LOCATION = __ENV.LK_SOURCE_LOCATION || "k6";
const FILE_SIZE_BYTES = Number(__ENV.LK_FILE_SIZE_BYTES || 65536);
const ASSEMBLY_NAME = __ENV.LK_ASSEMBLY_NAME || "LKTransfer.K6";
const PROCESS_ARGS = __ENV.LK_PROCESS_ARGS || "--mode=k6";
const REQUEST_OVERRIDE = parseJsonEnv(__ENV.LK_REQUEST_JSON);

const client = new grpc.Client();
client.load(["../Protos"], "lktransferws.proto");

export const transport_failures = new Counter("lktransfer_transport_failures");
export const business_failures = new Counter("lktransfer_business_failures");
export const business_success = new Counter("lktransfer_business_success");
export const request_payload_bytes = new Counter("lktransfer_request_payload_bytes");
export const transport_failure_rate = new Rate("lktransfer_transport_failure_rate");
export const business_failure_rate = new Rate("lktransfer_business_failure_rate");
export const rpc_duration = new Trend("lktransfer_rpc_duration");

export const options = {
  insecureSkipTLSVerify: INSECURE_SKIP_TLS_VERIFY,
  vus: VUS,
  duration: TEST_DURATION,
};

function parseBoolean(value, fallback) {
  if (value === undefined) {
    return fallback;
  }

  return String(value).toLowerCase() === "true";
}

function parseJsonEnv(value) {
  if (!value) {
    return null;
  }

  try {
    return JSON.parse(value);
  } catch (error) {
    throw new Error(`LK_REQUEST_JSON must be valid JSON: ${error.message}`);
  }
}

function buildTextPayload(sizeBytes) {
  const seed = `LKTRANSFER-K6-${__VU}-${__ITER}-`;
  let payload = "";

  while (payload.length < sizeBytes) {
    payload += seed;
  }

  return payload.slice(0, sizeBytes);
}

function buildBase64Payload(sizeBytes) {
  return encoding.b64encode(buildTextPayload(sizeBytes));
}

function buildDefaultRequest() {
  switch (METHOD) {
    case "ValidateAccount":
      return {
        accountNo: ACCOUNT_NO,
        password: PASSWORD,
      };

    case "RegisterAccount":
      return {
        accountNo: ACCOUNT_NO,
        password: PASSWORD,
        taskId: TASK_ID,
        machineKey: MACHINE_KEY,
        machineName: MACHINE_NAME,
        transferTypeId: TRANSFER_TYPE_ID,
      };

    case "FileRequest":
    case "FileRequestCmp":
      return {
        accountNo: ACCOUNT_NO,
        password: PASSWORD,
        taskId: TASK_ID,
      };

    case "FileSubmitCmp":
    case "FileSubmitJava":
      return {
        errorMessage: "",
        accountNo: ACCOUNT_NO,
        password: PASSWORD,
        accountId: ACCOUNT_ID,
        taskId: TASK_ID,
        fileName: FILE_NAME,
        sourceLocation: SOURCE_LOCATION,
        length: String(FILE_SIZE_BYTES),
        binaryContents: buildBase64Payload(FILE_SIZE_BYTES),
        machineKey: MACHINE_KEY,
        serverKey: SERVER_KEY,
        isCompressed: false,
      };

    case "TestInterfaces":
      return {
        fileData: buildBase64Payload(FILE_SIZE_BYTES),
        assemblyName: ASSEMBLY_NAME,
        processArgs: PROCESS_ARGS,
        accountNo: ACCOUNT_NO,
        password: PASSWORD,
        taskId: TASK_ID,
      };

    default:
      throw new Error(
        `Unsupported LK_METHOD "${METHOD}". Supported values: ValidateAccount, RegisterAccount, FileRequest, FileRequestCmp, FileSubmitCmp, FileSubmitJava, TestInterfaces.`
      );
  }
}

function buildRequest() {
  const request = buildDefaultRequest();

  if (!REQUEST_OVERRIDE) {
    return request;
  }

  return {
    ...request,
    ...REQUEST_OVERRIDE,
  };
}

function getPayloadSizeBytes() {
  switch (METHOD) {
    case "FileSubmitCmp":
    case "FileSubmitJava":
    case "TestInterfaces":
      return FILE_SIZE_BYTES;

    default:
      return 0;
  }
}

function getBusinessError(message) {
  if (!message) {
    return "empty response";
  }

  if (METHOD === "TestInterfaces") {
    return message.error || "";
  }

  return message.errorMessage || "";
}

function summarizeMessage(message) {
  if (!message) {
    return "null";
  }

  const copy = { ...message };
  const largeFields = ["binaryContents", "delivered", "fileData", "result"];

  for (const field of largeFields) {
    if (typeof copy[field] === "string" && copy[field].length > 64) {
      copy[field] = `${copy[field].slice(0, 64)}...(truncated)`;
    }
  }

  return JSON.stringify(copy);
}

export default function () {
  const request = buildRequest();
  const payloadSizeBytes = getPayloadSizeBytes();
  const methodPath = `LKTransferWS/${METHOD}`;
  let response;
  let transportOk = false;
  let businessOk = false;

  if (payloadSizeBytes > 0) {
    request_payload_bytes.add(payloadSizeBytes);
  }

  const startedAt = Date.now();

  try {
    client.connect(GRPC_TARGET, {
      plaintext: PLAINTEXT,
      timeout: CONNECT_TIMEOUT,
    });

    response = client.invoke(methodPath, request);
    transportOk = !!(response && response.status === grpc.StatusOK);
    businessOk = transportOk && getBusinessError(response.message) === "";
  } catch (error) {
    transportOk = false;
    businessOk = false;

    if (DEBUG_RESPONSE) {
      console.log(`[${METHOD}] invoke failed: ${error.message}`);
    }
  } finally {
    rpc_duration.add(Date.now() - startedAt);
    client.close();
  }

  transport_failure_rate.add(!transportOk);
  business_failure_rate.add(!businessOk);

  check(response || { status: 0, message: null }, {
    "gRPC transport is OK": () => transportOk,
    "LKTransfer business response is OK": () => businessOk,
  });

  if (!transportOk) {
    transport_failures.add(1);
  } else if (!businessOk) {
    business_failures.add(1);
  } else {
    business_success.add(1);
  }

  if (DEBUG_RESPONSE && response) {
    console.log(
      `[${METHOD}] status=${response.status} body=${summarizeMessage(response.message)}`
    );
  }

  if (SLEEP_SECONDS > 0) {
    sleep(SLEEP_SECONDS);
  }
}
