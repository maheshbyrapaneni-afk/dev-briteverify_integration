import { S3Client, GetObjectCommand, PutObjectCommand } from "@aws-sdk/client-s3";

const CONFIG = {
  API_BASE_URL: "https://bulk-api.briteverify.com/api/v3",
  API_KEY: process.env.BRITEVERIFY_API_KEY,
  POLL_INTERVAL_MS: 5000,
  POLL_MAX_ATTEMPTS: 120,
  S3_BUCKET: process.env.S3_BUCKET,
  COMPLETED_PREFIX: "BriteVerifyValidationLatest/Completed/",
};

const s3 = new S3Client({});

function cstTimestamp() {
  return new Date().toLocaleString("en-US", { timeZone: "America/Chicago", timeZoneName: "short" }).replace(",", "");
}


function getAuthHeaders() {
  return {
    "Authorization": `ApiKey: ${CONFIG.API_KEY}`,
    "Content-Type": "application/json",
  };
}

export const handler = async (event) => {
  try {
    const { bucket, chunkKey } = extractS3Info(event);

    if (chunkKey.endsWith("job_meta.json")) {
      return { status: "SKIPPED", reason: "job_meta.json ignored" };
    }

    const chunkData = await readChunkFromS3(bucket, chunkKey);
    const { chunkIndex, records } = chunkData;

    const jobFolder = extractJobFolder(chunkKey);
    const chunkStartMs = Date.now();

    // Step 1: Create list and start verification
    const submittedAt = cstTimestamp();
    const listId = await submitChunk(records);
    console.log(`Chunk ${chunkIndex} — BriteVerify list created: ${listId}`);

    // Step 2: Poll until complete
    const { pageCount, pollAttempts } = await pollList(listId);
    const apiProcessingCompletedAt = cstTimestamp();
    const apiProcessingDuration = `${Math.round((Date.now() - chunkStartMs) / 1000)}s`;
    console.log(`Chunk ${chunkIndex} — Verification complete. Pages: ${pageCount}`);

    // Step 3: Fetch results
    const apiResults = await fetchResults(listId, pageCount);
    const resultsFetchedAt = cstTimestamp();
    const totalDuration = `${Math.round((Date.now() - chunkStartMs) / 1000)}s`;
    console.log(`Chunk ${chunkIndex} — Fetched ${apiResults.length} results`);

    // Match BriteVerify results back to original records by index (order is preserved)
    const validatedAt = cstTimestamp();
    const results = apiResults.map((result, i) => {
      const original = records[i] || {};
      return {
        LeadID: original.LeadID || original.leadId || "",
        Email: result.email?.email || "",
        ValidationStatus: result.email?.status || "",
        ValidationDetail: result.email?.secondary_status || "",
        ValidatedAt: validatedAt,
        BriteVerifyJobId: listId,
      };
    });

    const resultKey = `${CONFIG.COMPLETED_PREFIX}${jobFolder}/result_${String(chunkIndex).padStart(4, "0")}.json`;

    const processorTiming = {
      chunkIndex,
      recordCount: records.length,
      briteVerifyJobId: listId,
      submittedAt,
      apiProcessingCompletedAt,
      apiProcessingDuration,
      resultsFetchedAt,
      pollAttempts,
      totalDuration,
    };

    await s3.send(new PutObjectCommand({
      Bucket: CONFIG.S3_BUCKET,
      Key: resultKey,
      Body: JSON.stringify({ chunkIndex, BriteVerifyJobId: listId, processorTiming, results }),
      ContentType: "application/json",
    }));

    return {
      status: "SUCCEEDED",
      chunkIndex,
      BriteVerifyJobId: listId,
      resultKey,
    };

  } catch (err) {
    console.error(err);
    return {
      status: "FAILED",
      error: err.message,
    };
  }
};

function extractS3Info(event) {
  if (event.Records?.[0]?.s3) {
    return {
      bucket: event.Records[0].s3.bucket.name,
      chunkKey: decodeURIComponent(event.Records[0].s3.object.key.replace(/\+/g, " ")).trim(),
    };
  }
  throw new Error("Invalid S3 event format");
}

function extractJobFolder(chunkKey) {
  const parts = chunkKey.split("/");
  return parts[parts.length - 2];
}

async function readChunkFromS3(bucket, key) {
  const resp = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }));
  const chunks = [];
  for await (const chunk of resp.Body) chunks.push(chunk);
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

async function submitChunk(records) {
  const contacts = records.map((r) => ({
    email: r.email || r.Email || r.EmailAddress,
  }));

  const resp = await fetch(`${CONFIG.API_BASE_URL}/lists`, {
    method: "POST",
    headers: getAuthHeaders(),
    body: JSON.stringify({ contacts, directive: "start" }),
  });

  if (!resp.ok) {
    const errorBody = await resp.text();
    throw new Error(`BriteVerify POST /lists failed (${resp.status}): ${errorBody}`);
  }

  const body = await resp.json();
  return body.list.id;
}

async function pollList(listId) {
  let pollAttempts = 0;

  for (let attempt = 1; attempt <= CONFIG.POLL_MAX_ATTEMPTS; attempt++) {
    if (attempt > 1) await sleep(CONFIG.POLL_INTERVAL_MS);
    pollAttempts = attempt;

    const resp = await fetch(`${CONFIG.API_BASE_URL}/lists/${listId}`, {
      headers: getAuthHeaders(),
    });

    if (!resp.ok) throw new Error(`BriteVerify GET /lists/${listId} failed: ${resp.status}`);

    const body = await resp.json();
    console.log(`Poll attempt ${attempt} — state: ${body.state}, progress: ${body.progress}%`);

    if (body.state === "complete") {
      return { pageCount: body.page_count || 1, pollAttempts };
    }

    if (["terminated", "deleted", "expired", "import_error", "exceeds_limit"].includes(body.state)) {
      throw new Error(`BriteVerify list ${listId} ended with state: ${body.state}`);
    }
  }

  throw new Error(`BriteVerify list ${listId} polling timed out after ${CONFIG.POLL_MAX_ATTEMPTS} attempts`);
}

async function fetchResults(listId, pageCount) {
  const allResults = [];

  for (let page = 1; page <= pageCount; page++) {
    const resp = await fetch(`${CONFIG.API_BASE_URL}/lists/${listId}/export/${page}`, {
      headers: getAuthHeaders(),
    });

    if (!resp.ok) throw new Error(`BriteVerify GET export page ${page} failed: ${resp.status}`);

    const body = await resp.json();
    if (Array.isArray(body.results)) {
      allResults.push(...body.results);
    }
  }

  return allResults;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
