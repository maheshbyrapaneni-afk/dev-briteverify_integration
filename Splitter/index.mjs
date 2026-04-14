import { S3Client, GetObjectCommand, PutObjectCommand } from "@aws-sdk/client-s3";
import { parse } from "csv-parse";
import { Transform } from "stream";
import iconv from "iconv-lite";
import path from "path";

const CONFIG = {
  S3_BUCKET: process.env.S3_BUCKET,
  CHUNK_SIZE: 4000,
  PROCESSING_PREFIX: "BriteVerifyValidationLatest/Processing/",
};

const s3 = new S3Client({});

function cstTimestamp() {
  return new Date().toLocaleString("en-US", { timeZone: "America/Chicago", timeZoneName: "short" });
}

export const handler = async (event) => {
  try {
    const splitterStartedAt = cstTimestamp();
    const splitterStartMs = Date.now();

    const { bucket, inputKey } = extractS3Info(event);
    const filename = path.basename(inputKey, path.extname(inputKey));
    const timestamp = new Date().toLocaleString("en-US", {
      timeZone: "America/Chicago", timeZoneName: "short",
      hour: "numeric", minute: "2-digit", second: "2-digit", hour12: true,
    }).replace(/:/g, "_").replace(/ /g, "_");
    const jobId = `${filename}-${timestamp}`;

    let chunk = [];
    let chunkIndex = 0;
    const chunkKeys = [];

    for await (const record of streamCSVFromS3(bucket, inputKey)) {
      chunk.push(record);

      if (chunk.length >= CONFIG.CHUNK_SIZE) {
        const chunkKey = await writeChunkToS3(jobId, chunkIndex, chunk);
        chunkKeys.push(chunkKey);
        chunkIndex++;
        chunk = [];
      }
    }

    if (chunk.length > 0) {
      const chunkKey = await writeChunkToS3(jobId, chunkIndex, chunk);
      chunkKeys.push(chunkKey);
      chunkIndex++;
    }

    const splitterCompletedAt = cstTimestamp();
    const splitterDuration = `${Math.round((Date.now() - splitterStartMs) / 1000)}s`;

    const jobMeta = {
      jobId,
      totalChunks: chunkKeys.length,
      originalFile: inputKey,
      createdAt: new Date().toISOString(),
      chunkKeys,
      splitter: {
        startedAt: splitterStartedAt,
        completedAt: splitterCompletedAt,
        duration: splitterDuration,
      },
    };

    await s3.send(new PutObjectCommand({
      Bucket: CONFIG.S3_BUCKET,
      Key: `BriteVerifyValidationLatest/Processing/${jobId}/job_meta.json`,
      Body: JSON.stringify(jobMeta),
      ContentType: "application/json",
    }));

    return {
      status: "SUCCEEDED",
      jobId,
      totalChunks: chunkKeys.length,
    };

  } catch (err) {
    console.error(err);
    return {
      status: "FAILED",
      error: err.message,
    };
  }
};

async function writeChunkToS3(jobId, chunkIndex, records) {
  const paddedIndex = String(chunkIndex).padStart(4, "0");
  const key = `${CONFIG.PROCESSING_PREFIX}${jobId}/chunk_${paddedIndex}.json`;

  await s3.send(new PutObjectCommand({
    Bucket: CONFIG.S3_BUCKET,
    Key: key,
    Body: JSON.stringify({ chunkIndex, records }),
    ContentType: "application/json",
  }));

  return key;
}

function extractS3Info(event) {
  if (event.Records?.[0]?.s3) {
    return {
      bucket: event.Records[0].s3.bucket.name,
      inputKey: decodeURIComponent(event.Records[0].s3.object.key.replace(/\+/g, " ")).trim(),
    };
  }
  throw new Error("Invalid S3 event format");
}

async function detectEncoding(bucket, key) {
  const probeResp = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key, Range: "bytes=0-3" }));
  const chunks = [];
  for await (const chunk of probeResp.Body) chunks.push(chunk);
  const probe = Buffer.concat(chunks);
  return probe[0] === 0xff && probe[1] === 0xfe ? "utf16le" : "utf8";
}

function createCleaningTransform() {
  let isFirstChunk = true;
  return new Transform({
    transform(chunk, _encoding, callback) {
      try {
        let text = chunk.toString();
        if (isFirstChunk) {
          text = text.replace(/^\uFEFF/, "");
          isFirstChunk = false;
        }
        text = text.replace(/\0/g, "");
        text = text.replace(/[^\x20-\x7E\r\n\t,"]/g, "");
        callback(null, text);
      } catch (err) {
        callback(err);
      }
    },
  });
}

async function* streamCSVFromS3(bucket, key) {
  const encoding = await detectEncoding(bucket, key);
  const resp = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }));

  const decodeStream = encoding === "utf16le"
    ? iconv.decodeStream("utf16le")
    : iconv.decodeStream("utf8");

  const parser = parse({
    columns: true,
    skip_empty_lines: true,
    relax_quotes: true,
    relax_column_count: true,
    trim: true,
    bom: true,
  });

  const stream = resp.Body.pipe(decodeStream).pipe(createCleaningTransform()).pipe(parser);

  for await (const record of stream) {
    if (!isDuplicateHeaderRow(record)) yield record;
  }
}

function isDuplicateHeaderRow(record) {
  const entries = Object.entries(record);
  if (entries.length === 0) return true;
  return entries.every(([key, value]) => String(key).trim() === String(value).trim());
}
