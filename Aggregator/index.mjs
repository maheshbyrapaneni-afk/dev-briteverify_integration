import { S3Client, GetObjectCommand, PutObjectCommand, ListObjectsV2Command } from "@aws-sdk/client-s3";
import { stringify } from "csv-stringify/sync";
import { Client as SSHClient } from "ssh2";
import fs from "fs";
import path from "path";

const CONFIG = {
  S3_BUCKET: process.env.S3_BUCKET,
  COMPLETED_PREFIX: "BriteVerifyValidationLatest/Completed/",
  PROCESSING_PREFIX: "BriteVerifyValidationLatest/Processing/",
  OUTPUT_PREFIX: "BriteVerifyValidationLatest/Output/",
  LOG_PREFIX: "BriteVerifyValidationLatest/Logs/",
  SFMC_SFTP_HOST: process.env.SFMC_SFTP_HOST,
  SFMC_SFTP_PORT: parseInt(process.env.SFMC_SFTP_PORT || "22", 10),
  SFMC_SFTP_USER: process.env.SFMC_SFTP_USER,
  SFMC_SFTP_PASS: process.env.SFMC_SFTP_PASS,
  SFMC_REMOTE_DIR: process.env.SFMC_REMOTE_DIR || "/Import/",
};

const s3 = new S3Client({});

function cstTimestamp() {
  return new Date().toLocaleString("en-US", { timeZone: "America/Chicago", timeZoneName: "short" });
}

export const handler = async (event) => {
  try {
    const { completedKey } = extractS3Info(event);
    const jobFolder = extractJobFolder(completedKey);

    const jobMetaKey = `${CONFIG.PROCESSING_PREFIX}${jobFolder}/job_meta.json`;
    const jobMeta = await readJSONFromS3(CONFIG.S3_BUCKET, jobMetaKey);

    const completedFiles = await listCompletedResults(jobFolder);

    if (completedFiles.length < jobMeta.totalChunks) {
      console.log(`Job ${jobFolder} — ${completedFiles.length}/${jobMeta.totalChunks} chunks done. Waiting.`);
      return { status: "WAITING", completed: completedFiles.length, total: jobMeta.totalChunks };
    }

    console.log(`All ${jobMeta.totalChunks} chunks completed. Starting aggregation.`);

    const aggregatorStartedAt = cstTimestamp();
    const aggregatorStartMs = Date.now();
    const allResults = [];
    const processorChunkTimings = [];

    for (const fileKey of completedFiles) {
      const data = await readJSONFromS3(CONFIG.S3_BUCKET, fileKey);
      if (Array.isArray(data.results)) {
        allResults.push(...data.results);
      }
      if (data.processorTiming) {
        processorChunkTimings.push(data.processorTiming);
      }
    }

    const originalFilename = path.basename(jobMeta.originalFile, path.extname(jobMeta.originalFile));
    const outputFilename = `${originalFilename}-validated.csv`;
    const tempFilePath = `/tmp/${outputFilename}`;
    const outputKey = `${CONFIG.OUTPUT_PREFIX}${outputFilename}`;

    const csv = stringify(allResults, {
      header: true,
      columns: ["LeadID", "Email", "ValidationStatus", "ValidationDetail", "ValidatedAt", "BriteVerifyJobId"],
    });
    fs.writeFileSync(tempFilePath, csv);

    const csvGeneratedAt = cstTimestamp();

    await uploadFileToS3(tempFilePath, CONFIG.S3_BUCKET, outputKey);
    await uploadFileToSFMC(tempFilePath, outputFilename);

    const sftpUploadedAt = cstTimestamp();

    fs.unlinkSync(tempFilePath);

    const aggregatorCompletedAt = cstTimestamp();
    const aggregatorDuration = `${Math.round((Date.now() - aggregatorStartMs) / 1000)}s`;

    // Calculate total pipeline duration from splitter start to aggregator end
    const splitterStartTime = jobMeta.splitter?.startedAt ? new Date(jobMeta.splitter.startedAt) : null;
    const totalPipelineDuration = splitterStartTime
      ? `${Math.round((Date.now() - splitterStartTime.getTime()) / 1000)}s`
      : "unknown";

    // Build and save job log
    const jobLog = {
      jobId: jobMeta.jobId,
      originalFile: jobMeta.originalFile,
      totalRecords: allResults.length,
      totalChunks: jobMeta.totalChunks,
      splitter: jobMeta.splitter || {},
      processor: {
        chunks: processorChunkTimings.sort((a, b) => a.chunkIndex - b.chunkIndex),
      },
      aggregator: {
        startedAt: aggregatorStartedAt,
        csvGeneratedAt,
        sftpUploadedAt,
        completedAt: aggregatorCompletedAt,
        duration: aggregatorDuration,
      },
      totalPipelineDuration,
    };

    const logKey = `${CONFIG.LOG_PREFIX}${jobFolder}.json`;
    await s3.send(new PutObjectCommand({
      Bucket: CONFIG.S3_BUCKET,
      Key: logKey,
      Body: JSON.stringify(jobLog, null, 2),
      ContentType: "application/json",
    }));

    console.log(`Job log saved to ${logKey}`);

    return {
      status: "SUCCEEDED",
      totalRecords: allResults.length,
      outputKey,
      logKey,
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
      completedKey: decodeURIComponent(event.Records[0].s3.object.key.replace(/\+/g, " ")).trim(),
    };
  }
  throw new Error("Invalid S3 event format");
}

function extractJobFolder(completedKey) {
  const parts = completedKey.split("/");
  return parts[parts.length - 2];
}

async function readJSONFromS3(bucket, key) {
  const resp = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }));
  const chunks = [];
  for await (const chunk of resp.Body) chunks.push(chunk);
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

async function listCompletedResults(jobFolder) {
  const prefix = `${CONFIG.COMPLETED_PREFIX}${jobFolder}/result_`;
  const resp = await s3.send(new ListObjectsV2Command({ Bucket: CONFIG.S3_BUCKET, Prefix: prefix }));
  return (resp.Contents || []).map(obj => obj.Key);
}

async function uploadFileToS3(filePath, bucket, key) {
  const readStream = fs.createReadStream(filePath);
  await s3.send(new PutObjectCommand({
    Bucket: bucket,
    Key: key,
    Body: readStream,
    ContentType: "text/csv",
  }));
}

async function uploadFileToSFMC(filePath, filename) {
  return new Promise((resolve, reject) => {
    const conn = new SSHClient();
    const remotePath = `${CONFIG.SFMC_REMOTE_DIR}${filename}`;

    conn.on("ready", () => {
      conn.sftp((err, sftp) => {
        if (err) { conn.end(); return reject(err); }

        const readStream = fs.createReadStream(filePath);
        const writeStream = sftp.createWriteStream(remotePath);

        writeStream.on("close", () => { conn.end(); resolve(); });
        writeStream.on("error", (err) => { conn.end(); reject(err); });
        readStream.on("error", (err) => { conn.end(); reject(err); });

        readStream.pipe(writeStream);
      });
    });

    conn.on("error", reject);

    conn.connect({
      host: CONFIG.SFMC_SFTP_HOST,
      port: CONFIG.SFMC_SFTP_PORT,
      username: CONFIG.SFMC_SFTP_USER,
      password: CONFIG.SFMC_SFTP_PASS,
    });
  });
}
