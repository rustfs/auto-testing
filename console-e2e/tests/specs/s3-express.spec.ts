import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import https from "node:https";
import path from "node:path";
import type { BrowserContext, ConsoleMessage, Download, Page, Request, Response, Route } from "@playwright/test";
import { expect, test as base } from "@playwright/test";
import { CONSOLE_BASE_PATH, consolePath } from "../console-path";
import { BucketsPage } from "../pages/buckets-page";
import { BucketSettingsPage } from "../pages/bucket-settings-page";
import { LoginPage } from "../pages/login-page";
import { S3ExpressPage } from "../pages/s3-express-page";
import { createTestData } from "../test-data";

const AZ_ID = process.env.RUSTFS_AZ_ID || "use1-az1";
const REGION = process.env.RUSTFS_REGION || "us-east-1";
const ACCOUNT_ID = process.env.RUSTFS_ACCOUNT_ID || "123456789012";
const ROOT_ACCESS_KEY = process.env.RUSTFS_ACCESS_KEY || "rustfs@test";
const ROOT_SECRET_KEY = process.env.RUSTFS_SECRET_KEY || "rustfs@test";
const SCREENSHOT_DIR = process.env.E2E_SCREENSHOT_DIR || "";

const RAW_CONSOLE_URL = (
  process.env.CONSOLE_BASE_URL ||
  process.env.BUCKET_CONSOLE_URL ||
  process.env.RUSTFS_CONSOLE_URL ||
  process.env.CONSOLE_URL ||
  "http://127.0.0.1:9001"
).replace(/\/+$/, "");
const CONSOLE_ORIGIN = new URL(RAW_CONSOLE_URL).origin;

function deriveDefaultS3Origin(consoleOrigin: string): string {
  const configured = (
    process.env.S3_ENDPOINT ||
    process.env.RUSTFS_S3_ORIGIN ||
    process.env.RUSTFS_ENDPOINT ||
    ""
  ).replace(/\/+$/, "");
  if (configured) return configured;
  const parsed = new URL(consoleOrigin);
  if (parsed.port === "19001") return `${parsed.protocol}//${parsed.hostname}:19000`;
  if (parsed.port === "9001") return `${parsed.protocol}//${parsed.hostname}:9000`;
  return consoleOrigin;
}

const LIVE_S3_ORIGIN = deriveDefaultS3Origin(CONSOLE_ORIGIN);
const EXPLICIT_CROSS_ORIGIN_S3 = (
  process.env.S3_ENDPOINT ||
  process.env.RUSTFS_S3_ORIGIN ||
  ""
).replace(/\/+$/, "");

/**
 * Live RustFS + Console mode is activated whenever CONSOLE_BASE_URL, S3_ENDPOINT,
 * RUSTFS_S3_ORIGIN, BUCKET_CONSOLE_URL, RUSTFS_CONSOLE_URL, CONSOLE_URL, or
 * CONSOLE_EXPRESS_LIVE=1 is configured (unless CONSOLE_EXPRESS_MOCK=1 explicitly
 * requests offline mock mode).
 */
const LIVE_MODE =
  process.env.CONSOLE_EXPRESS_MOCK !== "1" &&
  (process.env.CONSOLE_EXPRESS_LIVE === "1" ||
    Boolean(process.env.CONSOLE_BASE_URL) ||
    Boolean(process.env.S3_ENDPOINT) ||
    Boolean(process.env.RUSTFS_S3_ORIGIN) ||
    Boolean(process.env.BUCKET_CONSOLE_URL) ||
    Boolean(process.env.RUSTFS_CONSOLE_URL) ||
    Boolean(process.env.CONSOLE_URL));

const EXPOSED_EXPRESS_CORS_HEADERS =
  "x-request-id, x-amz-request-id, content-type, content-length, etag, last-modified, location, x-amz-bucket-arn, x-amz-bucket-location-name, x-amz-bucket-location-type, x-amz-bucket-region, x-amz-access-point-alias, x-amz-object-size, x-amz-storage-class, x-amz-checksum-crc32, x-amz-checksum-crc32c, x-amz-checksum-crc64nvme";

const SENSITIVE_PATTERNS: readonly RegExp[] = [
  /x-amz-s3session-token\s*[:=]\s*(?!<REDACTED>|\[REDACTED\]|REDACTED)[^\s&;,"']+/i,
  /X-Amz-Signature=(?!<REDACTED>|\[REDACTED\]|REDACTED)[0-9a-f]{16,}/i,
  /X-Amz-Credential=(?!<REDACTED>|\[REDACTED\]|REDACTED)[^\s&;,"']+/i,
  /Authorization\s*:\s*AWS4-HMAC-SHA256\b[^\n\r]*/i,
  /\bASIAX[0-9A-Fa-f]{16,}\b/,
  /\bv1\.[A-Za-z0-9_-]{16,}\b/,
  /EXPTOK-[A-Za-z0-9_-]{8,}/,
  /EXPSK-[A-Za-z0-9_-]{8,}/,
  /<SecretAccessKey>(?!<REDACTED>|\[REDACTED\])[^<]+<\/SecretAccessKey>/i,
  /<SessionToken>(?!<REDACTED>|\[REDACTED\])[^<]+<\/SessionToken>/i,
];

interface PolicyStatement {
  Sid?: string;
  Effect: "Allow" | "Deny";
  Action?: string[];
  Resource?: string[];
  Condition?: Record<string, unknown>;
}

interface PolicyDocument {
  Version: string;
  Statement: PolicyStatement[];
}

interface MockUserRecord {
  userId: string;
  secretKey: string;
  isAdmin: boolean;
  isOwner: boolean;
  policyNames: string[];
  policy: PolicyDocument;
}

interface MockConsoleSession {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken: string;
  parentUser: string;
  expiresAt: number;
}

interface MockExpressSession {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken: string;
  bucket: string;
  mode: "ReadWrite" | "ReadOnly";
  parentUser: string;
}

interface StoredMockObject {
  data: Buffer;
  etag: string;
  lastModified: string;
}

interface ExpressMockOptions {
  expressEnabled?: boolean;
  directoryBuckets?: string[];
  generalBuckets?: string[];
  legacyDashXS3GeneralBucket?: string;
  objects?: Record<string, { size?: number; etag?: string; body?: string | Buffer }>;
  failRenameStatus?: number;
  failAppendStatus?: number;
  accessPoints?: Array<{ name: string; bucket: string; prefixes: string[]; permissions: string[] }>;
  tags?: Record<string, Array<{ key: string; value: string }>>;
}

interface ExpressMockStore {
  expressEnabled: boolean;
  dirBuckets: string[];
  genBuckets: string[];
  bucketObjects: Map<string, Map<string, StoredMockObject>>;
  bucketPolicies: Map<string, string>;
  accessPoints: Array<{ name: string; bucket: string; prefixes: string[]; permissions: string[]; policy?: string }>;
  tags: Record<string, Array<{ key: string; value: string }>>;
  users: Map<string, MockUserRecord>;
  consoleSessions: Map<string, MockConsoleSession>;
  expressSessions: Map<string, MockExpressSession>;
  failRenameStatus?: number;
  failAppendStatus?: number;
}

interface ZonalWireObservation {
  method: string;
  url: string;
  operation: string;
  hasExpressToken: boolean;
  hasStsSecurityToken: boolean;
  expressToken: string;
}

interface ExpressAuditState {
  createBucketCalls: number;
  renameCalls: number;
  appendCalls: number;
  accessPointCreateCalls: number;
  tagCalls: number;
  listDirectoryBucketCallsOnBrowser: number;
  consoleSessionLogins: number;
  consoleMessages: string[];
  pageErrors: string[];
  exposedCorsHeaders: string[];
  zonalRequests: ZonalWireObservation[];
  accessKeyFixture: string;
  sessionTokenFixture: string;
  secretKeyFixture: string;
  roAccessKeyFixture: string;
  roSessionTokenFixture: string;
  roSecretKeyFixture: string;
  observedSecrets: string[];
}

interface SigV4Credentials {
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  expressSessionToken?: string;
}

interface SignedHttpResponse {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
  text: string;
}

interface LiveExpressInfo {
  azId: string;
  region: string;
  accountId: string;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function escapeXml(value: string): string {
  return value.replace(/[<>&'"]/g, (ch) => {
    const map: Record<string, string> = { "<": "&lt;", ">": "&gt;", "&": "&amp;", "'": "&apos;", '"': "&quot;" };
    return map[ch] ?? ch;
  });
}

function rfc3986Encode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`);
}

function sha256Hex(payload: Buffer | string): string {
  return crypto.createHash("sha256").update(payload).digest("hex");
}

function hmacSha256(key: Buffer | string, data: string): Buffer {
  return crypto.createHmac("sha256", key).update(data, "utf8").digest();
}

function computeMockEtag(data: Buffer): string {
  return `"${crypto.createHash("md5").update(data).digest("hex")}"`;
}

/**
 * Lightweight Node SigV4 HTTP(S) client for Admin V5/V3 management and S3 Express
 * seeding/verification without adding external SDK packages to console-e2e.
 */
async function signedHttpRequest(params: {
  origin: string;
  method: string;
  path: string;
  query?: Array<[string, string]> | Record<string, string>;
  headers?: Record<string, string>;
  body?: Buffer | string | Record<string, unknown>;
  credentials?: SigV4Credentials;
  region?: string;
  service?: string;
}): Promise<SignedHttpResponse> {
  const creds: SigV4Credentials = params.credentials ?? {
    accessKeyId: ROOT_ACCESS_KEY,
    secretAccessKey: ROOT_SECRET_KEY,
  };
  const region = params.region || REGION;
  const service = params.service || (creds.expressSessionToken ? "s3express" : "s3");
  const base = new URL(params.origin);

  let bodyBuf: Buffer;
  const extraHeaders: Record<string, string> = {};
  for (const [k, v] of Object.entries(params.headers ?? {})) {
    extraHeaders[k.toLowerCase()] = v;
  }

  if (params.body === undefined) {
    bodyBuf = Buffer.alloc(0);
  } else if (Buffer.isBuffer(params.body)) {
    bodyBuf = params.body;
  } else if (typeof params.body === "string") {
    bodyBuf = Buffer.from(params.body, "utf8");
  } else {
    bodyBuf = Buffer.from(JSON.stringify(params.body), "utf8");
    if (!extraHeaders["content-type"]) {
      extraHeaders["content-type"] = "application/json";
    }
  }

  const rawPath = params.path.startsWith("/") ? params.path : `/${params.path}`;
  const canonicalUri =
    rawPath === "/"
      ? "/"
      : rawPath
          .split("/")
          .map((seg) => rfc3986Encode(decodeURIComponent(seg)))
          .join("/");

  const rawPairs: Array<[string, string]> = Array.isArray(params.query)
    ? params.query
    : Object.entries(params.query ?? {});
  const encodedPairs = rawPairs
    .map(([k, v]) => [rfc3986Encode(k), rfc3986Encode(v)] as const)
    .sort((a, b) => (a[0] === b[0] ? (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0) : a[0] < b[0] ? -1 : 1));
  const canonicalQuery = encodedPairs.map(([k, v]) => `${k}=${v}`).join("&");
  const wireQuery = encodedPairs.map(([k, v]) => (v === "" ? k : `${k}=${v}`)).join("&");

  const now = new Date();
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, "");
  const dateStamp = amzDate.slice(0, 8);
  const payloadHash = sha256Hex(bodyBuf);

  const signHeaders: Record<string, string> = {
    ...extraHeaders,
    host: base.host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate,
  };
  if (creds.sessionToken) {
    signHeaders["x-amz-security-token"] = creds.sessionToken;
  }
  if (creds.expressSessionToken) {
    signHeaders["x-amz-s3session-token"] = creds.expressSessionToken;
  }

  const sortedHeaderNames = Object.keys(signHeaders).sort();
  const canonicalHeaders = sortedHeaderNames.map((h) => `${h}:${signHeaders[h].trim()}\n`).join("");
  const signedHeaders = sortedHeaderNames.join(";");

  const canonicalRequest = [
    params.method.toUpperCase(),
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join("\n");

  const credentialScope = `${dateStamp}/${region}/${service}/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", amzDate, credentialScope, sha256Hex(canonicalRequest)].join("\n");

  const kDate = hmacSha256(`AWS4${creds.secretAccessKey}`, dateStamp);
  const kRegion = hmacSha256(kDate, region);
  const kService = hmacSha256(kRegion, service);
  const kSigning = hmacSha256(kService, "aws4_request");
  const signature = crypto.createHmac("sha256", kSigning).update(stringToSign, "utf8").digest("hex");

  const wireHeaders: Record<string, string> = {
    ...signHeaders,
    authorization: `AWS4-HMAC-SHA256 Credential=${creds.accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`,
  };
  if (bodyBuf.length > 0) {
    wireHeaders["content-length"] = String(bodyBuf.length);
  }

  const transport = base.protocol === "https:" ? https : http;
  const wirePath = wireQuery ? `${rawPath}?${wireQuery}` : rawPath;

  return new Promise<SignedHttpResponse>((resolve, reject) => {
    const req = transport.request(
      {
        protocol: base.protocol,
        hostname: base.hostname,
        port: base.port || (base.protocol === "https:" ? 443 : 80),
        method: params.method.toUpperCase(),
        path: wirePath,
        headers: wireHeaders,
        timeout: 30_000,
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
        res.on("end", () => {
          const body = Buffer.concat(chunks);
          const headers: Record<string, string> = {};
          for (const [k, v] of Object.entries(res.headers)) {
            if (typeof v === "string") headers[k.toLowerCase()] = v;
            else if (Array.isArray(v)) headers[k.toLowerCase()] = v.join(", ");
          }
          resolve({
            status: res.statusCode ?? 0,
            headers,
            body,
            text: body.toString("utf8"),
          });
        });
      },
    );
    req.on("timeout", () => req.destroy(new Error(`Request timed out: ${params.method} ${params.origin}${wirePath}`)));
    req.on("error", reject);
    if (bodyBuf.length > 0) req.write(bodyBuf);
    req.end();
  });
}

function xmlTagText(xml: string, tag: string): string {
  const match = new RegExp(`<${tag}>([^<]*)</${tag}>`).exec(xml);
  return match?.[1] ?? "";
}

async function discoverLiveExpressInfo(): Promise<LiveExpressInfo> {
  if (!LIVE_MODE) {
    return { azId: AZ_ID, region: REGION, accountId: ACCOUNT_ID };
  }
  try {
    const resp = await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "GET",
      path: "/rustfs/admin/v4/runtime/capabilities",
    });
    if (resp.status === 200) {
      const parsed = JSON.parse(resp.text) as {
        s3_express?: { account_id?: string; available_zones?: string[]; zones?: Array<{ zone_id?: string }> };
      };
      const exp = parsed.s3_express;
      const zone = exp?.available_zones?.[0] || exp?.zones?.[0]?.zone_id || AZ_ID;
      const accountId = exp?.account_id || ACCOUNT_ID;
      return { azId: zone, region: REGION, accountId };
    }
  } catch {
    // Fall back to configured env defaults when capability probe is unreachable.
  }
  return { azId: AZ_ID, region: REGION, accountId: ACCOUNT_ID };
}

async function createLiveDirectoryBucket(bucketName: string, zoneId: string): Promise<void> {
  const xml = `<?xml version="1.0" encoding="UTF-8"?><CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Location><Type>AvailabilityZone</Type><Name>${escapeXml(zoneId)}</Name></Location><Bucket><DataRedundancy>SingleAvailabilityZone</DataRedundancy><Type>Directory</Type></Bucket></CreateBucketConfiguration>`;
  const resp = await signedHttpRequest({
    origin: LIVE_S3_ORIGIN,
    method: "PUT",
    path: `/${encodeURIComponent(bucketName)}`,
    headers: { "content-type": "application/xml" },
    body: xml,
  });
  expect(resp.status, `CreateDirectoryBucket(${bucketName}) failed: ${resp.status} ${resp.text}`).toBe(200);
}

async function mintLiveZonalSession(
  bucketName: string,
  mode: "ReadWrite" | "ReadOnly" = "ReadWrite",
  caller?: SigV4Credentials,
): Promise<SigV4Credentials> {
  const resp = await signedHttpRequest({
    origin: LIVE_S3_ORIGIN,
    method: "GET",
    path: `/${encodeURIComponent(bucketName)}`,
    query: [["session", ""]],
    headers: { "x-amz-create-session-mode": mode },
    credentials: caller,
    service: "s3express",
  });
  expect(resp.status, `CreateSession(${bucketName}, ${mode}) failed: ${resp.status} ${resp.text}`).toBe(200);
  const accessKeyId = xmlTagText(resp.text, "AccessKeyId");
  const secretAccessKey = xmlTagText(resp.text, "SecretAccessKey");
  const expressSessionToken = xmlTagText(resp.text, "SessionToken");
  expect(accessKeyId.length).toBeGreaterThan(0);
  expect(secretAccessKey.length).toBeGreaterThan(0);
  expect(expressSessionToken.length).toBeGreaterThan(0);
  return { accessKeyId, secretAccessKey, expressSessionToken };
}

async function cleanupLiveDirectoryBucket(bucketName: string): Promise<void> {
  if (!LIVE_MODE || !bucketName) return;
  try {
    const sess = await mintLiveZonalSession(bucketName, "ReadWrite");
    const listResp = await signedHttpRequest({
      origin: LIVE_S3_ORIGIN,
      method: "GET",
      path: `/${encodeURIComponent(bucketName)}`,
      query: [["list-type", "2"]],
      credentials: sess,
    });
    if (listResp.status === 200) {
      const keyMatches = Array.from(listResp.text.matchAll(/<Key>([^<]+)<\/Key>/g)).map((m) =>
        m[1].replace(/&amp;/g, "&").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&apos;/g, "'"),
      );
      for (const key of keyMatches) {
        const encPath = `/${encodeURIComponent(bucketName)}/${key.split("/").map(encodeURIComponent).join("/")}`;
        await signedHttpRequest({
          origin: LIVE_S3_ORIGIN,
          method: "DELETE",
          path: encPath,
          credentials: sess,
        }).catch(() => {});
      }
    }
  } catch {
    // Best-effort object drain before deleting bucket.
  }
  await signedHttpRequest({
    origin: LIVE_S3_ORIGIN,
    method: "DELETE",
    path: `/${encodeURIComponent(bucketName)}`,
  }).catch(() => {});
}

async function cleanupLiveGeneralBucket(bucketName: string): Promise<void> {
  if (!LIVE_MODE || !bucketName) return;
  await signedHttpRequest({
    origin: LIVE_S3_ORIGIN,
    method: "DELETE",
    path: `/${encodeURIComponent(bucketName)}`,
  }).catch(() => {});
}

async function provisionLiveIamPrincipal(params: {
  policyId: string;
  policyDocument: PolicyDocument;
  userId: string;
  secretKey: string;
}): Promise<{ mode: "v5" | "v3" }> {
  const polResp = await signedHttpRequest({
    origin: CONSOLE_ORIGIN,
    method: "POST",
    path: "/rustfs/admin/v5/policies",
    query: { policyId: params.policyId, requestId: crypto.randomUUID() },
    body: { document: params.policyDocument },
  });

  if (polResp.status === 404 || polResp.status === 501) {
    const v3Pol = await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "PUT",
      path: "/rustfs/admin/v3/add-canned-policy",
      query: { name: params.policyId },
      body: params.policyDocument as unknown as Record<string, unknown>,
    });
    expect(v3Pol.status, `V3 add-canned-policy failed: ${v3Pol.status} ${v3Pol.text}`).toBe(200);

    const v3User = await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "PUT",
      path: "/rustfs/admin/v3/add-user",
      query: { accessKey: params.userId },
      body: { secretKey: params.secretKey, status: "enabled" },
    });
    expect(v3User.status, `V3 add-user failed: ${v3User.status} ${v3User.text}`).toBe(200);

    const v3Attach = await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "POST",
      path: "/rustfs/admin/v3/idp/builtin/policy/attach",
      body: { policies: [params.policyId], user: params.userId },
    });
    expect(v3Attach.status, `V3 policy attach failed: ${v3Attach.status} ${v3Attach.text}`).toBe(200);
    return { mode: "v3" };
  }

  expect(polResp.status, `V5 create policy failed: ${polResp.status} ${polResp.text}`).toBe(200);

  const userResp = await signedHttpRequest({
    origin: CONSOLE_ORIGIN,
    method: "POST",
    path: "/rustfs/admin/v5/users",
    query: { userId: params.userId, requestId: crypto.randomUUID() },
    body: { secretKey: params.secretKey },
  });
  expect(userResp.status, `V5 create user failed: ${userResp.status} ${userResp.text}`).toBe(200);

  const principal = `users/${params.userId}`;
  const searchResp = await signedHttpRequest({
    origin: CONSOLE_ORIGIN,
    method: "POST",
    path: "/rustfs/admin/v5/policyBindings:search",
    body: { principals: [principal] },
  });
  expect(searchResp.status, `V5 policyBindings:search failed: ${searchResp.status} ${searchResp.text}`).toBe(200);
  const searchJson = JSON.parse(searchResp.text) as { policyBindings?: Array<{ etag?: string }> };
  const bindingEtag = searchJson.policyBindings?.[0]?.etag || "";
  expect(bindingEtag.length).toBeGreaterThan(0);

  const attachResp = await signedHttpRequest({
    origin: CONSOLE_ORIGIN,
    method: "POST",
    path: "/rustfs/admin/v5/policyBindings:attach",
    body: {
      principal,
      policies: [`policies/${params.policyId}`],
      etag: bindingEtag,
      requestId: crypto.randomUUID(),
    },
  });
  expect(attachResp.status, `V5 policyBindings:attach failed: ${attachResp.status} ${attachResp.text}`).toBe(200);
  return { mode: "v5" };
}

async function teardownLiveIamPrincipal(params: {
  mode: "v5" | "v3";
  policyId: string;
  userId: string;
}): Promise<void> {
  if (!LIVE_MODE) return;
  if (params.mode === "v3") {
    await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "POST",
      path: "/rustfs/admin/v3/idp/builtin/policy/detach",
      body: { policies: [params.policyId], user: params.userId },
    }).catch(() => {});
    await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "DELETE",
      path: "/rustfs/admin/v3/remove-user",
      query: { accessKey: params.userId },
    }).catch(() => {});
    await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "DELETE",
      path: "/rustfs/admin/v3/remove-canned-policy",
      query: { name: params.policyId },
    }).catch(() => {});
    return;
  }

  const principal = `users/${params.userId}`;
  try {
    const searchResp = await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "POST",
      path: "/rustfs/admin/v5/policyBindings:search",
      body: { principals: [principal] },
    });
    if (searchResp.status === 200) {
      const searchJson = JSON.parse(searchResp.text) as {
        policyBindings?: Array<{ etag?: string; policies?: string[] }>;
      };
      const row = searchJson.policyBindings?.[0];
      if (row?.etag && row.policies && row.policies.length > 0) {
        await signedHttpRequest({
          origin: CONSOLE_ORIGIN,
          method: "POST",
          path: "/rustfs/admin/v5/policyBindings:detach",
          body: {
            principal,
            policies: row.policies,
            etag: row.etag,
            requestId: crypto.randomUUID(),
          },
        });
      }
    }
  } catch {
    // Best-effort detach.
  }

  try {
    const getUser = await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "GET",
      path: `/rustfs/admin/v5/users/${encodeURIComponent(params.userId)}`,
    });
    if (getUser.status === 200) {
      const userJson = JSON.parse(getUser.text) as { etag?: string };
      if (userJson.etag) {
        await signedHttpRequest({
          origin: CONSOLE_ORIGIN,
          method: "DELETE",
          path: `/rustfs/admin/v5/users/${encodeURIComponent(params.userId)}`,
          query: { etag: userJson.etag, requestId: crypto.randomUUID() },
        });
      }
    }
  } catch {
    // Best-effort user delete.
  }

  try {
    const getPol = await signedHttpRequest({
      origin: CONSOLE_ORIGIN,
      method: "GET",
      path: `/rustfs/admin/v5/policies/${encodeURIComponent(params.policyId)}`,
    });
    if (getPol.status === 200) {
      const polJson = JSON.parse(getPol.text) as { etag?: string };
      if (polJson.etag) {
        await signedHttpRequest({
          origin: CONSOLE_ORIGIN,
          method: "DELETE",
          path: `/rustfs/admin/v5/policies/${encodeURIComponent(params.policyId)}`,
          query: { etag: polJson.etag, requestId: crypto.randomUUID() },
        });
      }
    }
  } catch {
    // Best-effort policy delete.
  }
}

async function readPlaywrightDownloadBytes(download: Download): Promise<Buffer> {
  const stream = await download.createReadStream();
  if (!stream) {
    const dlPath = await download.path();
    if (!dlPath) throw new Error("Download did not provide stream or local path");
    return fs.readFileSync(dlPath);
  }
  const chunks: Buffer[] = [];
  for await (const chunk of stream) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
}

async function triggerRowDownloadBytes(page: Page, objectKey: string): Promise<Buffer> {
  const rowActionBtn = page.getByRole("button", {
    name: new RegExp(`^Actions:\\s*${escapeRegExp(objectKey)}$`, "i"),
  });
  await expect(rowActionBtn).toBeVisible({ timeout: 20_000 });
  await rowActionBtn.click();
  const downloadMenuItem = page.getByRole("menuitem", { name: /^Download$/i });
  await expect(downloadMenuItem).toBeVisible({ timeout: 10_000 });
  const [download] = await Promise.all([
    page.waitForEvent("download", { timeout: 25_000 }),
    downloadMenuItem.click(),
  ]);
  return readPlaywrightDownloadBytes(download);
}

async function maybeSaveScreenshot(page: Page, fileName: string): Promise<void> {
  if (!SCREENSHOT_DIR) return;
  fs.mkdirSync(SCREENSHOT_DIR, { recursive: true });
  await page.screenshot({ path: path.join(SCREENSHOT_DIR, fileName), fullPage: true });
}

function listDirectoryBucketsXml(names: string[]): string {
  const items = names
    .map((n) => `<Bucket><Name>${escapeXml(n)}</Name><CreationDate>2026-12-13T00:00:00Z</CreationDate></Bucket>`)
    .join("");
  return `<?xml version="1.0" encoding="UTF-8"?><ListAllMyDirectoryBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Buckets>${items}</Buckets></ListAllMyDirectoryBucketsResult>`;
}

function listGeneralBucketsXml(names: string[]): string {
  const items = names
    .map((n) => `<Bucket><Name>${escapeXml(n)}</Name><CreationDate>2026-12-13T00:00:00Z</CreationDate></Bucket>`)
    .join("");
  return `<?xml version="1.0" encoding="UTF-8"?><ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>e2e</ID><DisplayName>e2e</DisplayName></Owner><Buckets>${items}</Buckets></ListAllMyBucketsResult>`;
}

function listObjectsV2Xml(
  bucket: string,
  objects: Map<string, StoredMockObject>,
  prefix: string,
  delimiter: string,
): string {
  const commonPrefixSet = new Set<string>();
  const directFiles: Array<[string, StoredMockObject]> = [];

  for (const [key, meta] of Array.from(objects.entries()).sort((a, b) => (a[0] < b[0] ? -1 : 1))) {
    if (!key.startsWith(prefix)) continue;
    const remainder = key.slice(prefix.length);
    if (!remainder) continue;
    if (delimiter) {
      const delimIdx = remainder.indexOf(delimiter);
      if (delimIdx !== -1) {
        commonPrefixSet.add(prefix + remainder.slice(0, delimIdx + delimiter.length));
        continue;
      }
    }
    directFiles.push([key, meta]);
  }

  const commonPrefixesXml = Array.from(commonPrefixSet)
    .sort()
    .map((p) => `<CommonPrefixes><Prefix>${escapeXml(p)}</Prefix></CommonPrefixes>`)
    .join("");
  const contentsXml = directFiles
    .map(
      ([key, meta]) =>
        `<Contents><Key>${escapeXml(key)}</Key><LastModified>${meta.lastModified}</LastModified><Size>${meta.data.length}</Size><ETag>${escapeXml(meta.etag)}</ETag><StorageClass>EXPRESS_ONEZONE</StorageClass></Contents>`,
    )
    .join("");
  const keyCount = directFiles.length + commonPrefixSet.size;
  return `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>${escapeXml(bucket)}</Name><Prefix>${escapeXml(prefix)}</Prefix><KeyCount>${keyCount}</KeyCount><MaxKeys>1000</MaxKeys>${delimiter ? `<Delimiter>${escapeXml(delimiter)}</Delimiter>` : ""}<IsTruncated>false</IsTruncated>${contentsXml}${commonPrefixesXml}</ListBucketResult>`;
}

function s3ErrorXml(code: string, message: string): string {
  return `<?xml version="1.0" encoding="UTF-8"?><Error><Code>${escapeXml(code)}</Code><Message>${escapeXml(message)}</Message><RequestId>e2e-req-1</RequestId></Error>`;
}

function buildRuntimeCapabilitiesPayload(expressEnabled: boolean) {
  return {
    s3_express: {
      contract_version: 1,
      account_id: ACCOUNT_ID,
      status: {
        state: expressEnabled ? "supported" : "unsupported",
        reason: expressEnabled
          ? "S3 Express One Zone directory buckets enabled"
          : "S3 Express One Zone disabled in runtime capabilities",
      },
      directory_read_v1: expressEnabled,
      directory_write_v1: expressEnabled,
      available_zones: expressEnabled ? [AZ_ID] : [],
      zones: expressEnabled
        ? [
            {
              zone_id: AZ_ID,
              pool_indices: [0],
              pool_uuids: ["00000000-0000-0000-0000-000000000001"],
            },
          ]
        : [],
    },
  };
}

function assertNoSensitiveLeaks(chunks: readonly string[], extraSecrets: readonly string[]): string[] {
  const leaks: string[] = [];
  for (const text of chunks) {
    for (const secret of extraSecrets) {
      if (secret && secret.length >= 8 && text.includes(secret)) {
        leaks.push(`raw secret leaked: ${secret.slice(0, 6)}...`);
      }
    }
    for (const pattern of SENSITIVE_PATTERNS) {
      if (pattern.test(text)) {
        leaks.push(`sensitive pattern matched: ${pattern.source}`);
      }
    }
  }
  return leaks;
}

function wildcardMatches(pattern: string, candidate: string, caseInsensitive = false): boolean {
  const regexStr =
    "^" +
    pattern
      .split("*")
      .map((part) => part.split("?").map(escapeRegExp).join("."))
      .join(".*") +
    "$";
  return new RegExp(regexStr, caseInsensitive ? "i" : "").test(candidate);
}

function evaluatePolicyDecision(
  policy: PolicyDocument,
  action: string,
  candidateResources: readonly string[],
): "ALLOWED" | "DENIED" | "POTENTIAL" {
  for (const stmt of policy.Statement) {
    if (stmt.Effect !== "Deny") continue;
    const actionMatch = (stmt.Action ?? []).some((pat) => wildcardMatches(pat, action, true));
    if (!actionMatch) continue;
    const resMatch = (stmt.Resource ?? []).some((pat) =>
      candidateResources.some((res) => wildcardMatches(pat, res)),
    );
    if (resMatch) return "DENIED";
  }

  let hasScopedActionPotential = false;
  for (const stmt of policy.Statement) {
    if (stmt.Effect !== "Allow") continue;
    const actionMatch = (stmt.Action ?? []).some((pat) => wildcardMatches(pat, action, true));
    if (!actionMatch) continue;
    hasScopedActionPotential = true;
    const resMatch = (stmt.Resource ?? []).some((pat) =>
      candidateResources.some((res) => wildcardMatches(pat, res)),
    );
    if (resMatch) return "ALLOWED";
  }

  return hasScopedActionPotential ? "POTENTIAL" : "DENIED";
}

function extractSigV4AccessKey(req: Request): string {
  const auth = req.headers()["authorization"] || "";
  const headerMatch = /Credential=([^/\s,]+)\//.exec(auth);
  if (headerMatch?.[1]) return decodeURIComponent(headerMatch[1]);
  try {
    const url = new URL(req.url());
    const credParam = url.searchParams.get("X-Amz-Credential") || url.searchParams.get("x-amz-credential") || "";
    if (credParam.includes("/")) return credParam.split("/")[0];
  } catch {
    // ignore malformed URL
  }
  return ROOT_ACCESS_KEY;
}

function extractExpressToken(req: Request, url: URL): string {
  return (
    req.headers()["x-amz-s3session-token"] ||
    url.searchParams.get("X-Amz-S3session-Token") ||
    url.searchParams.get("x-amz-s3session-token") ||
    ""
  );
}

function hasStsSecurityToken(req: Request, url: URL): boolean {
  return Boolean(
    req.headers()["x-amz-security-token"] ||
      url.searchParams.get("X-Amz-Security-Token") ||
      url.searchParams.get("x-amz-security-token"),
  );
}

function parseS3BucketAndKey(url: URL, knownBuckets: Iterable<string>): { bucket: string; key: string } {
  for (const bkt of knownBuckets) {
    if (url.hostname === bkt || url.hostname.startsWith(`${bkt}.`)) {
      const rawKey = url.pathname.replace(/^\/+/, "");
      const key = rawKey ? rawKey.split("/").map(decodeURIComponent).join("/") : "";
      return { bucket: bkt, key };
    }
  }
  const trimmed = url.pathname.replace(/^\/+/, "");
  if (!trimmed) return { bucket: "", key: "" };
  const slashIdx = trimmed.indexOf("/");
  if (slashIdx === -1) {
    return { bucket: decodeURIComponent(trimmed), key: "" };
  }
  const bucket = decodeURIComponent(trimmed.slice(0, slashIdx));
  const rawKey = trimmed.slice(slashIdx + 1);
  const key = rawKey ? rawKey.split("/").map(decodeURIComponent).join("/") : "";
  return { bucket, key };
}

function classifyZonalDataPlaneOp(req: Request, url: URL, targetBucket: string): string | null {
  if (!targetBucket || url.pathname.startsWith("/rustfs/admin/") || url.pathname.startsWith("/v20180820/")) {
    return null;
  }
  if (url.searchParams.has("session")) return null;
  if (
    url.searchParams.has("policy") ||
    url.searchParams.has("encryption") ||
    url.searchParams.has("lifecycle") ||
    url.searchParams.has("inventory") ||
    url.searchParams.has("metrics") ||
    url.searchParams.has("tagging")
  ) {
    return null;
  }
  const method = req.method().toUpperCase();
  const known = [targetBucket];
  const { bucket, key } = parseS3BucketAndKey(url, known);
  if (bucket !== targetBucket) return null;

  if (method === "GET" && url.searchParams.get("list-type") === "2") return "ListObjectsV2";
  if (!key) return null;
  if (method === "PUT" && url.searchParams.has("renameObject")) return "RenameObject";
  if (method === "PUT" && req.headers()["x-amz-write-offset-bytes"] !== undefined) return "AppendObject";
  if (method === "PUT") return "PutObject";
  if (method === "GET") return "GetObject";
  if (method === "HEAD") return "HeadObject";
  if (method === "DELETE") return "DeleteObject";
  return null;
}

function createExpressMockStore(): ExpressMockStore {
  const rootPolicy: PolicyDocument = {
    Version: "2012-10-17",
    Statement: [{ Effect: "Allow", Action: ["*"], Resource: ["*"] }],
  };
  const users = new Map<string, MockUserRecord>();
  users.set(ROOT_ACCESS_KEY, {
    userId: ROOT_ACCESS_KEY,
    secretKey: ROOT_SECRET_KEY,
    isAdmin: true,
    isOwner: true,
    policyNames: ["consoleAdmin"],
    policy: rootPolicy,
  });

  return {
    expressEnabled: true,
    dirBuckets: [],
    genBuckets: [],
    bucketObjects: new Map(),
    bucketPolicies: new Map(),
    accessPoints: [],
    tags: {},
    users,
    consoleSessions: new Map(),
    expressSessions: new Map(),
  };
}

function configureExpressMockStore(store: ExpressMockStore, options: ExpressMockOptions = {}): void {
  if (options.expressEnabled !== undefined) {
    store.expressEnabled = options.expressEnabled;
  }
  if (options.directoryBuckets) {
    for (const bkt of options.directoryBuckets) {
      if (!store.dirBuckets.includes(bkt)) store.dirBuckets.push(bkt);
      if (!store.bucketObjects.has(bkt)) store.bucketObjects.set(bkt, new Map());
    }
  }
  if (options.generalBuckets) {
    for (const bkt of options.generalBuckets) {
      if (!store.genBuckets.includes(bkt)) store.genBuckets.push(bkt);
    }
  }
  if (options.legacyDashXS3GeneralBucket && !store.genBuckets.includes(options.legacyDashXS3GeneralBucket)) {
    store.genBuckets.push(options.legacyDashXS3GeneralBucket);
  }
  if (options.objects) {
    const targetBucket = options.directoryBuckets?.[0] ?? store.dirBuckets[0] ?? "";
    if (targetBucket) {
      const objMap = store.bucketObjects.get(targetBucket) ?? new Map<string, StoredMockObject>();
      store.bucketObjects.set(targetBucket, objMap);
      for (const [key, spec] of Object.entries(options.objects)) {
        const data =
          spec.body !== undefined
            ? Buffer.isBuffer(spec.body)
              ? spec.body
              : Buffer.from(spec.body, "utf8")
            : Buffer.alloc(spec.size ?? 0, 0x61);
        objMap.set(key, {
          data,
          etag: spec.etag ?? computeMockEtag(data),
          lastModified: "2026-12-13T00:00:00Z",
        });
      }
    }
  }
  if (options.accessPoints) {
    for (const ap of options.accessPoints) {
      if (!store.accessPoints.some((existing) => existing.name === ap.name)) {
        store.accessPoints.push({ ...ap });
      }
    }
  }
  if (options.tags) {
    Object.assign(store.tags, options.tags);
  }
  store.failRenameStatus = options.failRenameStatus;
  store.failAppendStatus = options.failAppendStatus;
}

function attachExpressAuditListeners(page: Page, watchedBucketFn?: () => string): ExpressAuditState {
  const state: ExpressAuditState = {
    createBucketCalls: 0,
    renameCalls: 0,
    appendCalls: 0,
    accessPointCreateCalls: 0,
    tagCalls: 0,
    listDirectoryBucketCallsOnBrowser: 0,
    consoleSessionLogins: 0,
    consoleMessages: [],
    pageErrors: [],
    exposedCorsHeaders: [],
    zonalRequests: [],
    accessKeyFixture: "ASIAX0123456789ABCDEF0123",
    sessionTokenFixture: "v1.e2eRwSecretSessionTokenPayloadValue9999ABCDEF",
    secretKeyFixture: "EXPSK-e2eRwSecretAccessKeyValue9999",
    roAccessKeyFixture: "ASIAX9876543210FEDCBA9876",
    roSessionTokenFixture: "v1.e2eRoSecretSessionTokenPayloadValue8888FEDCBA",
    roSecretKeyFixture: "EXPSK-e2eRoSecretAccessKeyValue8888",
    observedSecrets: [],
  };

  page.on("console", (msg: ConsoleMessage) => {
    state.consoleMessages.push(msg.text());
  });
  page.on("pageerror", (err: Error) => {
    state.pageErrors.push(err.message);
  });
  page.on("request", (req: Request) => {
    const reqUrl = req.url();
    if (reqUrl.includes("x-id=ListDirectoryBuckets") && page.url().includes("/browser")) {
      state.listDirectoryBucketCallsOnBrowser += 1;
    }
    if (reqUrl.includes("/rustfs/admin/consoleSessions") && req.method() === "POST") {
      state.consoleSessionLogins += 1;
    }
    const targetBucket = watchedBucketFn?.() || "";
    if (targetBucket) {
      try {
        const parsed = new URL(reqUrl);
        const op = classifyZonalDataPlaneOp(req, parsed, targetBucket);
        if (op) {
          const expressToken = extractExpressToken(req, parsed);
          state.zonalRequests.push({
            method: req.method().toUpperCase(),
            url: reqUrl,
            operation: op,
            hasExpressToken: expressToken.length > 0,
            hasStsSecurityToken: hasStsSecurityToken(req, parsed),
            expressToken,
          });
        }
      } catch {
        // ignore non-HTTP URLs
      }
    }
  });
  page.on("response", (res: Response) => {
    const expose = res.headers()["access-control-expose-headers"];
    if (expose) {
      state.exposedCorsHeaders.push(expose.toLowerCase());
    }
  });
  return state;
}

function resolveStaticConsoleDistRoot(): string | null {
  const dist = process.env.BUCKET_CONSOLE_DIST;
  if (!dist) return null;
  const real = fs.realpathSync(dist);
  const nested = path.join(real, ...CONSOLE_BASE_PATH.split("/").filter(Boolean));
  if (fs.existsSync(path.join(nested, "index.html"))) {
    return nested;
  }
  return real;
}

async function prepareConsoleContext(context: BrowserContext): Promise<void> {
  const { origin, hostname } = new URL(CONSOLE_ORIGIN);
  const staticRoot = resolveStaticConsoleDistRoot();
  if (staticRoot) {
    if (hostname === "127.0.0.1" || hostname === "localhost") {
      await context.grantPermissions(["local-network-access"], { origin }).catch(() => {});
    }
    const prefix = consolePath("");
    await context.route(
      (url) =>
        url.origin === origin &&
        url.pathname.startsWith(prefix) &&
        url.pathname !== consolePath("version") &&
        url.pathname !== consolePath("health"),
      async (route) => {
        if (route.request().method() !== "GET") return route.fallback();
        const rel = new URL(route.request().url()).pathname.slice(prefix.length);
        const candidate = path.join(staticRoot, rel, !rel || rel.endsWith("/") ? "index.html" : "");
        const htmlFallback = !candidate.endsWith(".html") && !fs.existsSync(candidate) ? `${candidate}.html` : "";
        const chosen = fs.existsSync(candidate)
          ? candidate
          : htmlFallback && fs.existsSync(htmlFallback)
            ? htmlFallback
            : fs.existsSync(path.join(candidate, "index.html"))
              ? path.join(candidate, "index.html")
              : "";
        if (!chosen) return route.fulfill({ status: 404 });
        const realChosen = fs.realpathSync(chosen);
        if (!realChosen.startsWith(staticRoot + path.sep) || !fs.statSync(realChosen).isFile()) {
          return route.fulfill({ status: 404 });
        }
        await route.fulfill({ path: realChosen });
      },
    );
  }

  const s3EndpointForBrowser = LIVE_MODE ? LIVE_S3_ORIGIN : "";
  await context.addInitScript((s3Origin: string) => {
    window.localStorage.setItem("i18nextLng", "en");
    window.localStorage.setItem("locale", "en");
    window.localStorage.removeItem("rustfs-server-host");
    if (s3Origin) {
      window.localStorage.setItem(`rustfs-s3-endpoint:${window.location.origin}`, s3Origin);
    }
  }, s3EndpointForBrowser);
}

/**
 * Installs full faithful offline mock routes covering:
 * - POST /rustfs/admin/consoleSessions (for root, expressUser, and s3OnlyUser)
 * - Admin V5 apiCapabilities, account?view=SESSION, account/adminStatus, account:checkPermissions
 * - Admin V4 runtime/capabilities & V3 info/is-admin/accountinfo fallbacks
 * - S3 Express ListDirectoryBuckets, CreateDirectoryBucket, CreateSession (ReadWrite vs ReadOnly)
 * - Strict x-amz-s3session-token mode enforcement (403 AccessDenied on mutating ops in ReadOnly)
 * - Real Buffer storage for PutObject, AppendObject (400 InvalidWriteOffset + 200 x-amz-object-size),
 *   atomic RenameObject (412 PreconditionFailed + 200 source deletion), HeadObject, GetObject downloads
 */
export async function installS3ExpressMockRoutes(
  page: Page,
  store: ExpressMockStore,
  audit: ExpressAuditState,
): Promise<void> {
  const staticAssetPrefix = consolePath("");

  const resolveCallerPrincipal = (req: Request): { signer: string; parentKey: string; user: MockUserRecord } | null => {
    const signer = extractSigV4AccessKey(req);
    const sess = store.consoleSessions.get(signer);
    const parentKey = sess?.parentUser ?? signer;
    const user = store.users.get(parentKey);
    if (!user) return null;
    return { signer, parentKey, user };
  };

  await page.route("**/*", async (route: Route) => {
    const req = route.request();
    const url = new URL(req.url());
    const method = req.method().toUpperCase();
    const headers = req.headers();

    // Let static Console UI HTML/JS/CSS assets pass through to BUCKET_CONSOLE_DIST or static server.
    if (
      url.origin === CONSOLE_ORIGIN &&
      url.pathname.startsWith(staticAssetPrefix) &&
      url.pathname !== consolePath("version") &&
      url.pathname !== consolePath("health")
    ) {
      await route.fallback();
      return;
    }

    if (method === "OPTIONS") {
      await route.fulfill({
        status: 204,
        headers: {
          "access-control-allow-origin": headers["origin"] || "*",
          "access-control-allow-methods": "GET, HEAD, PUT, POST, PATCH, DELETE, OPTIONS",
          "access-control-allow-headers": headers["access-control-request-headers"] || "*",
          "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
        },
        body: "",
      });
      return;
    }

    if (url.pathname === consolePath("version")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ version: "1.1.0-mock", date: "2026-12-22T00:00:00Z" }),
      });
      return;
    }

    if (
      url.pathname === consolePath("health") ||
      url.pathname === "/health" ||
      url.pathname === "/health/ready" ||
      url.pathname === "/minio/health/live"
    ) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ status: "ok", ready: true }),
      });
      return;
    }

    // 1. Console Session Login (`POST /rustfs/admin/consoleSessions`) & legacy STS fallback
    if (url.pathname.endsWith("/rustfs/admin/consoleSessions") && method === "POST") {
      const signer = extractSigV4AccessKey(req);
      const existingSess = store.consoleSessions.get(signer);
      if (existingSess && headers["x-amz-security-token"]) {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({ state: "CURRENT", expiresAt: existingSess.expiresAt }),
        });
        return;
      }
      const user = store.users.get(signer);
      if (!user) {
        await route.fulfill({
          status: 403,
          contentType: "application/json",
          body: JSON.stringify({ error: { code: 403, status: "PERMISSION_DENIED", message: "Invalid login" } }),
        });
        return;
      }
      const suffixHex = crypto.randomBytes(8).toString("hex").toUpperCase();
      const issued: MockConsoleSession = {
        accessKeyId: `ASIACONS${suffixHex}`,
        secretAccessKey: `CONSK-${crypto.randomBytes(12).toString("hex")}`,
        sessionToken: `CONTOK-${crypto.randomBytes(16).toString("hex")}`,
        parentUser: user.userId,
        expiresAt: Math.floor(Date.now() / 1000) + 43_200,
      };
      store.consoleSessions.set(issued.accessKeyId, issued);
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          state: "AUTHENTICATED",
          accessKeyId: issued.accessKeyId,
          secretAccessKey: issued.secretAccessKey,
          sessionToken: issued.sessionToken,
          expiresAt: issued.expiresAt,
        }),
      });
      return;
    }

    if (
      method === "POST" &&
      url.pathname === "/" &&
      (url.searchParams.get("Action") === "AssumeRole" || (req.postData() || "").includes("Action=AssumeRole"))
    ) {
      const signer = extractSigV4AccessKey(req);
      const user = store.users.get(signer);
      if (!user) {
        await route.fulfill({ status: 403, contentType: "application/xml", body: s3ErrorXml("AccessDenied", "Denied") });
        return;
      }
      const suffixHex = crypto.randomBytes(8).toString("hex").toUpperCase();
      const issued: MockConsoleSession = {
        accessKeyId: `ASIACONS${suffixHex}`,
        secretAccessKey: `CONSK-${crypto.randomBytes(12).toString("hex")}`,
        sessionToken: `CONTOK-${crypto.randomBytes(16).toString("hex")}`,
        parentUser: user.userId,
        expiresAt: Math.floor(Date.now() / 1000) + 43_200,
      };
      store.consoleSessions.set(issued.accessKeyId, issued);
      const expIso = new Date(issued.expiresAt * 1000).toISOString();
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        body: `<?xml version="1.0" encoding="UTF-8"?><AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>${issued.accessKeyId}</AccessKeyId><SecretAccessKey>${issued.secretAccessKey}</SecretAccessKey><SessionToken>${issued.sessionToken}</SessionToken><Expiration>${expIso}</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`,
      });
      return;
    }

    // 2. Admin V5 Capabilities, MFA Challenge, Account Session & Permission Preflight
    if (url.pathname.endsWith("/rustfs/admin/v5/apiCapabilities") && method === "GET") {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          name: "apiCapabilities",
          apiVersion: "v5",
          methods: [
            "BeginMfaChallenge",
            "GetAccount",
            "GetAccountAdminStatus",
            "CheckAccountPermissions",
            "ListBucketSummaries",
            "GetBucketSettings",
            "UpdateBucketSettings",
            "PatchBucketSettings",
          ],
          supportedViews: [
            { method: "GetAccount", views: ["BASIC", "SESSION"] },
            { method: "ListBucketSummaries", views: ["BASIC", "FULL", "CATALOG"] },
          ],
          features: ["BUCKET_SETTINGS_NAVIGATION", "BUCKET_SETTINGS_VERSIONING_WRITE"],
        }),
      });
      return;
    }

    if (url.pathname.endsWith("/rustfs/admin/v5/bucketSummaries") && method === "GET") {
      const caller = resolveCallerPrincipal(req);
      const canListAll =
        caller &&
        (caller.user.isAdmin || evaluatePolicyDecision(caller.user.policy, "s3:ListAllMyBuckets", ["*"]) === "ALLOWED");
      if (!canListAll) {
        await route.fulfill({
          status: 403,
          contentType: "application/json",
          body: JSON.stringify({ code: "PERMISSION_DENIED", message: "Access Denied" }),
        });
        return;
      }
      const filterRaw = url.searchParams.get("filter") || "";
      const filterMatch = filterRaw.match(/bucket\s*:\s*"([^"]*)"/);
      const needle = (filterMatch?.[1] ?? "").toLowerCase();
      const rows = store.genBuckets
        .filter((b) => !needle || b.toLowerCase().includes(needle))
        .sort((a, b) => a.localeCompare(b))
        .map((b) => ({
          name: `buckets/${b}`,
          bucket: b,
          createTime: "2026-12-01T00:00:00Z",
          etag: `"etag-${b}"`,
          policyStatus: { state: "AVAILABLE" },
          isPublic: false,
          usage: { state: "AVAILABLE" },
          objectCount: "0",
          usedBytes: "0",
        }));
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ bucketSummaries: rows }),
      });
      return;
    }

    const v5BucketSettingsMatch = url.pathname.match(/\/rustfs\/admin\/v5\/buckets\/([^/]+)\/settings$/);
    if (v5BucketSettingsMatch && method === "GET") {
      const targetBucket = decodeURIComponent(v5BucketSettingsMatch[1] ?? "");
      const sectionsParam = url.searchParams.getAll("sections");
      if (sectionsParam.length === 1 && sectionsParam[0] === "versioning") {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            name: `buckets/${targetBucket}/settings`,
            sections: { versioning: { state: "NOT_CONFIGURED", etag: '"ver-1"' } },
          }),
        });
        return;
      }
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          name: `buckets/${targetBucket}/settings`,
          allowedActions: [
            "s3:ListBucket",
            "s3:GetBucketLocation",
            "s3:GetBucketVersioning",
            "s3:PutBucketVersioning",
            "s3:GetBucketPolicy",
            "s3:GetBucketEncryption",
            "s3:GetBucketCors",
            "s3:GetBucketTagging",
            "s3:GetBucketObjectLockConfiguration",
            "s3:GetBucketQuota",
          ],
          navigation: ["OBJECTS", "LIFECYCLE", "EVENTS", "REPLICATION"],
          sections: {
            policy: { state: "NOT_CONFIGURED", etag: '"pol-1"' },
            encryption: { state: "NOT_CONFIGURED", etag: '"enc-1"' },
            cors: { state: "NOT_CONFIGURED", etag: '"cors-1"' },
            tags: { state: "NOT_CONFIGURED", etag: '"tag-1"' },
            objectLock: { state: "NOT_CONFIGURED", etag: '"lock-1"' },
            versioning: { state: "NOT_CONFIGURED", etag: '"ver-1"' },
            quota: { state: "AVAILABLE", etag: '"quota-1"' },
          },
          quota: {
            name: `buckets/${targetBucket}/quota`,
            etag: '"quota-1"',
            mode: "UNLIMITED",
            usageState: "MEASURED",
            usedBytes: "0",
          },
        }),
      });
      return;
    }

    if (url.pathname.endsWith("/rustfs/admin/v5/account:beginMfaChallenge") && method === "POST") {
      await route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ required: false }) });
      return;
    }

    if (url.pathname.endsWith("/rustfs/admin/v5/account/adminStatus") && method === "GET") {
      const caller = resolveCallerPrincipal(req);
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ isAdmin: Boolean(caller?.user.isAdmin) }),
      });
      return;
    }

    if (url.pathname.endsWith("/rustfs/admin/v5/account") && method === "GET") {
      const caller = resolveCallerPrincipal(req);
      if (!caller) {
        await route.fulfill({ status: 403, contentType: "application/json", body: JSON.stringify({ error: "Denied" }) });
        return;
      }
      const view = url.searchParams.get("view") || "BASIC";
      const baseAccount: Record<string, unknown> = {
        name: "account",
        accessKey: caller.parentKey,
        ...(caller.signer !== caller.parentKey ? { sessionAccessKey: caller.signer } : {}),
        identityType: caller.user.isOwner ? "ROOT" : "IAM",
        credentialsSource: caller.user.isOwner ? "ENV" : "IAM",
        status: "ENABLED",
        isAdmin: caller.user.isAdmin,
        isOwner: caller.user.isOwner,
        memberOf: [],
        mutable: { password: false, username: false },
        mfa: { enabled: false },
      };
      if (view === "SESSION") {
        baseAccount.policyStatus = { state: "AVAILABLE" };
        baseAccount.policies = caller.user.policyNames;
        baseAccount.policy = caller.user.policy;
      }
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(baseAccount),
      });
      return;
    }

    if (
      (url.pathname.endsWith("/rustfs/admin/v5/account:checkPermissions") ||
        url.pathname.endsWith("/rustfs/admin/v4/account/permissions")) &&
      method === "POST"
    ) {
      const isV5 = url.pathname.includes("/v5/");
      const caller = resolveCallerPrincipal(req);
      const body = (req.postDataJSON() ?? { checks: [] }) as {
        checks?: Array<{ id: string; action: string; bucket?: string; object?: string; prefix?: string }>;
      };
      const results = (body.checks ?? []).map((chk) => {
        if (!caller) {
          return { id: chk.id, decision: isV5 ? "DENIED" : "denied" };
        }
        if (caller.user.isAdmin) {
          return { id: chk.id, decision: isV5 ? "ALLOWED" : "allowed" };
        }
        if (chk.bucket) {
          const candidates =
            chk.object !== undefined
              ? [
                  `arn:aws:s3:::${chk.bucket}/${chk.object}`,
                  `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${chk.bucket}/${chk.object}`,
                ]
              : chk.prefix !== undefined
                ? [
                    `arn:aws:s3:::${chk.bucket}`,
                    `arn:aws:s3:::${chk.bucket}/${chk.prefix}*`,
                    `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${chk.bucket}`,
                  ]
                : [
                    `arn:aws:s3:::${chk.bucket}`,
                    `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${chk.bucket}`,
                  ];
          const dec = evaluatePolicyDecision(caller.user.policy, chk.action, candidates);
          const allowed = dec === "ALLOWED";
          return { id: chk.id, decision: isV5 ? (allowed ? "ALLOWED" : "DENIED") : allowed ? "allowed" : "denied" };
        }
        const unscopedDec = evaluatePolicyDecision(caller.user.policy, chk.action, ["*", "arn:aws:s3:::*"]);
        if (unscopedDec === "ALLOWED") {
          return { id: chk.id, decision: isV5 ? "ALLOWED" : "allowed" };
        }
        if (
          unscopedDec === "POTENTIAL" &&
          !chk.action.startsWith("admin:") &&
          chk.action !== "s3:ListAllMyBuckets" &&
          chk.action !== "s3:CreateBucket"
        ) {
          return { id: chk.id, decision: isV5 ? "UNKNOWN" : "unknown", potential: true };
        }
        return { id: chk.id, decision: isV5 ? "DENIED" : "denied" };
      });
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ results }),
      });
      return;
    }

    // 3. Admin V4 Runtime Capabilities & V3 Legacy Info/Account Endpoints
    if (url.pathname.includes("/rustfs/admin/v4/runtime/capabilities")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
        body: JSON.stringify(buildRuntimeCapabilitiesPayload(store.expressEnabled)),
      });
      return;
    }

    if (url.pathname.endsWith("/rustfs/admin/v3/is-admin") || url.pathname.endsWith("/is-admin")) {
      const caller = resolveCallerPrincipal(req);
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ is_admin: Boolean(caller?.user.isAdmin) }),
      });
      return;
    }

    if (url.pathname.endsWith("/rustfs/admin/v3/accountinfo") || url.pathname.endsWith("/accountinfo")) {
      const caller = resolveCallerPrincipal(req);
      const pol = caller?.user.policy ?? { Version: "2012-10-17", Statement: [] };
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          AccountName: caller?.parentKey ?? "anonymous",
          Policy: pol,
          policy: JSON.stringify(pol),
        }),
      });
      return;
    }

    if (url.pathname.endsWith("/rustfs/admin/v3/info") || url.pathname.endsWith("/info")) {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          mode: "distributed",
          region: REGION,
          servers: [{ state: "online", endpoint: "127.0.0.1:9000", drives: [{ state: "ok" }] }],
        }),
      });
      return;
    }

    if (url.pathname.includes("/rustfs/admin/")) {
      await route.fulfill({ status: 200, contentType: "application/json", body: "{}" });
      return;
    }

    // 4. S3 Control Access Points & Tagging (`/v20180820/*`)
    if (url.pathname === "/v20180820/accesspointfordirectory" && method === "GET") {
      const filterBucket = url.searchParams.get("directoryBucket");
      const filtered = filterBucket ? store.accessPoints.filter((ap) => ap.bucket === filterBucket) : store.accessPoints;
      const items = filtered
        .map(
          (ap) =>
            `<AccessPoint><Name>${escapeXml(ap.name)}</Name><Bucket>${escapeXml(ap.bucket)}</Bucket><Alias>${escapeXml(ap.name)}</Alias><AccessPointArn>arn:aws:s3express:${REGION}:${ACCOUNT_ID}:accesspoint/${escapeXml(ap.name)}</AccessPointArn><NetworkOrigin>Internet</NetworkOrigin></AccessPoint>`,
        )
        .join("");
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
        body: `<ListAccessPointsForDirectoryBucketsResult><AccessPointList>${items}</AccessPointList></ListAccessPointsForDirectoryBucketsResult>`,
      });
      return;
    }

    if (url.pathname.startsWith("/v20180820/accesspoint")) {
      const apSegments = url.pathname.slice("/v20180820/accesspoint".length).split("/").filter(Boolean).map(decodeURIComponent);
      const apName = apSegments[0] ?? "";
      const sub = apSegments[1] ?? "";
      if (sub === "policy") {
        const ap = store.accessPoints.find((item) => item.name === apName);
        if (method === "PUT") {
          const policyText = xmlTagText(req.postData() || "", "Policy") || req.postData() || "{}";
          if (ap) ap.policy = policyText;
          await route.fulfill({ status: 200, body: "" });
          return;
        }
        if (method === "DELETE") {
          if (ap) delete ap.policy;
          await route.fulfill({ status: 204, body: "" });
          return;
        }
        if (!ap?.policy) {
          await route.fulfill({
            status: 404,
            contentType: "application/xml",
            body: s3ErrorXml("NoSuchAccessPointPolicy", "No access point policy"),
          });
          return;
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<GetAccessPointPolicyResult><Policy>${escapeXml(ap.policy)}</Policy></GetAccessPointPolicyResult>`,
        });
        return;
      }
      if (sub === "scope") {
        const ap = store.accessPoints.find((item) => item.name === apName);
        if (method === "PUT") {
          await route.fulfill({ status: 200, body: "" });
          return;
        }
        if (method === "DELETE") {
          await route.fulfill({ status: 204, body: "" });
          return;
        }
        const prefixesXml = (ap?.prefixes ?? []).map((p) => `<Prefix>${escapeXml(p)}</Prefix>`).join("");
        const permsXml = (ap?.permissions ?? []).map((p) => `<Permission>${escapeXml(p)}</Permission>`).join("");
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<GetAccessPointScopeResult><Scope><Prefixes>${prefixesXml}</Prefixes><Permissions>${permsXml}</Permissions></Scope></GetAccessPointScopeResult>`,
        });
        return;
      }
      if (method === "PUT" && apName) {
        audit.accessPointCreateCalls += 1;
        const bodyText = req.postData() || "";
        const targetBucket = xmlTagText(bodyText, "Bucket") || store.dirBuckets[0] || "";
        if (!store.accessPoints.some((ap) => ap.name === apName)) {
          store.accessPoints.push({
            name: apName,
            bucket: targetBucket,
            prefixes: [],
            permissions: ["GetObject", "PutObject", "ListBucket"],
          });
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
          body: `<CreateAccessPointResult><Alias>${escapeXml(apName)}</Alias><AccessPointArn>arn:aws:s3express:${REGION}:${ACCOUNT_ID}:accesspoint/${escapeXml(apName)}</AccessPointArn></CreateAccessPointResult>`,
        });
        return;
      }
      if (method === "DELETE" && apName) {
        store.accessPoints = store.accessPoints.filter((ap) => ap.name !== apName);
        await route.fulfill({ status: 204, body: "" });
        return;
      }
      if (method === "GET" && apName) {
        const ap = store.accessPoints.find((item) => item.name === apName);
        if (!ap) {
          await route.fulfill({ status: 404, contentType: "application/xml", body: s3ErrorXml("NoSuchAccessPoint", "Not found") });
          return;
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<GetAccessPointResult><Name>${escapeXml(ap.name)}</Name><Bucket>${escapeXml(ap.bucket)}</Bucket><Alias>${escapeXml(ap.name)}</Alias><AccessPointArn>arn:aws:s3express:${REGION}:${ACCOUNT_ID}:accesspoint/${escapeXml(ap.name)}</AccessPointArn><NetworkOrigin>Internet</NetworkOrigin></GetAccessPointResult>`,
        });
        return;
      }
      if (method === "GET") {
        const filterBucket = url.searchParams.get("directoryBucket");
        const filtered = filterBucket ? store.accessPoints.filter((ap) => ap.bucket === filterBucket) : store.accessPoints;
        const items = filtered
          .map(
            (ap) =>
              `<AccessPoint><Name>${escapeXml(ap.name)}</Name><Bucket>${escapeXml(ap.bucket)}</Bucket><Alias>${escapeXml(ap.name)}</Alias><AccessPointArn>arn:aws:s3express:${REGION}:${ACCOUNT_ID}:accesspoint/${escapeXml(ap.name)}</AccessPointArn></AccessPoint>`,
          )
          .join("");
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<ListAccessPointsForDirectoryBucketsResult><AccessPointList>${items}</AccessPointList></ListAccessPointsForDirectoryBucketsResult>`,
        });
        return;
      }
    }

    if (url.pathname.startsWith("/v20180820/tags/")) {
      const arn = decodeURIComponent(url.pathname.slice("/v20180820/tags/".length));
      if (method === "POST") {
        audit.tagCalls += 1;
        const bodyText = req.postData() || "";
        const keyMatches = Array.from(bodyText.matchAll(/<Key>([^<]+)<\/Key>/g));
        const valMatches = Array.from(bodyText.matchAll(/<Value>([^<]*)<\/Value>/g));
        const list = store.tags[arn] ?? [];
        for (let i = 0; i < keyMatches.length; i += 1) {
          const k = keyMatches[i][1];
          const v = valMatches[i]?.[1] ?? "";
          const existingIdx = list.findIndex((t) => t.key === k);
          if (existingIdx >= 0) list[existingIdx] = { key: k, value: v };
          else list.push({ key: k, value: v });
        }
        store.tags[arn] = list;
        await route.fulfill({ status: 204, body: "" });
        return;
      }
      if (method === "DELETE") {
        const removeKeys = new Set(url.searchParams.getAll("tagKeys"));
        store.tags[arn] = (store.tags[arn] ?? []).filter((t) => !removeKeys.has(t.key));
        await route.fulfill({ status: 204, body: "" });
        return;
      }
      const tagList = (store.tags[arn] ?? [])
        .map((t) => `<Tag><Key>${escapeXml(t.key)}</Key><Value>${escapeXml(t.value)}</Value></Tag>`)
        .join("");
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        body: `<ListTagsForResourceResult><Tags>${tagList}</Tags></ListTagsForResourceResult>`,
      });
      return;
    }

    // 5. Service-level ListDirectoryBuckets & ListBuckets
    if (
      method === "GET" &&
      url.pathname === "/" &&
      (url.searchParams.get("x-id") === "ListDirectoryBuckets" || headers["host"]?.startsWith("s3express-control."))
    ) {
      const caller = resolveCallerPrincipal(req);
      if (
        !caller ||
        (!caller.user.isAdmin &&
          evaluatePolicyDecision(caller.user.policy, "s3express:ListAllMyDirectoryBuckets", ["*"]) !== "ALLOWED")
      ) {
        await route.fulfill({
          status: 403,
          contentType: "application/xml",
          body: s3ErrorXml("AccessDenied", "Access Denied"),
        });
        return;
      }
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
        body: listDirectoryBucketsXml(store.dirBuckets),
      });
      return;
    }

    if (method === "GET" && url.pathname === "/" && (!url.search || url.searchParams.get("x-id") === "ListBuckets")) {
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        body: listGeneralBucketsXml(store.genBuckets),
      });
      return;
    }

    // 6. Bucket & Object Operations
    const allKnownBuckets = [
      ...store.dirBuckets,
      ...store.genBuckets,
      ...store.accessPoints.map((ap) => ap.name),
    ];
    const { bucket, key } = parseS3BucketAndKey(url, allKnownBuckets);
    if (!bucket) {
      await route.fallback();
      return;
    }

    const apMatch = store.accessPoints.find((ap) => ap.name === bucket);
    const underlyingDirBucket = store.dirBuckets.includes(bucket) ? bucket : apMatch?.bucket ?? "";
    const isDirTarget = Boolean(underlyingDirBucket);

    // CreateSession (`GET /<bucket>?session`)
    if (url.searchParams.has("session") && method === "GET" && !key) {
      if (extractExpressToken(req, url)) {
        await route.fulfill({
          status: 403,
          contentType: "application/xml",
          body: s3ErrorXml("AccessDenied", "Zonal session tokens cannot call CreateSession"),
        });
        return;
      }
      if (!isDirTarget) {
        await route.fulfill({
          status: 400,
          contentType: "application/xml",
          body: s3ErrorXml("InvalidRequest", "CreateSession requires a directory bucket"),
        });
        return;
      }
      const caller = resolveCallerPrincipal(req);
      const targetArn = apMatch
        ? `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:accesspoint/${apMatch.name}`
        : `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${underlyingDirBucket}`;
      if (
        !caller ||
        (!caller.user.isAdmin &&
          evaluatePolicyDecision(caller.user.policy, "s3express:CreateSession", [targetArn]) !== "ALLOWED")
      ) {
        await route.fulfill({
          status: 403,
          contentType: "application/xml",
          body: s3ErrorXml("AccessDenied", "CreateSession denied by IAM policy"),
        });
        return;
      }
      const modeHeader = headers["x-amz-create-session-mode"] || "ReadWrite";
      const mode: "ReadWrite" | "ReadOnly" = modeHeader === "ReadOnly" ? "ReadOnly" : "ReadWrite";
      const accessKeyId = mode === "ReadOnly" ? audit.roAccessKeyFixture : audit.accessKeyFixture;
      const secretAccessKey = mode === "ReadOnly" ? audit.roSecretKeyFixture : audit.secretKeyFixture;
      const sessionToken = mode === "ReadOnly" ? audit.roSessionTokenFixture : audit.sessionTokenFixture;
      store.expressSessions.set(sessionToken, {
        accessKeyId,
        secretAccessKey,
        sessionToken,
        bucket: underlyingDirBucket,
        mode,
        parentUser: caller.parentKey,
      });
      for (const secret of [accessKeyId, secretAccessKey, sessionToken]) {
        if (!audit.observedSecrets.includes(secret)) audit.observedSecrets.push(secret);
      }
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        headers: {
          "x-amz-create-session-mode": mode,
          "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
        },
        body: `<?xml version="1.0" encoding="UTF-8"?><CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Credentials><AccessKeyId>${accessKeyId}</AccessKeyId><SecretAccessKey>${secretAccessKey}</SecretAccessKey><SessionToken>${sessionToken}</SessionToken><Expiration>2099-01-01T00:05:00Z</Expiration></Credentials></CreateSessionResult>`,
      });
      return;
    }

    // CreateBucket (`PUT /<bucket>`) & DeleteBucket (`DELETE /<bucket>`)
    const hasBucketSubresource =
      url.searchParams.has("policy") ||
      url.searchParams.has("encryption") ||
      url.searchParams.has("lifecycle") ||
      url.searchParams.has("inventory") ||
      url.searchParams.has("metrics") ||
      url.searchParams.has("tagging") ||
      url.searchParams.has("versioning") ||
      url.searchParams.has("cors") ||
      url.searchParams.has("object-lock") ||
      url.searchParams.has("replication");

    if (!key && method === "PUT" && !hasBucketSubresource) {
      const bodyText = req.postData() || "";
      const creatingDirectory =
        (bucket.endsWith("--x-s3") && !store.genBuckets.includes(bucket)) || bodyText.includes("<Type>Directory</Type>");
      const caller = resolveCallerPrincipal(req);
      if (creatingDirectory) {
        const bktArn = `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${bucket}`;
        if (
          !caller ||
          (!caller.user.isAdmin &&
            evaluatePolicyDecision(caller.user.policy, "s3express:CreateBucket", [bktArn, "*"]) !== "ALLOWED")
        ) {
          await route.fulfill({
            status: 403,
            contentType: "application/xml",
            body: s3ErrorXml("AccessDenied", "s3express:CreateBucket denied"),
          });
          return;
        }
        audit.createBucketCalls += 1;
        if (!store.dirBuckets.includes(bucket)) store.dirBuckets.push(bucket);
        if (!store.bucketObjects.has(bucket)) store.bucketObjects.set(bucket, new Map());
        await route.fulfill({
          status: 200,
          headers: {
            Location: `/${bucket}`,
            "x-amz-bucket-arn": bktArn,
            "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
          },
          body: "",
        });
        return;
      }
      if (!store.genBuckets.includes(bucket)) store.genBuckets.push(bucket);
      await route.fulfill({ status: 200, headers: { Location: `/${bucket}` }, body: "" });
      return;
    }

    if (!key && method === "DELETE" && !hasBucketSubresource) {
      store.dirBuckets = store.dirBuckets.filter((b) => b !== bucket);
      store.genBuckets = store.genBuckets.filter((b) => b !== bucket);
      store.bucketObjects.delete(bucket);
      await route.fulfill({ status: 204, body: "" });
      return;
    }

    // HeadBucket (`HEAD /<bucket>`)
    if (!key && method === "HEAD") {
      if (store.dirBuckets.includes(bucket)) {
        await route.fulfill({
          status: 200,
          headers: {
            "x-amz-bucket-region": REGION,
            "x-amz-bucket-location-name": AZ_ID,
            "x-amz-bucket-location-type": "AvailabilityZone",
            "x-amz-bucket-arn": `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${bucket}`,
            "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
          },
          body: "",
        });
        return;
      }
      if (store.genBuckets.includes(bucket)) {
        await route.fulfill({
          status: 200,
          headers: {
            "x-amz-bucket-region": REGION,
            "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
          },
          body: "",
        });
        return;
      }
      await route.fulfill({ status: 404, body: "" });
      return;
    }

    // Bucket-level subresources (`?versioning`, `?policy`, `?encryption`, `?lifecycle`, `?inventory`, `?metrics`, `?tagging`, etc.)
    if (!key && hasBucketSubresource) {
      if (url.searchParams.has("versioning")) {
        if (isDirTarget) {
          await route.fulfill({
            status: 400,
            contentType: "application/xml",
            body: s3ErrorXml("InvalidRequest", "Directory buckets do not support versioning"),
          });
          return;
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<?xml version="1.0" encoding="UTF-8"?><VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Suspended</Status></VersioningConfiguration>`,
        });
        return;
      }
      if (url.searchParams.has("policy")) {
        if (method === "PUT") {
          store.bucketPolicies.set(bucket, req.postData() || "{}");
          await route.fulfill({ status: 204, body: "" });
          return;
        }
        if (method === "DELETE") {
          store.bucketPolicies.delete(bucket);
          await route.fulfill({ status: 204, body: "" });
          return;
        }
        const pol = store.bucketPolicies.get(bucket);
        if (!pol) {
          await route.fulfill({
            status: 404,
            contentType: "application/xml",
            body: s3ErrorXml("NoSuchBucketPolicy", "The bucket policy does not exist"),
          });
          return;
        }
        await route.fulfill({ status: 200, contentType: "application/json", body: pol });
        return;
      }
      if (url.searchParams.has("encryption")) {
        if (method === "PUT") {
          await route.fulfill({ status: 200, body: "" });
          return;
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<?xml version="1.0" encoding="UTF-8"?><ServerSideEncryptionConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>`,
        });
        return;
      }
      if (url.searchParams.has("lifecycle")) {
        if (method === "PUT" || method === "DELETE") {
          await route.fulfill({ status: method === "DELETE" ? 204 : 200, body: "" });
          return;
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<?xml version="1.0" encoding="UTF-8"?><LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ID>express-expire</ID><Status>Enabled</Status><Filter><Prefix/></Filter><Expiration><Days>7</Days></Expiration></Rule></LifecycleConfiguration>`,
        });
        return;
      }
      if (url.searchParams.has("inventory")) {
        if (method === "PUT" || method === "DELETE") {
          await route.fulfill({ status: method === "DELETE" ? 204 : 200, body: "" });
          return;
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<?xml version="1.0" encoding="UTF-8"?><ListInventoryConfigurationsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated></ListInventoryConfigurationsResult>`,
        });
        return;
      }
      if (url.searchParams.has("metrics")) {
        if (method === "PUT" || method === "DELETE") {
          await route.fulfill({ status: method === "DELETE" ? 204 : 200, body: "" });
          return;
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<?xml version="1.0" encoding="UTF-8"?><ListMetricsConfigurationsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated></ListMetricsConfigurationsResult>`,
        });
        return;
      }
      if (url.searchParams.has("tagging")) {
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<?xml version="1.0" encoding="UTF-8"?><Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet/></Tagging>`,
        });
        return;
      }
      await route.fulfill({
        status: 404,
        contentType: "application/xml",
        body: s3ErrorXml("NoSuchConfiguration", "Not configured"),
      });
      return;
    }

    // 7. Zonal Directory Bucket Data-Plane Operations (enforce session token & ReadOnly vs ReadWrite!)
    if (isDirTarget) {
      const expressToken = extractExpressToken(req, url);
      const isMutating = method === "PUT" || method === "POST" || method === "DELETE";

      if (expressToken) {
        const sess = store.expressSessions.get(expressToken);
        if (!sess || sess.bucket !== underlyingDirBucket) {
          await route.fulfill({
            status: 403,
            contentType: "application/xml",
            body: s3ErrorXml("AccessDenied", "Invalid or cross-bucket S3 Express session token"),
          });
          return;
        }
        if (sess.mode === "ReadOnly" && isMutating) {
          await route.fulfill({
            status: 403,
            contentType: "application/xml",
            headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
            body: s3ErrorXml("AccessDenied", "ReadOnly S3 Express session rejects mutating operations"),
          });
          return;
        }
      } else {
        const caller = resolveCallerPrincipal(req);
        if (!caller?.user.isAdmin) {
          await route.fulfill({
            status: 403,
            contentType: "application/xml",
            body: s3ErrorXml("AccessDenied", "Missing S3 Express zonal session token"),
          });
          return;
        }
      }

      const objMap = store.bucketObjects.get(underlyingDirBucket) ?? new Map<string, StoredMockObject>();
      store.bucketObjects.set(underlyingDirBucket, objMap);

      if (method === "GET" && url.searchParams.get("list-type") === "2") {
        const prefix = url.searchParams.get("prefix") ?? "";
        const delimiter = url.searchParams.get("delimiter") ?? "";
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
          body: listObjectsV2Xml(bucket, objMap, prefix, delimiter),
        });
        return;
      }

      if (method === "HEAD" && key) {
        const meta = objMap.get(key);
        if (!meta) {
          await route.fulfill({ status: 404, body: "" });
          return;
        }
        await route.fulfill({
          status: 200,
          headers: {
            "content-length": String(meta.data.length),
            etag: meta.etag,
            "x-amz-storage-class": "EXPRESS_ONEZONE",
            "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
          },
          body: "",
        });
        return;
      }

      if (method === "GET" && key) {
        const meta = objMap.get(key);
        if (!meta) {
          await route.fulfill({
            status: 404,
            contentType: "application/xml",
            body: s3ErrorXml("NoSuchKey", "The specified key does not exist."),
          });
          return;
        }
        const fileName = key.split("/").filter(Boolean).pop() || "download";
        const disposition =
          url.searchParams.get("response-content-disposition") || `attachment; filename="${fileName}"`;
        await route.fulfill({
          status: 200,
          headers: {
            "content-type": "application/octet-stream",
            "content-length": String(meta.data.length),
            etag: meta.etag,
            "content-disposition": disposition,
            "x-amz-storage-class": "EXPRESS_ONEZONE",
            "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
          },
          body: meta.data,
        });
        return;
      }

      if (method === "PUT" && key && url.searchParams.has("renameObject")) {
        audit.renameCalls += 1;
        if (store.failRenameStatus && store.failRenameStatus >= 400) {
          await route.fulfill({
            status: store.failRenameStatus,
            contentType: "application/xml",
            headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
            body: s3ErrorXml("PreconditionFailed", "Rename precondition failed"),
          });
          return;
        }
        const rawRenameSource = headers["x-amz-rename-source"] || "";
        const srcKey = rawRenameSource.replace(/^\/+/, "").split("/").map(decodeURIComponent).join("/");
        const srcObj = objMap.get(srcKey);
        if (!srcKey || !srcObj) {
          await route.fulfill({
            status: 404,
            contentType: "application/xml",
            body: s3ErrorXml("NoSuchKey", "Rename source key does not exist"),
          });
          return;
        }
        if (headers["if-none-match"] === "*" && objMap.has(key)) {
          await route.fulfill({
            status: 412,
            contentType: "application/xml",
            headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
            body: s3ErrorXml("PreconditionFailed", "At least one of the pre-conditions you specified did not hold"),
          });
          return;
        }
        objMap.delete(srcKey);
        objMap.set(key, {
          data: Buffer.from(srcObj.data),
          etag: srcObj.etag,
          lastModified: new Date().toISOString(),
        });
        await route.fulfill({
          status: 200,
          headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
          body: "",
        });
        return;
      }

      if (method === "PUT" && key && headers["x-amz-write-offset-bytes"] !== undefined) {
        audit.appendCalls += 1;
        if (store.failAppendStatus && store.failAppendStatus >= 400) {
          await route.fulfill({
            status: store.failAppendStatus,
            contentType: "application/xml",
            headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
            body: s3ErrorXml("InvalidWriteOffset", "Forced append offset mismatch"),
          });
          return;
        }
        const offset = Number(headers["x-amz-write-offset-bytes"]);
        const existing = objMap.get(key);
        const currentLen = existing ? existing.data.length : 0;
        if (!Number.isSafeInteger(offset) || offset < 0 || offset !== currentLen) {
          await route.fulfill({
            status: 400,
            contentType: "application/xml",
            headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
            body: s3ErrorXml(
              "InvalidWriteOffset",
              `The write offset (${headers["x-amz-write-offset-bytes"]}) does not match current object size (${currentLen})`,
            ),
          });
          return;
        }
        const chunk = Buffer.from(req.postDataBuffer() ?? Buffer.alloc(0));
        const merged = Buffer.concat([existing ? existing.data : Buffer.alloc(0), chunk]);
        const nextEtag = computeMockEtag(merged);
        objMap.set(key, {
          data: merged,
          etag: nextEtag,
          lastModified: new Date().toISOString(),
        });
        await route.fulfill({
          status: 200,
          headers: {
            "x-amz-object-size": String(merged.length),
            ETag: nextEtag,
            "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
          },
          body: "",
        });
        return;
      }

      if (method === "PUT" && key && (!url.search || url.searchParams.get("x-id") === "PutObject")) {
        if (headers["if-none-match"] === "*" && objMap.has(key)) {
          await route.fulfill({
            status: 412,
            contentType: "application/xml",
            headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
            body: s3ErrorXml("PreconditionFailed", "Object already exists"),
          });
          return;
        }
        const data = Buffer.from(req.postDataBuffer() ?? Buffer.alloc(0));
        const etag = computeMockEtag(data);
        objMap.set(key, {
          data,
          etag,
          lastModified: new Date().toISOString(),
        });
        await route.fulfill({
          status: 200,
          headers: {
            ETag: etag,
            "x-amz-object-size": String(data.length),
            "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS,
          },
          body: "",
        });
        return;
      }

      if (method === "DELETE" && key) {
        objMap.delete(key);
        await route.fulfill({
          status: 204,
          headers: { "access-control-expose-headers": EXPOSED_EXPRESS_CORS_HEADERS },
          body: "",
        });
        return;
      }
    }

    await route.fallback();
  });
}

type ExpressFixtures = {
  expressHarness: {
    store: ExpressMockStore;
    audit: ExpressAuditState;
    setWatchedZonalBucket: (bucket: string) => void;
  };
  consolePage: Page;
};

const test = base.extend<ExpressFixtures>({
  baseURL: async ({}, use) => {
    await use(CONSOLE_ORIGIN);
  },
  expressHarness: async ({ page }, use) => {
    let watchedBucket = "";
    await prepareConsoleContext(page.context());
    const store = createExpressMockStore();
    const audit = attachExpressAuditListeners(page, () => watchedBucket);
    if (!LIVE_MODE) {
      await installS3ExpressMockRoutes(page, store, audit);
    }
    await use({
      store,
      audit,
      setWatchedZonalBucket: (bucket: string) => {
        watchedBucket = bucket;
      },
    });
  },
  consolePage: async ({ page, expressHarness }, use) => {
    void expressHarness;
    await new LoginPage(page).login();
    await use(page);
  },
});

test.describe(
  "S3 Express One Zone dedicated Console workspace (UI-01..UI-05)",
  { tag: ["@console", "@s3-express", "@environment:local"] },
  () => {
    test("UI-01 verifies Data Management sidebar navigation, /s3-express capability gating, and reload durability", async ({
      consolePage,
      expressHarness,
    }) => {
      configureExpressMockStore(expressHarness.store, { expressEnabled: false });
      const bucketsPage = new BucketsPage(consolePage);
      await bucketsPage.open();

      // Verify dedicated Data Management navigation order: S3 Buckets, S3 Express, S3 Tables, S3 Vectors
      await expect(consolePage.getByRole("link", { name: /^(?:S3 )?Buckets$/i }).first()).toBeVisible();
      await expect(consolePage.getByRole("link", { name: /^S3 Express$/i }).first()).toBeVisible();
      await expect(consolePage.getByRole("link", { name: /^S3 Tables$/i }).first()).toBeVisible();
      await expect(consolePage.getByRole("link", { name: /^S3 Vectors$/i }).first()).toBeVisible();

      const expressPage = new S3ExpressPage(consolePage);
      await expressPage.open();
      await consolePage.reload({ waitUntil: "domcontentloaded" });
      await expect(consolePage.getByRole("heading", { name: "S3 Express", exact: true })).toBeVisible();
      await expect(expressPage.directoryBucketsViewTab).toBeVisible();
      await expect(expressPage.globalAccessPointsViewTab).toBeVisible();

      if (!LIVE_MODE || process.env.CONSOLE_EXPRESS_EXPECT_DISABLED === "1") {
        await expect(
          consolePage.getByText(/S3 Express One Zone Availability Zone Configuration Required/i),
        ).toBeVisible();
        await expect(expressPage.createDirectoryBucketButton).toHaveCount(0);
      } else {
        await expect(expressPage.createDirectoryBucketButton).toBeVisible();
      }

      await maybeSaveScreenshot(consolePage, "01-s3-express-workspace-overview.png");
      expect(expressHarness.audit.pageErrors).toEqual([]);
    });

    test("UI-02 verifies 100% AWS separation between General Purpose Buckets and /s3-express, custom account_id ARN, and auto-redirect", async ({
      consolePage,
      expressHarness,
    }) => {
      const liveInfo = await discoverLiveExpressInfo();
      const { suffix } = createTestData();
      const dirBase = `e2e-dir-${suffix}`;
      const dirBucket = `${dirBase}--${liveInfo.azId}--x-s3`;
      const genBucket = `e2e-gen-${suffix}`;
      const legacyGeneralBucket = `legacy-gen-${suffix}--${liveInfo.azId}--x-s3`;

      configureExpressMockStore(expressHarness.store, {
        expressEnabled: true,
        directoryBuckets: [],
        generalBuckets: LIVE_MODE ? [] : [genBucket],
        legacyDashXS3GeneralBucket: LIVE_MODE ? undefined : legacyGeneralBucket,
      });

      try {
        const expressPage = new S3ExpressPage(consolePage);
        await expressPage.open();

        // Validate base-name wizard in dedicated /s3-express workspace
        const dialog = await expressPage.openCreateDialog();
        await expect(dialog.locator("#bucket-new-version")).toHaveCount(0);
        const nameInput = dialog.locator("#bucket-name");
        const submitBtn = dialog.getByRole("button", { name: /create|confirm|submit|save/i }).last();

        // Rejects invalid base name containing forbidden '--'
        await nameInput.fill("bad--name");
        await expect(submitBtn).toBeDisabled();

        await nameInput.fill(dirBase);
        await expect(dialog.getByText(dirBucket, { exact: false })).toBeVisible();
        await expect(submitBtn).toBeEnabled();
        await submitBtn.click();
        await expect(dialog).toBeHidden({ timeout: 20_000 });
        await expect(consolePage.getByText(dirBucket, { exact: false }).first()).toBeVisible({ timeout: 20_000 });

        // Verify Properties tab displays exact runtime capability account_id in Bucket ARN
        await expressPage.sectionTab("Properties").click();
        const expectedArn = `arn:aws:s3express:${liveInfo.region}:${liveInfo.accountId}:bucket/${dirBucket}`;
        await expect(consolePage.getByText(expectedArn, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
        await maybeSaveScreenshot(consolePage, "02-s3-express-bucket-properties-arn.png");

        // Verify General Purpose Buckets (/browser) strictly excludes Directory Buckets and never calls ListDirectoryBuckets
        const bucketsPage = new BucketsPage(consolePage);
        expressHarness.audit.listDirectoryBucketCallsOnBrowser = 0;
        await bucketsPage.open();
        if (LIVE_MODE) {
          await bucketsPage.createBucket(genBucket);
        }
        await expect(consolePage.getByText(genBucket, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
        await expect(consolePage.getByText(dirBucket, { exact: true })).toHaveCount(0);
        expect(expressHarness.audit.listDirectoryBucketCallsOnBrowser).toBe(0);

        if (!LIVE_MODE) {
          // Legacy general bucket whose name ends in --x-s3 remains a General Purpose bucket with Versioning
          await expect(consolePage.getByText(legacyGeneralBucket, { exact: false }).first()).toBeVisible({
            timeout: 20_000,
          });
          const settingsPage = new BucketSettingsPage(consolePage);
          await settingsPage.openFromBucketList(legacyGeneralBucket);
          await expect(settingsPage.versioningSwitch).toBeVisible();
        }

        // Visiting /browser?bucket=<dirBucket> or /buckets?bucket=<dirBucket> automatically redirects to /s3-express
        await consolePage.goto(consolePath(`browser/?bucket=${encodeURIComponent(dirBucket)}`), {
          waitUntil: "domcontentloaded",
        });
        await expect(consolePage).toHaveURL(new RegExp(`/s3-express/?\\?bucket=${escapeRegExp(dirBucket)}`));

        await consolePage.goto(consolePath(`buckets/?bucket=${encodeURIComponent(dirBucket)}`), {
          waitUntil: "domcontentloaded",
        });
        await expect(consolePage).toHaveURL(new RegExp(`/s3-express/?\\?bucket=${escapeRegExp(dirBucket)}`));
        expect(expressHarness.audit.pageErrors).toEqual([]);
      } finally {
        await cleanupLiveDirectoryBucket(dirBucket);
        await cleanupLiveGeneralBucket(genBucket);
      }
    });

    test("UI-03 exercises Zonal Session switcher, Create Folder, Put with Checksum, wire-verified 412/400 rejections, AppendObject, atomic RenameObject, and readback download", async ({
      consolePage,
      expressHarness,
    }) => {
      const liveInfo = await discoverLiveExpressInfo();
      const { suffix } = createTestData();
      const dirBase = `e2e-ops-${suffix}`;
      let dirBucket = `${dirBase}--${liveInfo.azId}--x-s3`;
      const primaryObject = `epoch-${suffix}.txt`;
      const conflictObject = `conflict-${suffix}.txt`;
      const renamedObject = `epoch-${suffix}-final.txt`;

      configureExpressMockStore(expressHarness.store, {
        expressEnabled: true,
        directoryBuckets: LIVE_MODE ? [] : [dirBucket],
      });

      try {
        const expressPage = new S3ExpressPage(consolePage);
        await expressPage.open();
        if (LIVE_MODE) {
          dirBucket = await expressPage.createDirectoryBucket(dirBase, liveInfo.azId);
        }
        expressHarness.setWatchedZonalBucket(dirBucket);

        // 1. Verify Zonal Session switcher (ReadWrite <-> ReadOnly -> ReadWrite)
        const roBtn = consolePage.getByRole("button", { name: /^ReadOnly$/i });
        const rwBtn = consolePage.getByRole("button", { name: /^ReadWrite$/i });
        await expect(rwBtn).toBeVisible();
        await roBtn.click();
        await expect(consolePage.getByText(/ReadOnly\s*·/i)).toBeVisible({ timeout: 15_000 });
        await rwBtn.click();
        await expect(consolePage.getByText(/ReadWrite\s*·/i)).toBeVisible({ timeout: 15_000 });

        // 2. Create Folder (`checkpoints/`)
        await consolePage.getByRole("button", { name: /^Create Folder$/i }).click();
        const folderDialog = consolePage
          .getByRole("dialog")
          .filter({ has: consolePage.locator("#express-folder-name") });
        await expect(folderDialog).toBeVisible();
        await folderDialog.locator("#express-folder-name").fill("checkpoints");
        await folderDialog.getByRole("button", { name: /^Create$/i }).click();
        await expect(folderDialog).toBeHidden({ timeout: 15_000 });
        await expect(consolePage.getByText("checkpoints", { exact: false }).first()).toBeVisible({ timeout: 15_000 });

        // 3. Put with Checksum (`CRC32C`): seed 5-byte `"hello"` primary object and existing conflict target
        for (const [objKey, body] of [
          [primaryObject, "hello"],
          [conflictObject, "taken"],
        ] as const) {
          await consolePage.getByRole("button", { name: /^Put with Checksum$/i }).click();
          const putDialog = consolePage.getByRole("dialog").filter({ has: consolePage.locator("#express-put-key") });
          await expect(putDialog).toBeVisible();
          await putDialog.locator("#express-put-key").fill(objKey);
          await putDialog.locator("#express-put-text").fill(body);
          const [putResp] = await Promise.all([
            consolePage.waitForResponse(
              (res) =>
                res.request().method() === "PUT" &&
                decodeURIComponent(new URL(res.url()).pathname).endsWith(`/${objKey}`),
            ),
            putDialog.getByRole("button", { name: /^Upload$/i }).click(),
          ]);
          expect(putResp.status()).toBe(200);
          await expect(putDialog).toBeHidden({ timeout: 20_000 });
          await expect(consolePage.getByText(objKey, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
        }

        await maybeSaveScreenshot(consolePage, "03-s3-express-zonal-objects.png");

        // 4. Conflicting RenameObject (`If-None-Match: *` to existing `conflictObject`) -> HTTP 412 PreconditionFailed
        const primaryActionBtn = consolePage.getByRole("button", {
          name: new RegExp(`^Actions:\\s*${escapeRegExp(primaryObject)}$`, "i"),
        });
        await expect(primaryActionBtn).toBeVisible({ timeout: 20_000 });
        await primaryActionBtn.click();
        await consolePage.getByRole("menuitem", { name: /^Rename$/i }).click();

        const renameDialog = consolePage
          .getByRole("dialog")
          .filter({ has: consolePage.locator("input[name='object-rename-name']") });
        await expect(renameDialog).toBeVisible();
        const targetInput = renameDialog.locator("input[name='object-rename-name']");
        await targetInput.fill(conflictObject);

        const [conflictRenameResp] = await Promise.all([
          consolePage.waitForResponse(
            (res) => res.request().method() === "PUT" && new URL(res.url()).searchParams.has("renameObject"),
          ),
          renameDialog.getByRole("button", { name: /^Rename$/i }).click(),
        ]);
        expect(conflictRenameResp.request().headers()["if-none-match"]).toBe("*");
        expect(conflictRenameResp.status()).toBe(412);
        const conflictRenameXml = await conflictRenameResp.text();
        expect(conflictRenameXml).toContain("<Code>PreconditionFailed</Code>");

        await expect(renameDialog).toBeVisible();
        await expect(renameDialog.getByRole("alert")).toBeVisible();
        await expect(targetInput).toHaveValue(conflictObject);
        await renameDialog.getByRole("button", { name: /^Cancel$/i }).click();
        await expect(renameDialog).toBeHidden();

        // 5. Mismatched AppendObject (`x-amz-write-offset-bytes: 999` vs 5-byte `"hello"`) -> HTTP 400 InvalidWriteOffset
        await primaryActionBtn.click();
        await consolePage.getByRole("menuitem", { name: /^Append Data$/i }).click();
        const appendDialog = consolePage
          .getByRole("dialog")
          .filter({ has: consolePage.locator("#append-write-offset") });
        await expect(appendDialog).toBeVisible();
        const offsetInput = appendDialog.locator("#append-write-offset");
        const payloadInput = appendDialog.locator("#append-text-payload");
        // Wait for initial HEAD probe to populate exact 5-byte size before overriding to mismatched 999
        await expect(offsetInput).toHaveValue("5", { timeout: 15_000 });
        await offsetInput.fill("999");
        await payloadInput.fill("-append!!");

        const [badAppendResp] = await Promise.all([
          consolePage.waitForResponse(
            (res) =>
              res.request().method() === "PUT" && res.request().headers()["x-amz-write-offset-bytes"] !== undefined,
          ),
          appendDialog.getByRole("button", { name: /^Append Data$/i }).click(),
        ]);
        expect(badAppendResp.request().headers()["x-amz-write-offset-bytes"]).toBe("999");
        expect(badAppendResp.status()).toBe(400);
        const badAppendXml = await badAppendResp.text();
        expect(badAppendXml).toContain("<Code>InvalidWriteOffset</Code>");

        await expect(appendDialog).toBeVisible();
        await expect(appendDialog.getByRole("alert")).toBeVisible();
        await expect(payloadInput).toHaveValue("-append!!");

        // 6. Valid AppendObject at offset `5` appending `"-append!!"` -> HTTP 200, `x-amz-object-size: 14`
        await offsetInput.fill("5");
        const [validAppendResp] = await Promise.all([
          consolePage.waitForResponse(
            (res) =>
              res.request().method() === "PUT" && res.request().headers()["x-amz-write-offset-bytes"] === "5",
          ),
          appendDialog.getByRole("button", { name: /^Append Data$/i }).click(),
        ]);
        expect(validAppendResp.status()).toBe(200);
        expect(validAppendResp.headers()["x-amz-object-size"]).toBe("14");
        await expect(appendDialog).toBeHidden({ timeout: 20_000 });

        // 7. Valid atomic RenameObject to fresh `renamedObject` -> HTTP 200, source disappears (404), target downloads 14 bytes `"hello-append!!"`
        await primaryActionBtn.click();
        await consolePage.getByRole("menuitem", { name: /^Rename$/i }).click();
        const validRenameDialog = consolePage
          .getByRole("dialog")
          .filter({ has: consolePage.locator("input[name='object-rename-name']") });
        await expect(validRenameDialog).toBeVisible();
        await validRenameDialog.locator("input[name='object-rename-name']").fill(renamedObject);

        const [validRenameResp] = await Promise.all([
          consolePage.waitForResponse(
            (res) => res.request().method() === "PUT" && new URL(res.url()).searchParams.has("renameObject"),
          ),
          validRenameDialog.getByRole("button", { name: /^Rename$/i }).click(),
        ]);
        expect(validRenameResp.status()).toBe(200);
        await expect(validRenameDialog).toBeHidden({ timeout: 20_000 });

        // Source key disappears from UI and target key is visible
        await expect(consolePage.getByText(renamedObject, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
        await expect(primaryActionBtn).toHaveCount(0);

        // Verify HEAD & GET on old source key return 404 and signed readback of renamed key returns exact 14 bytes
        if (LIVE_MODE) {
          const verifySession = await mintLiveZonalSession(dirBucket, "ReadOnly");
          const headOld = await signedHttpRequest({
            origin: LIVE_S3_ORIGIN,
            method: "HEAD",
            path: `/${encodeURIComponent(dirBucket)}/${encodeURIComponent(primaryObject)}`,
            credentials: verifySession,
          });
          expect(headOld.status).toBe(404);
          const getOld = await signedHttpRequest({
            origin: LIVE_S3_ORIGIN,
            method: "GET",
            path: `/${encodeURIComponent(dirBucket)}/${encodeURIComponent(primaryObject)}`,
            credentials: verifySession,
          });
          expect(getOld.status).toBe(404);
          const getNew = await signedHttpRequest({
            origin: LIVE_S3_ORIGIN,
            method: "GET",
            path: `/${encodeURIComponent(dirBucket)}/${encodeURIComponent(renamedObject)}`,
            credentials: verifySession,
          });
          expect(getNew.status).toBe(200);
          expect(getNew.body.length).toBe(14);
          expect(getNew.text).toBe("hello-append!!");
        } else {
          const mockHeadAndGet = await consolePage.evaluate(
            async ({ bucketName, oldKey, token }) => {
              const oldUrl = `/${encodeURIComponent(bucketName)}/${encodeURIComponent(oldKey)}`;
              const headRes = await fetch(oldUrl, { method: "HEAD", headers: { "x-amz-s3session-token": token } });
              const getRes = await fetch(oldUrl, { method: "GET", headers: { "x-amz-s3session-token": token } });
              return { headStatus: headRes.status, getStatus: getRes.status };
            },
            {
              bucketName: dirBucket,
              oldKey: primaryObject,
              token: expressHarness.audit.sessionTokenFixture,
            },
          );
          expect(mockHeadAndGet.headStatus).toBe(404);
          expect(mockHeadAndGet.getStatus).toBe(404);
        }

        // Real browser download of renamed target key returns exact 14 bytes `"hello-append!!"`
        const downloaded = await triggerRowDownloadBytes(consolePage, renamedObject);
        expect(downloaded.length).toBe(14);
        expect(downloaded.toString("utf8")).toBe("hello-append!!");

        expect(expressHarness.audit.pageErrors).toEqual([]);
      } finally {
        await cleanupLiveDirectoryBucket(dirBucket);
      }
    });

    test("UI-04 verifies Directory & Global Access Points, all 8 bucket tabs, RTL layout, CORS expose headers, and zero token leaks", async ({
      consolePage,
      expressHarness,
    }) => {
      const liveInfo = await discoverLiveExpressInfo();
      const { suffix } = createTestData();
      const dirBase = `e2e-ap-${suffix}`;
      let dirBucket = `${dirBase}--${liveInfo.azId}--x-s3`;
      const apBase = `ap-${suffix}`;
      const apAlias = `${apBase}--${liveInfo.azId}--xa-s3`;
      const bktArn = `arn:aws:s3express:${liveInfo.region}:${liveInfo.accountId}:bucket/${dirBucket}`;

      configureExpressMockStore(expressHarness.store, {
        expressEnabled: true,
        directoryBuckets: LIVE_MODE ? [] : [dirBucket],
        objects: { "dataset.bin": { size: 64, etag: '"etag-ap-1"' } },
        tags: { [bktArn]: [{ key: "suite", value: "s3-express" }] },
      });

      try {
        const expressPage = new S3ExpressPage(consolePage);
        await expressPage.open();
        if (LIVE_MODE) {
          dirBucket = await expressPage.createDirectoryBucket(dirBase, liveInfo.azId);
        }

        // Create Directory Access Point under Access Points tab
        await expressPage.sectionTab("Access Points").click();
        await consolePage.getByRole("button", { name: /^Create Access Point$/i }).click();
        const apDialog = consolePage.getByRole("dialog").filter({ has: consolePage.locator("#ap-base-name") });
        await expect(apDialog).toBeVisible();
        await apDialog.locator("#ap-base-name").fill(apBase);
        await expect(apDialog.getByText(apAlias, { exact: false })).toBeVisible();
        await apDialog.getByRole("button", { name: /^Create$/i }).click();
        await expect(apDialog).toBeHidden({ timeout: 20_000 });
        await expect(consolePage.getByText(apAlias, { exact: false }).first()).toBeVisible({ timeout: 20_000 });

        // Add tag on Access Point via Tags dialog
        await consolePage.getByRole("button", { name: /^Tags$/i }).first().click();
        const tagsDialog = consolePage.getByRole("dialog").filter({ has: consolePage.getByLabel("Tag Key") });
        await expect(tagsDialog).toBeVisible();
        await tagsDialog.getByLabel("Tag Key").fill("env");
        await tagsDialog.getByLabel("Tag Value").fill("prod");
        await tagsDialog.getByRole("button", { name: /^Add$/i }).click();
        await expect(tagsDialog.getByText("env", { exact: false }).first()).toBeVisible({ timeout: 15_000 });
        await tagsDialog.getByRole("button", { name: /^Close$/i }).first().click();
        await expect(tagsDialog).toBeHidden();

        // Click Browse Objects on Access Point -> switches to Objects tab targeting --xa-s3 alias
        await consolePage.getByRole("button", { name: /^Browse Objects$/i }).first().click();
        await expect(consolePage.getByLabel("Data-Plane Target")).toContainText(apAlias);

        // Switch top surface tab to global Access Points for Directory Buckets (?view=access-points)
        await expressPage.globalAccessPointsViewTab.click();
        await expect(consolePage).toHaveURL(/view=access-points/);
        await expect(expressPage.globalAccessPointsViewTab).toHaveAttribute("aria-selected", "true");
        await expect(consolePage.getByText(apAlias, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
        await consolePage.waitForTimeout(200);
        await maybeSaveScreenshot(consolePage, "04-s3-express-global-access-points.png");

        // Return to Directory Buckets view and verify remaining configuration tabs
        await expressPage.directoryBucketsViewTab.click();
        await expressPage.sectionTab("Bucket Policy").click();
        await expect(consolePage.locator("#express-bucket-policy")).toBeVisible({ timeout: 15_000 });
        if (LIVE_MODE) {
          await consolePage.getByRole("button", { name: /S3 Express Directory ReadWrite/i }).first().click();
          await consolePage.getByRole("button", { name: /^Save Policy$/i }).click();
          await expect(consolePage.getByRole("button", { name: /^Delete Policy$/i })).toBeVisible({ timeout: 15_000 });
        }

        await expressPage.sectionTab("Encryption").click();
        await expect(consolePage.getByText(/SSE-S3|AES256/i).first()).toBeVisible({ timeout: 15_000 });

        await expressPage.sectionTab("Lifecycle").click();
        await expect(consolePage.getByText(/Lifecycle/i).first()).toBeVisible({ timeout: 15_000 });

        await expressPage.sectionTab("Inventory & Metrics").click();
        await expect(consolePage.getByText(/Inventory/i).first()).toBeVisible({ timeout: 15_000 });

        await expressPage.sectionTab("Tags").click();
        await expect(consolePage.getByText(/Tag/i).first()).toBeVisible({ timeout: 15_000 });

        // Cross-origin CORS response header verification when cross-origin S3 is active
        if (LIVE_MODE && EXPLICIT_CROSS_ORIGIN_S3 && EXPLICIT_CROSS_ORIGIN_S3 !== CONSOLE_ORIGIN) {
          expect(expressHarness.audit.exposedCorsHeaders.length).toBeGreaterThan(0);
          const joined = expressHarness.audit.exposedCorsHeaders.join(",");
          expect(joined).toContain("x-amz-bucket-location-name");
          expect(joined).toContain("x-amz-checksum-crc32c");
          expect(joined).not.toContain("x-amz-s3session-token");
          expect(joined).not.toContain("x-amz-security-token");
        }

        // RTL (ar-MA) layout & LTR technical identifier check via real Language Switcher UI
        await consolePage.getByRole("button", { name: /^Language$/i }).click();
        await consolePage.getByRole("menuitem", { name: "العربية" }).click();
        await expect(consolePage.locator("html")).toHaveAttribute("dir", "rtl");
        await expect(consolePage.locator("bdi[dir='ltr']").filter({ hasText: liveInfo.azId }).first()).toBeVisible({
          timeout: 20_000,
        });
        await maybeSaveScreenshot(consolePage, "05-s3-express-rtl-arabic.png");

        // Strict token & credential redaction audit across browser console, page errors, and visible DOM
        const domText = await consolePage.locator("body").innerText();
        const leaks = assertNoSensitiveLeaks(
          [...expressHarness.audit.consoleMessages, ...expressHarness.audit.pageErrors, domText],
          [
            expressHarness.audit.sessionTokenFixture,
            expressHarness.audit.secretKeyFixture,
            expressHarness.audit.accessKeyFixture,
            ...expressHarness.audit.observedSecrets,
          ],
        );
        expect(leaks, `Sensitive Express credentials leaked in console/DOM: ${leaks.join("; ")}`).toEqual([]);
        expect(expressHarness.audit.pageErrors).toEqual([]);
      } finally {
        if (LIVE_MODE) {
          await signedHttpRequest({
            origin: LIVE_S3_ORIGIN,
            method: "DELETE",
            path: `/v20180820/accesspoint/${encodeURIComponent(apAlias)}`,
          }).catch(() => {});
          await cleanupLiveDirectoryBucket(dirBucket);
        }
      }
    });

    test("UI-05 verifies scoped non-root principal end-to-end browser-to-RustFS ReadWrite & ReadOnly zonal session flows and denies s3-only principals", async ({
      browser,
      expressHarness,
    }) => {
      const liveInfo = await discoverLiveExpressInfo();
      const { suffix, iamPassword } = createTestData();
      const expressPolicyName = `s3exp-scoped-${suffix}`;
      const s3OnlyPolicyName = `s3only-ro-${suffix}`;
      const expressUser = `expusr-${suffix}`;
      const s3OnlyUser = `s3usr-${suffix}`;

      let dirBucket = `e2e-sc-${suffix}--${liveInfo.azId}--x-s3`;
      let discoveredBucketArn = `arn:aws:s3express:${liveInfo.region}:${liveInfo.accountId}:bucket/${dirBucket}`;
      let iamMode: "v5" | "v3" = "v5";
      let provisionedExpressIam = false;
      let provisionedS3OnlyIam = false;

      const s3OnlyPolicy: PolicyDocument = {
        Version: "2012-10-17",
        Statement: [
          {
            Sid: "AllowGeneralS3ReadOnly",
            Effect: "Allow",
            Action: ["s3:GetObject", "s3:ListBucket"],
            Resource: ["arn:aws:s3:::*"],
          },
        ],
      };

      try {
        if (LIVE_MODE) {
          // Seed dedicated directory bucket on S3_ENDPOINT and discover authoritative ARN + zone from HEAD /<bucket>
          await createLiveDirectoryBucket(dirBucket, liveInfo.azId);
          const headBucketResp = await signedHttpRequest({
            origin: LIVE_S3_ORIGIN,
            method: "HEAD",
            path: `/${encodeURIComponent(dirBucket)}`,
          });
          expect(headBucketResp.status).toBe(200);
          discoveredBucketArn = headBucketResp.headers["x-amz-bucket-arn"] || discoveredBucketArn;
        }

        // Least-privilege scoped policy: strictly scoped to dirBucket (NO s3:CreateBucket, NO s3express:CreateBucket, NO admin:*)
        const scopedExpressPolicy: PolicyDocument = {
          Version: "2012-10-17",
          Statement: [
            {
              Sid: "AllowListDirectoryBuckets",
              Effect: "Allow",
              Action: ["s3express:ListAllMyDirectoryBuckets"],
              Resource: ["*"],
            },
            {
              Sid: "AllowScopedDirectorySession",
              Effect: "Allow",
              Action: ["s3express:CreateSession"],
              Resource: [discoveredBucketArn],
            },
            {
              Sid: "AllowScopedDirectoryObjects",
              Effect: "Allow",
              Action: ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
              Resource: [`arn:aws:s3:::${dirBucket}`, `arn:aws:s3:::${dirBucket}/*`],
            },
          ],
        };

        if (LIVE_MODE) {
          const expProvision = await provisionLiveIamPrincipal({
            policyId: expressPolicyName,
            policyDocument: scopedExpressPolicy,
            userId: expressUser,
            secretKey: iamPassword,
          });
          iamMode = expProvision.mode;
          provisionedExpressIam = true;

          await provisionLiveIamPrincipal({
            policyId: s3OnlyPolicyName,
            policyDocument: s3OnlyPolicy,
            userId: s3OnlyUser,
            secretKey: iamPassword,
          });
          provisionedS3OnlyIam = true;
        } else {
          configureExpressMockStore(expressHarness.store, {
            expressEnabled: true,
            directoryBuckets: [dirBucket],
          });
          expressHarness.store.users.set(expressUser, {
            userId: expressUser,
            secretKey: iamPassword,
            isAdmin: false,
            isOwner: false,
            policyNames: [expressPolicyName],
            policy: scopedExpressPolicy,
          });
          expressHarness.store.users.set(s3OnlyUser, {
            userId: s3OnlyUser,
            secretKey: iamPassword,
            isAdmin: false,
            isOwner: false,
            policyNames: [s3OnlyPolicyName],
            policy: s3OnlyPolicy,
          });
        }

        // A. Fresh browser context for scoped non-root `expressUser`
        const expCtx = await browser.newContext({ baseURL: CONSOLE_ORIGIN, acceptDownloads: true });
        try {
          await prepareConsoleContext(expCtx);
          const expPage = await expCtx.newPage();
          const expAudit = attachExpressAuditListeners(expPage, () => dirBucket);
          if (!LIVE_MODE) {
            await installS3ExpressMockRoutes(expPage, expressHarness.store, expAudit);
          }

          // Log in via real Console login UI (`POST /rustfs/admin/consoleSessions`)
          await expPage.goto(consolePath("auth/login/"), { waitUntil: "domcontentloaded" });
          await expect(expPage.locator("#accessKey")).toBeVisible({ timeout: 30_000 });
          await expPage.locator("#accessKey").fill(expressUser);
          await expPage.locator("#secretKey").fill(iamPassword);
          const [sessionLoginResp] = await Promise.all([
            expPage.waitForResponse(
              (res) => res.url().includes("/rustfs/admin/consoleSessions") && res.request().method() === "POST",
            ),
            expPage.locator('button[type="submit"]').click(),
          ]);
          expect(sessionLoginResp.status()).toBe(200);
          await expect(expPage).not.toHaveURL(/\/auth\/login/, { timeout: 30_000 });

          // Least-privilege navigation gating: S3 Express visible, Users hidden
          await expect(expPage.getByRole("link", { name: /^S3 Express$/i }).first()).toBeVisible({ timeout: 20_000 });
          await expect(expPage.getByRole("link", { name: /^Users$/i })).toHaveCount(0);

          const expExpressPage = new S3ExpressPage(expPage);
          await expExpressPage.open();

          // Verify `Create Directory Bucket` is hidden or disabled (NO s3express:CreateBucket / s3:CreateBucket)
          const createBtnCount = await expExpressPage.createDirectoryBucketButton.count();
          if (createBtnCount > 0) {
            await expect(expExpressPage.createDirectoryBucketButton).toBeDisabled();
          } else {
            expect(createBtnCount).toBe(0);
          }

          // Ensure dedicated directory bucket is visible and selected
          await expect(expPage.getByText(dirBucket, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
          const paneBtn = expExpressPage.bucketPaneButton(dirBucket);
          if ((await paneBtn.count()) > 0) {
            await paneBtn.click();
          }

          // 1. ReadWrite mode end-to-end zonal verification
          await expect(expPage.getByText(/ReadWrite\s*·/i)).toBeVisible({ timeout: 20_000 });

          const scopedSrcKey = `scoped-${suffix}.txt`;
          const scopedDstKey = `scoped-${suffix}-renamed.txt`;

          // Upload `"scoped-init"` (11 bytes)
          await expPage.getByRole("button", { name: /^Put with Checksum$/i }).click();
          const putDialog = expPage.getByRole("dialog").filter({ has: expPage.locator("#express-put-key") });
          await expect(putDialog).toBeVisible();
          await putDialog.locator("#express-put-key").fill(scopedSrcKey);
          await putDialog.locator("#express-put-text").fill("scoped-init");
          const [rwPutResp] = await Promise.all([
            expPage.waitForResponse(
              (res) =>
                res.request().method() === "PUT" &&
                decodeURIComponent(new URL(res.url()).pathname).endsWith(`/${scopedSrcKey}`),
            ),
            putDialog.getByRole("button", { name: /^Upload$/i }).click(),
          ]);
          expect(rwPutResp.status()).toBe(200);
          await expect(putDialog).toBeHidden({ timeout: 20_000 });
          await expect(expPage.getByText(scopedSrcKey, { exact: true }).first()).toBeVisible({ timeout: 20_000 });

          // Append `"-ok-123"` at offset 11 -> 18 bytes `"scoped-init-ok-123"`
          const srcActionBtn = expPage.getByRole("button", {
            name: new RegExp(`^Actions:\\s*${escapeRegExp(scopedSrcKey)}$`, "i"),
          });
          await expect(srcActionBtn).toBeVisible({ timeout: 20_000 });
          await srcActionBtn.click();
          await expPage.getByRole("menuitem", { name: /^Append Data$/i }).click();
          const appendDialog = expPage.getByRole("dialog").filter({ has: expPage.locator("#append-write-offset") });
          await expect(appendDialog).toBeVisible();
          const offsetInput = appendDialog.locator("#append-write-offset");
          await expect(offsetInput).toHaveValue("11", { timeout: 15_000 });
          await appendDialog.locator("#append-text-payload").fill("-ok-123");
          const [rwAppendResp] = await Promise.all([
            expPage.waitForResponse(
              (res) =>
                res.request().method() === "PUT" && res.request().headers()["x-amz-write-offset-bytes"] === "11",
            ),
            appendDialog.getByRole("button", { name: /^Append Data$/i }).click(),
          ]);
          expect(rwAppendResp.status()).toBe(200);
          expect(rwAppendResp.headers()["x-amz-object-size"]).toBe("18");
          await expect(appendDialog).toBeHidden({ timeout: 20_000 });

          // Atomically rename `scopedSrcKey` -> `scopedDstKey`
          await srcActionBtn.click();
          await expPage.getByRole("menuitem", { name: /^Rename$/i }).click();
          const renameDialog = expPage
            .getByRole("dialog")
            .filter({ has: expPage.locator("input[name='object-rename-name']") });
          await expect(renameDialog).toBeVisible();
          await renameDialog.locator("input[name='object-rename-name']").fill(scopedDstKey);
          const [rwRenameResp] = await Promise.all([
            expPage.waitForResponse(
              (res) => res.request().method() === "PUT" && new URL(res.url()).searchParams.has("renameObject"),
            ),
            renameDialog.getByRole("button", { name: /^Rename$/i }).click(),
          ]);
          expect(rwRenameResp.status()).toBe(200);
          await expect(renameDialog).toBeHidden({ timeout: 20_000 });
          await expect(expPage.getByText(scopedDstKey, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
          await expect(srcActionBtn).toHaveCount(0);

          // Confirm old key is gone (404)
          if (LIVE_MODE) {
            const scopedRoSess = await mintLiveZonalSession(dirBucket, "ReadOnly", {
              accessKeyId: expressUser,
              secretAccessKey: iamPassword,
            });
            const headOld = await signedHttpRequest({
              origin: LIVE_S3_ORIGIN,
              method: "HEAD",
              path: `/${encodeURIComponent(dirBucket)}/${encodeURIComponent(scopedSrcKey)}`,
              credentials: scopedRoSess,
            });
            expect(headOld.status).toBe(404);
          } else {
            expect(expressHarness.store.bucketObjects.get(dirBucket)?.has(scopedSrcKey)).toBe(false);
          }

          // Browser download of renamed key returns exact 18-byte `"scoped-init-ok-123"`
          const rwDownloaded = await triggerRowDownloadBytes(expPage, scopedDstKey);
          expect(rwDownloaded.length).toBe(18);
          expect(rwDownloaded.toString("utf8")).toBe("scoped-init-ok-123");

          // Assert every ReadWrite zonal request carried `x-amz-s3session-token` and NEVER `x-amz-security-token`
          const rwOps = new Set(expAudit.zonalRequests.map((r) => r.operation));
          for (const expectedOp of ["ListObjectsV2", "PutObject", "AppendObject", "RenameObject", "GetObject"]) {
            expect(rwOps.has(expectedOp), `Missing zonal op ${expectedOp} in ReadWrite trace`).toBe(true);
          }
          for (const obs of expAudit.zonalRequests) {
            expect(
              obs.hasExpressToken,
              `Zonal ${obs.operation} (${obs.url}) missing x-amz-s3session-token`,
            ).toBe(true);
            expect(
              obs.hasStsSecurityToken,
              `Zonal ${obs.operation} (${obs.url}) must NOT send x-amz-security-token`,
            ).toBe(false);
          }

          // 2. ReadOnly mode end-to-end zonal verification
          expAudit.zonalRequests.length = 0;
          const roToggleBtn = expPage.getByRole("button", { name: /^ReadOnly$/i });
          const [roSessionResp] = await Promise.all([
            expPage.waitForResponse(
              (res) =>
                res.request().method() === "GET" &&
                new URL(res.url()).searchParams.has("session") &&
                (res.request().headers()["x-amz-create-session-mode"] || "").toLowerCase() === "readonly",
            ),
            roToggleBtn.click(),
          ]);
          expect(roSessionResp.status()).toBe(200);
          await expect(expPage.getByText(/ReadOnly\s*·/i)).toBeVisible({ timeout: 15_000 });

          // Verify list + browser download still succeed (HTTP 200) in ReadOnly mode with `x-amz-s3session-token`
          const [roListResp] = await Promise.all([
            expPage.waitForResponse(
              (res) => res.request().method() === "GET" && new URL(res.url()).searchParams.get("list-type") === "2",
            ),
            expPage.getByRole("button", { name: /^Refresh$/i }).last().click(),
          ]);
          expect(roListResp.status()).toBe(200);
          expect(extractExpressToken(roListResp.request(), new URL(roListResp.url())).length).toBeGreaterThan(0);
          expect(hasStsSecurityToken(roListResp.request(), new URL(roListResp.url()))).toBe(false);

          const getObsCountBefore = expAudit.zonalRequests.filter((r) => r.operation === "GetObject").length;
          const roDownloaded = await triggerRowDownloadBytes(expPage, scopedDstKey);
          expect(roDownloaded.length).toBe(18);
          expect(roDownloaded.toString("utf8")).toBe("scoped-init-ok-123");
          const roGetObs = expAudit.zonalRequests.filter((r) => r.operation === "GetObject").slice(getObsCountBefore);
          expect(roGetObs.length).toBeGreaterThan(0);
          for (const obs of roGetObs) {
            expect(obs.hasExpressToken).toBe(true);
            expect(obs.hasStsSecurityToken).toBe(false);
          }

          // Attempt mutating append/write in ReadOnly mode -> rejected with HTTP 403 AccessDenied & UI error alert
          const dstActionBtn = expPage.getByRole("button", {
            name: new RegExp(`^Actions:\\s*${escapeRegExp(scopedDstKey)}$`, "i"),
          });
          await dstActionBtn.click();
          const appendMenuItem = expPage.getByRole("menuitem", { name: /^Append Data$/i });
          await expect(appendMenuItem).toBeVisible({ timeout: 10_000 });
          await appendMenuItem.click();
          const roAppendDialog = expPage.getByRole("dialog").filter({ has: expPage.locator("#append-write-offset") });
          await expect(roAppendDialog).toBeVisible();
          const roOffsetInput = roAppendDialog.locator("#append-write-offset");
          await expect(roOffsetInput).toHaveValue("18", { timeout: 15_000 });
          await roAppendDialog.locator("#append-text-payload").fill("-denied");

          const [roDeniedResp] = await Promise.all([
            expPage.waitForResponse(
              (res) =>
                res.request().method() === "PUT" && res.request().headers()["x-amz-write-offset-bytes"] !== undefined,
            ),
            roAppendDialog.getByRole("button", { name: /^Append Data$/i }).click(),
          ]);
          expect(extractExpressToken(roDeniedResp.request(), new URL(roDeniedResp.url())).length).toBeGreaterThan(0);
          expect(hasStsSecurityToken(roDeniedResp.request(), new URL(roDeniedResp.url()))).toBe(false);
          expect(roDeniedResp.status()).toBe(403);
          expect(await roDeniedResp.text()).toContain("AccessDenied");
          await expect(roAppendDialog).toBeVisible();
          await expect(roAppendDialog.getByRole("alert")).toBeVisible();
          await roAppendDialog.getByRole("button", { name: /^Cancel$/i }).click();
          await expect(roAppendDialog).toBeHidden();

          // Confirm stored content remains exact 18 bytes `"scoped-init-ok-123"` after rejected ReadOnly write
          const postDenyDownloaded = await triggerRowDownloadBytes(expPage, scopedDstKey);
          expect(postDenyDownloaded.length).toBe(18);
          expect(postDenyDownloaded.toString("utf8")).toBe("scoped-init-ok-123");

          // Zero secrets/tokens leaked in console, pageerror, or visible DOM
          const expDomText = await expPage.locator("body").innerText();
          const expLeaks = assertNoSensitiveLeaks(
            [...expAudit.consoleMessages, ...expAudit.pageErrors, expDomText],
            [
              iamPassword,
              expAudit.sessionTokenFixture,
              expAudit.secretKeyFixture,
              expAudit.accessKeyFixture,
              expAudit.roSessionTokenFixture,
              expAudit.roSecretKeyFixture,
              expAudit.roAccessKeyFixture,
              ...expAudit.observedSecrets,
            ],
          );
          expect(expLeaks, `Sensitive secrets leaked for scoped user: ${expLeaks.join("; ")}`).toEqual([]);
          expect(expAudit.pageErrors).toEqual([]);
        } finally {
          await expCtx.close();
        }

        // B. Fresh browser context for `s3OnlyUser` -> S3 Express hidden in sidebar and `/s3-express` redirected to `/403`
        const s3Ctx = await browser.newContext({ baseURL: CONSOLE_ORIGIN });
        try {
          await prepareConsoleContext(s3Ctx);
          const s3Page = await s3Ctx.newPage();
          const s3Audit = attachExpressAuditListeners(s3Page);
          if (!LIVE_MODE) {
            await installS3ExpressMockRoutes(s3Page, expressHarness.store, s3Audit);
          }

          await s3Page.goto(consolePath("auth/login/"), { waitUntil: "domcontentloaded" });
          await expect(s3Page.locator("#accessKey")).toBeVisible({ timeout: 30_000 });
          await s3Page.locator("#accessKey").fill(s3OnlyUser);
          await s3Page.locator("#secretKey").fill(iamPassword);
          await s3Page.locator('button[type="submit"]').click();
          await expect(s3Page).not.toHaveURL(/\/auth\/login/, { timeout: 30_000 });

          await expect(s3Page.getByRole("link", { name: /^(?:S3 )?Buckets$/i }).first()).toBeVisible({ timeout: 20_000 });
          await expect(s3Page.getByRole("link", { name: /^S3 Express$/i })).toHaveCount(0);
          await s3Page.goto(consolePath("s3-express/"), { waitUntil: "domcontentloaded" });
          await expect(s3Page).toHaveURL(/\/403/, { timeout: 20_000 });
          expect(s3Audit.pageErrors).toEqual([]);
        } finally {
          await s3Ctx.close();
        }
      } finally {
        if (provisionedExpressIam) {
          await teardownLiveIamPrincipal({ mode: iamMode, policyId: expressPolicyName, userId: expressUser });
        }
        if (provisionedS3OnlyIam) {
          await teardownLiveIamPrincipal({ mode: iamMode, policyId: s3OnlyPolicyName, userId: s3OnlyUser });
        }
        await cleanupLiveDirectoryBucket(dirBucket);
      }
    });
  },
);
