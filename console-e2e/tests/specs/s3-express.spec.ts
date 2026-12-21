import fs from "node:fs";
import path from "node:path";
import type { ConsoleMessage, Page, Request, Response, Route } from "@playwright/test";
import { expect, test } from "../fixtures";
import { consolePath } from "../console-path";
import { BucketsPage } from "../pages/buckets-page";
import { BucketSettingsPage } from "../pages/bucket-settings-page";
import { S3ExpressPage } from "../pages/s3-express-page";
import { UsersPage } from "../pages/users-page";
import { createTestData } from "../test-data";

const AZ_ID = process.env.RUSTFS_AZ_ID || "use1-az1";
const REGION = process.env.RUSTFS_REGION || "us-east-1";
const ACCOUNT_ID = process.env.RUSTFS_ACCOUNT_ID || "123456789012";
const SCREENSHOT_DIR = process.env.E2E_SCREENSHOT_DIR || "";
const CROSS_ORIGIN_S3 = (process.env.RUSTFS_S3_ORIGIN || "").replace(/\/+$/, "");

/**
 * Live RustFS + Console mode is activated whenever RUSTFS_CONSOLE_URL, CONSOLE_URL,
 * or CONSOLE_EXPRESS_LIVE=1 is configured (unless CONSOLE_EXPRESS_MOCK=1 explicitly
 * requests offline mock fallback mode). In live mode, no global page.route mocks
 * are installed.
 */
const LIVE_MODE =
  process.env.CONSOLE_EXPRESS_MOCK !== "1" &&
  (process.env.CONSOLE_EXPRESS_LIVE === "1" ||
    Boolean(process.env.RUSTFS_CONSOLE_URL) ||
    Boolean(process.env.CONSOLE_URL));

const SENSITIVE_PATTERNS: readonly RegExp[] = [
  /x-amz-s3session-token\s*[:=]\s*(?!<REDACTED>)[^\s&;,"']+/i,
  /X-Amz-Signature=(?!<REDACTED>)[0-9a-f]{16,}/i,
  /X-Amz-Credential=(?!<REDACTED>)[^\s&;,"']+/i,
  /Authorization\s*:\s*AWS4-HMAC-SHA256\b[^\n\r]*/i,
  /\bASIAX[0-9A-Fa-f]{16,}\b/,
  /\bv1\.[A-Za-z0-9_-]{16,}\b/,
  /EXPTOK-[A-Za-z0-9_-]{8,}/,
  /EXPSK-[A-Za-z0-9_-]{8,}/,
  /<SecretAccessKey>(?!<REDACTED>)[^<]+<\/SecretAccessKey>/i,
  /<SessionToken>(?!<REDACTED>)[^<]+<\/SessionToken>/i,
];

interface ExpressMockOptions {
  expressEnabled?: boolean;
  directoryBuckets?: string[];
  generalBuckets?: string[];
  legacyDashXS3GeneralBucket?: string;
  objects?: Record<string, { size: number; etag: string }>;
  failRenameStatus?: number;
  failAppendStatus?: number;
  accessPoints?: Array<{ name: string; bucket: string; prefixes: string[]; permissions: string[] }>;
  tags?: Record<string, Array<{ key: string; value: string }>>;
}

interface ExpressAuditState {
  createBucketCalls: number;
  renameCalls: number;
  appendCalls: number;
  accessPointCreateCalls: number;
  tagCalls: number;
  listDirectoryBucketCallsOnBrowser: number;
  consoleMessages: string[];
  pageErrors: string[];
  exposedCorsHeaders: string[];
  sessionTokenFixture: string;
  secretKeyFixture: string;
  accessKeyFixture: string;
}

async function maybeSaveScreenshot(page: Page, fileName: string): Promise<void> {
  if (!SCREENSHOT_DIR) return;
  fs.mkdirSync(SCREENSHOT_DIR, { recursive: true });
  await page.screenshot({ path: path.join(SCREENSHOT_DIR, fileName), fullPage: true });
}

function escapeXml(value: string): string {
  return value.replace(/[<>&'"]/g, (ch) => {
    const map: Record<string, string> = { "<": "&lt;", ">": "&gt;", "&": "&amp;", "'": "&apos;", '"': "&quot;" };
    return map[ch] ?? ch;
  });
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

function listObjectsV2Xml(bucket: string, objects: Record<string, { size: number; etag: string }>): string {
  const entries = Object.entries(objects);
  const prefixes = entries.filter(([key]) => key.endsWith("/"));
  const files = entries.filter(([key]) => !key.endsWith("/"));
  const commonPrefixes = prefixes
    .map(([key]) => `<CommonPrefixes><Prefix>${escapeXml(key)}</Prefix></CommonPrefixes>`)
    .join("");
  const contents = files
    .map(
      ([key, meta]) =>
        `<Contents><Key>${escapeXml(key)}</Key><LastModified>2026-12-13T00:00:00Z</LastModified><Size>${meta.size}</Size><ETag>${escapeXml(meta.etag)}</ETag><StorageClass>EXPRESS_ONEZONE</StorageClass></Contents>`,
    )
    .join("");
  return `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>${escapeXml(bucket)}</Name><KeyCount>${entries.length}</KeyCount><MaxKeys>1000</MaxKeys><Delimiter>/</Delimiter><IsTruncated>false</IsTruncated>${contents}${commonPrefixes}</ListBucketResult>`;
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
      if (secret && text.includes(secret)) {
        leaks.push(`raw secret leaked: ${secret.slice(0, 8)}...`);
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

function attachExpressAuditListeners(page: Page): ExpressAuditState {
  const state: ExpressAuditState = {
    createBucketCalls: 0,
    renameCalls: 0,
    appendCalls: 0,
    accessPointCreateCalls: 0,
    tagCalls: 0,
    listDirectoryBucketCallsOnBrowser: 0,
    consoleMessages: [],
    pageErrors: [],
    exposedCorsHeaders: [],
    accessKeyFixture: "ASIAX0123456789ABCDEF0123",
    sessionTokenFixture: "v1.e2eSecretSessionTokenPayloadValue9999ABCDEF",
    secretKeyFixture: "EXPSK-e2eSecretAccessKeyValue9999",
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
  });
  page.on("response", (res: Response) => {
    const expose = res.headers()["access-control-expose-headers"];
    if (expose) {
      state.exposedCorsHeaders.push(expose.toLowerCase());
    }
  });
  return state;
}

async function setupExpressTestHarness(
  page: Page,
  options: ExpressMockOptions = {},
): Promise<ExpressAuditState> {
  const state = attachExpressAuditListeners(page);
  if (LIVE_MODE) {
    if (CROSS_ORIGIN_S3) {
      await page.evaluate((origin) => {
        window.localStorage.setItem("rustfs-server-host", origin);
      }, CROSS_ORIGIN_S3);
    }
    return state;
  }

  const expressEnabled = options.expressEnabled ?? true;
  const dirBuckets = [...(options.directoryBuckets ?? [])];
  const genBuckets = [...(options.generalBuckets ?? [])];
  if (options.legacyDashXS3GeneralBucket && !genBuckets.includes(options.legacyDashXS3GeneralBucket)) {
    genBuckets.push(options.legacyDashXS3GeneralBucket);
  }
  const objects: Record<string, { size: number; etag: string }> = { ...(options.objects ?? {}) };
  const accessPoints = [...(options.accessPoints ?? [])];
  const tags: Record<string, Array<{ key: string; value: string }>> = { ...(options.tags ?? {}) };

  await page.route("**/rustfs/admin/v4/runtime/capabilities**", async (route: Route) => {
    await route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(buildRuntimeCapabilitiesPayload(expressEnabled)),
    });
  });

  await page.route("**/rustfs/admin/v3/info**", async (route: Route) => {
    await route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({
        mode: "distributed",
        region: REGION,
        servers: [{ state: "online", endpoint: "127.0.0.1:9000", drives: [{ state: "ok" }] }],
      }),
    });
  });

  await page.route("**/*", async (route: Route) => {
    const req: Request = route.request();
    const url = new URL(req.url());
    const method = req.method();
    const headers = req.headers();
    const pathParts = url.pathname.split("/").filter(Boolean).map((p) => decodeURIComponent(p));

    if (url.searchParams.get("x-id") === "ListDirectoryBuckets" || headers["host"]?.startsWith("s3express-control.")) {
      if (method === "GET" && url.pathname === "/") {
        await route.fulfill({ status: 200, contentType: "application/xml", body: listDirectoryBucketsXml(dirBuckets) });
        return;
      }
      if (method === "PUT" && !url.search) {
        state.createBucketCalls += 1;
        const name = pathParts[0] ?? "";
        if (name && !dirBuckets.includes(name)) dirBuckets.push(name);
        await route.fulfill({
          status: 200,
          headers: {
            Location: `/${name}`,
            "x-amz-bucket-arn": `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${name}`,
          },
          body: "",
        });
        return;
      }
    }

    if (url.searchParams.get("x-id") === "ListBuckets") {
      await route.fulfill({ status: 200, contentType: "application/xml", body: listGeneralBucketsXml(genBuckets) });
      return;
    }

    if (url.searchParams.has("session")) {
      const mode = headers["x-amz-create-session-mode"] || "ReadWrite";
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        headers: { "x-amz-create-session-mode": mode },
        body: `<?xml version="1.0" encoding="UTF-8"?><CreateSessionResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Credentials><AccessKeyId>${state.accessKeyFixture}</AccessKeyId><SecretAccessKey>${state.secretKeyFixture}</SecretAccessKey><SessionToken>${state.sessionTokenFixture}</SessionToken><Expiration>2099-01-01T00:05:00Z</Expiration></Credentials></CreateSessionResult>`,
      });
      return;
    }

    if (method === "HEAD" && pathParts.length === 1) {
      const bkt = pathParts[0];
      if (dirBuckets.includes(bkt)) {
        await route.fulfill({
          status: 200,
          headers: {
            "x-amz-bucket-region": REGION,
            "x-amz-bucket-location-name": AZ_ID,
            "x-amz-bucket-location-type": "AvailabilityZone",
            "x-amz-bucket-arn": `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${bkt}`,
          },
          body: "",
        });
        return;
      }
      if (genBuckets.includes(bkt)) {
        await route.fulfill({
          status: 200,
          headers: { "x-amz-bucket-region": REGION },
          body: "",
        });
        return;
      }
    }

    const targetIsExpress =
      pathParts.length >= 1 &&
      (dirBuckets.includes(pathParts[0]) || accessPoints.some((ap) => ap.name === pathParts[0]));

    if (method === "HEAD" && pathParts.length >= 2 && targetIsExpress) {
      const key = pathParts.slice(1).join("/");
      const meta = objects[key];
      if (meta) {
        await route.fulfill({
          status: 200,
          headers: {
            "content-length": String(meta.size),
            etag: meta.etag,
            "x-amz-storage-class": "EXPRESS_ONEZONE",
          },
          body: "",
        });
        return;
      }
    }

    if (url.searchParams.has("renameObject") && method === "PUT") {
      state.renameCalls += 1;
      if (options.failRenameStatus && options.failRenameStatus >= 400) {
        await route.fulfill({
          status: options.failRenameStatus,
          contentType: "application/xml",
          body: "<Error><Code>PreconditionFailed</Code><Message>Rename precondition failed</Message></Error>",
        });
        return;
      }
      await route.fulfill({ status: 200, body: "" });
      return;
    }

    if (method === "PUT" && headers["x-amz-write-offset-bytes"] !== undefined) {
      state.appendCalls += 1;
      if (options.failAppendStatus && options.failAppendStatus >= 400) {
        await route.fulfill({
          status: options.failAppendStatus,
          contentType: "application/xml",
          body: "<Error><Code>InvalidWriteOffset</Code><Message>Concurrent append offset conflict</Message></Error>",
        });
        return;
      }
      await route.fulfill({
        status: 200,
        headers: { "x-amz-object-size": "4096", ETag: '"appended-etag-1"' },
        body: "",
      });
      return;
    }

    if (
      method === "PUT" &&
      pathParts.length >= 2 &&
      targetIsExpress &&
      (!url.search || url.searchParams.get("x-id") === "PutObject")
    ) {
      const key = pathParts.slice(1).join("/");
      const bodyBuf = req.postDataBuffer();
      objects[key] = { size: bodyBuf ? bodyBuf.length : 0, etag: '"put-etag-1"' };
      await route.fulfill({
        status: 200,
        headers: { ETag: '"put-etag-1"' },
        body: "",
      });
      return;
    }

    if (url.pathname.startsWith("/v20180820/accesspoint")) {
      if (method === "PUT" && !url.pathname.endsWith("/policy") && !url.pathname.endsWith("/scope")) {
        state.accessPointCreateCalls += 1;
        const apAlias = decodeURIComponent(pathParts[pathParts.length - 1] ?? `e2eap--${AZ_ID}--xa-s3`);
        const bodyText = req.postData() || "";
        const bucketMatch = bodyText.match(/<Bucket>([^<]+)<\/Bucket>/);
        const targetBucket = bucketMatch?.[1] || dirBuckets[0] || "";
        if (!accessPoints.some((ap) => ap.name === apAlias)) {
          accessPoints.push({ name: apAlias, bucket: targetBucket, prefixes: [], permissions: ["GetObject", "ListBucket"] });
        }
        await route.fulfill({
          status: 200,
          contentType: "application/xml",
          body: `<CreateAccessPointResult><Alias>${escapeXml(apAlias)}</Alias><AccessPointArn>arn:aws:s3express:${REGION}:${ACCOUNT_ID}:accesspoint/${escapeXml(apAlias)}</AccessPointArn></CreateAccessPointResult>`,
        });
        return;
      }
      if (method === "GET") {
        const filterBucket = url.searchParams.get("directoryBucket");
        const filtered = filterBucket ? accessPoints.filter((ap) => ap.bucket === filterBucket) : accessPoints;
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
        state.tagCalls += 1;
        const bodyText = req.postData() || "";
        const keyMatch = bodyText.match(/<Key>([^<]+)<\/Key>/);
        const valMatch = bodyText.match(/<Value>([^<]*)<\/Value>/);
        if (keyMatch) {
          const list = tags[arn] ?? [];
          list.push({ key: keyMatch[1], value: valMatch?.[1] ?? "" });
          tags[arn] = list;
        }
        await route.fulfill({ status: 204, body: "" });
        return;
      }
      const tagList = (tags[arn] ?? [])
        .map((t) => `<Tag><Key>${escapeXml(t.key)}</Key><Value>${escapeXml(t.value)}</Value></Tag>`)
        .join("");
      await route.fulfill({
        status: 200,
        contentType: "application/xml",
        body: `<ListTagsForResourceResult><Tags>${tagList}</Tags></ListTagsForResourceResult>`,
      });
      return;
    }

    if (url.searchParams.get("list-type") === "2") {
      const bucketOrAlias = pathParts[0] ?? "";
      if (targetIsExpress) {
        await route.fulfill({ status: 200, contentType: "application/xml", body: listObjectsV2Xml(bucketOrAlias, objects) });
        return;
      }
    }

    await route.fallback();
  });

  return state;
}

test.describe("S3 Express One Zone dedicated Console workspace (UI-01..UI-05)", { tag: ["@console", "@s3-express", "@environment:local"] }, () => {
  test("UI-01 verifies Data Management sidebar navigation, /s3-express capability gating, and reload durability", async ({
    consolePage,
  }) => {
    const state = await setupExpressTestHarness(consolePage, { expressEnabled: false });
    const bucketsPage = new BucketsPage(consolePage);
    await bucketsPage.open();

    // Verify dedicated Data Management navigation order: Buckets, S3 Express, S3 Tables, S3 Vectors
    await expect(consolePage.getByRole("link", { name: /^Buckets$/i }).first()).toBeVisible();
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
    expect(state.pageErrors).toEqual([]);
  });

  test("UI-02 verifies 100% AWS separation between General Purpose Buckets and /s3-express, custom account_id ARN, and auto-redirect", async ({
    consolePage,
  }) => {
    const { suffix } = createTestData();
    const dirBase = `e2e-dir-${suffix}`;
    const dirBucket = `${dirBase}--${AZ_ID}--x-s3`;
    const genBucket = `e2e-gen-${suffix}`;
    const legacyGeneralBucket = `legacy-gen-${suffix}--${AZ_ID}--x-s3`;

    const state = await setupExpressTestHarness(consolePage, {
      expressEnabled: true,
      directoryBuckets: LIVE_MODE ? [] : [dirBucket],
      generalBuckets: LIVE_MODE ? [] : [genBucket],
      legacyDashXS3GeneralBucket: LIVE_MODE ? undefined : legacyGeneralBucket,
    });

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
    const expectedArn = `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${dirBucket}`;
    await expect(consolePage.getByText(expectedArn, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
    await maybeSaveScreenshot(consolePage, "02-s3-express-bucket-properties-arn.png");

    // Verify General Purpose Buckets (/browser) strictly excludes Directory Buckets and never calls ListDirectoryBuckets
    const bucketsPage = new BucketsPage(consolePage);
    state.listDirectoryBucketCallsOnBrowser = 0;
    await bucketsPage.open();
    if (LIVE_MODE) {
      await bucketsPage.createBucket(genBucket);
    }
    await expect(consolePage.getByText(genBucket, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
    await expect(consolePage.getByText(dirBucket, { exact: true })).toHaveCount(0);
    expect(state.listDirectoryBucketCallsOnBrowser).toBe(0);

    if (!LIVE_MODE) {
      // Legacy general bucket whose name ends in --x-s3 remains a General Purpose bucket with Versioning
      await expect(consolePage.getByText(legacyGeneralBucket, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
      const settingsPage = new BucketSettingsPage(consolePage);
      await settingsPage.open(legacyGeneralBucket);
      await expect(settingsPage.versioningSwitch).toBeVisible();
    }

    // Visiting /browser?bucket=<dirBucket> or /buckets?bucket=<dirBucket> automatically redirects to /s3-express
    await consolePage.goto(consolePath(`browser/?bucket=${encodeURIComponent(dirBucket)}`), {
      waitUntil: "domcontentloaded",
    });
    await expect(consolePage).toHaveURL(new RegExp(`/s3-express/?\\?bucket=${dirBucket}`));

    await consolePage.goto(consolePath(`buckets/?bucket=${encodeURIComponent(dirBucket)}`), {
      waitUntil: "domcontentloaded",
    });
    await expect(consolePage).toHaveURL(new RegExp(`/s3-express/?\\?bucket=${dirBucket}`));
    expect(state.pageErrors).toEqual([]);
  });

  test("UI-03 exercises Zonal Session switcher, Create Folder, Put with Checksum, AppendObject, and RenameObject in /s3-express", async ({
    consolePage,
  }) => {
    const { suffix } = createTestData();
    const dirBase = `e2e-ops-${suffix}`;
    let dirBucket = `${dirBase}--${AZ_ID}--x-s3`;
    const primaryObject = `epoch-${suffix}.txt`;
    const conflictObject = `conflict-${suffix}.txt`;
    const renamedObject = `epoch-${suffix}-final.txt`;

    const state = await setupExpressTestHarness(consolePage, {
      expressEnabled: true,
      directoryBuckets: LIVE_MODE ? [] : [dirBucket],
      objects: LIVE_MODE
        ? {}
        : {
            [primaryObject]: { size: 7, etag: '"etag-stream-1"' },
          },
      failRenameStatus: 412,
      failAppendStatus: 400,
    });

    const expressPage = new S3ExpressPage(consolePage);
    await expressPage.open();
    if (LIVE_MODE) {
      dirBucket = await expressPage.createDirectoryBucket(dirBase, AZ_ID);
    }

    // Verify Zonal Session switcher (ReadWrite <-> ReadOnly)
    const roBtn = consolePage.getByRole("button", { name: /^ReadOnly$/i });
    const rwBtn = consolePage.getByRole("button", { name: /^ReadWrite$/i });
    await expect(rwBtn).toBeVisible();
    await roBtn.click();
    await expect(consolePage.getByText(/ReadOnly\s*·/i)).toBeVisible({ timeout: 15_000 });
    await rwBtn.click();
    await expect(consolePage.getByText(/ReadWrite\s*·/i)).toBeVisible({ timeout: 15_000 });

    // Create Folder (`checkpoints/`)
    await consolePage.getByRole("button", { name: /^Create Folder$/i }).click();
    const folderDialog = consolePage.getByRole("dialog").last();
    await expect(folderDialog).toBeVisible();
    await folderDialog.locator("#express-folder-name").fill("checkpoints");
    await folderDialog.getByRole("button", { name: /^Create$/i }).click();
    await expect(folderDialog).toBeHidden({ timeout: 15_000 });
    await expect(consolePage.getByText("checkpoints", { exact: false }).first()).toBeVisible({ timeout: 15_000 });

    // Put with Checksum (`CRC32C`)
    if (LIVE_MODE) {
      for (const [objKey, body] of [
        [primaryObject, "step-1\n"],
        [conflictObject, "existing-conflict\n"],
      ] as const) {
        await consolePage.getByRole("button", { name: /^Put with Checksum$/i }).click();
        const putDialog = consolePage.getByRole("dialog").last();
        await expect(putDialog).toBeVisible();
        await putDialog.locator("#express-put-key").fill(objKey);
        await putDialog.locator("#express-put-text").fill(body);
        await putDialog.getByRole("button", { name: /^Upload$/i }).click();
        await expect(putDialog).toBeHidden({ timeout: 20_000 });
        await expect(consolePage.getByText(objKey, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
      }
    }

    await maybeSaveScreenshot(consolePage, "03-s3-express-zonal-objects.png");

    // Exercise Rename failure input preservation
    const rowActionBtn = consolePage.getByRole("button", { name: new RegExp(`^Actions:\\s*${primaryObject}`, "i") });
    await expect(rowActionBtn).toBeVisible({ timeout: 20_000 });
    await rowActionBtn.click();
    await consolePage.getByRole("menuitem", { name: /^Rename$/i }).click();

    const renameDialog = consolePage.getByRole("dialog").last();
    await expect(renameDialog).toBeVisible();
    const targetInput = renameDialog.locator("input[name='object-rename-name']");
    const failTarget = LIVE_MODE ? conflictObject : "renamed.txt";
    await targetInput.fill(failTarget);
    await renameDialog.getByRole("button", { name: /^Rename$/i }).click();

    if (!LIVE_MODE) {
      await expect.poll(() => state.renameCalls).toBe(1);
    }
    await expect(renameDialog).toBeVisible();
    await expect(renameDialog.getByRole("alert")).toBeVisible();
    await expect(targetInput).toHaveValue(failTarget);
    await renameDialog.getByRole("button", { name: /^Cancel$/i }).click();
    await expect(renameDialog).toBeHidden();

    // Exercise Append Data failure input preservation (bad offset) + live successful append & atomic rename
    await rowActionBtn.click();
    await consolePage.getByRole("menuitem", { name: /^Append Data$/i }).click();
    const appendDialog = consolePage.getByRole("dialog").last();
    await expect(appendDialog).toBeVisible();
    const offsetInput = appendDialog.locator("#append-write-offset");
    const payloadInput = appendDialog.locator("#append-text-payload");
    await offsetInput.fill(LIVE_MODE ? "999999" : "7");
    await payloadInput.fill("step-2\n");
    await appendDialog.getByRole("button", { name: /^Append Data$/i }).click();

    if (!LIVE_MODE) {
      await expect.poll(() => state.appendCalls).toBe(1);
    }
    await expect(appendDialog).toBeVisible();
    await expect(appendDialog.getByRole("alert")).toBeVisible();
    await expect(payloadInput).toHaveValue("step-2\n");

    if (LIVE_MODE) {
      // Valid AppendObject at exact byte offset 7 -> 14 bytes
      await offsetInput.fill("7");
      await appendDialog.getByRole("button", { name: /^Append Data$/i }).click();
      await expect(appendDialog).toBeHidden({ timeout: 20_000 });

      // Valid atomic RenameObject -> epoch-<suffix>-final.txt
      await rowActionBtn.click();
      await consolePage.getByRole("menuitem", { name: /^Rename$/i }).click();
      const validRenameDialog = consolePage.getByRole("dialog").last();
      await validRenameDialog.locator("input[name='object-rename-name']").fill(renamedObject);
      await validRenameDialog.getByRole("button", { name: /^Rename$/i }).click();
      await expect(validRenameDialog).toBeHidden({ timeout: 20_000 });
      await expect(consolePage.getByText(renamedObject, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
    }

    expect(state.pageErrors).toEqual([]);
  });

  test("UI-04 verifies Directory & Global Access Points, all 8 bucket tabs, RTL layout, CORS expose headers, and zero token leaks", async ({
    consolePage,
  }) => {
    const { suffix } = createTestData();
    const dirBase = `e2e-ap-${suffix}`;
    let dirBucket = `${dirBase}--${AZ_ID}--x-s3`;
    const apBase = `ap-${suffix}`;
    const apAlias = `${apBase}--${AZ_ID}--xa-s3`;
    const bktArn = `arn:aws:s3express:${REGION}:${ACCOUNT_ID}:bucket/${dirBucket}`;

    const state = await setupExpressTestHarness(consolePage, {
      expressEnabled: true,
      directoryBuckets: LIVE_MODE ? [] : [dirBucket],
      objects: { "dataset.bin": { size: 64, etag: '"etag-ap-1"' } },
      tags: { [bktArn]: [{ key: "suite", value: "s3-express" }] },
    });

    const expressPage = new S3ExpressPage(consolePage);
    await expressPage.open();
    if (LIVE_MODE) {
      dirBucket = await expressPage.createDirectoryBucket(dirBase, AZ_ID);
    }

    // Create Directory Access Point under Access Points tab
    await expressPage.sectionTab("Access Points").click();
    await consolePage.getByRole("button", { name: /^Create Access Point$/i }).click();
    const apDialog = consolePage.getByRole("dialog").last();
    await expect(apDialog).toBeVisible();
    await apDialog.locator("#ap-base-name").fill(apBase);
    await expect(apDialog.getByText(apAlias, { exact: false })).toBeVisible();
    await apDialog.getByRole("button", { name: /^Create$/i }).click();
    await expect(apDialog).toBeHidden({ timeout: 20_000 });
    await expect(consolePage.getByText(apAlias, { exact: false }).first()).toBeVisible({ timeout: 20_000 });

    // Add tag on Access Point via Tags dialog
    await consolePage.getByRole("button", { name: /^Tags$/i }).first().click();
    const tagsDialog = consolePage.getByRole("dialog").last();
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

    // Cross-origin CORS response header verification when RUSTFS_S3_ORIGIN is active
    if (LIVE_MODE && CROSS_ORIGIN_S3) {
      expect(state.exposedCorsHeaders.length).toBeGreaterThan(0);
      const joined = state.exposedCorsHeaders.join(",");
      expect(joined).toContain("x-amz-bucket-location-name");
      expect(joined).toContain("x-amz-checksum-crc32c");
      expect(joined).not.toContain("x-amz-s3session-token");
      expect(joined).not.toContain("x-amz-security-token");
    }

    // RTL (ar-MA) layout & LTR technical identifier check via real Language Switcher UI
    await consolePage.getByRole("button", { name: /^Language$/i }).click();
    await consolePage.getByRole("menuitem", { name: "العربية" }).click();
    await expect(consolePage.locator("html")).toHaveAttribute("dir", "rtl");
    await expect(consolePage.locator("bdi[dir='ltr']").filter({ hasText: AZ_ID }).first()).toBeVisible({
      timeout: 20_000,
    });
    await maybeSaveScreenshot(consolePage, "05-s3-express-rtl-arabic.png");

    // Strict token & credential redaction audit across browser console, page errors, and visible DOM
    const domText = await consolePage.locator("body").innerText();
    const leaks = assertNoSensitiveLeaks(
      [...state.consoleMessages, ...state.pageErrors, domText],
      [state.sessionTokenFixture, state.secretKeyFixture, state.accessKeyFixture],
    );
    expect(leaks, `Sensitive Express credentials leaked in console/DOM: ${leaks.join("; ")}`).toEqual([]);
    expect(state.pageErrors).toEqual([]);
  });

  test("UI-05 enforces console:S3Express permission gating for scoped s3express:* vs s3-only non-root IAM principals", async ({
    browser,
    baseURL,
    consolePage,
  }) => {
    const { suffix, iamPassword } = createTestData();
    const expressPolicyName = `s3exp-rw-${suffix}`;
    const expressUser = `expusr-${suffix}`;
    const s3OnlyUser = `s3usr-${suffix}`;

    if (LIVE_MODE) {
      if (CROSS_ORIGIN_S3) {
        await consolePage.evaluate((origin) => {
          window.localStorage.setItem("rustfs-server-host", origin);
        }, CROSS_ORIGIN_S3);
      }

      // 1. Create scoped s3express:* IAM policy via /policies using built-in S3 Express template
      await consolePage.goto(consolePath("policies/"), { waitUntil: "domcontentloaded" });
      await consolePage.getByRole("button", { name: /new policy|add policy|create policy|add|new/i }).first().click();
      const policyDialog = consolePage.getByRole("dialog").filter({ has: consolePage.locator("#policy-name") });
      await expect(policyDialog).toBeVisible();
      await policyDialog.getByRole("button", { name: /S3 Express Directory ReadWrite/i }).click();
      await policyDialog.locator("#policy-name").fill(expressPolicyName);
      await policyDialog.getByRole("button", { name: /^Save$/i }).click();
      await expect(policyDialog).toBeHidden({ timeout: 20_000 });

      // 2. Create two non-root IAM users: one s3express-scoped, one s3-only (readonly)
      const usersPage = new UsersPage(consolePage);
      await usersPage.open();
      for (const [username, policyName] of [
        [expressUser, expressPolicyName],
        [s3OnlyUser, "readonly"],
      ] as const) {
        const userDialog = await usersPage.openCreateDialog();
        await usersPage.fillCredentials(userDialog, username, iamPassword);
        await usersPage.selectPolicyInCreateForm(userDialog, policyName);
        await consolePage.keyboard.press("Escape");
        await userDialog.getByRole("button", { name: /submit|create|save|confirm/i }).last().click();
        await expect(userDialog).toBeHidden({ timeout: 20_000 });
        await expect(consolePage.getByText(username, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
      }

      // 3. Verify scoped s3express:* non-root user sees S3 Express and opens /s3-express
      const expCtx = await browser.newContext({ baseURL });
      try {
        const expPage = await expCtx.newPage();
        await expPage.addInitScript((origin) => {
          window.localStorage.setItem("i18nextLng", "en");
          window.localStorage.setItem("locale", "en");
          if (origin) window.localStorage.setItem("rustfs-server-host", origin);
        }, CROSS_ORIGIN_S3);
        await expPage.goto(consolePath("auth/login/"), { waitUntil: "domcontentloaded" });
        await expPage.locator("#accessKey").fill(expressUser);
        await expPage.locator("#secretKey").fill(iamPassword);
        await expPage.locator('button[type="submit"]').click();
        await expect(expPage).not.toHaveURL(/\/auth\/login/, { timeout: 30_000 });

        await expect(expPage.getByRole("link", { name: /^S3 Express$/i }).first()).toBeVisible({ timeout: 20_000 });
        await expect(expPage.getByRole("link", { name: /^Users$/i })).toHaveCount(0);
        await expPage.goto(consolePath("s3-express/"), { waitUntil: "domcontentloaded" });
        await expect(expPage.getByRole("heading", { name: "S3 Express", exact: true })).toBeVisible({ timeout: 20_000 });
      } finally {
        await expCtx.close();
      }

      // 4. Verify s3-only non-root user has S3 Express hidden and is denied /s3-express (/403)
      const s3Ctx = await browser.newContext({ baseURL });
      try {
        const s3Page = await s3Ctx.newPage();
        await s3Page.addInitScript((origin) => {
          window.localStorage.setItem("i18nextLng", "en");
          window.localStorage.setItem("locale", "en");
          if (origin) window.localStorage.setItem("rustfs-server-host", origin);
        }, CROSS_ORIGIN_S3);
        await s3Page.goto(consolePath("auth/login/"), { waitUntil: "domcontentloaded" });
        await s3Page.locator("#accessKey").fill(s3OnlyUser);
        await s3Page.locator("#secretKey").fill(iamPassword);
        await s3Page.locator('button[type="submit"]').click();
        await expect(s3Page).not.toHaveURL(/\/auth\/login/, { timeout: 30_000 });

        await expect(s3Page.getByRole("link", { name: /^Buckets$/i }).first()).toBeVisible({ timeout: 20_000 });
        await expect(s3Page.getByRole("link", { name: /^S3 Express$/i })).toHaveCount(0);
        await s3Page.goto(consolePath("s3-express/"), { waitUntil: "domcontentloaded" });
        await expect(s3Page).toHaveURL(/\/403/, { timeout: 20_000 });
      } finally {
        await s3Ctx.close();
      }
    } else {
      // Deterministic mock verification for s3-only non-root principal blocking /s3-express
      await setupExpressTestHarness(consolePage, { expressEnabled: true });
      const s3OnlyPolicy = {
        Version: "2012-10-17",
        Statement: [{ Effect: "Allow", Action: ["s3:GetObject", "s3:ListBucket"], Resource: ["arn:aws:s3:::*"] }],
      };
      await consolePage.route("**/is-admin**", (route) =>
        route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ is_admin: false }) }),
      );
      await consolePage.route("**/accountinfo**", (route) =>
        route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({ Policy: s3OnlyPolicy, policy: JSON.stringify(s3OnlyPolicy) }),
        }),
      );
      await consolePage.goto(consolePath("s3-express/"), { waitUntil: "domcontentloaded" });
      await expect(consolePage).toHaveURL(/\/403/, { timeout: 20_000 });
    }
  });
});
