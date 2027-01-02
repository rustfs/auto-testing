import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { bucketTest as test, expect } from "../fixtures";
import { BucketsPage } from "../pages/buckets-page";
import { BucketSettingsPage } from "../pages/bucket-settings-page";
import { createTestData } from "../test-data";

test.describe("Bucket management", { tag: ["@console", "@environment:local"] }, () => {
  test("CONSOLE-BKT-001 creates a bucket and uploads an object", async ({ consolePage }) => {
    const { bucketName, objectFileName, suffix } = createTestData();
    const bucketsPage = new BucketsPage(consolePage);
    await bucketsPage.open();
    await bucketsPage.createBucket(bucketName);
    await bucketsPage.openBucket(bucketName);

    const tmpFile = path.join(os.tmpdir(), objectFileName);
    fs.writeFileSync(tmpFile, `rustfs console e2e payload ${suffix}\n`, "utf8");

    try {
      const uploadButton = consolePage.getByRole("button", { name: /upload/i }).first();
      await expect(uploadButton).toBeVisible();
      await uploadButton.click();

      const uploadDialog = consolePage.getByRole("dialog", { name: "Upload File" });
      await uploadDialog.locator('input[name="upload-files"]').setInputFiles(tmpFile);
      await uploadDialog.getByRole("button", { name: "Start Upload" }).click();

      // A queued file can appear before the server accepts it.
      const tasks = consolePage.getByRole("dialog", { name: "Task Management" });
      await expect(tasks).toContainText(objectFileName);
      await expect(tasks).toContainText(/Upload\s*·\s*Success/, { timeout: 30_000 });
      await bucketsPage.openBucket(bucketName);
      await expect(consolePage.getByRole("row").filter({ hasText: objectFileName })).toBeVisible();
    } finally {
      fs.rmSync(tmpFile, { force: true });
    }
  });

  test("CONSOLE-BKT-002 rejects a bucket name shorter than three characters", async ({ consolePage }) => {
    const bucketsPage = new BucketsPage(consolePage);
    await bucketsPage.open();
    const dialog = await bucketsPage.openCreateDialog();
    const bucketInput = dialog.locator("#bucket-name");
    await bucketInput.fill("ab");

    const createButton = dialog.getByRole("button", { name: /create|confirm|submit|save/i }).last();
    await expect(createButton).toBeDisabled();
    await expect(dialog.getByText(/at least 3|minimum.*3|3 characters/i)).toBeVisible();
    await expect(dialog).toBeVisible();
  });

  test("CONSOLE-BKT-003 creates a bucket with versioning enabled and verifies the setting", async ({
    consolePage,
  }) => {
    const { bucketName } = createTestData();
    const bucketsPage = new BucketsPage(consolePage);
    const bucketSettingsPage = new BucketSettingsPage(consolePage);
    await bucketsPage.open();
    await bucketsPage.createBucket(bucketName, true);

    await bucketSettingsPage.openFromBucketList(bucketName);
    await expect(bucketSettingsPage.versioningSwitch).toHaveAttribute("aria-checked", "true");
  });

  test("P0-BKT-001 preserves bucket policy input when saving fails", async ({ consolePage }) => {
    const { bucketName } = createTestData();
    const bucketsPage = new BucketsPage(consolePage);
    const bucketSettingsPage = new BucketSettingsPage(consolePage);
    const policyText = JSON.stringify(
      {
        Version: "2012-10-17",
        Statement: [
          {
            Effect: "Allow",
            Principal: { AWS: ["*"] },
            Action: ["s3:GetObject"],
            Resource: [`arn:aws:s3:::${bucketName}/*`],
          },
        ],
      },
      null,
      2,
    );
    await bucketsPage.open();
    await bucketsPage.createBucket(bucketName);
    await bucketSettingsPage.openFromBucketList(bucketName);
    const dialog = await bucketSettingsPage.openCustomPolicyEditor();
    const policyInput = dialog.locator("textarea");
    await policyInput.fill(policyText);

    // Intercept only this bucket's policy after the editor has loaded.
    let saves = 0;
    await consolePage.route(
      (url) =>
        url.pathname === `/rustfs/admin/v5/buckets/${bucketName}/settings` && url.searchParams.get("updateMask") === "policy",
      async (route) => {
        const request = route.request();
        if (request.method() !== "PATCH") return route.fallback();
        expect(request.postDataJSON()).toMatchObject({
          name: `buckets/${bucketName}/settings`,
          etag: expect.stringMatching(/\S/),
          policy: JSON.parse(policyText),
        });
        expect(request.postData()).toContain(policyText);
        saves++;
        await route.fulfill({
          status: 500,
          json: { error: { code: 500, status: "INTERNAL", message: "forced policy save failure" } },
        });
      },
    );
    const save = dialog.getByRole("button", { name: /save policy/i });
    await save.click();

    await expect(dialog.getByRole("alert")).toHaveText("Unable to load this setting. Refresh before making changes.");
    expect(saves).toBe(1);
    await expect(save).toBeDisabled();
    await expect(dialog).toBeVisible();
    await expect(policyInput).toHaveValue(policyText);
  });
});
