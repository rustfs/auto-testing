import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test, expect } from "../fixtures";
import { BucketsPage } from "../pages/buckets-page";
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

      await consolePage.locator('input[type="file"]').first().setInputFiles(tmpFile);
      const uploadDialog = consolePage.getByRole("dialog");
      if (await uploadDialog.isVisible()) {
        const startButton = uploadDialog.getByRole("button", { name: /upload|start|confirm|submit/i }).last();
        if (await startButton.isVisible()) {
          await startButton.click();
        }
      }

      await expect(consolePage.getByText(objectFileName, { exact: false }).first()).toBeVisible({
        timeout: 30_000,
      });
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
    await bucketsPage.open();
    await bucketsPage.createBucket(bucketName, true);

    const settingsDialog = await bucketsPage.openBucketSettings(bucketName);
    const versioningToggle = settingsDialog
      .getByRole("checkbox", { name: /versioning/i })
      .or(settingsDialog.getByRole("switch", { name: /versioning/i }))
      .first();
    await expect(versioningToggle).toBeChecked();
  });

  test("P0-BKT-001 preserves bucket policy input when saving fails", async ({ consolePage }) => {
    const { bucketName } = createTestData();
    const bucketsPage = new BucketsPage(consolePage);
    await bucketsPage.open();
    await bucketsPage.createBucket(bucketName);
    await bucketsPage.openBucket(bucketName);

    await consolePage.getByRole("button", { name: /bucket policy|policy/i }).first().click();
    const dialog = consolePage.getByRole("dialog");
    await expect(dialog).toBeVisible();
    const policyInput = dialog.locator("textarea").first();
    await expect(policyInput).toBeVisible();
    const policyText = JSON.stringify(
      {
        Version: "2012-10-17",
        Statement: [
          {
            Effect: "Allow",
            Principal: "*",
            Action: ["s3:GetObject"],
            Resource: [`arn:aws:s3:::${bucketName}/*`],
          },
        ],
      },
      null,
      2,
    );
    await policyInput.fill(policyText);

    let policySaveFailed = false;
    await consolePage.route(/policy/i, async (route) => {
      const method = route.request().method();
      if (method === "POST" || method === "PUT") {
        policySaveFailed = true;
        await route.fulfill({
          status: 500,
          contentType: "application/json",
          body: JSON.stringify({ message: "Injected policy save failure" }),
        });
        return;
      }
      await route.continue();
    });

    await dialog.getByRole("button", { name: /save|apply|update/i }).last().click();
    await expect.poll(() => policySaveFailed).toBe(true);
    await expect(dialog).toBeVisible();
    await expect(policyInput).toHaveValue(policyText);
    await expect(consolePage.getByText(/failed|error|unable/i).last()).toBeVisible();
  });
});
