import { expect, Locator, Page } from "@playwright/test";
import { consolePath } from "../console-path";

export class S3ExpressPage {
  constructor(private readonly page: Page) {}

  async open(): Promise<void> {
    await this.page.goto(consolePath("s3-express/"), { waitUntil: "domcontentloaded" });
    await expect(this.page.getByRole("heading", { name: "S3 Express", exact: true })).toBeVisible({ timeout: 25_000 });
  }

  get directoryBucketsViewTab(): Locator {
    return this.page.getByRole("tab", { name: /Directory Buckets/i }).first();
  }

  get globalAccessPointsViewTab(): Locator {
    return this.page.getByRole("tab", { name: /Access Points for Directory Buckets/i }).first();
  }

  get createDirectoryBucketButton(): Locator {
    return this.page.getByRole("button", { name: /^Create Directory Bucket$/i }).first();
  }

  bucketPaneButton(name: string): Locator {
    return this.page.locator("button[aria-pressed]").filter({ hasText: name }).first();
  }

  sectionTab(label: string): Locator {
    return this.page.getByRole("tab", { name: new RegExp(`^${label}$`, "i") }).first();
  }

  async openCreateDialog(): Promise<Locator> {
    await expect(this.createDirectoryBucketButton).toBeVisible();
    await this.createDirectoryBucketButton.click();
    const dialog = this.page.getByRole("dialog").filter({ has: this.page.locator("#bucket-name") });
    await expect(dialog).toBeVisible();
    return dialog;
  }

  async createDirectoryBucket(baseName: string, azId: string): Promise<string> {
    const fullName = `${baseName}--${azId}--x-s3`;
    const dialog = await this.openCreateDialog();
    const nameInput = dialog.locator("#bucket-name");
    await expect(nameInput).toBeVisible();
    await nameInput.fill(baseName);
    await expect(dialog.getByText(fullName, { exact: false })).toBeVisible();

    const submitBtn = dialog.getByRole("button", { name: /create|confirm|submit|save/i }).last();
    await expect(submitBtn).toBeEnabled();
    await submitBtn.click();
    await expect(dialog).toBeHidden({ timeout: 20_000 });
    await expect(this.page.getByText(fullName, { exact: false }).first()).toBeVisible({ timeout: 20_000 });
    return fullName;
  }
}
