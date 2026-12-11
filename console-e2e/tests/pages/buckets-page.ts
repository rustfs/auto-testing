import { expect, Locator, Page } from "@playwright/test";
import { consolePath } from "../console-path";

export class BucketsPage {
  constructor(private readonly page: Page) {}

  async open(): Promise<void> {
    await this.page.goto(consolePath("browser/"), { waitUntil: "domcontentloaded" });
  }

  async openCreateDialog(): Promise<Locator> {
    const createButton = this.page.getByRole("button", { name: /create bucket|new bucket/i }).first();
    await expect(createButton).toBeVisible();
    await createButton.click();

    const dialog = this.page.getByRole("dialog");
    await expect(dialog).toBeVisible();
    return dialog;
  }

  async createBucket(name: string, versioning = false): Promise<void> {
    const dialog = await this.openCreateDialog();
    await dialog.locator("#bucket-name").fill(name);

    if (versioning) {
      const versioningToggle = dialog
        .getByRole("checkbox", { name: /versioning/i })
        .or(dialog.getByRole("switch", { name: /versioning/i }))
        .first();
      await expect(versioningToggle).toBeVisible();
      await versioningToggle.click();
      await expect(versioningToggle).toBeChecked();
    }

    await dialog.getByRole("button", { name: /create|confirm|submit|save/i }).last().click();
    await expect(dialog).toBeHidden();
    await this.expectBucketVisible(name);
  }

  async expectBucketVisible(name: string): Promise<void> {
    await expect(this.page.getByText(name, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
  }

  async openBucket(name: string): Promise<void> {
    await this.page.goto(consolePath(`browser/?bucket=${encodeURIComponent(name)}`), {
      waitUntil: "domcontentloaded",
    });
  }

  async openBucketSettings(name: string): Promise<Locator> {
    const row = this.page.getByRole("row").filter({ hasText: name });
    const settingsButton = row.getByRole("button", { name: /settings|edit|more|actions/i }).first();
    await expect(settingsButton).toBeVisible();
    await settingsButton.click();

    const settingsItem = this.page.getByRole("menuitem", { name: /settings|bucket settings/i }).first();
    if (await settingsItem.isVisible().catch(() => false)) {
      await settingsItem.click();
    }

    const dialog = this.page.getByRole("dialog");
    await expect(dialog).toBeVisible();
    return dialog;
  }
}
