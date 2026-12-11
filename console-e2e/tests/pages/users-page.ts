import { expect, Locator, Page } from "@playwright/test";
import { consolePath } from "../console-path";

export class UsersPage {
  constructor(private readonly page: Page) {}

  async open(): Promise<void> {
    await this.page.goto(consolePath("users/"), { waitUntil: "domcontentloaded" });
  }

  async openCreateDialog(): Promise<Locator> {
    const addUserButton = this.page.getByRole("button", { name: /add user|create user|new user|add/i }).first();
    await expect(addUserButton).toBeVisible();
    await addUserButton.click();

    const dialog = this.page.getByRole("dialog");
    await expect(dialog).toBeVisible();
    return dialog;
  }

  async fillCredentials(dialog: Locator, username: string, password: string): Promise<void> {
    await dialog.locator("#new-user-access-key").fill(username);
    await dialog.locator("#new-user-password").fill(password);
  }

  async selectPolicy(dialog: Locator): Promise<void> {
    const policySelector = dialog.getByRole("combobox", { name: /policy/i });
    await expect(policySelector).toBeVisible();
    await policySelector.click();
    await this.page.getByRole("option", { name: /read.?only|readonly/i }).first().click();
  }
}
