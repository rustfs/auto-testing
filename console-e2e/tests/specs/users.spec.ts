import { test, expect } from "../fixtures";
import { UsersPage } from "../pages/users-page";
import { createTestData } from "../test-data";

test.describe("IAM user management", { tag: ["@console", "@environment:local"] }, () => {
  test("CONSOLE-IAM-001 creates an IAM user", async ({ consolePage }) => {
    const { iamUsername, iamPassword } = createTestData();
    const usersPage = new UsersPage(consolePage);
    await usersPage.open();
    const dialog = await usersPage.openCreateDialog();
    await usersPage.fillCredentials(dialog, iamUsername, iamPassword);
    await dialog.getByRole("button", { name: /submit|create|save|confirm/i }).last().click();

    await expect(consolePage.getByText(iamUsername, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
  });

  test("P0-IAM-001 keeps the user form open and reports policy-binding failure", async ({ consolePage }) => {
    const { iamUsername, iamPassword } = createTestData();
    const usersPage = new UsersPage(consolePage);
    await usersPage.open();
    const dialog = await usersPage.openCreateDialog();
    await usersPage.fillCredentials(dialog, iamUsername, iamPassword);
    await usersPage.selectPolicy(dialog);

    let policyBindingFailed = false;
    await consolePage.route(/policy/i, async (route) => {
      const method = route.request().method();
      if (method === "POST" || method === "PUT") {
        policyBindingFailed = true;
        await route.fulfill({
          status: 500,
          contentType: "application/json",
          body: JSON.stringify({ message: "Injected policy binding failure" }),
        });
        return;
      }
      await route.continue();
    });

    await dialog.getByRole("button", { name: /submit|create|save|confirm/i }).last().click();
    await expect.poll(() => policyBindingFailed).toBe(true);
    await expect(dialog).toBeVisible();
    await expect(dialog.locator("#new-user-access-key")).toHaveValue(iamUsername);
    await expect(dialog.locator("#new-user-password")).toHaveValue(iamPassword);
    await expect(consolePage.getByText(iamUsername, { exact: true }).last()).toBeVisible({ timeout: 20_000 });
    await expect(consolePage.getByText(/failed|error|unable/i).last()).toBeVisible();
  });
});
