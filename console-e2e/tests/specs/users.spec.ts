import { test, expect } from "../fixtures";
import { adminOrigin, mockAdmin } from "../endpoints";
import { UsersPage } from "../pages/users-page";
import { createTestData } from "../test-data";

test.describe("IAM user management", { tag: ["@console", "@environment:local"] }, () => {
  test("CONSOLE-IAM-001 creates an IAM user", async ({ consolePage }) => {
    const { iamUsername, iamPassword } = createTestData();
    const usersPage = new UsersPage(consolePage);
    await usersPage.open();
    const dialog = await usersPage.openCreateDialog();
    await usersPage.fillCredentials(dialog, iamUsername, iamPassword);
    const [created] = await Promise.all([
      consolePage.waitForResponse((response) => {
        const url = new URL(response.url());
        return response.request().method() === "PUT" && url.origin === adminOrigin &&
          url.pathname === "/rustfs/admin/v3/add-user" && url.searchParams.get("accessKey") === iamUsername;
      }),
      dialog.getByRole("button", { name: /submit|create|save|confirm/i }).last().click(),
    ]);
    expect(created.ok()).toBe(true);

    await expect(consolePage.getByText(iamUsername, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
  });

  test("P0-IAM-001 keeps the dialog open and retries only the failed policy binding", async ({ consolePage }) => {
    const { iamUsername, iamPassword } = createTestData();
    const usersPage = new UsersPage(consolePage);
    let createUserCount = 0;
    let policyBindingCount = 0;
    let createdUser = false;
    const readonlyPolicy = {
      Version: "2012-10-17",
      Statement: [{ Effect: "Allow", Action: ["s3:GetObject"], Resource: ["arn:aws:s3:::*"] }],
    };

    await mockAdmin(consolePage, "GET", "/list-canned-policies", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ readonly: readonlyPolicy }),
      }),
    );
    await mockAdmin(consolePage, "GET", "/info-canned-policy", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ policy: JSON.stringify(readonlyPolicy) }),
      }),
    );
    await mockAdmin(consolePage, "PUT", "/add-user", (route, url) => {
      expect(url.searchParams.get("accessKey")).toBe(iamUsername);
      createUserCount += 1;
      createdUser = true;
      return route.fulfill({ status: 200, contentType: "application/json", body: "{}" });
    });
    await mockAdmin(consolePage, "PUT", "/set-user-or-group-policy", (route, url) => {
      expect(url.searchParams.get("userOrGroup")).toBe(iamUsername);
      expect(url.searchParams.get("policyName")).toBe("readonly");
      policyBindingCount += 1;
      if (policyBindingCount === 2) return route.fulfill({ json: {} });
      return route.fulfill({
        status: 500,
        contentType: "application/json",
        body: JSON.stringify({ message: "policy backend rejected the binding" }),
      });
    });

    await usersPage.open();
    const dialog = await usersPage.openCreateDialog();
    await usersPage.fillCredentials(dialog, iamUsername, iamPassword);
    await usersPage.selectPolicyInCreateForm(dialog, "readonly");
    await consolePage.keyboard.press("Escape");

    await dialog.getByRole("button", { name: /submit|create|save|confirm/i }).last().click();
    await expect.poll(() => createUserCount).toBe(1);
    await expect.poll(() => policyBindingCount).toBe(1);
    expect(createdUser).toBe(true);
    const pending = consolePage.getByRole("dialog", { name: "Create User" });
    const alert = pending.getByRole("alert");
    await expect(alert).toContainText("User created. Retry only the failed assignments.");
    await expect(alert).toContainText(iamUsername);
    await expect(alert).toContainText("readonly");
    await expect(pending.locator("#new-user-password")).toHaveCount(0);
    await pending.getByRole("button", { name: "Retry" }).click();
    await expect(pending).not.toBeVisible();
    expect(policyBindingCount).toBe(2);
    expect(createUserCount).toBe(1);
  });
});
