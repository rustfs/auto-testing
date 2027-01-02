import { consolePath } from "../console-path";
import { bucketTest, expect } from "../fixtures";
import { BucketsPage } from "../pages/buckets-page";
import { createTestData } from "../test-data";

// Run against a matching Console and server. Historical versions used the STS listener.
const test = bucketTest.extend({
  page: async ({ page, baseURL }, use) => {
    if (!baseURL) throw new Error("A management URL is required");
    const { origin } = new URL(baseURL);
    const prefix = consolePath("");
    if (prefix === "/") throw new Error("The Console must use a dedicated path");
    const unexpected: string[] = [];
    const sessions: number[] = [];
    function permitted(url: URL, method: string) {
      if (url.origin !== origin) return false;
      if (url.pathname.startsWith(prefix)) return ["GET", "HEAD"].includes(method);
      return url.pathname.startsWith("/rustfs/admin/") && !/^\/rustfs\/admin\/v[1-4]\//.test(url.pathname);
    }
    // Observe redirects and page-specific mocks as well as requests intercepted below.
    page.context().on("request", (request) => {
      const url = new URL(request.url());
      if (!permitted(url, request.method())) {
        unexpected.push(request.method() + " " + (url.origin === origin ? "unexpected path" : "other origin"));
      }
    });
    await page.context().route("**/*", (route) => {
      const request = route.request();
      return permitted(new URL(request.url()), request.method()) ? route.fallback() : route.abort("blockedbyclient");
    });
    page.on("response", (response) => {
      if (new URL(response.url()).pathname === "/rustfs/admin/consoleSessions" && response.request().method() === "POST") {
        sessions.push(response.status());
      }
    });
    await use(page);
    expect(unexpected).toEqual([]);
    expect(sessions).toEqual([200]);
  },
});

if (process.env.RUSTFS_CONSOLE_3633 === "1") {
  test.use({ serviceWorkers: "block", trace: "off", video: "off", screenshot: "off" });

  test.describe("Management listener only", { tag: ["@console", "@environment:local"] }, () => {
    test("CONSOLE-BKT-004 signs in and reports a failed V5 listing without fallback", async ({ consolePage: page }) => {
      const listings: number[] = [];
      const listPath = "/rustfs/admin/v5/bucketSummaries";
      page.on("response", (response) => {
        if (new URL(response.url()).pathname === listPath && response.request().method() === "GET") {
          listings.push(response.status());
        }
      });
      await new BucketsPage(page).open();
      await expect.poll(() => listings).toContain(200);
      await page.route((url) => url.pathname === listPath, (route) => {
        if (route.request().method() !== "GET") return route.fallback();
        return route.fulfill({ status: 503, json: { error: { code: 503, status: "UNAVAILABLE" } } });
      });
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(page.getByText("Failed to load bucket list", { exact: true }).first()).toBeVisible();
      expect(listings).toContain(503);
    });

    test("CONSOLE-KV-001 creates, opens and removes a cache bucket", async ({ consolePage: page }) => {
      const { bucketName } = createTestData();
      const actions: string[] = [];
      const overviews: number[] = [];
      page.on("response", (response) => {
        const { pathname } = new URL(response.url());
        if (pathname === `/rustfs/admin/consoleKv/${bucketName}` && response.ok()) {
          actions.push(response.request().postDataJSON().action);
        }
        if (pathname === `/rustfs/admin/v5/buckets/${bucketName}/kvOverview`) overviews.push(response.status());
      });
      await page.goto(consolePath("kv-cache/"), { waitUntil: "domcontentloaded" });
      const create = { name: "Create cache bucket", exact: true };
      await page.getByRole("button", create).click();
      const dialog = page.locator('[role="dialog"]:visible, [role="alertdialog"]:visible').last();
      await dialog.locator("input").fill(bucketName);
      await dialog.getByRole("button", create).click();
      const heading = page.getByRole("heading", { name: bucketName, exact: true });
      await expect(heading).toBeVisible();
      await expect.poll(() => overviews.length).toBeGreaterThan(0);
      expect(overviews[0]).toBe(200);
      expect(actions).toContain("create");
      await page.getByRole("tab", { name: "Cache entries", exact: true }).click();
      await expect.poll(() => actions).toContain("list");
      await page.getByRole("tab", { name: "Bucket settings", exact: true }).click();
      await page.getByRole("button", { name: "Delete empty bucket", exact: true }).first().click();
      await dialog.locator("input").last().fill(bucketName);
      await dialog.locator('[form="kv-settings"][type="submit"]').click();
      await expect.poll(() => actions).toContain("remove");
      await expect(heading).toHaveCount(0);
    });
  });
}
