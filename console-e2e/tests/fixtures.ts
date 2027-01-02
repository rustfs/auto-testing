import { expect, Page, test as base } from "@playwright/test";
import fs from "node:fs";
import path from "node:path";
import { consolePath } from "./console-path";
import { LoginPage } from "./pages/login-page";

type ConsoleFixtures = {
  consolePage: Page;
};

export const test = base.extend<ConsoleFixtures>({
  consolePage: async ({ page }, use) => {
    await new LoginPage(page).login();
    await use(page);
  },
});

const bucketServerTest = test.extend({
  baseURL: async ({ baseURL }, use) => {
    await use(process.env.BUCKET_CONSOLE_URL || baseURL);
  },
});

export const accountInfoTest = bucketServerTest.extend({
  baseURL: async ({ baseURL }, use) => {
    await use(process.env.ACCOUNT_INFO_CONSOLE_URL || baseURL);
  },
});

export const bucketTest = bucketServerTest.extend({
  page: async ({ page, baseURL }, use) => {
    // Serve the current export on the real management origin. Keep session and API requests live.
    const dist = process.env.BUCKET_CONSOLE_DIST;
    if (dist) {
      const root = fs.realpathSync(dist);
      if (!baseURL) throw new Error("A Console base URL is required for the static export");
      const { origin } = new URL(baseURL);
      const prefix = consolePath("");
      await page.route(
        (url) => url.origin === origin && url.pathname.startsWith(prefix) && url.pathname !== consolePath("version"),
        async (route) => {
          if (!["GET", "HEAD"].includes(route.request().method())) return route.fallback();
          const name = new URL(route.request().url()).pathname.slice(prefix.length);
          const asset = path.join(root, name, !name || name.endsWith("/") ? "index.html" : "");
          if (!fs.existsSync(asset)) return route.fulfill({ status: 404 });
          const file = fs.realpathSync(asset);
          if (!file.startsWith(root + path.sep) || !fs.statSync(file).isFile()) return route.fulfill({ status: 404 });
          if (route.request().method() === "HEAD") return route.fulfill({ status: 200 });
          await route.fulfill({ path: file });
        },
      );
    }
    await use(page);
  },
});

export { expect };
