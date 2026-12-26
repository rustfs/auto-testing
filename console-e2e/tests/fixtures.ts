import { expect, Page, test as base } from "@playwright/test";
import { adminOrigin, dataOrigin, isStsLogin, requestTarget } from "./endpoints";
import { LoginPage } from "./pages/login-page";

type ConsoleFixtures = {
  consolePage: Page;
};

export const test = base.extend<ConsoleFixtures>({
  consolePage: async ({ page }, use) => {
    let authenticated = false;
    const violations: string[] = [];
    page.on("response", (response) => {
      const url = new URL(response.url());
      if (url.origin === dataOrigin && isStsLogin(response.request()) && response.ok()) {
        authenticated = true;
      }
    });
    // Block a misrouted call before sending credentials. Mock routes in specs
    // only match the designated origin and fall back here for other requests.
    await page.route("**/*", async (route) => {
      const request = route.request();
      const url = new URL(request.url());
      const target = requestTarget(request);
      const expected = target === "admin" ? adminOrigin : target === "data" ? dataOrigin : undefined;
      if (expected && expected !== url.origin) {
        violations.push(`${request.method()} ${target} request reached ${url.origin}, expected ${expected}`);
      } else if (
        url.pathname === "/rustfs/admin/v5/apiCapabilities" &&
        (!authenticated || request.method() !== "GET" || !request.headers().authorization?.startsWith("AWS4-HMAC-SHA256 "))
      ) {
        violations.push("Capability discovery requires a signed GET after STS login");
      } else {
        return route.continue();
      }
      return route.abort("blockedbyclient");
    });
    try {
      await new LoginPage(page).login();
      expect(authenticated, "successful STS exchange at the data origin").toBe(true);
      await use(page);
    } finally {
      expect(violations).toEqual([]);
    }
  },
});

export { expect };
