import { test, expect } from "../fixtures";
import { adminOrigin } from "../endpoints";
import { KmsPage } from "../pages/kms-page";
import { createTestData, kmsKeyDir } from "../test-data";

test.describe("Local KMS", { tag: ["@console", "@environment:local"] }, () => {
  test("CONSOLE-KMS-001 configures Local KMS and creates a key", async ({ consolePage }) => {
    const { kmsKeyName } = createTestData();
    const kmsPage = new KmsPage(consolePage);
    await kmsPage.open();
    await kmsPage.configureLocalBackend(kmsKeyDir);
    await kmsPage.startIfStopped();
    const [created] = await Promise.all([
      consolePage.waitForResponse((response) =>
        response.request().method() === "POST" && response.url() === adminOrigin + "/rustfs/admin/v3/kms/keys",
      ),
      kmsPage.createKey(kmsKeyName),
    ]);
    expect(created.ok()).toBe(true);
  });
});
