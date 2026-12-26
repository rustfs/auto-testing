import { test, expect } from "../fixtures";
import { adminOrigin, consoleUrl, mockAdmin } from "../endpoints";
import { consolePath } from "../console-path";

test.describe("OIDC provider configuration", { tag: ["@console", "@environment:local"] }, () => {
  test("CONSOLE-OIDC-001 configures Keycloak through the Console UI", async ({ consolePage }) => {
    const issuer = "https://keycloak.example.test/realms/rustfs";
    const redirectUri = `${adminOrigin}/rustfs/admin/v3/oidc/callback/default`;
    const configUrl = issuer;
    const clientId = "rustfs-console";
    const clientSecret = "test-client-secret";
    const scopes = ["openid", "profile", "email"];
    const savedProvider = {
      provider_id: "default",
      source: "persisted",
      editable: true,
      enabled: true,
      display_name: "Keycloak",
      config_url: configUrl,
      client_id: clientId,
      client_secret_configured: true,
      scopes,
      other_audiences: [],
      allowed_groups: [],
      hide_from_ui: false,
      redirect_uri: redirectUri,
      redirect_uri_dynamic: false,
      claim_name: "groups",
      claim_prefix: "",
      role_policy: "",
      groups_claim: "groups",
      roles_claim: "",
      email_claim: "email",
      username_claim: "preferred_username",
    };

    let savedPayload: unknown;
    let validationPayload: unknown;

    await mockAdmin(consolePage, "GET", "/oidc/config", (route) =>
      route.fulfill({
        json: {
          providers: savedPayload ? [savedProvider] : [],
          restart_required: Boolean(savedPayload),
        },
      }),
    );
    await mockAdmin(consolePage, "PUT", "/oidc/config/default", async (route) => {
      savedPayload = route.request().postDataJSON();
      await route.fulfill({
        json: { success: true, message: "OIDC provider saved", restart_required: true },
      });
    });

    await mockAdmin(consolePage, "POST", "/oidc/validate", async (route) => {
      validationPayload = route.request().postDataJSON();
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          valid: true,
          message: "OIDC provider validated",
          issuer,
          authorization_endpoint: `${issuer}/protocol/openid-connect/auth`,
          token_endpoint: `${issuer}/protocol/openid-connect/token`,
        }),
      });
    });

    await consolePage.goto(consolePath("oidc/"), { waitUntil: "domcontentloaded" });
    await expect(consolePage.getByRole("heading", { name: "OIDC Providers" }).first()).toBeVisible();
    await consolePage.getByRole("button", { name: "Add Provider", exact: true }).click();

    await consolePage.getByLabel("Provider ID").fill("default");
    await consolePage.getByLabel("Display Name").fill("Keycloak");
    await consolePage.getByLabel("Configuration URL").fill(configUrl);
    await consolePage.getByLabel("Client ID").fill(clientId);
    await consolePage.getByLabel("Client Secret").fill(clientSecret);
    await consolePage.getByLabel("Scopes").fill(scopes.join(","));
    await consolePage.locator("#redirect_uri").fill(redirectUri);

    await consolePage.locator("details > summary").click();
    await consolePage.getByLabel("Groups Claim").fill("groups");

    await consolePage.getByRole("button", { name: "Validate", exact: true }).click();
    await expect(consolePage.getByText("OIDC configuration validated successfully", { exact: true }).first()).toBeVisible();
    await expect(consolePage.locator("body")).toContainText(issuer);
    expect(validationPayload).toEqual({
      provider_id: "default",
      config_url: configUrl,
      client_id: clientId,
      client_secret: clientSecret,
      scopes,
      other_audiences: [],
      allowed_groups: [],
      hide_from_ui: false,
      redirect_uri: redirectUri,
      redirect_uri_dynamic: false,
    });

    await consolePage.getByRole("button", { name: "Save", exact: true }).click();
    await expect(consolePage.getByText("Restart Required", { exact: true }).first()).toBeVisible();
    await expect(consolePage.getByText("Keycloak", { exact: true }).first()).toBeVisible();
    expect(savedPayload).toEqual({
      enabled: true,
      display_name: "Keycloak",
      config_url: configUrl,
      client_id: clientId,
      client_secret: clientSecret,
      scopes,
      other_audiences: [],
      allowed_groups: [],
      hide_from_ui: false,
      redirect_uri: redirectUri,
      redirect_uri_dynamic: false,
      claim_name: "groups",
      claim_prefix: "",
      role_policy: "",
      groups_claim: "groups",
      roles_claim: "",
      email_claim: "email",
      username_claim: "preferred_username",
    });
  });

  test("CONSOLE-OIDC-002 uses the public admin provider and returns an invalid callback to the UI", async ({ page }) => {
    const callback = new URL(consolePath("auth/oidc-callback/"), consoleUrl);
    const login = new URL(consolePath("auth/login/"), consoleUrl);
    const discoveries: string[] = [];
    const callbacks: string[] = [];
    page.on("request", (request) => {
      const url = new URL(request.url());
      if (url.pathname === "/rustfs/admin/v5/apiCapabilities") discoveries.push(url.origin);
      if (request.isNavigationRequest() && url.pathname === callback.pathname) callbacks.push(url.origin);
    });
    await mockAdmin(page, "GET", "/oidc/providers", async (route) => {
      expect(route.request().headers().authorization).toBeUndefined();
      await route.fulfill({ json: [{ provider_id: "default", display_name: "Keycloak" }] });
    });
    await mockAdmin(page, "GET", "/oidc/authorize/default", async (route) => {
      expect(route.request().headers().authorization).toBeUndefined();
      await route.fulfill({ status: 302, headers: { location: callback.href + "#invalid" } });
    });

    await page.goto(login.href);
    await page.getByRole("button", { name: /login with keycloak/i }).click();
    await expect.poll(() => callbacks).toEqual([callback.origin]);
    await expect(page).toHaveURL(login.href);
    await expect(page.locator("#accessKey")).toBeVisible();
    expect(discoveries).toEqual([]);
  });
});
