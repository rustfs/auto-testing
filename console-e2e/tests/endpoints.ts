import type { Page, Request, Route } from "@playwright/test";

export const consoleUrl = process.env.CONSOLE_URL || "http://127.0.0.1:9001";

function origin(name: "ADMIN_URL" | "S3_URL", value: string): string {
  const url = new URL(value);
  if (!["https:", "http:"].includes(url.protocol) || url.username || url.password ||
      url.pathname !== "/" || url.search || url.hash) {
    throw new Error(`${name} must be an HTTP(S) origin without credentials, a path, query or fragment`);
  }
  return url.origin;
}

export const adminOrigin = process.env.ADMIN_URL ? origin("ADMIN_URL", process.env.ADMIN_URL) : new URL(consoleUrl).origin;
export const dataOrigin = process.env.S3_URL ? origin("S3_URL", process.env.S3_URL) : new URL(consoleUrl).origin;

export function isStsLogin(request: Request): boolean {
  return request.method() === "POST" && new URL(request.url()).pathname === "/" &&
    new URLSearchParams(request.postData() ?? "").get("Action") === "AssumeRole";
}

export function isDataTarget(url: URL): boolean {
  return url.origin === dataOrigin;
}

export async function mockAdmin(
  page: Page,
  method: string,
  path: string | RegExp,
  handler: (route: Route, url: URL) => Promise<void>,
  version: "v3" | "v5" = "v3",
): Promise<void> {
  await page.route(
    (url) => {
      if (url.origin !== adminOrigin) return false;
      const prefix = `/rustfs/admin/${version}`;
      return typeof path === "string"
        ? url.pathname === prefix + path
        : url.pathname.startsWith(prefix + "/") && path.test(url.pathname.slice(prefix.length));
    },
    (route) => route.request().method() === method
      ? handler(route, new URL(route.request().url()))
      : route.fallback(),
  );
}

export function requestTarget(request: Request): "admin" | "data" | undefined {
  const url = new URL(request.url());
  if (url.pathname.startsWith("/rustfs/admin/") || url.pathname === "/rustfs/console/version") return "admin";
  if (
    isStsLogin(request) ||
    url.pathname === "/iceberg/v1" || url.pathname.startsWith("/iceberg/v1/") ||
    url.searchParams.has("x-id") || url.searchParams.has("X-Amz-Signature") ||
    request.headers().authorization?.startsWith("AWS4-HMAC-SHA256 ")
  ) return "data";
}
