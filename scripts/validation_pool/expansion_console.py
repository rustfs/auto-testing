"""Drive the Console expansion, decommission, and rebalance pages against the disposable candidate."""

from __future__ import annotations

from collections.abc import Callable, Sequence
import json
import re
import time
import urllib.error
import urllib.request
from urllib.parse import parse_qs, urlsplit

FORBIDDEN_DECOMMISSION_TEXTS = (
    ("Zero-Downtime Maintenance & Hot-Reload", False),
    ("Pool Expansion Maintenance", True),
)
FORBIDDEN_DECOMMISSION_SELECTORS = (
    "#target-volumes-expand",
    "#target-volumes-decommission",
)
FAILURE_ALERT_SELECTOR = (
    'main [role="alert"]:visible, '
    'main [data-slot="alert"]:visible, '
    'main .alert-error:visible, '
    'main .text-destructive:visible'
)
REBALANCE_ALERT_SELECTOR = (
    f"{FAILURE_ALERT_SELECTOR}, "
    '[role="alert"][data-variant="destructive"]:visible'
)
SINGLE_POOL_GUARD_PATTERN = re.compile(
    r"at\s+least\s*(?:2|two)\s+pools?|single[\s-]+pool|multiple\s+pools|"
    r"more\s+than\s+(?:1|one)\s+pool|requires?\s+(?:2|two|multiple)\s+pools?|"
    r"only\s+(?:1|one)\s+pool|add\s+(?:a\s+second|another)\s+pool",
    re.IGNORECASE,
)
MAINTENANCE_GUARD_PATTERN = re.compile(r"maintenance", re.IGNORECASE)
INVALID_CANDIDATE_REJECT_STATUSES = frozenset((400, 409, 412, 422))
CONSOLE_PREFLIGHT_RETRYABLE_STATUSES = frozenset((200, 409, 412, 503))

GEOMETRY_REJECTION = re.compile(
    r"incorrect number of endpoints|invalid number of endpoints|invalid set drive count|"
    r"requires at least \d+ drive endpoints|"
    r"(?:erasure|stripe|set|pool).{0,80}(?:width|drives?.per.set|set.drive.count|minimum|incompatible|mismatch|must match|differ)|"
    r"(?:width|drives?.per.set|set.drive.count|geometry).{0,80}(?:mismatch|incompatible|must match|does not match|differ|invalid)|"
    r"format.*(?:geometry|drive count|layout)|all args must have ellipses|"
    r"(?:singleton|single.drive|SNSD|legacy).*(?:unsupported|cannot|does not support|mismatch)",
    re.IGNORECASE,
)
PARITY_REJECTION = re.compile(
    r"(?:parity|storage.class|\bEC[:= ]+\d).{0,100}(?:mismatch|differ|incompatible|unexpected|"
    r"conflict|does not match|must match|must be consistent|less than or equal|out of range|too high|exceeds)|"
    r"(?:mismatch|differ|incompatible|unexpected|conflict|must match).{0,100}"
    r"(?:parity|storage.class|standard EC)",
    re.IGNORECASE,
)
CONFIG_REJECTION = re.compile(
    r"(?:config|startup\.env|RUSTFS_VOLUMES|RUSTFS_STORAGE_CLASS_STANDARD|RUSTFS_ERASURE_SET_DRIVE_COUNT|"
    r"volumes?|topology|peer).{0,100}(?:mismatch|differ|stale|out.of.date|not updated|inconsistent|drift|"
    r"does not match|must match|conflict|disagree)|"
    r"(?:mismatch|differ|stale|inconsistent|drift|conflict|disagree).{0,100}"
    r"(?:config|startup\.env|volumes?|topology|parity|stripe|width|peer)",
    re.IGNORECASE,
)
CONFIG_PERSIST_REJECTION = re.compile(
    r"read.only|not writable|unwritable|permission denied|EROFS|"
    r"(?:failed|cannot|unable).{0,80}(?:persist|write|update|save).{0,80}(?:config|startup\.env|env|file)|"
    r"(?:config|startup\.env|file).{0,80}(?:read.only|not writable|unwritable|permission denied|cannot be written)",
    re.IGNORECASE,
)
CONFLICT_REJECTION = re.compile(
    r"maintenance|rebalance|decommission|conflict|already active|in progress|operation.*(?:active|running|blocked)",
    re.IGNORECASE,
)
DEPLOYMENT_ID_REJECTION = re.compile(
    r"deployment.?id.{0,80}(?:mismatch|differ|conflict|invalid|does not match)",
    re.IGNORECASE,
)
# Bug #17: retryable standby candidate pool mid-format-init diagnostics during hot preflight.
PREFLIGHT_RETRYABLE_INIT = re.compile(
    r"format(?:\.json)?.*(?:init|initializing|missing|not\s+(?:found|ready|initialized)|pending|in\s+progress)|"
    r"(?:standby|candidate|joining).*(?:init|initializing|starting|not\s+ready|format|warming|booting)|"
    r"unformatted|disk\s+(?:not\s+ready|initializing)|"
    r"connection\s+refused|temporarily\s+unavailable|service\s+unavailable|retryable|"
    r"peer.*(?:not\s+ready|unreachable|connecting|starting)",
    re.IGNORECASE,
)
PREFLIGHT_FATAL_REJECTION = (
    GEOMETRY_REJECTION,
    PARITY_REJECTION,
    CONFIG_PERSIST_REJECTION,
    DEPLOYMENT_ID_REJECTION,
)
CONSOLE_GEOMETRY_REJECTION = GEOMETRY_REJECTION
CONSOLE_PREFLIGHT_RETRYABLE = PREFLIGHT_RETRYABLE_INIT
CONSOLE_PREFLIGHT_FATAL = re.compile(
    "|".join(f"(?:{pattern.pattern})" for pattern in PREFLIGHT_FATAL_REJECTION),
    re.IGNORECASE,
)


def matches_diagnostic(text: str, diagnostic) -> bool:
    patterns = diagnostic if isinstance(diagnostic, tuple) else (diagnostic,)
    return any(pattern.search(text) for pattern in patterns)


def diagnostic_messages(document) -> str:
    """Recursively collect diagnostic strings from top-level and nested Admin JSON envelopes."""
    if isinstance(document, str):
        return document
    if isinstance(document, list):
        return "\n".join(part for item in document if (part := diagnostic_messages(item)))
    if not isinstance(document, dict):
        return ""
    messages = [
        document[field]
        for field in ("message", "Message", "error", "reason", "detail")
        if isinstance(document.get(field), str) and document[field]
    ]
    errors = document.get("errors")
    if isinstance(errors, list):
        for item in errors:
            part = diagnostic_messages(item)
            if part:
                messages.append(part)
    for field in ("configCheck", "diff", "details"):
        if field in document:
            part = diagnostic_messages(document[field])
            if part:
                messages.append(part)
    nodes = document.get("nodes")
    if isinstance(nodes, list):
        for node in nodes:
            part = diagnostic_messages(node)
            if part:
                messages.append(part)
    elif isinstance(nodes, dict):
        for node in nodes.values():
            part = diagnostic_messages(node)
            if part:
                messages.append(part)
    return "\n".join(messages)


def _origin(url: str) -> tuple[str, str]:
    value = urlsplit(url)
    return value.scheme, value.netloc


def _target(url: str) -> str:
    value = urlsplit(url)
    if (
        value.scheme not in ("http", "https")
        or value.hostname not in ("127.0.0.1", "::1", "localhost")
        or value.username is not None
        or value.password is not None
        or value.query
        or value.fragment
        or value.path.rstrip("/") not in ("", "/rustfs/console")
    ):
        raise ValueError("Console driver requires the local fixture's Console URL")
    return f"{value.scheme}://{value.netloc}/rustfs/console"


def _open_login(page, base):
    response = page.goto(f"{base}/auth/login", wait_until="domcontentloaded")
    if response is None:
        raise RuntimeError("Console login page returned no HTTP response")
    media_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    if response.status != 200 or media_type != "text/html":
        raise RuntimeError(f"Console login page returned HTTP {response.status} ({media_type or 'no content type'})")


def _submit_login(page, data_endpoint: str | None):
    click = _button(page, "Login").click
    if not data_endpoint:
        click()
        return

    expected = _origin(_target(data_endpoint))

    def is_assume_role(response):
        request = response.request
        return (
            request.method == "POST"
            and urlsplit(response.url).path == "/"
            and parse_qs(request.post_data or "").get("Action") == ["AssumeRole"]
        )

    with page.expect_response(is_assume_role) as login:
        click()
    if _origin(login.value.url) != expected or login.value.status != 200:
        raise RuntimeError("Console STS login did not succeed at the configured data endpoint")


def format_geometry_pattern(set_count: int, drives_per_set: int, parity: int) -> re.Pattern[str]:
    """Build a regex matching the Console stripe geometry string 'sets x drivesPerSet (EC:data+parity)'."""
    data = drives_per_set - parity
    if set_count < 1 or drives_per_set < 1 or parity < 0 or data < 1:
        raise ValueError(
            f"invalid stripe geometry: set_count={set_count}, drives_per_set={drives_per_set}, parity={parity}"
        )
    return re.compile(
        rf"\b{set_count}\s*[x×]\s*{drives_per_set}\s*\(\s*EC\s*:\s*{data}\s*\+\s*{parity}\s*\)",
        re.IGNORECASE,
    )


def _playwright_expect():
    from playwright.sync_api import expect

    return expect


def _button(page, name):
    return page.get_by_role("button", name=name, exact=True)


def _dialog_button(page, name):
    dialog = page.locator('[role="dialog"]:visible, [role="alertdialog"]:visible')
    return _button(dialog, name)


def _open_native_controls(page, control):
    # A split Console can show a read-only OPERATIONS snapshot before the native wizard.
    manage = _button(page, "Manage")
    manage.or_(control).first.wait_for()
    if manage.is_visible():
        manage.click()
    control.first.wait_for()


def _console_page(browser, base: str, access_key: str, secret_key: str, data_endpoint: str | None):
    page = browser.new_page(locale="en-US", service_workers="block")
    page.set_default_timeout(30_000)
    _open_login(page, base)
    page.locator('input[name="accessKey"]').fill(access_key)
    page.locator('input[name="secretKey"]').fill(secret_key)
    _submit_login(page, data_endpoint)
    page.wait_for_url(lambda target: not urlsplit(target).path.rstrip("/").endswith("/auth/login"))
    return page


def _submit_response(
    page,
    path: str,
    click: Callable[[], None],
    *,
    sent: dict,
    require_ok: bool = True,
    admin_endpoint: str | None = None,
) -> tuple[int, dict]:
    # These four Console mutations still use v3. Pin the authority before the
    # click so a redirect cannot change the expected management origin.
    origin = _origin(admin_endpoint or page.url)

    def matching(response):
        target = urlsplit(response.url)
        return (
            _origin(response.url) == origin
            and target.path == f"/rustfs/admin/v3/pools/{path}"
            and not target.query and not target.fragment
            and response.request.method == "POST"
        )

    with page.expect_response(matching, timeout=90_000) as pending:
        click()
    response = pending.value
    submitted = response.request.post_data_json
    if not isinstance(submitted, dict) or any(submitted.get(key) != value for key, value in sent.items()):
        raise ValueError(f"Console submitted a different {path} request")
    try:
        result = response.json()
    except Exception:
        result = {"message": response.text()} if not require_ok else None
    if require_ok and (not response.ok or not isinstance(result, dict)):
        raise RuntimeError(f"Console {path} request failed with HTTP {response.status}")
    return getattr(response, "status", 200 if response.ok else 400), result if isinstance(result, dict) else {}


def _submit(page, path: str, click: Callable[[], None], *, sent: dict, admin_endpoint: str | None = None) -> dict:
    _, result = _submit_response(page, path, click, sent=sent, require_ok=True, admin_endpoint=admin_endpoint)
    return result


def _pool_projection(reply) -> bool:
    url = urlsplit(reply.url)
    return (
        reply.request.method == "GET"
        and url.path == "/rustfs/admin/v5/pools"
        and parse_qs(url.query, keep_blank_values=True).get("view") == ["OPERATIONS"]
    )


def _check_decommission_page(page, base: str, pool_count: int, *, expect_fn=None) -> dict:
    expect = _playwright_expect() if expect_fn is None else expect_fn
    projections = []

    def observe(reply):
        if _pool_projection(reply):
            projections.append(reply)

    page.on("response", observe)
    try:
        page.goto(f"{base}/pool-decommission", wait_until="domcontentloaded")
        page.get_by_role("heading", name="Pool Decommission", exact=True).wait_for()
        expect(page.locator("tbody tr")).to_have_count(pool_count, timeout=30_000)
    finally:
        page.remove_listener("response", observe)
    if projections and (len(projections) != 1 or projections[0].status != 200):
        raise AssertionError("Expected one successful pool operations read")
    for selector in FORBIDDEN_DECOMMISSION_SELECTORS:
        expect(page.locator(selector)).to_have_count(0)
    for text, exact in FORBIDDEN_DECOMMISSION_TEXTS:
        expect(page.get_by_text(text, exact=exact)).to_have_count(0)
    return {
        "page": "/pool-decommission",
        "poolCount": pool_count,
        "hotExpansionUiAbsent": True,
        "operationsView": bool(projections),
    }


def _current_retirements(view: dict) -> bool:
    status = view.get("decommissionStatus") or {}
    return status.get("state") == "AVAILABLE" and not status.get("stale")


def _cancelled_pool(view: dict) -> str:
    blocked = [row for row in view["pools"] if row["state"] == "BLOCKED"]
    if len(blocked) != 1 or not _current_retirements(view):
        raise AssertionError("Expected one blocked pool and a fresh cancelled retirement")
    pool = blocked[0]["name"]
    record = blocked[0].get("decommission") or {}
    if record.get("pools") != [pool] or record.get("progress", {}).get("state") != "CANCELLED":
        raise AssertionError("Blocked pool is missing its own cancelled retirement")
    return pool


def _check_clear_requests(requests: list[str], admin: str) -> None:
    if len(requests) != 1:
        raise AssertionError("Expected exactly one pool clear request")
    target = urlsplit(requests[0])
    if (
        _origin(requests[0]) != _origin(admin)
        or target.path != "/rustfs/admin/v3/pools/clear"
        or parse_qs(target.query, keep_blank_values=True) != {"pool": ["0"], "by-id": ["true"]}
    ):
        raise AssertionError("Console did not clear pool 0 on the original management endpoint")


def check_decommission_cleanup(
    url: str, access_key: str, secret_key: str, *, admin_endpoint: str, data_endpoint: str | None,
) -> dict:
    """Clear the real cancelled retirement, then render a recordless BLOCKED row as a negative control."""
    from playwright.sync_api import expect, sync_playwright

    base, admin = _target(url), _target(admin_endpoint)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            page = _console_page(browser, base, access_key, secret_key, data_endpoint)
            writes = []

            def record(request):
                if request.method == "POST" and urlsplit(request.url).path.startswith(
                    ("/rustfs/admin/v3/pools/", "/rustfs/admin/v5/pools")
                ):
                    writes.append(request.url)

            def load():
                with page.expect_response(_pool_projection) as pending:
                    page.goto(f"{base}/pool-decommission", wait_until="domcontentloaded")
                reply = pending.value
                if reply.status != 200 or _origin(reply.url) != _origin(admin):
                    raise AssertionError("Console missed the original pool operations endpoint")
                return reply.url, reply.json()

            page.on("request", record)
            source, before = load()
            pool = _cancelled_pool(before)
            _button(page, "Manage").click()
            clear = _button(page, "Clear Decommission")
            clear.first.click()
            with page.expect_response(
                lambda r: r.request.method == "POST" and urlsplit(r.url).path == "/rustfs/admin/v3/pools/clear"
            ) as reply:
                _dialog_button(page, "Clear Decommission").click()
            _check_clear_requests(writes, admin)
            if reply.value.status != 200:
                raise AssertionError(f"Console pool clear returned HTTP {reply.value.status}")
            expect(clear).to_have_count(0)
            _, after = load()
            current = [row for row in after["pools"] if row["name"] == pool]
            if (
                not _current_retirements(after)
                or before["snapshotEtag"] != after["snapshotEtag"]
                or len(current) != 1
                or current[0]["state"] != "CONFIGURED"
                or current[0].get("decommission")
            ):
                raise AssertionError("Clearing the retirement changed topology or left a stale record")

            # Preserve the complete real projection except the record authorizing cleanup.
            next(row for row in before["pools"] if row["name"] == pool).pop("decommission")
            headers = {"Access-Control-Allow-Origin": "://".join(_origin(base))}
            page.route(source, lambda route: route.fulfill(json=before, headers=headers), times=1)
            page.goto(f"{base}/pool-decommission", wait_until="domcontentloaded")
            page.locator("tbody tr").filter(has_text=pool).get_by_text(re.compile(r"^Blocked\b")).first.wait_for()
            expect(_button(page, "Manage")).to_have_count(0)
            _check_clear_requests(writes, admin)
            return {"cancelledPool": 0, "clearRequests": len(writes), "recordlessBlockedDenied": True}
        finally:
            browser.close()


def _check_expand_geometry(
    page,
    pools: Sequence[tuple[int, int, int]],
    *,
    expect_fn=None,
) -> list[str]:
    if not pools:
        raise ValueError("Expected at least one pool geometry to verify")
    expect = _playwright_expect() if expect_fn is None else expect_fn
    rows = page.locator("table tbody tr")
    expect(rows).to_have_count(len(pools), timeout=30_000)
    verified = []
    for index, (set_count, drives_per_set, parity) in enumerate(pools):
        pattern = format_geometry_pattern(set_count, drives_per_set, parity)
        expect(rows.nth(index).get_by_text(pattern).first).to_be_visible(timeout=30_000)
        verified.append(f"{set_count} x {drives_per_set} (EC:{drives_per_set - parity}+{parity})")
    return verified


def _collect_alert_text(alerts) -> str:
    all_texts_fn = getattr(alerts, "all_inner_texts", None)
    if callable(all_texts_fn):
        texts = all_texts_fn()
        if isinstance(texts, list) and all(isinstance(item, str) for item in texts):
            return "\n".join(part for item in texts if (part := item.strip()))
    return (alerts.first.inner_text() or "").strip()


def _check_invalid_candidate(
    page,
    invalid_volumes: str,
    *,
    admin_endpoint: str | None = None,
    expected_diagnostic=CONSOLE_GEOMETRY_REJECTION,
    expect_fn=None,
) -> dict:
    expect = _playwright_expect() if expect_fn is None else expect_fn
    page.locator('#target-volumes-expand, textarea[name="volumesSpec"]').fill(invalid_volumes)
    status, reply = _submit_response(
        page,
        "config/check",
        _button(page, "Check Configuration").click,
        sent={"mode": "expand", "volumesSpec": invalid_volumes},
        admin_endpoint=admin_endpoint,
        require_ok=False,
    )
    if status == 200:
        if reply.get("valid") is not False or reply.get("canExitMaintenance") is True:
            raise ValueError(f"Console accepted an invalid expansion candidate: {reply}")
    elif status in INVALID_CANDIDATE_REJECT_STATUSES:
        if reply.get("valid") is True or reply.get("canExitMaintenance") is True:
            raise ValueError(f"Console accepted an invalid expansion candidate: {reply}")
    else:
        raise RuntimeError(
            f"Console invalid-candidate check failed with unexpected HTTP {status}: {reply}"
        )
    reply_text = _preflight_text(reply)
    if not matches_diagnostic(reply_text, expected_diagnostic):
        raise ValueError(
            f"Console invalid-candidate rejection (HTTP {status}) lacked expected diagnostic: {reply}"
        )
    alerts = page.locator(FAILURE_ALERT_SELECTOR)
    expect(alerts.first).to_be_visible(timeout=15_000)
    alert_text = _collect_alert_text(alerts)
    if not alert_text:
        raise ValueError("Console did not surface failure alert text for invalid candidate")
    if not matches_diagnostic(alert_text, expected_diagnostic):
        raise ValueError(
            f"Console failure alert text did not surface the expected validation diagnostic: {alert_text!r}"
        )
    if page.locator("#target-volumes-expand").is_visible():
        expect(_button(page, "Exit Maintenance & Hot-Reload")).to_be_disabled(timeout=15_000)
    else:
        # The step-by-step wizard removes every forward action on a rejected draft.
        expect(page.locator('textarea[name="volumesSpec"]')).to_be_visible()
        for action in ("Run Preflight Check", "Review expansion", "Apply expansion", "Exit Maintenance & Hot-Reload"):
            expect(_button(page, action)).to_have_count(0)
    return {
        "candidate": invalid_volumes,
        "httpStatus": status,
        "alertText": alert_text,
    }


def _check_rebalance_page(
    page,
    base: str,
    *,
    expect_disabled: bool,
    boundary: str,
    expect_fn=None,
) -> dict:
    expect = _playwright_expect() if expect_fn is None else expect_fn
    page.goto(f"{base}/rebalance", wait_until="domcontentloaded")
    page.get_by_role("heading", name=re.compile(r"rebalance", re.I)).first.wait_for()
    start_button = page.get_by_role("button", name=re.compile(r"start\s+rebalance", re.I)).first
    _open_native_controls(page, start_button)
    if expect_disabled:
        expect(start_button).to_be_disabled(timeout=30_000)
        main = page.locator("main")
        if boundary == "maintenance":
            expect(main.get_by_text(MAINTENANCE_GUARD_PATTERN).first).to_be_visible(timeout=15_000)
        elif boundary == "single-pool":
            expect(main.get_by_text(SINGLE_POOL_GUARD_PATTERN).first).to_be_visible(timeout=15_000)
        else:
            raise ValueError(f"Unknown disabled rebalance boundary: {boundary!r}")
    else:
        expect(start_button).to_be_enabled(timeout=30_000)
        expect(page.locator(REBALANCE_ALERT_SELECTOR)).to_have_count(0)
    return {
        "page": "/rebalance",
        "boundary": boundary,
        "startDisabled": expect_disabled,
    }


def _preflight_text(payload) -> str:
    return diagnostic_messages(payload)


def _wait_for_console_preflight(
    page,
    candidate: dict,
    *,
    admin_endpoint: str | None = None,
    deadline_seconds: float = 45.0,
    poll_interval: float = 1.0,
) -> dict:
    """Retry transient standby mid-format-init preflight responses (Bug #17) and fail fast on fatal rejections."""
    deadline = time.monotonic() + deadline_seconds
    while True:
        status, preflight = _submit_response(
            page,
            "preflight",
            _button(page, "Run Preflight Check").click,
            sent=candidate,
            admin_endpoint=admin_endpoint,
            require_ok=False,
        )
        if status == 200 and preflight.get("readyForHotReload") is True:
            return preflight
        text = _preflight_text(preflight)
        if CONSOLE_PREFLIGHT_FATAL.search(text):
            raise RuntimeError(f"Console preflight rejected candidate fatally (HTTP {status}): {preflight}")
        is_retryable = status in CONSOLE_PREFLIGHT_RETRYABLE_STATUSES and (
            status == 503
            or preflight.get("retryable") is True
            or bool(CONSOLE_PREFLIGHT_RETRYABLE.search(text))
        )
        if not is_retryable:
            raise RuntimeError(f"Console preflight failed with HTTP {status}: {preflight}")
        if time.monotonic() >= deadline:
            raise ValueError(f"Console candidate did not pass live preflight: HTTP {status}: {preflight}")
        time.sleep(poll_interval)


def _abort_maintenance_request(
    base: str,
    access_key: str,
    secret_key: str,
    *,
    mode: str = "expand",
    timeout: float = 15.0,
) -> tuple[int, str]:
    """Submit a SigV4-signed maintenance/exit (apply=false) cleanup request to the trusted management origin."""
    from botocore.auth import S3SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials

    scheme, netloc = _origin(_target(base))
    exit_url = f"{scheme}://{netloc}/rustfs/admin/v3/pools/maintenance/exit"
    body = json.dumps({"mode": mode, "apply": False}).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    aws_request = AWSRequest(method="POST", url=exit_url, data=body, headers=headers)
    S3SigV4Auth(Credentials(access_key, secret_key), "s3", "us-east-1").add_auth(aws_request)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request = urllib.request.Request(exit_url, data=body, headers=dict(aws_request.headers), method="POST")
    try:
        reply = opener.open(request, timeout=timeout)
    except urllib.error.HTTPError as error:
        reply = error
    with reply:
        return reply.code, reply.read().decode("utf-8", errors="replace")


def apply_via_console(
    url: str,
    access_key: str,
    secret_key: str,
    target_volumes: str,
    prepare: Callable[[], None],
    *,
    initial_pools: Sequence[tuple[int, int, int]] | None = None,
    expanded_pools: Sequence[tuple[int, int, int]] | None = None,
    invalid_volumes: str | None = None,
    abort_maintenance: Callable[[], None] | None = None,
    admin_endpoint: str | None = None,
    data_endpoint: str | None = None,
) -> dict:
    """Submit the literal expansion candidate through the shipped Console and verify all 3 pool pages."""
    from playwright.sync_api import sync_playwright

    base = _target(url)
    management = _target(admin_endpoint) if admin_endpoint else base
    initial_count = len(initial_pools) if initial_pools else 1
    checks: dict[str, object] = {}
    maintenance_active = False
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        try:
            page = _console_page(browser, base, access_key, secret_key, data_endpoint)

            checks["decommissionBefore"] = _check_decommission_page(page, base, initial_count)
            checks["rebalanceSinglePool"] = _check_rebalance_page(
                page, base, expect_disabled=True, boundary="single-pool"
            )

            page.goto(f"{base}/pool-expand", wait_until="domcontentloaded")
            _open_native_controls(page, _button(page, "Enter Maintenance Mode"))
            if initial_pools:
                checks["expandGeometryBefore"] = _check_expand_geometry(page, initial_pools)

            _button(page, "Enter Maintenance Mode").click()
            entered = _submit(
                page, "maintenance/enter", _dialog_button(page, "Enter Maintenance Mode").click,
                sent={"mode": "expand"},
                admin_endpoint=management,
            )
            if entered.get("active") is True:
                maintenance_active = True
            if entered.get("active") is not True or entered.get("configLocked") is not True:
                raise ValueError("Console did not enter expansion maintenance with the topology locked")

            checks["rebalanceMaintenance"] = _check_rebalance_page(
                page, base, expect_disabled=True, boundary="maintenance"
            )
            page.goto(f"{base}/pool-expand", wait_until="domcontentloaded")
            full = page.get_by_role("tab", name="Full expression", exact=True)
            _open_native_controls(page, full.or_(page.locator("#target-volumes-expand")))
            if full.is_visible():
                full.click()

            if invalid_volumes:
                checks["invalidCandidateAlert"] = _check_invalid_candidate(page, invalid_volumes, admin_endpoint=management)

            prepare()
            page.locator('#target-volumes-expand, textarea[name="volumesSpec"]').fill(target_volumes)
            candidate = {"mode": "expand", "volumesSpec": target_volumes}
            config = _submit(
                page, "config/check", _button(page, "Check Configuration").click, sent=candidate, admin_endpoint=management,
            )
            if config.get("valid") is not True or config.get("canExitMaintenance") is not True:
                raise ValueError("Console candidate did not pass the configuration check")
            _wait_for_console_preflight(page, candidate, admin_endpoint=management)
            review = _button(page, "Review expansion")
            legacy = _button(page, "Exit Maintenance & Hot-Reload")
            review.or_(legacy).first.wait_for()
            if review.is_visible():
                review.click()
                _button(page, "Apply expansion").click()
            else:
                legacy.click()
            cutover_started = time.monotonic()
            result = _submit(
                page, "maintenance/exit", _dialog_button(page, "Hot-Reload Now").click,
                sent={**candidate, "apply": True},
                admin_endpoint=management,
            )
            cutover_finished = time.monotonic()
            if result.get("maintenanceExited") is True:
                maintenance_active = False
            if result.get("reloaded") is not True or result.get("maintenanceExited") is not True:
                raise ValueError("Console did not commit the expansion and exit maintenance")

            if expanded_pools:
                page.goto(f"{base}/pool-expand", wait_until="domcontentloaded")
                _open_native_controls(page, _button(page, "Enter Maintenance Mode"))
                checks["expandGeometryAfter"] = _check_expand_geometry(page, expanded_pools)
            checks["decommissionAfter"] = _check_decommission_page(page, base, result["newPoolCount"])
            checks["rebalancePostExpand"] = _check_rebalance_page(
                page, base, expect_disabled=False, boundary="multi-pool-idle"
            )
            return {
                **result,
                "cutoverStartedMonotonic": cutover_started,
                "cutoverFinishedMonotonic": cutover_finished,
                "consoleChecks": checks,
            }
        except Exception:
            if maintenance_active:
                try:
                    if abort_maintenance is not None:
                        abort_maintenance()
                    else:
                        _abort_maintenance_request(management, access_key, secret_key, mode="expand")
                except Exception:
                    pass
            raise
        finally:
            browser.close()
