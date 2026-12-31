#!/usr/bin/env python3
"""Contract tests for formal-release classification and nightly report email."""

from __future__ import annotations

from pathlib import Path
import smtplib
import tempfile
import unittest
if __package__:
    from .test_report_delivery import deliver_email, formal_release_version, parse_recipients, send_report_email
else:
    from test_report_delivery import deliver_email, formal_release_version, parse_recipients, send_report_email


class FormalReleaseTests(unittest.TestCase):
    def test_accepts_only_plain_xyz_releases(self):
        self.assertEqual(formal_release_version("1.0.7"), "1.0.7")
        self.assertEqual(formal_release_version(" 1.1.0 "), "1.1.0")

    def test_rejects_v_prefix_prerelease_draft_and_suffixed_tags(self):
        for tag in (
            "v1.1.0",
            "1.1.0-preview.1",
            "1.0.0-rc.1",
            "1.0.0-beta.1",
            "1.0.0-alpha.1",
            "nightly",
            "v1.0.0-beta.1",
            "1.1",
            "01.1.0",
        ):
            with self.subTest(tag=tag):
                self.assertIsNone(formal_release_version(tag))
        self.assertIsNone(formal_release_version("1.1.0", prerelease=True))
        self.assertIsNone(formal_release_version("1.1.0", draft=True))


class RecipientTests(unittest.TestCase):
    def test_parses_comma_separated_addresses(self):
        self.assertEqual(
            parse_recipients("ops@example.com, qa@example.com,ops@example.com"),
            ["ops@example.com", "qa@example.com"],
        )
        self.assertEqual(parse_recipients(""), [])
        self.assertEqual(parse_recipients(None), [])

    def test_rejects_invalid_addresses(self):
        with self.assertRaisesRegex(ValueError, "invalid address"):
            parse_recipients("not-an-email")


class _FakeSMTP:
    def __init__(self, host, port, timeout=30, context=None):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.started_tls = False
        self.logged_in = None
        self.sent = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def starttls(self, context=None):
        self.started_tls = True

    def login(self, username, password):
        self.logged_in = (username, password)

    def send_message(self, message):
        self.sent = message


class EmailDeliveryTests(unittest.TestCase):
    def test_skips_when_recipient_list_is_unset(self):
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# report\n", encoding="utf-8")
            result = deliver_email(report, "subject", env={})
        self.assertIn("TEST_REPORT_EMAIL_RECIPIENTS is not configured", result)

    def test_requires_smtp_settings_when_recipients_are_set(self):
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# report\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "TEST_REPORT_SMTP_HOST"):
                deliver_email(
                    report,
                    "subject",
                    env={"TEST_REPORT_EMAIL_RECIPIENTS": "ops@example.com"},
                )

    def test_successful_starttls_delivery(self):
        captured = {}

        def factory(host, port, timeout=30):
            smtp = _FakeSMTP(host, port, timeout=timeout)
            captured["smtp"] = smtp
            return smtp

        env = {
            "TEST_REPORT_EMAIL_RECIPIENTS": "ops@example.com,qa@example.com",
            "TEST_REPORT_SMTP_HOST": "smtp.example.com",
            "TEST_REPORT_SMTP_USERNAME": "mailer",
            "TEST_REPORT_SMTP_PASSWORD": "secret-password",
            "TEST_REPORT_EMAIL_FROM": "reports@example.com",
        }
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# Nightly storage report\n", encoding="utf-8")
            result = deliver_email(report, "RustFS storage report", env=env, smtp_factory=factory)
        self.assertEqual(result, "emailed 2 recipient(s)")
        smtp = captured["smtp"]
        self.assertTrue(smtp.started_tls)
        self.assertEqual(smtp.logged_in, ("mailer", "secret-password"))
        self.assertEqual(smtp.sent["To"], "ops@example.com, qa@example.com")
        self.assertEqual(smtp.sent["Subject"], "RustFS storage report")
        self.assertIn("Nightly storage report", smtp.sent.get_content())

    def test_send_failure_is_reported(self):
        def factory(host, port, timeout=30):
            raise smtplib.SMTPException("mailbox unavailable")

        env = {
            "TEST_REPORT_EMAIL_RECIPIENTS": "ops@example.com",
            "TEST_REPORT_SMTP_HOST": "smtp.example.com",
            "TEST_REPORT_SMTP_PORT": "587",
            "TEST_REPORT_SMTP_USERNAME": "mailer",
            "TEST_REPORT_SMTP_PASSWORD": "secret-password",
            "TEST_REPORT_EMAIL_FROM": "reports@example.com",
        }
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# report\n", encoding="utf-8")
            with self.assertRaisesRegex(smtplib.SMTPException, "mailbox unavailable"):
                deliver_email(report, "subject", env=env, smtp_factory=factory)

    def test_smtps_uses_port_465(self):
        captured = {}

        def ssl_factory(host, port, context=None, timeout=30):
            smtp = _FakeSMTP(host, port, timeout=timeout, context=context)
            captured["smtp"] = smtp
            return smtp

        send_report_email(
            subject="subject",
            body="body",
            recipients=["ops@example.com"],
            host="smtp.example.com",
            port=465,
            username="mailer",
            password="secret-password",
            sender="reports@example.com",
            smtp_ssl_factory=ssl_factory,
        )
        self.assertEqual(captured["smtp"].port, 465)
        self.assertFalse(captured["smtp"].started_tls)
        self.assertIsNotNone(captured["smtp"].sent)


if __name__ == "__main__":
    unittest.main()
