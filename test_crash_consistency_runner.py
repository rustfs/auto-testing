#!/usr/bin/env python3
"""Unit tests for Gate 2 crash consistency & media fault certification runner."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest

from scripts.lib.s3_sigv4 import SigV4Client
from scripts.release_gate import cert_gate, crash_consistency_runner as ccr


class RecordingRunner:
    def __init__(self):
        self.commands: list[tuple[tuple[str, ...], str | None]] = []

    def run(self, argv, *, input_text=None, timeout=30.0, check=True):
        cmd = tuple(str(x) for x in argv)
        self.commands.append((cmd, input_text))
        return ccr.CommandResult(argv=cmd, returncode=0, stdout="", stderr="")


class InMemoryS3Server:
    """Minimal loopback HTTP server for exercising crash consistency S3 probes."""

    def __init__(self, *, corrupt_after_clear: bool = False, extra_get_delay_sec: float = 0.0):
        self.buckets: set[str] = set()
        self.objects: dict[tuple[str, str], bytes] = {}
        self.corrupt_after_clear = corrupt_after_clear
        self.extra_get_delay_sec = extra_get_delay_sec
        self.lock = threading.Lock()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def trigger_amnesia(self) -> None:
        if self.corrupt_after_clear:
            with self.lock:
                for k in list(self.objects.keys()):
                    self.objects[k] = b"corrupted-unsynced-bytes"

    def start(self) -> str:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):  # noqa: A002
                return

            def _split(self):
                path = self.path.split("?", 1)[0].lstrip("/")
                if "/" not in path:
                    return path, ""
                b, k = path.split("/", 1)
                return b, k

            def do_PUT(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                bucket, key = self._split()
                with parent.lock:
                    if not key:
                        parent.buckets.add(bucket)
                    else:
                        parent.objects[(bucket, key)] = body
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self):
                if parent.extra_get_delay_sec > 0:
                    time.sleep(parent.extra_get_delay_sec)
                bucket, key = self._split()
                with parent.lock:
                    data = parent.objects.get((bucket, key))
                if data is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_DELETE(self):
                bucket, key = self._split()
                with parent.lock:
                    if key:
                        parent.objects.pop((bucket, key), None)
                    else:
                        parent.buckets.discard(bucket)
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None


class CrashConsistencyRunnerTests(unittest.TestCase):
    def test_pure_table_and_lazyfs_config_builders(self):
        self.assertEqual(ccr.build_dm_linear_table("/dev/loop0", 1024), "0 1024 linear /dev/loop0 0")
        self.assertEqual(ccr.build_dm_dust_table("/dev/loop0", 1024, 512), "0 1024 dust /dev/loop0 0 512")
        self.assertEqual(
            ccr.build_dm_delay_table("/dev/loop0", 1024, 800, 900),
            "0 1024 delay /dev/loop0 0 800 /dev/loop0 0 900",
        )
        cmds = ccr.build_dm_dust_commands("rustfs-d0", [10, 20])
        self.assertEqual(cmds["inject"][0], ["dmsetup", "message", "rustfs-d0", "0", "addbadblock", "10"])
        self.assertEqual(cmds["inject"][-1], ["dmsetup", "message", "rustfs-d0", "0", "enable"])
        self.assertEqual(cmds["heal"][-1], ["dmsetup", "message", "rustfs-d0", "0", "clearbadblocks"])

        toml_text = ccr.build_lazyfs_config_toml(
            fifo_path=Path("/tmp/faults.fifo"),
            root_dir=Path("/tmp/root"),
            mount_dir=Path("/tmp/mnt"),
        )
        self.assertIn('fifo_path = "/tmp/faults.fifo"', toml_text)
        self.assertIn("apply_eviction = true", toml_text)

        with self.assertRaises(ValueError):
            ccr.build_dm_dust_table("/dev/loop0", 1024, block_size=1024)
        with self.assertRaises(ValueError):
            ccr.build_dm_delay_table("not-a-dev", 1024, 500)

    def test_dry_run_emits_plan_lazyfs_toml_and_dry_run_gate2_verdict(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "out"
            cand = root / "candidate.json"
            cand.write_text(
                json.dumps(
                    {
                        "version": "1.0.0-rc.1",
                        "source_sha": "1" * 40,
                        "package_sha256": "2" * 64,
                    }
                ),
                encoding="utf-8",
            )
            inv = root / "cluster-inventory.json"
            inv.write_text(
                json.dumps({"topology": "4x4", "local_endpoints": ["http://127.0.0.1:19001"]}),
                encoding="utf-8",
            )
            rc = ccr.main(
                [
                    "--inventory",
                    str(inv),
                    "--candidate-manifest",
                    str(cand),
                    "--output-dir",
                    str(out),
                    "--dry-run",
                ]
            )
            self.assertEqual(rc, 0)
            plan = json.loads((out / "crash-consistency-plan.json").read_text(encoding="utf-8"))
            self.assertEqual(plan["endpoint"], "http://127.0.0.1:19001")
            self.assertEqual(plan["inventory_topology"], "4x4")
            self.assertEqual(set(plan["scenarios"].keys()), set(ccr.ALL_SCENARIOS))
            self.assertTrue((out / "lazyfs.toml").is_file())
            verdict = json.loads((out / "crash-consistency-verdict.json").read_text(encoding="utf-8"))
            self.assertEqual(verdict["schema_version"], 1)
            self.assertEqual(verdict["gate_id"], "gate_2_crash_fault")
            self.assertEqual(verdict["status"], "DRY_RUN")
            self.assertTrue(verdict["dry_run"])

    def test_capability_preflight_blocks_on_non_linux_or_non_root(self):
        preflight = ccr.preflight_capabilities(
            ccr.ALL_SCENARIOS,
            platform_name="darwin",
            euid=501,
            which_resolver=lambda _name: None,
            dm_control_path=Path("/nonexistent/control"),
            fuse_device_path=Path("/nonexistent/fuse"),
        )
        self.assertFalse(preflight["passed"])
        self.assertEqual(preflight["status"], "BLOCKED_CAPABILITY")
        self.assertTrue(any("linux_kernel_required" in m for m in preflight["missing_capabilities"]))
        self.assertTrue(any("missing_binary:dmsetup" in m for m in preflight["missing_capabilities"]))
        self.assertTrue(any("missing_binary:lazyfs" in m for m in preflight["missing_capabilities"]))

        with tempfile.TemporaryDirectory() as tmp:
            rc, verdict = ccr.execute_crash_consistency(
                scenarios=ccr.ALL_SCENARIOS,
                endpoint="http://127.0.0.1:9000",
                access_key="k",
                secret_key="s",
                output_dir=Path(tmp),
                dry_run=False,
                preflight_override=preflight,
            )
            self.assertEqual(rc, 2)
            self.assertEqual(verdict["status"], "BLOCKED_CAPABILITY")

    def test_live_all_three_scenarios_pass_and_cert_gate_accepts_verdict(self):
        srv = InMemoryS3Server()
        endpoint = srv.start()
        self.addCleanup(srv.stop)
        cmd_runner = RecordingRunner()
        fifo_messages: list[str] = []

        def fake_fifo(_path: Path, msg: str) -> None:
            fifo_messages.append(msg)
            srv.trigger_amnesia()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "crash"
            cand = {
                "version": "1.0.0-rc.1",
                "source_sha": "a" * 40,
                "package_sha256": "b" * 64,
            }
            rc, verdict = ccr.execute_crash_consistency(
                scenarios=ccr.ALL_SCENARIOS,
                endpoint=endpoint,
                access_key="rustfsadmin",
                secret_key="rustfsadmin",
                output_dir=out,
                dry_run=False,
                candidate_manifest=cand,
                runner=cmd_runner,
                client=SigV4Client(endpoint=endpoint, access_key="rustfsadmin", secret_key="rustfsadmin"),
                preflight_override={"passed": True, "status": "READY", "missing_capabilities": []},
                fifo_writer=fake_fifo,
            )
            self.assertEqual(rc, 0)
            self.assertEqual(verdict["status"], "PASS")
            self.assertEqual(verdict["summary"]["passed"], 3)
            self.assertEqual(fifo_messages, ["lazyfs::clear-cache\n"])
            # Ensure dmsetup linear table restoration ran for both dm-dust and dm-delay.
            loaded_tables = [inp.strip() for cmd, inp in cmd_runner.commands if cmd[:2] == ("dmsetup", "load") and inp]
            self.assertTrue(any(" dust " in t for t in loaded_tables))
            self.assertTrue(any(" delay " in t for t in loaded_tables))
            self.assertGreaterEqual(sum(1 for t in loaded_tables if " linear " in t), 2)

            # Verify direct ingestion by cert_gate.py!
            cert_out = root / "cert"
            agg = cert_gate.evaluate_certification(
                profile="custom",
                required_gates_override=["gate_2_crash_fault"],
                candidate_manifest=cand,
                evidence_dirs=[out],
                require_provenance=True,
            )
            self.assertTrue(agg["overall_passed"])
            self.assertEqual(agg["gates"]["gate_2_crash_fault"]["status"], "PASS")
            self.assertEqual(agg["gates"]["gate_2_crash_fault"]["provenance_status"], "VERIFIED")
            self.assertFalse(cert_out.exists())

    def test_lazyfs_amnesia_detects_unsynced_data_corruption(self):
        srv = InMemoryS3Server(corrupt_after_clear=True)
        endpoint = srv.start()
        self.addCleanup(srv.stop)

        with tempfile.TemporaryDirectory() as tmp:
            rc, verdict = ccr.execute_crash_consistency(
                scenarios=["lazyfs-amnesia"],
                endpoint=endpoint,
                access_key="rustfsadmin",
                secret_key="rustfsadmin",
                output_dir=Path(tmp),
                dry_run=False,
                preflight_override={"passed": True, "status": "READY", "missing_capabilities": []},
                fifo_writer=lambda _p, _m: srv.trigger_amnesia(),
            )
            self.assertEqual(rc, 1)
            self.assertEqual(verdict["status"], "FAIL")
            self.assertIn("sha256 mismatch", verdict["checks"][0]["detail"])

    def test_dm_delay_fails_when_degraded_p99_exceeds_threshold_and_still_restores_linear(self):
        srv = InMemoryS3Server(extra_get_delay_sec=0.05)
        endpoint = srv.start()
        self.addCleanup(srv.stop)
        cmd_runner = RecordingRunner()

        with tempfile.TemporaryDirectory() as tmp:
            rc, verdict = ccr.execute_crash_consistency(
                scenarios=["dm-delay-gray-failure"],
                endpoint=endpoint,
                access_key="rustfsadmin",
                secret_key="rustfsadmin",
                output_dir=Path(tmp),
                dry_run=False,
                max_degraded_p99_ms=10.0,
                runner=cmd_runner,
                preflight_override={"passed": True, "status": "READY", "missing_capabilities": []},
            )
            self.assertEqual(rc, 1)
            self.assertEqual(verdict["status"], "FAIL")
            loaded_tables = [inp.strip() for cmd, inp in cmd_runner.commands if cmd[:2] == ("dmsetup", "load") and inp]
            self.assertTrue(loaded_tables[-1].startswith("0 1048576 linear "))


if __name__ == "__main__":
    unittest.main()
