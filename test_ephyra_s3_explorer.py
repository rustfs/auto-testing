#!/usr/bin/env python3
"""Offline unit tests for ephyra_s3_explorer, MET-103, and obs_shutdown_audit."""

from __future__ import annotations

import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import ephyra_s3_explorer as explorer
from scripts import metrics_contract_probe as metrics_probe
from scripts import obs_shutdown_audit as obs_audit
from scripts.lib.s3_sigv4 import (
    CaseFailed,
    SigV4Client,
    crc32_ieee_b64,
    expand_host_pattern,
    resolve_endpoints,
    sha256_b64,
)
from test_s3_compat_regressions import _MockS3State, _QuietHTTPServer, _make_handler


class HostExpansionTests(unittest.TestCase):
    def test_expand_128_node_pattern(self) -> None:
        hosts = expand_host_pattern("http://b601-n{001...128}:9000")
        self.assertEqual(len(hosts), 128)
        self.assertEqual(hosts[0], "http://b601-n001:9000")
        self.assertEqual(hosts[8], "http://b601-n009:9000")
        self.assertEqual(hosts[99], "http://b601-n100:9000")
        self.assertEqual(hosts[-1], "http://b601-n128:9000")

    def test_expand_256_node_pattern(self) -> None:
        hosts = expand_host_pattern("http://n{001...256}:9000")
        self.assertEqual(len(hosts), 256)
        self.assertEqual(len(set(hosts)), 256)
        self.assertEqual(hosts[0], "http://n001:9000")
        self.assertEqual(hosts[99], "http://n100:9000")
        self.assertEqual(hosts[127], "http://n128:9000")
        self.assertEqual(hosts[-1], "http://n256:9000")

        bare = expand_host_pattern("n{001...256}")
        self.assertEqual(len(bare), 256)
        self.assertEqual(len(set(bare)), 256)
        self.assertEqual(bare[0], "n001")
        self.assertEqual(bare[-1], "n256")

    def test_resolve_endpoints_dedup_and_nested_braces(self) -> None:
        urls = resolve_endpoints(
            ["http://n001:9000, http://n002:9000"],
            ["http://n{001...004}:9000"],
        )
        self.assertEqual(
            urls,
            [
                "http://n001:9000",
                "http://n002:9000",
                "http://n003:9000",
                "http://n004:9000",
            ],
        )
        multi = expand_host_pattern("http://b602-n{001...002}:9000/data/rustfs{1...2}")
        self.assertEqual(
            multi,
            [
                "http://b602-n001:9000/data/rustfs1",
                "http://b602-n001:9000/data/rustfs2",
                "http://b602-n002:9000/data/rustfs1",
                "http://b602-n002:9000/data/rustfs2",
            ],
        )
        with self.assertRaises(ValueError):
            expand_host_pattern("http://n{010...001}:9000")


class S3ReferenceOracleTests(unittest.TestCase):
    def test_folded_common_prefixes_before_start_after(self) -> None:
        m = explorer.S3ReferenceModel()
        for k in ("dir/a/b/c/deep", "dir/a/b/c/deep2", "dir/a/d/leaf", "dir/a/z.txt"):
            self.assertEqual(m.put_object(k, k.encode()).status, 200)

        # "dir/a/b/" < "dir/a/b/c/deep" ('/'=47 < 'c'=99), so "dir/a/b/" must be skipped!
        res = m.list_objects_v2(prefix="dir/a/", delimiter="/", start_after="dir/a/b/c/deep", max_keys=100)
        self.assertEqual(res.common_prefixes, ["dir/a/d/"])
        self.assertEqual(res.contents, ["dir/a/z.txt"])

        res2 = m.list_objects_v2(prefix="dir/a/", delimiter="/", start_after="dir/a/a", max_keys=100)
        self.assertEqual(res2.common_prefixes, ["dir/a/b/", "dir/a/d/"])
        self.assertEqual(res2.contents, ["dir/a/z.txt"])

    def test_zero_byte_suffix_range_416_and_slice_rules(self) -> None:
        m = explorer.S3ReferenceModel()
        m.put_object("zero.bin", b"")
        for rng in ("bytes=-1", "bytes=-64", "bytes=0-0"):
            out = m.get_object("zero.bin", range_header=rng)
            self.assertEqual(out.status, 416)
            self.assertEqual(out.error_code, "InvalidRange")

        m.put_object("data.bin", b"0123456789")
        r_suf = m.get_object("data.bin", range_header="bytes=-4")
        self.assertEqual(r_suf.status, 206)
        self.assertEqual(r_suf.body, b"6789")
        self.assertEqual(m.get_object("data.bin", range_header="bytes=10-12").status, 416)

    def test_version_stack_and_delete_markers(self) -> None:
        m = explorer.S3ReferenceModel()
        m.enable_versioning()
        v1 = m.put_object("k", b"first").version_id
        v2 = m.put_object("k", b"second").version_id
        assert v1 and v2
        dm = m.delete_object("k")
        self.assertTrue(dm.is_delete_marker)
        self.assertEqual(m.get_object("k").status, 404)
        self.assertEqual(m.get_object("k", version_id=v1).body, b"first")
        self.assertEqual(m.get_object("k", version_id=dm.version_id).status, 405)
        # Deleting the delete marker restores v2 as latest.
        m.delete_object("k", version_id=dm.version_id)
        self.assertEqual(m.get_object("k").body, b"second")

    def test_ssec_validation_and_mpu_checksum_customer_key_gate(self) -> None:
        m = explorer.S3ReferenceModel()
        key = hashlib.sha256(b"key-1").digest()
        wrong = hashlib.sha256(b"key-2").digest()

        # Bad MD5 rejected
        bad_put = m.put_object("enc", b"secret", ssec_key=key, ssec_md5_override="bad==")
        self.assertEqual(bad_put.status, 400)
        self.assertEqual(m.put_object("enc", b"secret", ssec_key=key).status, 200)
        self.assertEqual(m.get_object("enc").status, 400)
        self.assertEqual(m.get_object("enc", ssec_key=wrong).status, 403)
        self.assertEqual(m.get_object("enc", ssec_key=key).body, b"secret")

        # SSE-C + CRC32 MPU requires customer key on CompleteMultipartUpload
        cr = m.create_multipart_upload("mpu.bin", checksum_algo="CRC32", ssec_key=key)
        uid = cr.upload_id
        assert uid
        p1 = b"A" * 1024
        p2 = b"B" * 1024
        ck1 = crc32_ieee_b64(p1)
        ck2 = crc32_ieee_b64(p2)
        e1 = m.upload_part("mpu.bin", uid, 1, p1, checksum_b64=ck1, ssec_key=key).etag
        e2 = m.upload_part("mpu.bin", uid, 2, p2, checksum_b64=ck2, ssec_key=key).etag
        assert e1 and e2
        # Bad checksum rejected
        self.assertEqual(m.upload_part("mpu.bin", uid, 2, p2, checksum_b64="AAAA", ssec_key=key).status, 400)
        # Keyless complete -> 400 InvalidRequest
        keyless = m.complete_multipart_upload("mpu.bin", uid, [(1, e1, ck1), (2, e2, ck2)], ssec_key=None)
        self.assertEqual(keyless.status, 400)
        self.assertEqual(keyless.error_code, "InvalidRequest")
        # With customer key -> 200
        ok = m.complete_multipart_upload("mpu.bin", uid, [(1, e1, ck1), (2, e2, ck2)], ssec_key=key)
        self.assertEqual(ok.status, 200)
        # Per-part checksum & cross-part seam Range GET
        g2 = m.get_object("mpu.bin", part_number=2, ssec_key=key)
        self.assertEqual(g2.part_checksum, ck2)
        seam = m.get_object("mpu.bin", range_header="bytes=1000-1047", ssec_key=key)
        self.assertEqual(seam.status, 206)
        self.assertEqual(seam.body, (b"A" * 24) + (b"B" * 24))

    def test_unordered_duplicate_delete_objects(self) -> None:
        m = explorer.S3ReferenceModel()
        m.put_object("a", b"1")
        m.put_object("b", b"2")
        m.put_object("keep", b"3")
        res = m.delete_objects([("b", None), ("missing", None), ("a", None), ("b", None), ("a", None)])
        self.assertEqual(res.status, 200)
        self.assertEqual(m.list_objects_v2().contents, ["keep"])


class ExplorerShrinkerAndReplayTests(unittest.TestCase):
    def test_ddmin_shrinker_finds_minimal_two_op_failure(self) -> None:
        ops = [explorer.S3Op("put", {"key": f"k{i}"}) for i in range(40)]
        ops[7] = explorer.S3Op("put", {"key": "trigger-a"})
        ops[29] = explorer.S3Op("get", {"key": "trigger-b"})

        def fails(seq: list[explorer.S3Op]) -> bool:
            seen_a = False
            for item in seq:
                if item.kind == "put" and item.params.get("key") == "trigger-a":
                    seen_a = True
                elif seen_a and item.kind == "get" and item.params.get("key") == "trigger-b":
                    return True
            return False

        shrunk = explorer.ddmin_shrink(ops, fails)
        self.assertEqual(len(shrunk), 2)
        self.assertEqual([op.params["key"] for op in shrunk], ["trigger-a", "trigger-b"])

    def test_seed_determinism_and_explorer_against_mock_cluster(self) -> None:
        ops_a = explorer.generate_op_trace(20261208, num_ops=16, mpu_part1_bytes=2048)
        ops_b = explorer.generate_op_trace(20261208, num_ops=16, mpu_part1_bytes=2048)
        self.assertEqual([op.to_dict() for op in ops_a], [op.to_dict() for op in ops_b])

        state = _MockS3State()
        srv1 = _QuietHTTPServer(("127.0.0.1", 0), _make_handler(state))
        srv2 = _QuietHTTPServer(("127.0.0.1", 0), _make_handler(state))
        t1 = threading.Thread(target=srv1.serve_forever, daemon=True)
        t2 = threading.Thread(target=srv2.serve_forever, daemon=True)
        t1.start()
        t2.start()
        try:
            endpoints_arg = f"http://127.0.0.1:{srv1.server_port},http://127.0.0.1:{srv2.server_port}"
            with tempfile.TemporaryDirectory() as tmp:
                json_out = Path(tmp) / "explore.json"
                rc = explorer.main(
                    [
                        "--mode", "explore",
                        "--seed", "4242",
                        "--iterations", "3",
                        "--ops-per-trace", "14",
                        "--mpu-part1-bytes", "2048",
                        "--endpoints", endpoints_arg,
                        "--json-out", str(json_out),
                    ]
                )
                self.assertEqual(rc, 0)
                report = json.loads(json_out.read_text(encoding="utf-8"))
                self.assertEqual(report["status"], "PASS")
                self.assertEqual(report["endpoints_count"], 2)

                # Perf-cliff mode passes with generous gate, fails with strict impossible gate.
                perf_ok = Path(tmp) / "perf_ok.json"
                rc_perf = explorer.main(
                    [
                        "--mode", "perf-cliff",
                        "--endpoints", endpoints_arg,
                        "--prefix-depth", "3",
                        "--fanout-dirs", "4",
                        "--num-live-keys", "8",
                        "--tombstone-ratio-pct", "50",
                        "--max-keys", "2",
                        "--max-ms-per-key", "5000",
                        "--json-out", str(perf_ok),
                    ]
                )
                self.assertEqual(rc_perf, 0)
                perf_report = json.loads(perf_ok.read_text(encoding="utf-8"))
                self.assertTrue(perf_report["perf_cliff"]["gate_passed"])
                self.assertGreater(perf_report["perf_cliff"]["pages"], 1)

                rc_fail = explorer.main(
                    [
                        "--mode", "perf-cliff",
                        "--endpoints", endpoints_arg,
                        "--prefix-depth", "2",
                        "--fanout-dirs", "2",
                        "--num-live-keys", "4",
                        "--tombstone-ratio-pct", "50",
                        "--max-keys", "1",
                        "--max-ms-per-key", "0.0001",
                    ]
                )
                self.assertEqual(rc_fail, 1)
        finally:
            srv1.shutdown(); srv1.server_close(); t1.join(timeout=2)
            srv2.shutdown(); srv2.server_close(); t2.join(timeout=2)

    def test_explorer_shrinks_buggy_stub_and_replays_jsonl(self) -> None:
        state = _MockS3State(defect="zero_byte_suffix_range_200")
        srv = _QuietHTTPServer(("127.0.0.1", 0), _make_handler(state))
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                ce_path = Path(tmp) / "counterexample.jsonl"
                rc = explorer.main(
                    [
                        "--mode", "explore",
                        "--seed", "99",
                        "--iterations", "1",
                        "--ops-per-trace", "12",
                        "--mpu-part1-bytes", "2048",
                        "--endpoints", f"http://127.0.0.1:{srv.server_port}",
                        "--counterexample-out", str(ce_path),
                    ]
                )
                self.assertEqual(rc, 1)
                self.assertTrue(ce_path.is_file())
                meta, shrunk_ops = explorer.load_counterexample_jsonl(ce_path)
                self.assertLessEqual(len(shrunk_ops), 3)
                self.assertGreaterEqual(meta["op_count"], 1)

                # Replay reproduces failure against buggy stub
                rc_rep_fail = explorer.main(
                    [
                        "--mode", "replay",
                        "--replay", str(ce_path),
                        "--endpoints", f"http://127.0.0.1:{srv.server_port}",
                    ]
                )
                self.assertEqual(rc_rep_fail, 1)

                # Replay passes once defect is fixed
                state.defect = None
                rc_rep_pass = explorer.main(
                    [
                        "--mode", "replay",
                        "--replay", str(ce_path),
                        "--endpoints", f"http://127.0.0.1:{srv.server_port}",
                    ]
                )
                self.assertEqual(rc_rep_pass, 0)
        finally:
            srv.shutdown(); srv.server_close(); t.join(timeout=2)


class Met103PrometheusParserTests(unittest.TestCase):
    def test_met_103_rejects_bug_new_3_default_5s_buckets_and_accepts_subsecond(self) -> None:
        buggy_prom = "\n".join([
            'rustfs_http_server_request_duration_seconds_bucket{method="GET",le="0.0001"} 5',
            'rustfs_http_server_request_duration_seconds_bucket{method="GET",le="0.005"} 10',
            'rustfs_http_server_request_duration_seconds_bucket{method="GET",le="+Inf"} 10',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="0"} 0',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="5"} 15410',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="10"} 15410',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="+Inf"} 15410',
        ])
        with self.assertRaisesRegex(CaseFailed, "rustfs_io_disk_permit_wait_duration_seconds_bucket"):
            metrics_probe.verify_all_seconds_histograms(buggy_prom)

        fixed_prom = "\n".join([
            'rustfs_http_server_request_duration_seconds_bucket{method="GET",le="0.0001"} 5',
            'rustfs_http_server_request_duration_seconds_bucket{method="GET",le="0.005"} 10',
            'rustfs_http_server_request_duration_seconds_bucket{method="GET",le="+Inf"} 10',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="0.0001"} 15400',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="0.001"} 15410',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="0.005"} 15410',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="5"} 15410',
            'rustfs_io_disk_permit_wait_duration_seconds_bucket{le="+Inf"} 15410',
        ])
        summary = metrics_probe.verify_all_seconds_histograms(fixed_prom)
        self.assertEqual(summary["metrics_count"], 2)
        self.assertEqual(summary["series_verified"], 2)


class ObsShutdownAuditTests(unittest.TestCase):
    def test_log_classifier_catches_bug_new_2_and_aggregates_128_nodes(self) -> None:
        buggy_log = (
            "Dec 09 02:10:01 b601-n042 rustfs[1234]: ERROR Failed to persist compression total to backend: "
            "Lock error: Lock acquisition timeout for resource '.rustfs.sys/buckets/.compression.json@latest' after 8s\n"
            "Dec 09 02:10:02 b601-n042 rustfs[1234]: ERROR Failed to persist compression total to backend: "
            "Namespace lock quorum unavailable for write lock on .rustfs.sys/buckets/.compression.json: required 3, achieved 0\n"
            "VmRSS: 412672 kB\nopen_fds=512\n"
        )
        cls = obs_audit.classify_log_text("b601-n042", buggy_log)
        self.assertEqual(cls.compression_lock_timeouts, 1)
        self.assertEqual(cls.namespace_lock_quorum_errors, 1)
        self.assertEqual(cls.open_fds, 512)
        self.assertAlmostEqual(cls.rss_mib or 0.0, 403.0, delta=0.1)

        nodes = expand_host_pattern("b601-n{001...128}")
        self.assertEqual(len(nodes), 128)

        def fake_clean_fetcher(node: str) -> obs_audit.NodeLogClassification:
            idx = int(node.split("-n")[1])
            return obs_audit.classify_log_text(
                node,
                f'{{"body":"graceful shutdown complete","attributes":{{"open_fds":{300 + idx},"rss_mib":{350.0 + idx}}}}}',
            )

        clean_report = obs_audit.audit_logs_parallel(nodes, fetcher=fake_clean_fetcher, max_workers=64)
        self.assertEqual(clean_report["status"], "PASS")
        self.assertEqual(clean_report["nodes_audited"], 128)
        self.assertEqual(clean_report["workers_used"], 64)
        self.assertEqual(clean_report["compression_lock_timeouts"], 0)
        self.assertEqual(clean_report["namespace_lock_quorum_errors"], 0)
        self.assertEqual(clean_report["fd_min"], 301)
        self.assertEqual(clean_report["fd_max"], 428)
        self.assertEqual(clean_report["rss_mib_min"], 351.0)
        self.assertEqual(clean_report["rss_mib_max"], 478.0)

        def fake_buggy_fetcher(node: str) -> obs_audit.NodeLogClassification:
            if node == "b601-n064":
                return obs_audit.classify_log_text(node, buggy_log)
            return fake_clean_fetcher(node)

        fail_report = obs_audit.audit_logs_parallel(nodes, fetcher=fake_buggy_fetcher, max_workers=64)
        self.assertEqual(fail_report["status"], "FAIL")
        self.assertEqual(fail_report["compression_lock_timeouts"], 1)
        self.assertEqual(fail_report["namespace_lock_quorum_errors"], 1)
        self.assertEqual(len(fail_report["violations"]), 1)

    def test_multipool_presets_and_256_node_1024_drive_parallel_audit(self) -> None:
        exp_32 = obs_audit.expand_multipool_preset("32x2_expand", host_prefix="b701-n")
        self.assertEqual(exp_32.topology, "32x2+32x2+64x2")
        self.assertEqual(exp_32.nodes_count, 128)
        self.assertEqual(exp_32.total_drives, 256)
        self.assertEqual([p.nodes_count for p in exp_32.pools], [32, 32, 64])

        exp_128x4 = obs_audit.expand_multipool_preset("128x4", host_prefix="b701-n")
        self.assertEqual(exp_128x4.nodes_count, 128)
        self.assertEqual(exp_128x4.total_drives, 512)

        exp_64_expand = obs_audit.expand_multipool_preset("64x2_expand")
        self.assertEqual(exp_64_expand.topology, "64x2+64x2+128x2")
        self.assertEqual(exp_64_expand.nodes_count, 256)
        self.assertEqual(exp_64_expand.total_drives, 512)
        self.assertEqual([p.nodes_count for p in exp_64_expand.pools], [64, 64, 128])
        self.assertEqual(exp_64_expand.pools[0].nodes[0], "n001")
        self.assertEqual(exp_64_expand.pools[1].nodes[0], "n065")
        self.assertEqual(exp_64_expand.pools[2].nodes[0], "n129")
        self.assertEqual(exp_64_expand.pools[2].nodes[-1], "n256")
        self.assertEqual(len(set(exp_64_expand.hosts)), 256)

        exp_256x2 = obs_audit.expand_multipool_preset("256x2")
        self.assertEqual(exp_256x2.nodes_count, 256)
        self.assertEqual(exp_256x2.total_drives, 512)

        exp_256x4 = obs_audit.expand_multipool_preset("256x4", host_prefix="b702-n")
        self.assertEqual(exp_256x4.topology, "256x4")
        self.assertEqual(exp_256x4.nodes_count, 256)
        self.assertEqual(exp_256x4.total_drives, 1024)
        self.assertEqual(exp_256x4.hosts[0], "b702-n001")
        self.assertEqual(exp_256x4.hosts[-1], "b702-n256")
        self.assertEqual(len(set(exp_256x4.hosts)), 256)

        args = obs_audit.parse_args(
            ["--mode", "audit-logs", "--topology-preset", "256x4", "--host-prefix", "b702-n"]
        )
        self.assertEqual(args.workers, 96)
        self.assertEqual(args.topology_preset, "256x4")
        self.assertEqual(args.host_prefix, "b702-n")

        with self.assertRaises(CaseFailed):
            obs_audit.expand_multipool_preset("unknown-preset")

        def fake_256_clean_fetcher(node: str) -> obs_audit.NodeLogClassification:
            idx = int(node.split("-n")[1])
            return obs_audit.classify_log_text(
                node,
                f'{{"body":"graceful shutdown complete","attributes":{{"open_fds":{400 + idx},"rss_mib":{300.0 + idx}}}}}',
            )

        clean_256 = obs_audit.audit_logs_parallel(exp_256x4.hosts, fetcher=fake_256_clean_fetcher)
        self.assertEqual(clean_256["status"], "PASS")
        self.assertEqual(clean_256["nodes_audited"], 256)
        self.assertEqual(clean_256["workers_used"], 96)
        self.assertEqual(clean_256["compression_lock_timeouts"], 0)
        self.assertEqual(clean_256["namespace_lock_quorum_errors"], 0)
        self.assertEqual(clean_256["panic_or_oom_count"], 0)
        self.assertEqual(clean_256["fd_min"], 401)
        self.assertEqual(clean_256["fd_max"], 656)
        self.assertEqual(clean_256["rss_mib_min"], 301.0)
        self.assertEqual(clean_256["rss_mib_max"], 556.0)

        injected_lock_log = (
            "Dec 09 07:12:04 b702-n193 rustfs[4321]: ERROR Failed to persist compression total to backend: "
            "Lock error: Lock acquisition timeout for resource '.rustfs.sys/buckets/.compression.json@latest' after 8s\n"
            "VmRSS: 524288 kB\nopen_fds=620\n"
        )

        def fake_256_lock_timeout_fetcher(node: str) -> obs_audit.NodeLogClassification:
            if node == "b702-n193":
                return obs_audit.classify_log_text(node, injected_lock_log)
            return fake_256_clean_fetcher(node)

        fail_256 = obs_audit.audit_logs_parallel(exp_256x4.hosts, fetcher=fake_256_lock_timeout_fetcher)
        self.assertEqual(fail_256["status"], "FAIL")
        self.assertEqual(fail_256["nodes_audited"], 256)
        self.assertEqual(fail_256["workers_used"], 96)
        self.assertEqual(fail_256["compression_lock_timeouts"], 1)
        self.assertEqual(len(fail_256["violations"]), 1)
        self.assertEqual(fail_256["violations"][0]["node"], "b702-n193")

    def test_degraded_delete_marker_heal_against_multi_endpoint_stub(self) -> None:
        state = _MockS3State()
        srv1 = _QuietHTTPServer(("127.0.0.1", 0), _make_handler(state))
        srv2 = _QuietHTTPServer(("127.0.0.1", 0), _make_handler(state))
        t1 = threading.Thread(target=srv1.serve_forever, daemon=True)
        t2 = threading.Thread(target=srv2.serve_forever, daemon=True)
        t1.start()
        t2.start()
        try:
            events: list[tuple[bool, list[str]]] = []
            c1 = SigV4Client(f"http://127.0.0.1:{srv1.server_port}", "testak", "testsk")
            c2 = SigV4Client(f"http://127.0.0.1:{srv2.server_port}", "testak", "testsk")
            res = obs_audit.run_degraded_delete_marker_heal(
                [c1, c2],
                fault_nodes=["node-2"],
                fault_hook=lambda stop, nodes: events.append((stop, list(nodes))),
                rejoin_wait_secs=0.0,
            )
            self.assertEqual(res["status"], "PASS")
            self.assertEqual(res["endpoints_verified"], 2)
            self.assertEqual(events, [(True, ["node-2"]), (False, ["node-2"])])
        finally:
            srv1.shutdown(); srv1.server_close(); t1.join(timeout=2)
            srv2.shutdown(); srv2.server_close(); t2.join(timeout=2)

    def test_s3_compat_regressions_dry_run_includes_new_cases(self) -> None:
        proc = subprocess.run(
            [
                str(ROOT / "rustfs-s3-compat-test.sh"),
                "--suite", "regressions",
                "--topology", "single-single",
                "--dry-run",
                "-y",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        for cid in ("S3C-1421", "S3C-1422", "S3C-1423", "S3C-1424"):
            self.assertIn(f"[DRY-RUN] {cid} ", proc.stdout)


if __name__ == "__main__":
    unittest.main()
