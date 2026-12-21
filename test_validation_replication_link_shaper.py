"""Exercise link_shaper.sh and `run_case.sh link` against fake node tools."""

import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SHAPER = ROOT / "scripts/validation_replication/link_shaper.sh"
RUN_CASE = ROOT / "scripts/validation_replication/run_case.sh"

# tc keeps the device's root qdisc handle in $FAKE_STATE/root and logs every
# call; FAKE_TC_REJECT names a qdisc kind the kernel does not support. ip
# keeps the loopback MTU and offload limit in $FAKE_STATE.
FAKE_TOOLS = {
    "tc": r"""
        printf '%s\n' "$*" >> "${FAKE_STATE}/tc.log"
        root="$(cat "${FAKE_STATE}/root" 2>/dev/null || true)"
        case "$*" in
          "qdisc show dev "*)
            if [ -n "${root}" ]; then echo "qdisc htb ${root} root refcnt 2"; else echo "qdisc noqueue 0: root refcnt 2"; fi ;;
          "qdisc add dev "*" root handle "*)
            [ -z "${root}" ] || { echo "RTNETLINK answers: File exists" >&2; exit 2; }
            set -- $*; echo "$7" > "${FAKE_STATE}/root" ;;
          "qdisc del dev "*" root"*)
            [ -n "${root}" ] || exit 2
            rm -f "${FAKE_STATE}/root" ;;
          *" ${FAKE_TC_REJECT:-none} "*|*" ${FAKE_TC_REJECT:-none}")
            echo "Error: Specified qdisc kind is unknown." >&2; exit 2 ;;
          "-s "*) echo "class htb 5150:10 root leaf 5160: rate 12800Kbit"; echo " Sent 4096 bytes 3 pkt" ;;
        esac
    """,
    "ip": r"""
        case "$*" in
          "-o route get "*) echo "local $4 dev ${FAKE_DEV:-lo} table local src $4 uid 0" ;;
          "-d -o link show dev lo")
            echo "1: lo: <LOOPBACK,UP> mtu $(cat "${FAKE_STATE}/mtu") qdisc noqueue gso_max_size 65536 gso_max_segs $(cat "${FAKE_STATE}/gso_max_segs") tso_max_size 524280" ;;
          "link set dev lo gso_max_segs 1") [ -z "${FAKE_NO_GSO:-}" ] || exit 2; echo 1 > "${FAKE_STATE}/gso_max_segs" ;;
          "link set dev lo "*) echo "$6" > "${FAKE_STATE}/$5" ;;
        esac
    """,
    "getent": r"""echo "127.0.0.1       STREAM rustfs-node1" """,
    "sudo": r"""[ "$1" = "-n" ] && shift; exec "$@" """,
    "journalctl": r"""cat "${FAKE_STATE}/journal" """,
    # ssh ... user@host 'bash -s': run the script locally, unless the host is
    # listed in FAKE_SSH_FAIL.
    "ssh": r"""
        for arg in "$@"; do case "${arg}" in *@*) host="${arg#*@}" ;; esac; done
        case " ${FAKE_SSH_FAIL:-} " in *" ${host} "*) cat >/dev/null; echo "ssh: ${host} unreachable" >&2; exit 255 ;; esac
        exec bash -s
    """,
}


class LinkShaperTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        base = Path(self.directory.name)
        self.state = base / "state"
        self.state.mkdir()
        tools = base / "bin"
        tools.mkdir()
        for name, body in FAKE_TOOLS.items():
            path = tools / name
            path.write_text("#!/usr/bin/env bash\n" + textwrap.dedent(body).strip() + "\n", encoding="utf-8")
            path.chmod(0o755)
        (self.state / "mtu").write_text("65536\n")
        (self.state / "gso_max_segs").write_text("65535\n")
        self.env = {
            "PATH": f"{tools}:{os.environ['PATH']}",
            "FAKE_STATE": str(self.state),
            "LINK_STATE_DIR": str(self.state),
            "HOME": str(base),
        }

    def tearDown(self) -> None:
        self.directory.cleanup()

    def shaper(self, action: str, **values: str) -> subprocess.CompletedProcess[str]:
        assignments = {"LINK_ACTION": action, "LINK_HOST": "rustfs-node1", "LINK_PORT": "19000", **values}
        script = "".join(f"{name}={value!r}\n" for name, value in assignments.items()) + SHAPER.read_text()
        return subprocess.run(["bash", "-s"], input=script, env=self.env, text=True,
                              capture_output=True, check=False)

    def tc_log(self) -> list[str]:
        path = self.state / "tc.log"
        return path.read_text().splitlines() if path.exists() else []

    def loopback(self) -> tuple[str, str]:
        return tuple((self.state / name).read_text().strip() for name in ("mtu", "gso_max_segs"))

    def root(self) -> str:
        path = self.state / "root"
        return path.read_text().strip() if path.exists() else ""

    def test_probe_installs_and_removes_the_whole_shaper(self) -> None:
        result = self.shaper("probe")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("dev=lo probe=ok", result.stdout)
        log = "\n".join(self.tc_log())
        for step in ("root handle 5150: htb", "bfifo limit", "u32 match ip protocol 6 0xff match ip dport 19000",
                     "qdisc del dev lo root handle 5150:"):
            self.assertIn(step, log)
        self.assertEqual("", self.root())
        self.assertEqual(("65536", "65535"), self.loopback())

    def test_probe_refuses_a_foreign_root_and_replaces_a_stale_own_one(self) -> None:
        (self.state / "root").write_text("1:\n")
        result = self.shaper("probe")
        self.assertEqual(1, result.returncode)
        self.assertIn("refusing to replace", result.stderr)
        self.assertEqual("1:", self.root())
        self.assertFalse(any(" add " in f" {line} " for line in self.tc_log()))
        (self.state / "root").write_text("5150:\n")
        result = self.shaper("probe")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual("", self.root())

    def test_missing_qdisc_support_fails_and_leaves_nothing_behind(self) -> None:
        self.env["FAKE_TC_REJECT"] = "bfifo"
        for action, values in (("probe", {}), ("shape", {"LINK_RATE": "1600000"})):
            with self.subTest(action=action):
                result = self.shaper(action, **values)
                self.assertEqual(1, result.returncode)
                self.assertEqual("", self.root())
                self.assertEqual(("65536", "65535"), self.loopback())

    def test_shape_unshape_and_snapshot(self) -> None:
        result = self.shaper("shape", LINK_RATE="1600000")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual("5150:", self.root())
        self.assertEqual(("1500", "1"), self.loopback())
        self.assertIn("rate 12800000bit ceil 12800000bit", "\n".join(self.tc_log()))
        self.assertEqual(1, self.shaper("shape", LINK_RATE="fast").returncode)
        snapshot = self.shaper("snapshot")
        self.assertIn("Sent 4096 bytes", snapshot.stdout)
        for _ in range(2):
            result = self.shaper("unshape")
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual("", self.root())
            self.assertEqual(("65536", "65535"), self.loopback())
            self.assertFalse((self.state / "rustfs-link-shaper.lo").exists())

    def test_loopback_settings_are_restored_when_offload_cannot_be_limited(self) -> None:
        self.env["FAKE_NO_GSO"] = "1"
        self.assertEqual(1, self.shaper("probe").returncode)
        self.assertEqual(("65536", "65535"), self.loopback())
        self.assertEqual("", self.root())

    def test_an_uplink_keeps_its_settings(self) -> None:
        self.env["FAKE_DEV"] = "eth0"
        result = self.shaper("shape", LINK_RATE="1600000")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("dev=eth0 shaped=1600000", result.stdout)
        self.assertEqual(("65536", "65535"), self.loopback())
        self.assertEqual(0, self.shaper("unshape").returncode)

    def test_events_count_only_lines_for_the_bucket(self) -> None:
        (self.state / "journal").write_text("\n".join([
            '{"event":"replication_resync_runtime_skipped","bucket":"rv-src-1","reason":"target_offline"}',
            '{"event":"replication_resync_runtime_skipped","bucket":"rv-other","reason":"target_offline"}',
            '{"event":"replication_object_failed","bucket":"rv-src-1"}',
            '{"event":"replication_resync_target_operation_failed","bucket":"rv-src-1"}',
            '{"event":"replication_object_completed","bucket":"rv-src-1"}',
        ]) + "\n")
        result = self.shaper("events", LINK_SINCE="100", LINK_MATCH="rv-src-1", LINK_SERVICE="rustfs")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual('{"offline": 1, "failed": 2}', result.stdout.strip())

    def test_run_case_link_visits_every_node_and_reports_a_failed_one(self) -> None:
        env = {**self.env, "RUSTFS_NODES": "vm000 vm001 vm002"}
        result = subprocess.run(["bash", str(RUN_CASE), "link", "probe"], env=env, text=True,
                                capture_output=True, check=False)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(["@@node=vm000", "@@node=vm001", "@@node=vm002"],
                         [line for line in result.stdout.splitlines() if line.startswith("@@node=")])
        self.assertEqual(3, result.stdout.count("probe=ok"))
        env["FAKE_SSH_FAIL"] = "vm001"
        result = subprocess.run(["bash", str(RUN_CASE), "link", "unshape"], env=env, text=True,
                                capture_output=True, check=False)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual(2, result.stdout.count("unshaped"))
        result = subprocess.run(["bash", str(RUN_CASE), "link", "shape"], env=env, text=True,
                                capture_output=True, check=False)
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("", self.root())


if __name__ == "__main__":
    unittest.main()
