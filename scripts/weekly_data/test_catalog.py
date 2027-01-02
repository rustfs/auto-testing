# SPDX-License-Identifier: Apache-2.0
"""Offline checks for JUnit evidence and the bounded compatibility exceptions."""

import io
import unittest
from unittest.mock import patch
import subprocess
import xml.etree.ElementTree as ET

if __package__:
    from . import catalog
else:
    import catalog


class CatalogChecks(unittest.TestCase):
    def setUp(self):
        self.root = ET.Element("testsuite")
        self.cases = {name: ET.SubElement(self.root, "testcase", name=f"{name}()")
                      for name in catalog.REQUIRED + list(catalog.MESSAGES)}

    def result(self, code):
        return catalog.results(io.BytesIO(ET.tostring(self.root)), code)

    @patch.object(catalog.subprocess, "run")
    def test_native_incompatibility_is_visible_and_narrow(self, run):
        for status in ("supported", "incompatible-http-400", "incompatible-http-403"):
            report = {}
            run.return_value.stdout = status
            with patch("builtins.print") as warning:
                catalog.probe_native_catalog(["java"], "localhost", "arn", report)
                self.assertEqual(warning.called, status != "supported")
            self.assertEqual(report["aws_catalog_list_namespaces"], status)
        run.return_value.stdout = "incompatible-http-500"
        with self.assertRaises(AssertionError):
            catalog.probe_native_catalog(["java"], "localhost", "arn", {})
        run.side_effect = subprocess.CalledProcessError(1, "java")
        with self.assertRaises(subprocess.CalledProcessError):
            catalog.probe_native_catalog(["java"], "localhost", "arn", {})

    def test_no_missing_or_duplicate_results(self):
        self.assertEqual(len(self.result(0)["passed"]), 15)
        self.root.remove(self.cases["testRenameTable"])
        with self.assertRaises(AssertionError):
            self.result(0)
        self.root.append(self.cases["testDropNamespace"])
        with self.assertRaises(AssertionError):
            self.result(0)

    def test_nonzero_exit_without_recorded_failure(self):
        with self.assertRaises(RuntimeError):
            self.result(1)

    def test_aborted_or_wrong_outcome_cannot_pass(self):
        ET.SubElement(self.cases["testCreateNamespace"], "skipped")
        ET.SubElement(self.cases["testLoadTable"], "error")
        self.assertEqual(self.result(1)["failed"], ["testCreateNamespace", "testLoadTable"])

    def test_only_exact_recorded_message_is_a_known_difference(self):
        key = "testLoadMissingTable"
        message = 'Expecting actual:\n  "table not found"\nto start with:\n  "Table does not exist: ns.tbl"'
        failure = ET.SubElement(self.cases[key], "failure", type="java.lang.AssertionError", message=message)
        self.assertEqual(self.result(1)["message_differences"], [key])
        failure.set("type", "java.lang.NoClassDefFoundError")
        self.assertEqual(self.result(1)["failed"], [key])
        failure.set("type", "java.lang.AssertionError")
        failure.set("message", message + " extra")
        self.assertEqual(self.result(1)["failed"], [key])


if __name__ == "__main__":
    unittest.main()
