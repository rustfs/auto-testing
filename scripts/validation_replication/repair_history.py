"""Check that the site collection preserves repair receipts across a cold restart."""

from urllib.parse import quote, urlencode
from uuid import uuid4

if __package__:
    from .registration_loss import LocalSites
else:
    from registration_loss import LocalSites


def check_history(request, receipt):
    name = receipt["name"]
    if request(name) != receipt:
        raise AssertionError("site repair lookup changed the completed receipt")
    for params, expected in (
        ({}, [receipt]),
        ({"target": "siteReplication"}, [receipt]),
        ({"target": "siteReplication", "filter": 'state = "SUCCEEDED"'}, [receipt]),
        ({"target": "siteReplication", "filter": 'state = "FAILED"'}, []),
        ({"target": "tiers"}, []),
    ):
        page = request("operations", query=urlencode(params, quote_via=quote))
        if page.get("nextPageToken"):
            raise AssertionError("unexpected extra page on a fresh two-site fixture")
        matches = [row for row in page["operations"] if row["name"] == name]
        if matches != expected:
            raise AssertionError(f"site repair listing mismatch for {params}: expected {len(expected)}, got {len(matches)}")


class RepairHistory(LocalSites):
    def run(self, case_id):
        h = self.harness
        _, peer = self.sites
        bucket = h.create_site_bucket(case_id, "repair")
        receipt = self.request("siteReplication:repair", {
            "requestId": str(uuid4()), "validateOnly": False,
            "sites": ["replicationSites/" + self.deployments[peer.id]], "buckets": ["buckets/" + bucket],
        })
        metadata = receipt.get("metadata", {})
        if (receipt.get("done") is not True or "error" in receipt or metadata.get("state") != "SUCCEEDED"
                or metadata.get("target") != "siteReplication/repairStatus"
                or not receipt.get("name", "").startswith("operations/repair-site-replication-")):
            raise AssertionError("expected a completed, scoped site repair")
        check_history(self.request, receipt)
        self.instances.close()
        self.start()
        h.wait_api(case_id, h.client_a, "site-a")
        h.wait_api(case_id, h.client_b, "site-b")
        check_history(self.request, receipt)
        return [h.save_json(case_id, "repair-history.json", {
            "state": metadata["state"], "target": metadata["target"], "matchedAfterRestart": True,
        })]
