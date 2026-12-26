#!/usr/bin/env python3
"""Count metadata deliveries in two independent Common or Combined access logs."""

from pathlib import Path
import re
import sys


REQUEST = re.compile(rb'^[^"]*"([^"]*)" ([0-9]{3})(?: |$)')
METADATA = {b"/rustfs/admin/v3/site-replication/peer/bucket-meta", b"/minio/admin/v3/site-replication/peer/bucket-meta"}


def deliveries(log: Path) -> int:
    count = 0
    with log.open("rb") as entries:
        for line in entries:
            match = REQUEST.match(line)
            if not match:
                raise ValueError("expected a Common or Combined access log")
            request = match[1].split()
            if len(request) < 2 or request[0] != b"PUT" or request[1].partition(b"?")[0] not in METADATA:
                continue
            if not 200 <= int(match[2]) < 300:
                raise ValueError("metadata delivery returned a non-success status")
            count += 1
    return count


def verify(previous: Path, replacement: Path) -> tuple[int, int]:
    if previous.samefile(replacement):
        raise ValueError("expected independent access logs")
    old, new = deliveries(previous), deliveries(replacement)
    if old != 1 or new < 2:
        raise ValueError(f"expected one in-flight PUT and a fresh replay, observed old={old} new={new}")
    return old, new


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: verify_management_rotation.py PREVIOUS_LOG REPLACEMENT_LOG")
    try:
        old_count, new_count = verify(Path(sys.argv[1]), Path(sys.argv[2]))
    except OSError:
        sys.exit("cannot read management access logs")
    except ValueError as exc:
        sys.exit(str(exc))
    print(f"metadata PUTs old={old_count} new={new_count}")
