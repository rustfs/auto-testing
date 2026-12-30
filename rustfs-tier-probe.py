#!/usr/bin/env python3
"""TIER-113. Drop the first probe DELETE before it reaches the isolated target."""

import http.client
import ipaddress
import json
import os
import re
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit


class ProbeHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        # Never record signed requests or their headers.
        pass

    def guarded(self, path):
        server = self.server
        if server.key != path.path:
            return False
        versions = parse_qs(path.query, keep_blank_values=True).get("versionId")
        if server.version:
            return versions == [server.version]
        return (versions is None and bool(server.etag)
                and self.headers.get("If-Match") == server.etag)

    def relay(self):
        self.connection.settimeout(10)
        server = self.server
        path = urlsplit(self.path)
        bucket = "/" + server.bucket
        probe = re.fullmatch(re.escape(bucket) + r"/fresh/rustfs-tier-probe-[a-f0-9-]+", path.path)
        if (path.scheme or path.netloc or not self.headers.get("Authorization")
                or self.headers.get("Transfer-Encoding")
                or not (probe or (self.command in ("GET", "HEAD") and path.path in (bucket, bucket + "/")))):
            self.send_error(403)
            return
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 <= length <= 4096:
            self.send_error(413)
            return
        data = self.rfile.read(length)
        if self.command == "DELETE" and not server.blocked:
            server.blocked = True
            self.send_response(503)
            self.send_header("Content-Type", "application/xml")
            self.end_headers()
            print(json.dumps({"blocked": True, "guarded": self.guarded(path)}), flush=True)
            self.wfile.write(b"<Error><Code>ServiceUnavailable</Code></Error>")
            return

        conn = http.client.HTTPConnection(server.target.hostname, server.target.port, timeout=10)
        try:
            # Preserve the signed Host, range, conditional header and raw version selector.
            headers = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "expect")}
            conn.request(self.command, self.path, body=data, headers=headers)
            response = conn.getresponse()
            body = response.read()
            self.send_response_only(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ("connection", "transfer-encoding", "content-length"):
                    self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if probe and self.command == "PUT":
                server.key = path.path
                server.version = response.getheader("x-amz-version-id")
                server.etag = response.getheader("ETag")
                print(json.dumps({"op": "PUT", "status": response.status}), flush=True)
            if self.command == "DELETE":
                print(json.dumps({"op": "DELETE", "status": response.status,
                                  "guarded": self.guarded(path)}), flush=True)
            self.wfile.write(body)
        finally:
            conn.close()

    do_GET = do_HEAD = do_PUT = do_DELETE = relay


if __name__ == "__main__":
    bind, endpoint, bucket = sys.argv[1:]
    target = urlsplit(endpoint)
    if target.scheme != "http" or not target.hostname or not ipaddress.ip_address(bind).is_private:
        sys.exit("TIER-113 requires a private test listener and an HTTP target")
    parent = os.getppid()
    with HTTPServer((bind, 19999), ProbeHandler) as server:
        server.timeout = 1
        server.bucket = bucket
        server.target = target
        server.key = server.version = server.etag = None
        server.blocked = False
        print(json.dumps({"ready": True}), flush=True)
        while os.getppid() == parent:
            server.handle_request()
