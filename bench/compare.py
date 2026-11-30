"""Run from the crate root. The supplied validation archive is opened read-only."""

import argparse
import datetime
import gzip
import hashlib
import json
import os
import platform
import random
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def read(path):
    data = path.read_bytes()
    return json.loads(gzip.decompress(data) if path.suffix == ".gz" else data)


def run(args, stdin=b"", env=None, ok=(0,)):
    with (
        tempfile.TemporaryFile() as src,
        tempfile.TemporaryFile() as dst,
        tempfile.TemporaryFile() as err,
    ):
        src.write(stdin)
        src.seek(0)
        with tempfile.NamedTemporaryFile() as log:
            cmd = [
                sys.executable,
                str(Path(__file__).with_name("measure.py")),
                log.name,
                *args,
            ]
            status = subprocess.run(
                cmd, stdin=src, stdout=dst, stderr=err, env=env, check=False
            ).returncode
            if status not in ok:
                err.seek(0)
                raise RuntimeError(err.read().decode()[-2500:])
            dst.seek(0)
            return dst.read(), json.load(log)


def main():
    if not __debug__:
        raise RuntimeError(
            "Run without Python optimization so that oracle checks are active"
        )
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive", type=Path)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument(
        "--live",
        action="store_true",
        help="also perform a bounded set of public read-only measurements",
    )
    p.add_argument("--repeats", type=int, default=5)
    args = p.parse_args()
    if args.output.exists():
        p.error("Choose a new output file to preserve previous results.")
    a = args.archive.resolve()
    if args.output.resolve().is_relative_to(a):
        p.error("Output must be outside the read-only archive.")
    if args.repeats < 1:
        p.error("At least one repeat is required.")
    for line in (a / "CAPTURE.sha256").read_text().splitlines():
        digest, name = line.split("  ", 1)
        assert hashlib.sha256((a / name).read_bytes()).hexdigest() == digest, name
    cap = read(a / "data/osv.json.gz")
    pypi = read(a / "data/pypi-responses.json.gz")
    pyroot = "https://pypi.org"
    projects = {r["name"]: r["keys"] for r in read(a / "data/projects.json")}
    pooled = sorted(set().union(*map(set, projects.values())))
    release = sorted(set().union(*(r["keys"] for r in read(a / "data/release.json"))))
    versions = read(a / "raw/pypi.json")["selected"]
    pykeys = [[k, v] for k, vs in versions.items() for v in vs]
    native = read(a / "raw/native-pooled.json.gz")
    oracle = {}
    for src in native["results"]:
        for entry in src["packages"]:
            pkg = entry["package"]
            oracle[pkg["name"] + "@" + pkg["version"]] = sorted(
                v["id"] for v in entry.get("vulnerabilities", [])
            )
    with zipfile.ZipFile(a / "data/mirror/osv-scalibr/Go/all.zip") as z:
        docs = {k: json.loads(z.read(k + ".json")) for k in cap["docs"]}

    def lookup(query):
        return cap["summary"][query["package"]["name"] + "@" + query["version"]]

    seen = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def setup(self):
            super().setup()
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        def log_message(self, *unused):
            pass

        def send_obj(self, v):
            body = json.dumps(v, separators=(",", ":"), ensure_ascii=False).encode()
            etag = '"' + hashlib.sha256(body).hexdigest() + '"'
            if self.command == "GET" and self.headers.get("If-None-Match") == etag:
                seen.append((self.path, 0))
                self.send_response(304)
                self.send_header("ETag", etag)
                self.end_headers()
                return
            seen.append((self.path, len(body)))
            self.send_response(200)
            if self.command == "GET":
                self.send_header("ETag", etag)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            v = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path == "/v1/querybatch":
                self.send_obj({"results": [{"vulns": lookup(q)} for q in v["queries"]]})
            elif self.path == "/v1/query":
                self.send_obj({"vulns": [cap["docs"][r["id"]] for r in lookup(v)]})
            else:
                self.send_error(404)

        def do_GET(self):
            if self.path.startswith("/v1/vulns/"):
                self.send_obj(cap["docs"][self.path.split("/")[-1]])
            elif pyroot + self.path in pypi:
                self.send_obj(pypi[pyroot + self.path])
            else:
                self.send_error(404)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def task(keys, **extra):
        return dict(provider="osv", keys=[k.rsplit("@", 1) for k in keys], **extra)

    tasks = {name: task(keys) for name, keys in projects.items()}
    tasks.update(
        pooled=task(pooled),
        release=task(release),
        union=task(sorted(oracle)),
        pypi={"provider": "pypi", "keys": pykeys},
        pypi_bytes={"provider": "pypi", "keys": pykeys, "bytes_only": True},
    )
    rows = []

    def trial(name, mode, tasks, rep, live=False):
        before = len(seen)
        stdin = b"".join((json.dumps(t) + "\n").encode() for t in tasks)
        raw, res = run(
            [
                "target/release/examples/validation_driver",
                "live" if live else str(server.server_port),
                mode,
            ],
            stdin,
        )
        out = list(map(json.loads, raw.splitlines()))
        assert len(out) == len(tasks)
        stages = []
        for obj, t in zip(out, tasks):
            result = obj["result"]
            if t["provider"] == "osv":
                matches = {k: oracle[k] for n, v in t["keys"] for k in [n + "@" + v]}
                expect_docs = {
                    vid: docs[vid] for ids in matches.values() for vid in ids
                }
                expected = {
                    "matches": matches,
                    "documents": {} if t.get("ids") else expect_docs,
                }
            else:
                expected = {}
                for n, v in t["keys"]:
                    fs = pypi[f"{pyroot}/pypi/{n}/{v}/json"]["urls"]
                    expected[n + "@" + v] = sorted(
                        [
                            {
                                "filename": r["filename"],
                                "sha256": r["digests"]["sha256"],
                                "yanked": r["yanked"],
                            }
                            for r in fs
                        ],
                        key=lambda x: x["filename"],
                    )
            equal = result == expected
            if not live:
                assert equal, (name, mode)
            tr = obj["explain"]
            steps = tr["steps"]
            stages.append(
                {
                    "matched_archived_oracle": equal,
                    "elapsed_us": tr["elapsed_us"],
                    "planning_us": tr["planning_us"],
                    "cache_hits": tr["cache_hits"],
                    "http_requests": sum(s["io"]["requests"] for s in steps),
                    "bytes_in": sum(s["io"]["received_body_bytes"] for s in steps),
                    "bytes_out": sum(s["io"]["sent_body_bytes"] for s in steps),
                    "keys": len(t["keys"]),
                    "plan": steps,
                }
            )
        if not live:
            assert sum(s["http_requests"] for s in stages) == len(seen) - before
            assert sum(s["bytes_in"] for s in stages) == sum(
                x[1] for x in seen[before:]
            )
        rows.append(
            dict(
                input=name,
                mode=mode,
                source="live" if live else "loopback",
                rep=rep,
                stages=stages,
                **res,
            )
        )

    rng = random.Random(1729)
    try:
        for rep in range(args.repeats):
            pairs = [
                (n, m)
                for n in tasks
                for m in (
                    ["planned"]
                    if n.startswith("pypi") or n == "union"
                    else ["planned", "ordered", "id"]
                )
            ]
            rng.shuffle(pairs)
            for name, mode in pairs:
                trial(name, mode, [tasks[name]], rep)
            trial("pypi_conditional", "planned", [tasks["pypi"], tasks["pypi"]], rep)
            trial("pypi_deadline", "spaced", [tasks["pypi_bytes"]], rep)
            trial("pypi_learning", "optimistic-index", [tasks["pypi_bytes"]] * 2, rep)
            trial(
                "pooled_warm",
                "planned",
                [task(pooled, cached=True), task(pooled, cached=True)],
                rep,
            )
        if args.live:
            trial("coredns", "planned", [tasks["coredns"]], 0, live=True)
            trial("pypi", "planned", [tasks["pypi"], tasks["pypi"]], 0, live=True)
    finally:
        server.shutdown()
        server.server_close()
    mirror = []
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(
            os.environ,
            OSV_SCANNER_LOCAL_DB_CACHE_DIRECTORY=str(a / "data/mirror"),
            GOMAXPROCS="4",
            XDG_CACHE_HOME=tmp,
        )
        for live in [False, True] if args.live else [False]:
            native_args = [
                str(a / "tools/osv-scanner"),
                "scan",
                "source",
                "--no-resolve" if live else "--offline",
                "--all-packages",
                "--format",
                "json",
                "-L",
                str(a / "data/coredns.cdx.json"),
            ]
            body, metrics = run(native_args, env=env, ok=(0, 1))
            scanned = {
                r["package"]["name"] + "@" + r["package"]["version"]: r.get(
                    "vulnerabilities", []
                )
                for s in json.loads(body)["results"]
                for r in s["packages"]
            }
            matches = set(scanned) == set(projects["coredns"]) and all(
                sorted(v["id"] for v in vs) == oracle[k]
                and all(docs.get(v["id"]) == v for v in vs)
                for k, vs in scanned.items()
            )
            if not live:
                assert matches
            mirror.append(dict(live=live, matched_archived_oracle=matches, **metrics))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    out = {
        "created": datetime.datetime.now(datetime.UTC).isoformat(),
        "sources_sha256": {
            str(path): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(
                [
                    Path("Cargo.toml"),
                    Path("Cargo.lock"),
                    *Path("src").rglob("*.rs"),
                    *Path("bench").glob("*.rs"),
                    *Path("bench").glob("*.py"),
                ]
            )
        },
        "rust": subprocess.check_output(["rustc", "-V"], text=True).strip(),
        "platform": platform.platform(),
        "archive_index_sha256": hashlib.sha256(
            (a / "CAPTURE.sha256").read_bytes()
        ).hexdigest(),
        "rows": rows,
        "native_scanner": mirror,
        "archived_comparators": {
            "beam": read(a / "raw/beam.json"),
            "shared_baselines": read(a / "results/verified.json")["loopback_medians"][
                "tuned"
            ],
            "native_http2": read(a / "raw/native-wire.json"),
            "oracle": read(a / "results/manifest-plans.json"),
        },
    }
    args.output.write_text(json.dumps(out, separators=(",", ":")) + "\n")
    for name in ["coredns", "pooled", "pypi", "pypi_bytes", "release"]:
        sel = [
            r["stages"][0]
            for r in rows
            if r["source"] == "loopback"
            and r["mode"] == "planned"
            and r["input"] == name
        ]
        print(
            name,
            sel[0]["http_requests"],
            "requests; median query us",
            statistics.median(v["elapsed_us"] for v in sel),
        )


if __name__ == "__main__":
    main()
