"""A small fresh parent keeps the fixture process's pre-exec RSS out of child rusage."""

import json
import os
import subprocess
import sys
import time

target, *args = sys.argv[1:]
start = time.monotonic()
child = subprocess.Popen(args)
_, status, usage = os.wait4(child.pid, 0)
child.returncode = os.waitstatus_to_exitcode(status)
with open(target, "w") as f:
    json.dump(
        {
            "process_ms": (time.monotonic() - start) * 1000,
            "cpu_ms": (usage.ru_stime + usage.ru_utime) * 1000,
            "peak_rss_kib": usage.ru_maxrss,
        },
        f,
    )
sys.exit(child.returncode)
