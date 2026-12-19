import os
import time

rate = max(1, int(os.environ.get("LINES_PER_SECOND", "200")))
pod_name = os.environ.get("POD_NAME", "unknown-pod")
interval = 1.0 / rate
sequence = 0
next_line = time.monotonic()
while True:
    print("benchmark-generator pod=%s sequence=%d" % (pod_name, sequence), flush=True)
    sequence += 1
    next_line += interval
    delay = next_line - time.monotonic()
    if delay > 0:
        time.sleep(delay)

