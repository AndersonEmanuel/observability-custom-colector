import os
import sys
import time

pod_name = os.environ.get("POD_NAME", "unknown-pod")
burst = int(os.environ.get("BURST_LINES", "0"))
if burst > 0:
    # A burst writes a fixed number of lines as fast as possible, then stays idle, so that the
    # benchmark measures how long each tool takes to deliver all of them.
    write = sys.stdout.write
    for sequence in range(burst):
        write("benchmark-generator pod=%s sequence=%d\n" % (pod_name, sequence))
    sys.stdout.flush()
    print("benchmark-generator pod=%s burst-written lines=%d" % (pod_name, burst), file=sys.stderr, flush=True)
    while True:
        time.sleep(3600)

rate = max(1, int(os.environ.get("LINES_PER_SECOND", "200")))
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
