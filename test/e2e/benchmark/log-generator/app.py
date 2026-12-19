import os
import time

rate = max(1, int(os.environ.get("LINES_PER_SECOND", "200")))
interval = 1.0 / rate
sequence = 0
next_line = time.monotonic()
while True:
    print("benchmark-generator sequence=%d" % sequence, flush=True)
    sequence += 1
    next_line += interval
    delay = next_line - time.monotonic()
    if delay > 0:
        time.sleep(delay)

