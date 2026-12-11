"""Sample host-wide paging and load without walking the process table."""
import json
import os
import subprocess
import time

COUNTERS = ('Pageins', 'Pageouts', 'Swapins', 'Swapouts', 'Compressions', 'Decompressions',
            'Pages occupied by compressor', 'Pages free')

while True:
    sample = {'epoch_us': time.time_ns() // 1000, 'load_1_5_15': os.getloadavg(),
              'page_size': os.sysconf('SC_PAGESIZE')}
    try:
        output = subprocess.check_output(('/usr/bin/vm_stat',), text=True, timeout=3)
        for line in output.splitlines():
            name, _, value = line.partition(':')
            if name in COUNTERS:
                sample[name] = int(value.strip().removesuffix('.'))
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        sample['error'] = type(error).__name__
    print(json.dumps(sample), flush=True)
    time.sleep(10)
