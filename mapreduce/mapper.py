
#!/usr/bin/env python

import sys
import csv

for line in sys.stdin:
    try:
        row = next(csv.reader([line]))

        # Skip CSV header
        if row[0] == "EventId":
            continue

        weather_type = row[1].strip()

        if weather_type:
            print("%s\t1" % weather_type)

    except (IndexError, StopIteration):
        continue


