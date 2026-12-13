#!/usr/bin/env python

import sys

current_type = None
current_count = 0

for line in sys.stdin:
    weather_type, count = line.strip().split("\t")
    count = int(count)

    if current_type == weather_type:
        current_count += count

    else:
        if current_type is not None:
            print("%s\t%d" % (current_type, current_count))

        current_type = weather_type
        current_count = count

if current_type is not None:
    print("%s\t%d" % (current_type, current_count))

