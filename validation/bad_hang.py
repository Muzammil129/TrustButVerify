"""bad_hang.py - hangs while loading, before the box's own timer starts (tests the outside kill, S8.1-08)."""
import time
time.sleep(100000)

def dedup(spark, input_path, output_path):
    pass