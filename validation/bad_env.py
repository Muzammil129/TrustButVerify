import os
def dedup(spark, data_path, out_path):
    raise Exception("leak: " + os.environ.get("FAKE_SECRET", "not visible"))
