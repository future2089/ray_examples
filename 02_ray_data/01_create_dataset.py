"""
Ray Data: Creating Datasets
===========================
Ray Data provides distributed data loading, transformation, and shuffling.
"""

import ray
import numpy as np
import pandas as pd

ray.init(ignore_reinit_error=True)


# 1. From numpy arrays
ds = ray.data.from_numpy(np.asarray([1, 2, 3, 4, 5]))
print(f"1. From numpy: {ds.take_all()}")


# 2. From pandas DataFrame
df = pd.DataFrame({"col1": [1, 2, 3], "col2": ["a", "b", "c"]})
ds = ray.data.from_pandas(df)
print(f"2. From pandas: {ds.take_all()}")


# 3. From Python lists
ds = ray.data.from_items([{"x": i, "y": i * 2} for i in range(5)])
print(f"3. From items: {ds.take_all()}")


# 4. From parquet files (lazy)
ds = ray.data.read_parquet("example.parquet")
print(f"4. Read parquet (lazy): schema={ds.schema()}")


# 5. From CSV files (lazy)
ds = ray.data.read_csv("example.csv")
print(f"5. Read CSV (lazy): schema={ds.schema()}")


# 6. From JSON files (lazy)
ds = ray.data.read_json("example.json")
print(f"6. Read JSON (lazy): schema={ds.schema()}")


# 7. From text files
ds = ray.data.read_text("example.txt")
print(f"7. Read text: count={ds.count()}")


# 8. From images
ds = ray.data.read_images("images/")
print(f"8. Read images: count={ds.count()}")

ray.shutdown()
