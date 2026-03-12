import pandas as pd
import dask.dataframe as dd
import time
import os

# ----------------------------
# إعدادات
# ----------------------------
file_path = "C:/Users/PC/Downloads/big data 2/archive (2)/full_data.csv"
chunksize = 200000
max_rows = 5000000   # عدد الصفوف التي سنعالجها فقط

print("=== TP02 Optimized Comparison ===\n")

# ----------------------------
# 1️⃣ Pandas + chunks
# ----------------------------
print("--- Pandas + chunks ---")

start = time.time()

output_pandas = "result_pandas_chunks.csv"

reader = pd.read_csv(file_path, chunksize=chunksize)

rows_processed = 0

for i, chunk in enumerate(reader):

    if rows_processed >= max_rows:
        break

    chunk = chunk.iloc[:max_rows - rows_processed]

    if i == 0:
        chunk.to_csv(output_pandas, index=False)
    else:
        chunk.to_csv(output_pandas, mode='a', header=False, index=False)

    rows_processed += len(chunk)

end = time.time()

time_pandas = end - start
size_pandas = os.path.getsize(output_pandas) / (1024**2)

print(f"Pandas chunks: rows={rows_processed}, time={time_pandas:.2f}s, size={size_pandas:.2f} MB")


# ----------------------------
# 2️⃣ Dask
# ----------------------------
print("\n--- Dask ---")

start = time.time()

df = dd.read_csv(file_path)

df_small = df.head(max_rows)

output_dask = "result_dask.csv"

df_small.to_csv(output_dask, index=False)

end = time.time()

time_dask = end - start
size_dask = os.path.getsize(output_dask) / (1024**2)

print(f"Dask: rows={len(df_small)}, time={time_dask:.2f}s, size={size_dask:.2f} MB")


# ----------------------------
# 3️⃣ Pandas + gzip
# ----------------------------
print("\n--- Pandas + gzip ---")

start = time.time()

output_gzip = "result_compressed.csv.gz"

reader = pd.read_csv(file_path, chunksize=chunksize)

rows_processed = 0

for i, chunk in enumerate(reader):

    if rows_processed >= max_rows:
        break

    chunk = chunk.iloc[:max_rows - rows_processed]

    if i == 0:
        chunk.to_csv(output_gzip, index=False, compression='gzip')
    else:
        chunk.to_csv(output_gzip, mode='a', header=False, index=False, compression='gzip')

    rows_processed += len(chunk)

end = time.time()

time_gzip = end - start
size_gzip = os.path.getsize(output_gzip) / (1024**2)

print(f"Pandas gzip: rows={rows_processed}, time={time_gzip:.2f}s, size={size_gzip:.2f} MB")


# ----------------------------
# Summary
# ----------------------------
print("\n=== Summary ===")

print(f"Pandas chunks : {time_pandas:.2f}s | {size_pandas:.2f} MB")
print(f"Dask          : {time_dask:.2f}s | {size_dask:.2f} MB")
print(f"Pandas + gzip : {time_gzip:.2f}s | {size_gzip:.2f} MB")