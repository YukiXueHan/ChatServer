import os
import pandas as pd
import matplotlib.pyplot as plt

RESULTS_DIR = "results"

csv_files = [f for f in os.listdir(RESULTS_DIR) if f.endswith(".csv")]
if not csv_files:
    raise FileNotFoundError("No CSV files found in results folder.")

room_throughput = {}

for csv_file in csv_files:
    path = os.path.join(RESULTS_DIR, csv_file)
    df = pd.read_csv(path)

    df = df[df['statusCode'] == 'OK']

    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df.set_index('timestamp', inplace=True)

    throughput = df['messageType'].resample('10S').count() / 10.0  # messages/sec

    room_throughput[csv_file] = throughput

plt.figure(figsize=(14, 7))
for room, ts in room_throughput.items():
    plt.plot(ts.index, ts.values, label=room.replace(".csv", ""))

plt.title("ChatFlow Throughput per Room Over Time (messages/sec, 10s bucket)")
plt.xlabel("Time")
plt.ylabel("Throughput (msg/s)")
plt.legend()
plt.grid(True)
plt.tight_layout()
plt.show()

all_throughput = sum(ts for ts in room_throughput.values())

plt.figure(figsize=(14, 7))
plt.plot(all_throughput.index, all_throughput.values, color='red', marker='o')
plt.title("ChatFlow Total Throughput Over Time (messages/sec, 10s bucket)")
plt.xlabel("Time")
plt.ylabel("Throughput (msg/s)")
plt.grid(True)
plt.tight_layout()
plt.show()
