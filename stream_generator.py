#!/usr/bin/env python3
import csv
import json
import subprocess
import sys

limit = int(sys.argv[1]) if len(sys.argv) > 1 else 100
start = int(sys.argv[2]) if len(sys.argv) > 2 else 0

cmd = [
    "docker", "exec", "-i", "kafka-kraft-single",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", "azure_stream",
    "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]

sent = 0

try:
    with (
        open("data/Azure.csv", encoding="utf-8", newline="") as file,
        subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True) as proc,
    ):
        reader = csv.DictReader(file)

        for i, msg in enumerate(reader, 1):
            if i <= start:
                continue
            if sent >= limit:
                break

            if i % 25 == 0:
                line = '{"datetime":'
            else:
                if i % 10 == 0:
                    msg["age"] = "-1"

                line = json.dumps(msg)

            proc.stdin.write(line + "\n")
            sent += 1

except BrokenPipeError:
    raise SystemExit("Kafka Producer закрыл канал до окончания передачи")
except KeyboardInterrupt:
    print("\nОстановка генератора...")
    sys.exit(130)

if proc.returncode != 0:
    raise SystemExit(f"Ошибка Kafka Producer (код {proc.returncode})")

print(f"Передано продюсеру: {sent} сообщений")
