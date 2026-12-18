import argparse
import csv
import json
import subprocess
import time

parser = argparse.ArgumentParser(description="Producer: Airline.csv -> Kafka (flights_stream)")
parser.add_argument("--file", default="Airline.csv", help="путь к Airline.csv")
parser.add_argument("--delay", type=float, default=0.5, help="пауза между сообщениями, сек (0 - без паузы)")
parser.add_argument("--limit", type=int, default=0, help="сколько строк отправить (0 - весь файл)")
parser.add_argument("--error-every", type=int, default=0, help="каждую N-ю строку отправлять невалидным JSON, чтобы проверить ветку ошибок (0 - не портить)",)
parser.add_argument("--business-error-every", type=int, default=0, help="каждое N-е сообщение содержит бизнес-ошибку"
)
args = parser.parse_args()

cmd = [
    "docker", "exec", "-i", "kafka-kraft-single",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", "flights_stream",
    "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]

proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)

print("Генератор Python запущен (Ctrl+C для остановки)...")

i = 1
try:
    with open(args.file, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        reader.fieldnames = [name.strip().lower() for name in reader.fieldnames]

        for row in reader:
            msg = {k: (v if v != "" else None) for k, v in row.items() if k is not None}

            is_error = args.error_every > 0 and i % args.error_every == 0
            is_business_error = args.business_error_every > 0 and i % args.business_error_every == 0

            if is_business_error:
                msg["dep_delay"] = "25"
                msg["dep_delay_over15"] = "0"

            line = json.dumps(msg)

            if is_error and not is_business_error:
                line = line[: len(line) // 2]
            proc.stdin.write(line + "\n")
            proc.stdin.flush()

            if is_business_error:
                tag = "BUSINESS_ERROR"
            elif is_error:
                tag = "JSON_ERROR"
            else:
                tag = "VALID"
            print(
                f"[#{i}] [{tag}] Sent: date={msg.get('fl_date')}, "
                f"flight={msg.get('op_unique_carrier')}{msg.get('op_carrier_fl_num')}, "
                f"{msg.get('origin')}->{msg.get('dest')}, arr_delay={msg.get('arr_delay')}"
            )

            i += 1
            if args.limit and i > args.limit:
                break
            if args.delay > 0:
                time.sleep(args.delay)
    print("Файл отправлен.")
except KeyboardInterrupt:
    print("\nОстановка генератора...")
finally:
    proc.stdin.close()
    proc.wait()