import json
import time
from kafka import KafkaConsumer, KafkaProducer
import sys, os

# Import config dari root folder
sys.path.append(os.path.dirname(os.path.abspath(__file__)) + "/..")
from config import KAFKA_BOOTSTRAP, TOPIC_TELEMETRY, TOPIC_ALERTS, THRESHOLDS

# Kafka Consumer
consumer = KafkaConsumer(
    TOPIC_TELEMETRY,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="stream-processor-group"
)

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def check_thresholds(message):
    alerts = []

    # Ambil data payload dari producer
    t = message.get("temperature")
    h = message.get("humidity")
    smoke = message.get("smoke")
    cool = message.get("cooling_status")

    # Cek threshold sesuai key di THRESHOLDS (harus sama)
    if "temperature" in THRESHOLDS:
        if t is not None and t > THRESHOLDS["temperature"]:
            alerts.append(("OVERHEAT", f"Temperature {t}°C > {THRESHOLDS['temperature']}°C"))

    if "humidity" in THRESHOLDS:
        if h is not None and h > THRESHOLDS["humidity"]:
            alerts.append(("HIGH_HUMIDITY", f"Humidity {h}% > {THRESHOLDS['humidity']}%"))

    if "smoke" in THRESHOLDS:
        if smoke is not None and smoke > THRESHOLDS["smoke"]:
            alerts.append(("SMOKE_DETECTED", f"Smoke reading {smoke} > {THRESHOLDS['smoke']}"))

    if "cooling_status" in THRESHOLDS:
        if cool is not None and cool == THRESHOLDS["cooling_status"]:
            alerts.append(("COOLING_FAILURE", f"Cooling status={cool}"))

    return alerts

def run():
    print("Stream processor started")
    for msg in consumer:
        data = msg.value

        alerts = check_thresholds(data)

        if alerts:
            for code, reason in alerts:
                alert = {
                    "alert_code": code,
                    "reason": reason,
                    "telemetry": data,
                    "timestamp": time.time()
                }

                print("Raising alert:", alert)
                producer.send(TOPIC_ALERTS, value=alert)
                producer.flush()

if __name__ == "__main__":
    run()
