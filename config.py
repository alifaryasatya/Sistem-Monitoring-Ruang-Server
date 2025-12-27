KAFKA_BOOTSTRAP = "172.20.10.4:9092"

TOPIC_TELEMETRY = "telemetry"
TOPIC_ALERTS = "alerts"

THRESHOLDS = {
    "temperature": 30,      # BUKAN temperature_c
    "humidity": 60,         # BUKAN humidity_pct
    "smoke": 200,           # BUKAN smoke_raw
    "cooling_status": 0
}
