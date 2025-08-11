# config.py - Azure Event Hubs ayarları

# Azure Event Hubs bağlantı bilgileri
CONNECTION_STRING = "Endpoint=sb://sensor-data-eventhubs.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey="
EVENT_HUB_NAME = "sensor-data-hub"

# Sensör ayarları
SENSOR_TYPES = {
    "temperature": {"min": 18, "max": 35, "unit": "°C"},
    "humidity": {"min": 30, "max": 80, "unit": "%"},
    "pressure": {"min": 990, "max": 1030, "unit": "hPa"},
    "light": {"min": 100, "max": 1000, "unit": "lux"},
    "motion": {"min": 0, "max": 1, "unit": "detected"}
}

# Anomali eşikleri
ANOMALY_THRESHOLDS = {
    "temperature": {"min": 15, "max": 40},
    "humidity": {"min": 20, "max": 90},
    "pressure": {"min": 980, "max": 1040},
    "light": {"min": 50, "max": 1200},
    "motion": {"min": 0, "max": 1}
}

# Gönderim aralığı (saniye)
SEND_INTERVAL = 5