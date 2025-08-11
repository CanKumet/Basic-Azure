# consumer.py - Veri alan ve anomali tespit eden

import asyncio
import json
from datetime import datetime
from azure.eventhub.aio import EventHubConsumerClient
from azure.eventhub.extensions.checkpointstoreblobaio import BlobCheckpointStore
from config import CONNECTION_STRING, EVENT_HUB_NAME, ANOMALY_THRESHOLDS


class SensorDataProcessor:
    def __init__(self):
        self.consumer = EventHubConsumerClient.from_connection_string(
            conn_str=CONNECTION_STRING,
            consumer_group="$Default",
            eventhub_name=EVENT_HUB_NAME
        )
        self.processed_count = 0
        self.anomaly_count = 0

    def check_anomaly(self, sensor_data):
        """Anomali kontrolü yap"""
        sensor_type = sensor_data.get("sensor_type")
        value = sensor_data.get("value")

        if sensor_type not in ANOMALY_THRESHOLDS:
            return False

        threshold = ANOMALY_THRESHOLDS[sensor_type]

        # Değer eşik değerlerin dışında mı?
        if value < threshold["min"] or value > threshold["max"]:
            return True

        return False

    def format_sensor_output(self, sensor_data, is_anomaly=False):
        """Sensör verisini güzel formatlayarak yazdır"""
        timestamp = datetime.fromisoformat(sensor_data["timestamp"].replace('Z', '+00:00'))
        formatted_time = timestamp.strftime("%H:%M:%S")

        sensor_type = sensor_data["sensor_type"].upper()
        value = sensor_data["value"]
        unit = sensor_data["unit"]
        location = sensor_data.get("location", "Unknown")

        # Anomali durumuna göre farklı gösterim
        if is_anomaly:
            print(f"🚨 ANOMALI [{formatted_time}] {sensor_type}: {value} {unit} (Konum: {location})")
            self.anomaly_count += 1
        else:
            print(f"📊 [{formatted_time}] {sensor_type}: {value} {unit} (Konum: {location})")

        self.processed_count += 1

    async def process_events(self, partition_context, event):
        """Gelen olayları işle"""
        try:
            # JSON verisini parse et
            event_data = json.loads(event.body_as_str(encoding='UTF-8'))

            # Anomali kontrolü
            is_anomaly = self.check_anomaly(event_data)

            # Veriyi formatla ve yazdır
            self.format_sensor_output(event_data, is_anomaly)

            # Checkpoint güncelle (veri işlendiğini işaretle)
            await partition_context.update_checkpoint(event)

        except json.JSONDecodeError:
            print("❌ JSON parse hatası!")
        except Exception as e:
            print(f"❌ Veri işleme hatası: {e}")

    def print_statistics(self):
        """İstatistikleri yazdır"""
        if self.processed_count > 0:
            anomaly_rate = (self.anomaly_count / self.processed_count) * 100
            print(f"\n📈 İSTATİSTİKLER:")
            print(f"   Toplam işlenen: {self.processed_count}")
            print(f"   Anomali sayısı: {self.anomaly_count}")
            print(f"   Anomali oranı: {anomaly_rate:.1f}%")
            print("-" * 40)

    async def start_consuming(self):
        """Veri almaya başla"""
        print("🎯 Sensör veri alıcısı başlatıldı...")
        print("📡 Event Hubs'tan veri bekleniyor...")
        print("=" * 50)

        try:
            async with self.consumer:
                await self.consumer.receive(
                    on_event=self.process_events,
                    starting_position="-1"  # En yeni verilerden başla
                )
        except KeyboardInterrupt:
            print("\n🛑 Veri alıcısı durduruldu!")
            self.print_statistics()
        except Exception as e:
            print(f"❌ Bağlantı hatası: {e}")


# Ana çalışma fonksiyonu
async def main():
    processor = SensorDataProcessor()
    await processor.start_consuming()


if __name__ == "__main__":
    asyncio.run(main())