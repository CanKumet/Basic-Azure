# producer.py - Sensör veri gönderen

import asyncio
import json
import random
import time
from datetime import datetime
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub import EventData
from config import CONNECTION_STRING, EVENT_HUB_NAME, SENSOR_TYPES, SEND_INTERVAL


class SensorSimulator:
    def __init__(self):
        self.producer = EventHubProducerClient.from_connection_string(
            conn_str=CONNECTION_STRING,
            eventhub_name=EVENT_HUB_NAME
        )

    def generate_sensor_data(self, sensor_type, sensor_config):
        """Rastgele sensör verisi üret"""
        if sensor_type == "motion":
            # Hareket sensörü 0 veya 1 değer döner
            value = random.choice([0, 1])
        else:
            # Diğer sensörler için aralıkta rastgele değer
            value = round(random.uniform(
                sensor_config["min"],
                sensor_config["max"]
            ), 2)

        return {
            "sensor_id": f"{sensor_type}_001",
            "sensor_type": sensor_type,
            "value": value,
            "unit": sensor_config["unit"],
            "timestamp": datetime.now().isoformat(),
            "location": "Building_A_Floor_2"
        }

    async def send_sensor_data(self):
        """Tüm sensörlerden veri gönder"""
        try:
            # Event batch oluştur
            async with self.producer:
                event_data_batch = await self.producer.create_batch()

                # Her sensör türü için veri üret
                for sensor_type, config in SENSOR_TYPES.items():
                    sensor_data = self.generate_sensor_data(sensor_type, config)

                    # JSON formatına çevir
                    message = json.dumps(sensor_data)

                    # Batch'e ekle
                    event_data_batch.add(EventData(message))

                    print(f"📡 {sensor_type.upper()}: {sensor_data['value']} {sensor_data['unit']}")

                # Batch'i gönder
                await self.producer.send_batch(event_data_batch)
                print("✅ Veriler Event Hubs'a gönderildi!")
                print("-" * 50)

        except Exception as e:
            print(f"❌ Hata: {e}")

    async def start_simulation(self):
        """Simülasyonu başlat"""
        print("🚀 Sensör simülatörü başlatıldı...")
        print(f"📊 {len(SENSOR_TYPES)} sensör, {SEND_INTERVAL}s aralıklarla veri gönderiyor")
        print("=" * 50)

        while True:
            try:
                await self.send_sensor_data()
                await asyncio.sleep(SEND_INTERVAL)
            except KeyboardInterrupt:
                print("\n🛑 Simülatör durduruldu!")
                break
            except Exception as e:
                print(f"❌ Genel hata: {e}")
                await asyncio.sleep(SEND_INTERVAL)


# Ana çalışma fonksiyonu
async def main():
    simulator = SensorSimulator()
    await simulator.start_simulation()


if __name__ == "__main__":
    asyncio.run(main())