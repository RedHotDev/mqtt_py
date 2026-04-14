import paho.mqtt.client as mqtt
import json
import time
import logging
import signal
import sys
from datetime import datetime
import random

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SimpleMQTTPublisher:
    def __init__(self, broker_host="m8.wqtt.ru", broker_port=20606):
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.running = True

        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
            client_id=f"publisher_{int(time.time())}"
        )

        self.client.username_pw_set(username='u_BJIUEH', password='jlNoV6gO')
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect

        signal.signal(signal.SIGINT, self.signal_handler)

    def signal_handler(self, sig, frame):
        logger.info("\nОстановка...")
        self.running = False
        self.client.disconnect()
        sys.exit(0)

    def on_connect(self, client, userdata, flags, rc, properties=None):
        if rc == 0:
            logger.info("Подключено к брокеру")
        else:
            logger.error(f"Ошибка подключения: {rc}")

    def on_disconnect(self, client, userdata, rc, properties=None):
        logger.info("Отключено")

    def connect(self):
        try:
            self.client.connect(self.broker_host, self.broker_port, 60)
            self.client.loop_start()
            return True
        except Exception as e:
            logger.error(f"Ошибка: {e}")
            return False

    def publish_message(self):
        """Отправка одного сообщения"""
        message = {
            "timestamp": datetime.now().isoformat(),
            "value": random.randint(1, 100),
            "sensor_id": "sensor_01"
        }

        topic = "sensor/data"
        payload = json.dumps(message)

        self.client.publish(topic, payload, qos=1)
        logger.info(f"Отправлено: {topic} -> {payload}")

    def run(self):
        if self.connect():
            logger.info("Начинаю отправку сообщений каждые 10 секунд...")

            while self.running:
                self.publish_message()
                time.sleep(10)  # Ждем 10 секунд
        else:
            logger.error("Не удалось подключиться")


if __name__ == "__main__":
    publisher = SimpleMQTTPublisher()
    publisher.run()
