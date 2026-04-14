import paho.mqtt.client as mqtt
import json
import time
import logging

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class MQTTClient:
    def __init__(self, broker_host="localhost", broker_port=1883, client_id=""):
        """Инициализация MQTT клиента"""
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.client_id = client_id or f"python_mqtt_client_{int(time.time())}"

        self.running = True  # Флаг для управления циклом
        
        # Создание клиента с правильной версией API
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
            client_id=self.client_id,
            protocol=mqtt.MQTTv311
        )

        # Установка логина и пароля
        self.client.username_pw_set(username='u_BJIUEH', password='jlNoV6gO')

        # Настройка callback функций
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect
        self.client.on_publish = self.on_publish
        self.client.on_subscribe = self.on_subscribe

        # Для хранения подписок (только точные совпадения)
        self.subscriptions = {}

    def on_connect(self, client, userdata, flags, rc, properties=None):
        """Callback при подключении к брокеру"""
        if rc == 0:
            logger.info(
                f"Успешное подключение к брокеру {self.broker_host}:{self.broker_port}")
            logger.info(f"Client ID: {self.client_id}")
            logger.info(f"Connection flags: {flags}")

            # Восстановление подписок после переподключения
            for topic, sub_info in self.subscriptions.items():
                client.subscribe(topic, sub_info['qos'])
                logger.info(f"Восстановлена подписка на топик: {topic}")
        else:
            error_codes = {
                1: "Неправильная версия протокола",
                2: "Недопустимый идентификатор клиента",
                3: "Сервер недоступен",
                4: "Неверное имя пользователя или пароль",
                5: "Не авторизован"
            }
            error_msg = error_codes.get(rc, f"Неизвестная ошибка (код: {rc})")
            logger.error(f"Ошибка подключения: {error_msg}")

    def on_disconnect(self, client, userdata, rc, properties=None):
        """Callback при отключении от брокера"""
        if rc != 0:
            logger.warning(
                f"Неожиданное отключение (код: {rc}). Попытка переподключения...")
        else:
            logger.info("Отключение от брокера")

    def on_message(self, client, userdata, msg):
        """Callback при получении сообщения - только точные совпадения"""
        try:
            # Декодирование payload
            payload = msg.payload.decode('utf-8')
            try:
                payload = json.loads(payload)
            except json.JSONDecodeError:
                pass  # Оставляем как строку

            logger.info(f"Получено сообщение:")
            logger.info(f"  Топик: {msg.topic}")
            logger.info(f"  QoS: {msg.qos}")
            logger.info(f"  Payload: {payload}")

            # Прямой поиск обработчика (только точное совпадение)
            sub_info = self.subscriptions.get(msg.topic)
            if sub_info and sub_info.get('handler'):
                sub_info['handler'](msg.topic, payload)
            else:
                logger.debug(f"Нет обработчика для топика {msg.topic}")

        except Exception as e:
            logger.error(f"Ошибка обработки сообщения: {e}")

    def on_publish(self, client, userdata, mid, properties=None):
        """Callback при публикации сообщения"""
        logger.debug(f"Сообщение опубликовано. MID: {mid}")

    def on_subscribe(self, client, userdata, mid, granted_qos, properties=None):
        """Callback при подписке на топик"""
        logger.info(f"Подписка подтверждена. MID: {mid}, QoS: {granted_qos}")

    def connect(self, keepalive=60):
        """Подключение к MQTT брокеру"""
        try:
            logger.info(f"Подключение к {self.broker_host}:{self.broker_port}")
            self.client.connect(self.broker_host, self.broker_port, keepalive)
            self.client.loop_start()
            time.sleep(0.5)  # Даем время на подключение
            return True
        except Exception as e:
            logger.error(f"Ошибка подключения: {e}")
            return False

    def subscribe(self, topic, qos=0, handler=None):
        """Подписка на топик (только точные совпадения, без wildcard)"""
        result = self.client.subscribe(topic, qos)
        self.subscriptions[topic] = {'qos': qos, 'handler': handler}
        logger.info(f"Подписка на топик: {topic} (QoS: {qos})")
        return result

    def unsubscribe(self, topic):
        """Отписка от топика"""
        result = self.client.unsubscribe(topic)
        if topic in self.subscriptions:
            del self.subscriptions[topic]
        logger.info(f"Отписка от топика: {topic}")
        return result

    def publish(self, topic, payload, qos=0, retain=False):
        """Публикация сообщения"""
        # Преобразование payload в JSON если это словарь
        if isinstance(payload, (dict, list)):
            payload = json.dumps(payload)

        result = self.client.publish(topic, payload, qos=qos, retain=retain)
        logger.info(f"Публикация в топик: {topic} -> {str(payload)[:50]}...")
        return result

    def disconnect(self):
        """Отключение от брокера"""
        self.client.loop_stop()
        self.client.disconnect()
        logger.info("Клиент отключен")
        
    def run_forever(self):
        """Запуск клиента в бесконечном режиме"""
        if self.connect():
            logger.info("=" * 60)
            logger.info("🚀 MQTT КЛИЕНТ ЗАПУЩЕН В БЕСКОНЕЧНОМ РЕЖИМЕ")
            logger.info("=" * 60)
            logger.info(f"📡 Брокер: {self.broker_host}:{self.broker_port}")
            logger.info(f"🆔 Client ID: {self.client_id}")
            logger.info(
                f"📋 Подписки: {', '.join(self.subscriptions.keys()) if self.subscriptions else 'нет'}")
            logger.info("=" * 60)
            logger.info("💡 Программа работает в бесконечном цикле")
            logger.info(
                "💡 Для остановки закройте окно терминала или завершите процесс")
            logger.info("=" * 60)

            # Бесконечный цикл
            while self.running:
                time.sleep(1)

                # Проверка соединения и автоматическое переподключение
                if not self.client.is_connected():
                    logger.warning(
                        "⚠️ Потеря соединения, попытка переподключения...")
                    try:
                        self.client.reconnect()
                        logger.info("✅ Переподключение успешно")
                    except Exception as e:
                        logger.error(f"❌ Ошибка переподключения: {e}")
                        time.sleep(5)

            self.disconnect()
        else:
            logger.error("❌ Не удалось запустить клиента")


def main():
    # Создание клиента
    mqtt_client = MQTTClient(
        broker_host="m8.wqtt.ru",
        broker_port=20606,
        client_id="my_python_client"
    )

    # Пользовательский обработчик сообщений
    def custom_handler(topic, payload):
        print(f"[CUSTOM] Топик: {topic}, Данные: {payload}")

    # Подключение
    if mqtt_client.connect():
        # Подписка на топики (только точные совпадения)
        # mqtt_client.subscribe("test/topic", qos=1, handler=custom_handler)
        # mqtt_client.subscribe("test/counter", qos=0, handler=custom_handler)
        # mqtt_client.subscribe("sensors/room1/temperature",
        #                       qos=0, handler=custom_handler)
        mqtt_client.subscribe("sensor/data",
                              qos=0, handler=custom_handler)


        # Небольшая пауза для установки подписок
        time.sleep(1)

        # Публикация сообщений
        # mqtt_client.publish("test/topic", "Hello MQTT!", qos=1)
        # mqtt_client.publish(
        #     "test/topic", {"message": "JSON data", "value": 42}, qos=1)
        # mqtt_client.publish("sensors/room1/temperature", "23.5", qos=0)

        # Публикация с задержкой
        # for i in range(3):
        #     mqtt_client.publish("test/counter", f"Count: {i}", qos=0)
        #     time.sleep(2)

        mqtt_client.run_forever()
        

      
    else:
        logger.error("Не удалось подключиться к брокеру")


if __name__ == "__main__":
    main()
