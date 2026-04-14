from fastapi import FastAPI, WebSocket
from fastapi.responses import HTMLResponse
import paho.mqtt.client as mqtt
import asyncio
import json
import uvicorn

app = FastAPI()
clients = set()

# Получаем event loop основного потока
main_loop = None


@app.on_event("startup")
async def startup_event():
    global main_loop
    main_loop = asyncio.get_running_loop()
    print(f"✅ Event loop получен: {main_loop}")

# MQTT -> WebSocket


def on_message(client, userdata, msg):
    """Callback при получении MQTT сообщения (выполняется в потоке MQTT)"""
    try:
        # Пробуем декодировать как JSON
        try:
            payload = json.loads(msg.payload.decode())
        except:
            payload = msg.payload.decode()

        print(f"MQTT получено: {msg.topic} -> {payload}")

        # Отправляем в основной event loop
        if main_loop and main_loop.is_running():
            asyncio.run_coroutine_threadsafe(
                broadcast(msg.topic, payload),
                main_loop
            )
        else:
            print("Event loop не доступен")

    except Exception as e:
        print(f"Ошибка в on_message: {e}")


async def broadcast(topic, payload):
    """Отправить сообщение всем подключенным WebSocket клиентам"""
    if not clients:
        return

    for ws in list(clients):  # Используем list() для безопасной итерации
        try:
            await ws.send_json({"topic": topic, "payload": payload})
        except Exception as e:
            print(f"Ошибка отправки клиенту: {e}")

# Настройка MQTT клиента
mqtt_client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
    client_id="111",
    protocol=mqtt.MQTTv311
)

mqtt_client.username_pw_set(username='u_BJIUEH', password='jlNoV6gO')
mqtt_client.on_message = on_message

# Подключение к MQTT брокеру
try:
    mqtt_client.connect("m8.wqtt.ru", 20606)
    print("✅ MQTT подключен к m8.wqtt.ru:20606")
    mqtt_client.subscribe("#")
    print("📡 Подписка на все топики (#)")
    mqtt_client.loop_start()
    print("🔄 MQTT цикл запущен")
except Exception as e:
    print(f"❌ Ошибка подключения MQTT: {e}")


@app.on_event("shutdown")
async def shutdown_event():
    """Остановка MQTT при завершении FastAPI"""
    print("👋 Остановка MQTT...")
    mqtt_client.loop_stop()
    mqtt_client.disconnect()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket эндпоинт для клиентов"""
    await websocket.accept()
    clients.add(websocket)
    print(f"WebSocket клиент подключен. Всего: {len(clients)}")

    try:
        while True:
            # Ожидаем сообщения от клиента
            data = await websocket.receive_text()
            print(f"Получено от клиента: {data}")

            # Обработка команд от клиента
            try:
                command = json.loads(data)
                if command.get("type") == "publish":
                    topic = command.get("topic")
                    payload = command.get("payload")
                    mqtt_client.publish(topic, json.dumps(payload))
                    print(f"Опубликовано в MQTT: {topic} -> {payload}")
            except:
                pass

    except Exception as e:
        print(f"WebSocket ошибка: {e}")
    finally:
        clients.discard(websocket)
        print(f"WebSocket клиент отключен. Осталось: {len(clients)}")


@app.get("/")
async def get_root():
    """Главная страница с простым клиентом"""
    return HTMLResponse("""
    <!DOCTYPE html>
    <html>
    <head>
        <title>MQTT Monitor</title>
        <style>
            body { font-family: monospace; margin: 20px; background: #1e1e1e; color: #d4d4d4; }
            #log { background: #1e1e1e; padding: 10px; height: 70vh; overflow-y: auto; border: 1px solid #333; }
            .topic { color: #4ec9b0; }
            .time { color: #6a9955; }
            .payload { color: #ce9178; }
            .status { padding: 10px; margin-bottom: 10px; border-radius: 5px; }
            .connected { background: #0a4a0a; color: #0f0; }
            .disconnected { background: #4a0a0a; color: #f00; }
            button { background: #007acc; color: white; border: none; padding: 10px 20px; margin: 5px; cursor: pointer; }
            button:hover { background: #005a9e; }
            input { padding: 10px; margin: 5px; width: 300px; }
        </style>
    </head>
    <body>
        <h2>📡 MQTT WebSocket Monitor</h2>
        <div id="status" class="status disconnected">🔴 Отключен</div>
        <div>
            <button onclick="connect()">🔌 Подключиться</button>
            <button onclick="clearLog()">🗑️ Очистить</button>
            <button onclick="disconnect()">❌ Отключиться</button>
        </div>
        <div id="log"></div>
        
        <script>
            let ws = null;
            
            function connect() {
                if (ws && ws.readyState === WebSocket.OPEN) return;
                
                ws = new WebSocket(`ws://${window.location.host}/ws`);
                
                ws.onopen = () => {
                    document.getElementById('status').innerHTML = '🟢 Подключен';
                    document.getElementById('status').className = 'status connected';
                    addMessage('System', 'Connected to WebSocket');
                };
                
                ws.onmessage = (event) => {
                    const data = JSON.parse(event.data);
                    addMessage(data.topic, data.payload);
                };
                
                ws.onclose = () => {
                    document.getElementById('status').innerHTML = '🔴 Отключен';
                    document.getElementById('status').className = 'status disconnected';
                    addMessage('System', 'Disconnected');
                };
                
                ws.onerror = () => {
                    addMessage('Error', 'WebSocket error occurred');
                };
            }
            
            function disconnect() {
                if (ws) {
                    ws.close();
                    ws = null;
                }
            }
            
            function addMessage(topic, payload) {
                const log = document.getElementById('log');
                const time = new Date().toLocaleTimeString();
                const payloadStr = typeof payload === 'object' ? JSON.stringify(payload) : payload;
                
                log.innerHTML += `<div>
                    <span class="time">[${time}]</span>
                    <span class="topic">${escapeHtml(topic)}</span>
                    <span class="payload"> → ${escapeHtml(payloadStr)}</span>
                </div>`;
                log.scrollTop = log.scrollHeight;
                
                // Ограничиваем количество сообщений
                if (log.children.length > 500) {
                    log.removeChild(log.children[0]);
                }
            }
            
            function clearLog() {
                document.getElementById('log').innerHTML = '';
            }
            
            function escapeHtml(text) {
                const div = document.createElement('div');
                div.textContent = text;
                return div.innerHTML;
            }
            
            // Автоподключение
            connect();
        </script>
    </body>
    </html>
    """)


@app.get("/stats")
async def get_stats():
    """Статистика подключений"""
    return {
        "websocket_clients": len(clients),
        "mqtt_connected": mqtt_client.is_connected()
    }

if __name__ == "__main__":
    print("=" * 50)
    print("🚀 Запуск FastAPI сервера")
    print("📡 WebSocket: ws://localhost:8000/ws")
    print("🌐 Web интерфейс: http://localhost:8000")
    print("=" * 50)
    uvicorn.run(app, host="0.0.0.0", port=8000)
