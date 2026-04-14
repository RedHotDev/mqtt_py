from fastapi import FastAPI, WebSocket
import paho.mqtt.client as mqtt
import asyncio
import json

# app = FastAPI()
clients = set()

# MQTT -> WebSocket


def on_message(client, userdata, msg):
    asyncio.create_task(broadcast(msg.topic, msg.payload.decode()))
    print("ssss")


async def broadcast(topic, payload):
    for ws in clients:
        try:
            await ws.send_json({"topic": topic, "payload": payload})
        except:
            pass
        

mqtt_client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
    client_id="111",
    protocol=mqtt.MQTTv311)
mqtt_client.username_pw_set(username='u_BJIUEH', password='jlNoV6gO')

mqtt_client.on_message = on_message
mqtt_client.connect("m8.wqtt.ru", 20606)
print("ssss")
mqtt_client.subscribe("#")
mqtt_client.loop_start()


# @app.websocket("/ws")
# async def ws(websocket: WebSocket):
#     await websocket.accept()
#     clients.add(websocket)
#     try:
#         while True:
#             await websocket.receive_text()
#     except:
#         clients.remove(websocket)
