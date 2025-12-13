import json
import os
from datetime import datetime
from websocket import WebSocketApp

OUTPUT_DIR = "stream_data"
os.makedirs(OUTPUT_DIR, exist_ok=True)

def on_message(ws, message):
    data = json.loads(message)
    record = {
        "symbol": data.get("s"),
        "price": float(data.get("p", 0.0)),
        "quantity": float(data.get("q", 0.0)),
        "trade_time": data.get("T"),      # epoch ms
        "is_buyer_maker": data.get("m"),
    }

    filename = datetime.utcnow().strftime("%Y%m%d_%H%M") + ".json"
    path = os.path.join(OUTPUT_DIR, filename)

    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")

    print("Wrote:", record)

def on_error(ws, error):
    print("WebSocket error:", error)

def on_close(ws, code, msg):
    print("WebSocket closed:", code, msg)

def on_open(ws):
    print("Connected to Binance stream")

if __name__ == "__main__":
    url = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    ws = WebSocketApp(url, on_open=on_open, on_message=on_message, on_error=on_error, on_close=on_close)
    ws.run_forever()
