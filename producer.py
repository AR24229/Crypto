import time
import json
import requests
import urllib3
from kafka import KafkaProducer
from datetime import datetime

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

def serializer(message):
    return json.dumps(message).encode('utf-8')

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=serializer
)

coins = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT"]

def get_crypto_price(symbol):
    url = f"https://api.binance.com/api/v3/ticker/price?symbol={symbol}"
    try:
        response = requests.get(url, timeout=5, verify=False)
        if response.status_code == 200:
            data = response.json()
            return float(data['price'])
        return None
    except Exception:
        return None

def main():
    while True:
        for coin in coins:
            price = get_crypto_price(coin)
            if price:
                timestamp = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.%f')
                message = {
                    'symbol': coin,
                    'price_usd': price,
                    'timestamp': timestamp
                }
                producer.send('crypto-topic', message)
                print(f"Sent: {message}")
            time.sleep(0.2)
        time.sleep(5)

if __name__ == "__main__":
    main()