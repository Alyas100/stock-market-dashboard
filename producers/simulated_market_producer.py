# producers/simulated_market_producer.py
import logging
import random
import json
from datetime import datetime, timedelta
from kafka import KafkaProducer
import asyncio
from common.schemas import StockData, StockSource

logger = logging.getLogger(__name__)

class SimulatedMarketProducer:
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.symbols = [
            {'symbol': 'AAPL', 'base_price': 175.0, 'volatility': 0.02},
            {'symbol': 'GOOGL', 'base_price': 135.0, 'volatility': 0.015},
            {'symbol': 'MSFT', 'base_price': 330.0, 'volatility': 0.018},
            {'symbol': 'TSLA', 'base_price': 240.0, 'volatility': 0.03},
            {'symbol': 'NVDA', 'base_price': 450.0, 'volatility': 0.025},
        ]
        
        # create instance of kafka Producer, which then connecting to a kafka cluster,
        # in a localhost port server
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        self.topic = 'raw_stock_data'
        self.current_prices = {s['symbol']: s['base_price'] for s in self.symbols}
        
    # this is just for simulating the movement of the chart gui as stock prices changes
    def generate_price_movement(self, symbol_info):
        """Generate realistic price movement using geometric Brownian motion"""
        symbol = symbol_info['symbol']
        volatility = symbol_info['volatility']
        
        # Geometric Brownian Motion simulation
        drift = 0.0001  # Small upward drift
        shock = random.gauss(0, 1)
        
        old_price = self.current_prices[symbol]
        new_price = old_price * (1 + drift + volatility * shock)
        
        # Ensure price stays positive
        new_price = max(new_price, 0.01)
        
        # Generate OHLC data
        change_percent = (new_price - old_price) / old_price
        high = old_price * (1 + abs(change_percent) * random.uniform(0.8, 1.2))
        low = old_price * (1 - abs(change_percent) * random.uniform(0.8, 1.2))
        
        # Ensure high > low
        high = max(high, new_price)
        low = min(low, new_price)
        
        volume = random.randint(1000000, 10000000)
        
        self.current_prices[symbol] = new_price
        
        return {
            'symbol': symbol,
            'open': old_price,
            'high': high,
            'low': low,
            'close': new_price,
            'volume': volume
        }
    
    async def produce_simulated_data(self, interval=5):
        """Produce simulated market data"""
        while True:
            timestamp = datetime.utcnow()
            
            for symbol_info in self.symbols:
                price_data = self.generate_price_movement(symbol_info)
                
                stock_data = StockData(
                    symbol=price_data['symbol'],
                    timestamp=timestamp,
                    open=price_data['open'],
                    high=price_data['high'],
                    low=price_data['low'],
                    close=price_data['close'],
                    volume=price_data['volume'],
                    source=StockSource.SIMULATED
                )
                
                # Convert to dict and serialize datetime
                data = stock_data.model_dump()
                data['timestamp'] = data['timestamp'].isoformat()
                
                # send message to a topic
                self.producer.send(
                    self.topic,
                    key=price_data['symbol'].encode(),
                    value=data
                )
            
            logger.info(f"Simulated data produced at {timestamp}")
            await asyncio.sleep(interval)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    producer = SimulatedMarketProducer()
    asyncio.run(producer.produce_simulated_data())