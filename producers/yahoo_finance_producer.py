# producers/yahoo_finance_producer.py
import yfinance as yf
import asyncio
import json
from datetime import datetime
from kafka import KafkaProducer
from common.schemas import StockData, StockSource
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class YahooFinanceProducer:
    def __init__(self, bootstrap_servers='localhost:9092', symbols=None):
        self.symbols = symbols or ['AAPL', 'GOOGL', 'MSFT', 'TSLA', 'AMZN']
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3
        )
        self.topic = 'raw_stock_data'
        
    def fetch_stock_data(self, symbol):
        """Fetch real-time data from Yahoo Finance"""
        try:
            stock = yf.Ticker(symbol)
            hist = stock.history(period='1d', interval='1m')
            
            if not hist.empty:
                latest = hist.iloc[-1]
                
                stock_data = StockData(
                    symbol=symbol,
                    open=float(latest['Open']),
                    high=float(latest['High']),
                    low=float(latest['Low']),
                    close=float(latest['Close']),
                    volume=int(latest['Volume']),
                    source=StockSource.YAHOO,
                    raw_data={
                        'dividends': stock.dividends[-1] if len(stock.dividends) > 0 else 0,
                        'splits': stock.splits[-1] if len(stock.splits) > 0 else 0
                    }
                )
                data = stock_data.model_dump()
                data['timestamp'] = data['timestamp'].isoformat() # convert datetime to string
                return data
        except Exception as e:
            logger.error(f"Error fetching data for {symbol}: {e}")
        return None
    
    async def produce_continuously(self, interval=60):
        """Continuously produce stock data at specified interval"""
        while True:
            for symbol in self.symbols:
                data = self.fetch_stock_data(symbol)
                if data:
                    future = self.producer.send(self.topic, key=symbol.encode(), value=data)
                    # Add callback for handling send results
                    future.add_callback(lambda r: logger.info(
                        f"Message sent to {r.topic} [{r.partition}] at offset {r.offset}"
                    ))
                    future.add_errback(lambda e: logger.error(f"Failed to send message: {e}"))
            
            logger.info(f"Produced data for {len(self.symbols)} symbols")
            await asyncio.sleep(interval)
    
    def run(self):
        """Run the producer"""
        asyncio.run(self.produce_continuously())

if __name__ == "__main__":
    producer = YahooFinanceProducer()
    producer.run()