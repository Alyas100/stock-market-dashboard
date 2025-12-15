# producers/alpha_vantage_producer.py
import asyncio
import json
from datetime import datetime
from kafka import KafkaProducer
from alpha_vantage.timeseries import TimeSeries
from common.schemas import StockData, StockSource
import logging
import os
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class AlphaVantageProducer:
    def __init__(self, bootstrap_servers='localhost:9092', api_key=None, symbols=None):
        self.symbols = symbols or ['AAPL', 'GOOGL', 'MSFT', 'TSLA', 'AMZN']
        
        # Get API key from environment or parameter
        self.api_key = api_key or os.getenv('ALPHA_VANTAGE_API_KEY')
        if not self.api_key:
            raise ValueError("Alpha Vantage API key required. Set ALPHA_VANTAGE_API_KEY environment variable or pass api_key parameter")
        
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3
        )
        self.topic = 'raw_stock_data'
        
        # Initialize Alpha Vantage client
        self.ts = TimeSeries(key=self.api_key, output_format='json')
        
        # Rate limiting: Alpha Vantage free tier = 5 calls/minute
        self.call_delay = 12  # seconds between calls (5 per minute)
        
    def fetch_stock_data(self, symbol):
        """Fetch data from Alpha Vantage (using free tier endpoints)"""
        try:
            # Get daily data (FREE tier compatible)
            # For more frequent updates with free tier, use TIME_SERIES_INTRADAY_EXTENDED (CSV format)
            data, meta_data = self.ts.get_daily(symbol=symbol, outputsize='compact')
            
            if not data:
                logger.warning(f"No data returned for {symbol}")
                return None
            
            # Get the most recent data point
            latest_time = sorted(data.keys())[-1]
            latest = data[latest_time]
            
            # Parse the data - use current timestamp since daily data doesn't have exact time
            stock_data = StockData(
                symbol=symbol,
                timestamp=datetime.now(),  # Use current time for real-time feel
                open=float(latest['1. open']),
                high=float(latest['2. high']),
                low=float(latest['3. low']),
                close=float(latest['4. close']),
                volume=int(latest['5. volume']),
                source=StockSource.ALPHA_VANTAGE,
                raw_data={
                    'meta_data': meta_data,
                    'date': latest_time,  # Store actual date from API
                    'interval': 'daily'
                }
            )
            
            # Convert to dict and serialize datetime
            data_dict = stock_data.model_dump()
            data_dict['timestamp'] = data_dict['timestamp'].isoformat()
            
            return data_dict
            
        except Exception as e:
            logger.error(f"Error fetching data for {symbol}: {e}")
            return None
    
    async def produce_continuously(self, interval=60):
        """
        Continuously produce stock data at specified interval
        
        Note: Alpha Vantage free tier has limits:
        - 5 API calls per minute
        - 500 calls per day
        - Daily endpoint (not real-time intraday)
        
        With 5 symbols, full cycle takes ~60 seconds (5 symbols × 12s delay)
        """
        logger.info(f"Starting Alpha Vantage producer for symbols: {self.symbols}")
        logger.info(f"API call interval: {self.call_delay} seconds per symbol")
        logger.info(f"Full update cycle: ~{len(self.symbols) * self.call_delay} seconds")
        
        while True:
            logger.info("Starting new data fetch cycle...")
            
            for i, symbol in enumerate(self.symbols):
                data = self.fetch_stock_data(symbol)
                
                if data:
                    future = self.producer.send(
                        self.topic,
                        key=symbol.encode(),
                        value=data
                    )
                    # Add callbacks
                    future.add_callback(
                        lambda r: logger.info(
                            f"Sent {symbol} data to {r.topic}[{r.partition}] at offset {r.offset}"
                        )
                    )
                    future.add_errback(
                        lambda e: logger.error(f"Failed to send {symbol} data: {e}")
                    )
                    
                    logger.info(f"Fetched and sent data for {symbol} ({i+1}/{len(self.symbols)})")
                else:
                    logger.warning(f"Failed to fetch data for {symbol}")
                
                # Rate limiting: wait between calls
                if i < len(self.symbols) - 1:  # Don't wait after last symbol
                    logger.debug(f"Waiting {self.call_delay}s before next API call...")
                    await asyncio.sleep(self.call_delay)
            
            logger.info(f"Completed fetch cycle. Waiting {interval}s before next cycle...")
            await asyncio.sleep(interval)
    
    def run(self):
        """Run the producer"""
        asyncio.run(self.produce_continuously())

if __name__ == "__main__":
    # Example usage:
    # 1. Set environment variable: export ALPHA_VANTAGE_API_KEY=your_key_here
    # 2. Or pass directly: producer = AlphaVantageProducer(api_key='your_key_here')
    
    try:
        producer = AlphaVantageProducer()
        producer.run()
    except ValueError as e:
        logger.error(str(e))
        logger.info("Get your free API key at: https://www.alphavantage.co/support/#api-key")
