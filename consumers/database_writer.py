# consumers/database_writer.py
import json
import logging
from kafka import KafkaConsumer
import psycopg2
from datetime import datetime

class DatabaseWriter:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'raw_stock_data',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='database-writer-group'
        )
        
        # PostgreSQL connection
        self.conn = psycopg2.connect(
            host="localhost",
            database="stockdb",
            user="stockuser",
            password="stockpass"
        )
        self.cursor = self.conn.cursor()
        
        # Create tables if they don't exist
        self.create_tables()
    
    def create_tables(self):
        """Create database tables"""
        self.cursor.execute("""
        CREATE TABLE IF NOT EXISTS stock_prices (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(10),
            timestamp TIMESTAMP,
            open DECIMAL(10, 2),
            high DECIMAL(10, 2),
            low DECIMAL(10, 2),
            close DECIMAL(10, 2),
            volume INTEGER,
            source VARCHAR(20),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)
        
        self.cursor.execute("""
        CREATE TABLE IF NOT EXISTS technical_indicators (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(10),
            timestamp TIMESTAMP,
            sma_20 DECIMAL(10, 2),
            sma_50 DECIMAL(10, 2),
            rsi DECIMAL(10, 2),
            macd DECIMAL(10, 2),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)
        
        self.conn.commit()
    
    def run(self):
        """Write data to database"""
        for message in self.consumer:
            data = message.value
            
            try:
                self.cursor.execute("""
                INSERT INTO stock_prices 
                (symbol, timestamp, open, high, low, close, volume, source)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    data['symbol'],
                    data['timestamp'],
                    data['open'],
                    data['high'],
                    data['low'],
                    data['close'],
                    data['volume'],
                    data['source']
                ))
                
                self.conn.commit()
                logging.info(f"Saved data for {data['symbol']} to database")
                
            except Exception as e:
                logging.error(f"Database error: {e}")
                self.conn.rollback()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    writer = DatabaseWriter()
    writer.run()