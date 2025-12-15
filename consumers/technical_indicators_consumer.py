# consumers/technical_indicators_consumer.py
import json
import numpy as np
from collections import deque
from kafka import KafkaConsumer
from common.schemas import TechnicalIndicators
import logging

logger = logging.getLogger(__name__)

class TechnicalIndicatorCalculator:
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.consumer = KafkaConsumer(
            'raw_stock_data',
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='technical-indicators-group',
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        # Store recent prices for each symbol
        self.price_history = {}
        self.max_history = 100
        
        # Producer for sending calculated indicators
        from kafka import KafkaProducer
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
    def calculate_sma(self, prices, period):
        """Calculate Simple Moving Average"""
        if len(prices) >= period:
            return sum(prices[-period:]) / period
        return None
    
    def calculate_ema(self, prices, period):
        """Calculate Exponential Moving Average"""
        if len(prices) >= period:
            multiplier = 2 / (period + 1)
            ema = prices[0]
            for price in prices[1:]:
                ema = (price - ema) * multiplier + ema
            return ema
        return None
    
    def calculate_rsi(self, prices, period=14):
        """Calculate Relative Strength Index"""
        if len(prices) < period + 1:
            return None
            
        deltas = np.diff(prices)
        seed = deltas[:period]
        up = seed[seed >= 0].sum() / period
        down = -seed[seed < 0].sum() / period
        rs = up / down if down != 0 else 0
        rsi = 100 - (100 / (1 + rs))
        
        for i in range(period, len(deltas)):
            delta = deltas[i]
            if delta > 0:
                upval = delta
                downval = 0
            else:
                upval = 0
                downval = -delta
                
            up = (up * (period - 1) + upval) / period
            down = (down * (period - 1) + downval) / period
            rs = up / down if down != 0 else 0
            rsi = 100 - (100 / (1 + rs))
        
        return rsi
    
    def calculate_macd(self, prices):
        """Calculate MACD"""
        if len(prices) >= 26:
            ema_12 = self.calculate_ema(prices, 12)
            ema_26 = self.calculate_ema(prices, 26)
            if ema_12 and ema_26:
                macd = ema_12 - ema_26
                # For signal line, we'd need more history
                return macd, None
        return None, None
    
    def calculate_bollinger_bands(self, prices, period=20):
        """Calculate Bollinger Bands"""
        if len(prices) >= period:
            sma = self.calculate_sma(prices, period)
            std = np.std(prices[-period:])
            upper = sma + (std * 2)
            lower = sma - (std * 2)
            return upper, lower, sma
        return None, None, None
    
    def process_stock_data(self, stock_data):
        """Process incoming stock data and calculate indicators"""
        symbol = stock_data['symbol']
        close_price = stock_data['close']
        
        # Initialize history for symbol if needed
        if symbol not in self.price_history:
            self.price_history[symbol] = deque(maxlen=self.max_history)
        
        # Add price to history
        self.price_history[symbol].append(close_price)
        prices = list(self.price_history[symbol])
        
        # Calculate indicators
        sma_20 = self.calculate_sma(prices, 20)
        sma_50 = self.calculate_sma(prices, 50)
        ema_12 = self.calculate_ema(prices, 12)
        ema_26 = self.calculate_ema(prices, 26)
        macd, macd_signal = self.calculate_macd(prices)
        rsi = self.calculate_rsi(prices)
        bb_upper, bb_lower, bb_middle = self.calculate_bollinger_bands(prices)
        
        # Calculate volatility (standard deviation of returns)
        if len(prices) >= 2:
            returns = np.diff(prices) / prices[:-1]
            volatility = np.std(returns) * np.sqrt(252)  # Annualized
        else:
            volatility = None
        
        # Create indicators object
        indicators = TechnicalIndicators(
            symbol=symbol,
            timestamp=stock_data['timestamp'],
            sma_20=sma_20,
            sma_50=sma_50,
            ema_12=ema_12,
            ema_26=ema_26,
            macd=macd,
            macd_signal=macd_signal,
            rsi=rsi,
            bollinger_upper=bb_upper,
            bollinger_lower=bb_lower,
            volatility=volatility
        )
        
        return indicators
    
    def run(self):
        """Main consumer loop"""
        logger.info("Starting Technical Indicator Consumer...")
        
        for message in self.consumer:
            try:
                stock_data = message.value
                indicators = self.process_stock_data(stock_data)
                
                # Convert to dict and serialize datetime
                indicators_data = indicators.model_dump()
                indicators_data['timestamp'] = indicators_data['timestamp'].isoformat()
                
                # Send to processed topic
                self.producer.send(
                    'processed_indicators',
                    key=indicators.symbol.encode(),
                    value=indicators_data
                )
                
                # Generate alerts based on indicators
                self.generate_alerts(indicators, stock_data)
                
                logger.debug(f"Processed indicators for {indicators.symbol}")
                
            except Exception as e:
                logger.error(f"Error processing message: {e}")
    
    def generate_alerts(self, indicators, stock_data):
        """Generate alerts based on technical indicators"""
        alerts = []
        
        # RSI alerts
        if indicators.rsi:
            if indicators.rsi > 70:
                alerts.append({
                    'type': 'technical_signal',
                    'message': f'{indicators.symbol}: RSI indicates overbought ({indicators.rsi:.2f})',
                    'priority': 'medium'
                })
            elif indicators.rsi < 30:
                alerts.append({
                    'type': 'technical_signal',
                    'message': f'{indicators.symbol}: RSI indicates oversold ({indicators.rsi:.2f})',
                    'priority': 'medium'
                })
        
        # Bollinger Band alerts
        if indicators.bollinger_upper and indicators.bollinger_lower:
            price = stock_data['close']
            if price > indicators.bollinger_upper:
                alerts.append({
                    'type': 'technical_signal',
                    'message': f'{indicators.symbol}: Price above upper Bollinger Band',
                    'priority': 'low'
                })
            elif price < indicators.bollinger_lower:
                alerts.append({
                    'type': 'technical_signal',
                    'message': f'{indicators.symbol}: Price below lower Bollinger Band',
                    'priority': 'low'
                })
        
        # Send alerts
        for alert in alerts:
            # Serialize indicator data
            indicator_dict = indicators.model_dump()
            indicator_dict['timestamp'] = indicator_dict['timestamp'].isoformat()
            
            alert_data = {
                'symbol': indicators.symbol,
                'timestamp': indicators.timestamp.isoformat(),
                'alert_type': alert['type'],
                'message': alert['message'],
                'priority': alert['priority'],
                'data': indicator_dict
            }
            self.producer.send('alerts', value=alert_data)

if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO)
    calculator = TechnicalIndicatorCalculator()
    calculator.run()