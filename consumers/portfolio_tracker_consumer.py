# consumers/portfolio_tracker_consumer.py
import json
from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PortfolioTracker:
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.consumer = KafkaConsumer(
            'raw_stock_data',
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='portfolio-tracker-group',
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Portfolio holdings - in production this would come from a database
        self.portfolio = {
            'AAPL': {'shares': 10, 'avg_price': 170.0},
            'GOOGL': {'shares': 5, 'avg_price': 130.0},
            'MSFT': {'shares': 8, 'avg_price': 325.0}
        }
        
        # Track current prices
        self.current_prices = {}
        
    def calculate_portfolio_metrics(self, symbol, current_price):
        """Calculate portfolio metrics for a symbol"""
        if symbol not in self.portfolio:
            return None
        
        holding = self.portfolio[symbol]
        shares = holding['shares']
        avg_price = holding['avg_price']
        
        current_value = shares * current_price
        cost_basis = shares * avg_price
        pnl = current_value - cost_basis
        pnl_percent = (pnl / cost_basis) * 100 if cost_basis > 0 else 0
        
        return {
            'symbol': symbol,
            'shares': shares,
            'avg_price': avg_price,
            'current_price': current_price,
            'current_value': current_value,
            'cost_basis': cost_basis,
            'pnl': pnl,
            'pnl_percent': pnl_percent,
            'timestamp': datetime.utcnow().isoformat()
        }
    
    def calculate_total_portfolio(self):
        """Calculate total portfolio metrics"""
        total_value = 0
        total_cost = 0
        positions = []
        
        for symbol, holding in self.portfolio.items():
            if symbol in self.current_prices:
                current_price = self.current_prices[symbol]
                metrics = self.calculate_portfolio_metrics(symbol, current_price)
                if metrics:
                    positions.append(metrics)
                    total_value += metrics['current_value']
                    total_cost += metrics['cost_basis']
        
        total_pnl = total_value - total_cost
        total_pnl_percent = (total_pnl / total_cost) * 100 if total_cost > 0 else 0
        
        return {
            'total_value': total_value,
            'total_cost': total_cost,
            'total_pnl': total_pnl,
            'total_pnl_percent': total_pnl_percent,
            'positions': positions,
            'timestamp': datetime.utcnow().isoformat()
        }
    
    def run(self):
        """Main consumer loop"""
        logger.info("Starting Portfolio Tracker Consumer...")
        logger.info(f"Tracking portfolio: {list(self.portfolio.keys())}")
        
        for message in self.consumer:
            try:
                stock_data = message.value
                symbol = stock_data['symbol']
                current_price = stock_data['close']
                
                # Update current price
                self.current_prices[symbol] = current_price
                
                # Calculate metrics for this symbol if in portfolio
                if symbol in self.portfolio:
                    metrics = self.calculate_portfolio_metrics(symbol, current_price)
                    
                    if metrics:
                        # Send individual position update
                        self.producer.send(
                            'portfolio_updates',
                            key=symbol.encode(),
                            value=metrics
                        )
                        logger.info(f"Portfolio update for {symbol}: P&L ${metrics['pnl']:.2f} ({metrics['pnl_percent']:.2f}%)")
                
                # Calculate and send total portfolio metrics if we have all prices
                if all(s in self.current_prices for s in self.portfolio.keys()):
                    total_metrics = self.calculate_total_portfolio()
                    self.producer.send(
                        'portfolio_summary',
                        value=total_metrics
                    )
                    logger.debug(f"Total portfolio value: ${total_metrics['total_value']:.2f}")
                
            except Exception as e:
                logger.error(f"Error processing message: {e}")

if __name__ == "__main__":
    tracker = PortfolioTracker()
    tracker.run()
