# dashboard/app.py
import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from datetime import datetime, timedelta
import json
from kafka import KafkaConsumer
import threading
import queue
import time

# Page configuration
st.set_page_config(
    page_title="Real-Time Stock Market Dashboard",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        color: #1E3A8A;
        text-align: center;
        margin-bottom: 2rem;
    }
    .metric-card {
        background-color: #F3F4F6;
        padding: 1rem;
        border-radius: 0.5rem;
        border-left: 4px solid #3B82F6;
    }
    .alert-high {
        background-color: #FEE2E2;
        border-left-color: #DC2626;
    }
    .alert-medium {
        background-color: #FEF3C7;
        border-left-color: #D97706;
    }
</style>
""", unsafe_allow_html=True)

class KafkaDataFetcher:
    def __init__(self):
        self.stock_data = {}
        self.indicators = {}
        self.alerts = []
        self.portfolio_positions = {}
        self.portfolio_summary = None
        self.data_queue = queue.Queue()
        self.source_filter = "All Sources"
        
    def start_consumers(self):
        """Start Kafka consumers in separate threads"""
        # Consumer for stock data
        threading.Thread(target=self.consume_stock_data, daemon=True).start()
        # Consumer for indicators
        threading.Thread(target=self.consume_indicators, daemon=True).start()
        # Consumer for alerts
        threading.Thread(target=self.consume_alerts, daemon=True).start()
        # Consumer for portfolio updates
        threading.Thread(target=self.consume_portfolio_updates, daemon=True).start()
        # Consumer for portfolio summary
        threading.Thread(target=self.consume_portfolio_summary, daemon=True).start()
    
    def consume_stock_data(self):
        consumer = KafkaConsumer(
            'raw_stock_data',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        for message in consumer:
            data = message.value
            symbol = data['symbol']
            
            if symbol not in self.stock_data:
                self.stock_data[symbol] = []
            
            self.stock_data[symbol].append(data)
            
            # Keep only last 100 data points
            if len(self.stock_data[symbol]) > 100:
                self.stock_data[symbol] = self.stock_data[symbol][-100:]
    
    def consume_indicators(self):
        consumer = KafkaConsumer(
            'processed_indicators',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        for message in consumer:
            data = message.value
            symbol = data['symbol']
            self.indicators[symbol] = data
    
    def consume_alerts(self):
        consumer = KafkaConsumer(
            'alerts',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        for message in consumer:
            alert = message.value
            self.alerts.append(alert)
            
            # Keep only last 50 alerts
            if len(self.alerts) > 50:
                self.alerts = self.alerts[-50:]
    
    def consume_portfolio_updates(self):
        consumer = KafkaConsumer(
            'portfolio_updates',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        for message in consumer:
            data = message.value
            symbol = data['symbol']
            self.portfolio_positions[symbol] = data
    
    def consume_portfolio_summary(self):
        consumer = KafkaConsumer(
            'portfolio_summary',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        for message in consumer:
            self.portfolio_summary = message.value

def create_price_chart(symbol, stock_data, source_filter="All Sources"):
    print('stock data:',stock_data)
    """Create OHLC candlestick chart"""
    if symbol not in stock_data or len(stock_data[symbol]) < 2:
        return None
    
    df = pd.DataFrame(stock_data[symbol])
    
    # Filter by source if not "All Sources"
    if source_filter != "All Sources":
        source_map = {
            "Simulated Data": "simulated",
            "Yahoo Finance": "yahoo_finance",
            "Alpha Vantage": "alpha_vantage"
        }
        df = df[df['source'] == source_map.get(source_filter, "simulated")]
    
    if len(df) < 2:
        return None
    
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df = df.sort_values('timestamp')
    
    fig = go.Figure(data=[
        go.Candlestick(
            x=df['timestamp'],
            open=df['open'],
            high=df['high'],
            low=df['low'],
            close=df['close'],
            name=symbol
        )
    ])
    
    fig.update_layout(
        title=f"{symbol} - Price Chart",
        xaxis_title="Time",
        yaxis_title="Price (USD)",
        template="plotly_white",
        height=400
    )
    
    return fig

def create_technical_chart(symbol, stock_data, indicators, source_filter="All Sources"):
    """Create chart with technical indicators"""
    if symbol not in stock_data or symbol not in indicators:
        return None
    
    df = pd.DataFrame(stock_data[symbol])
    
    # Filter by source if not "All Sources"
    if source_filter != "All Sources":
        source_map = {
            "Simulated Data": "simulated",
            "Yahoo Finance": "yahoo_finance",
            "Alpha Vantage": "alpha_vantage"
        }
        df = df[df['source'] == source_map.get(source_filter, "simulated")]
    
    if len(df) < 2:
        return None
    
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df = df.sort_values('timestamp')
    
    fig = make_subplots(
        rows=3, cols=1,
        shared_xaxes=True,
        vertical_spacing=0.05,
        row_heights=[0.6, 0.2, 0.2],
        subplot_titles=(f"{symbol} Price", "RSI", "MACD")
    )
    
    # Price with Bollinger Bands
    fig.add_trace(
        go.Scatter(x=df['timestamp'], y=df['close'], name="Price", line=dict(color='blue')),
        row=1, col=1
    )
    
    # Add Bollinger Bands if available
    if 'bollinger_upper' in indicators[symbol] and indicators[symbol]['bollinger_upper']:
        fig.add_trace(
            go.Scatter(
                x=[df['timestamp'].iloc[-1]],
                y=[indicators[symbol]['bollinger_upper']],
                name="BB Upper",
                mode='markers',
                marker=dict(color='red', size=10)
            ),
            row=1, col=1
        )
    
    # RSI
    if 'rsi' in indicators[symbol] and indicators[symbol]['rsi']:
        fig.add_trace(
            go.Scatter(
                x=[df['timestamp'].iloc[-1]],
                y=[indicators[symbol]['rsi']],
                name="RSI",
                mode='lines+markers',
                line=dict(color='orange')
            ),
            row=2, col=1
        )
        
        # Add RSI levels
        fig.add_hline(y=70, line_dash="dash", line_color="red", row=2, col=1)
        fig.add_hline(y=30, line_dash="dash", line_color="green", row=2, col=1)
    
    # MACD
    if 'macd' in indicators[symbol] and indicators[symbol]['macd']:
        fig.add_trace(
            go.Scatter(
                x=[df['timestamp'].iloc[-1]],
                y=[indicators[symbol]['macd']],
                name="MACD",
                line=dict(color='purple')
            ),
            row=3, col=1
        )
    
    fig.update_layout(height=600, showlegend=True)
    fig.update_xaxes(rangeslider_visible=False)
    
    return fig

def main():
    # Initialize Kafka data fetcher
    if 'kafka_fetcher' not in st.session_state:
        st.session_state.kafka_fetcher = KafkaDataFetcher()
        st.session_state.kafka_fetcher.start_consumers()
    
    # Title
    st.markdown('<h1 class="main-header">📈 Real-Time Stock Market Dashboard</h1>', unsafe_allow_html=True)
    
    # Sidebar
    with st.sidebar:
        st.header("Dashboard Controls")
        
        # Data source filter
        source_filter = st.selectbox(
            "Data Source",
            ["All Sources", "Simulated Data", "Yahoo Finance", "Alpha Vantage"],
            index=0,
            help="Filter data by producer source"
        )
        st.session_state.kafka_fetcher.source_filter = source_filter
        
        # Symbol selection
        symbols = list(st.session_state.kafka_fetcher.stock_data.keys())
        selected_symbol = st.selectbox(
            "Select Stock Symbol",
            symbols if symbols else ["AAPL", "GOOGL", "MSFT", "TSLA", "AMZN"],
            index=0
        )
        
        # Time range selection
        time_range = st.select_slider(
            "Time Range",
            options=["5m", "15m", "30m", "1h", "4h", "1d"],
            value="1h"
        )
        
        
        # Alert settings
        st.subheader("Alert Settings")
        price_threshold = st.number_input("Price Alert Threshold (%)", value=5.0, min_value=0.1, max_value=50.0)
        enable_alerts = st.checkbox("Enable Email Alerts", value=False)
        
        if enable_alerts:
            email = st.text_input("Email Address")
        
        st.divider()
        
        # System status
        st.subheader("System Status")
        col1, col2 = st.columns(2)
        with col1:
            st.metric("Active Symbols", len(symbols))
        with col2:
            st.metric("Total Alerts", len(st.session_state.kafka_fetcher.alerts))
    
    # Main dashboard layout
    col1, col2, col3 = st.columns(3)
    
    with col1:
        if selected_symbol in st.session_state.kafka_fetcher.stock_data:
            # Filter by source before getting latest data
            symbol_data = st.session_state.kafka_fetcher.stock_data[selected_symbol]
            
            if source_filter != "All Sources":
                source_map = {
                    "Simulated Data": "simulated",
                    "Yahoo Finance": "yahoo_finance",
                    "Alpha Vantage": "alpha_vantage"
                }
                filtered_data = [d for d in symbol_data if d.get('source') == source_map.get(source_filter, "simulated")]
            else:
                filtered_data = symbol_data
            
            if filtered_data:
                latest_data = filtered_data[-1]
                st.metric(
                    f"{selected_symbol} Price",
                    f"${latest_data['close']:.2f}",
                    delta=f"${latest_data['close'] - latest_data['open']:.2f}"
                )
    
    with col2:
        if selected_symbol in st.session_state.kafka_fetcher.indicators:
            indicators = st.session_state.kafka_fetcher.indicators[selected_symbol]
            if indicators.get('rsi'):
                rsi_color = "red" if indicators['rsi'] > 70 else "green" if indicators['rsi'] < 30 else "gray"
                st.metric("RSI", f"{indicators['rsi']:.2f}", delta_color="off")
    
    # TODO: LATER ENABLE THIS BACK WHEN PRESENTING
    # with col3:
    #     st.metric("Market Status", "🟢 Open" if 9 <= datetime.now().hour < 16 else "🔴 Closed")
    
    # Charts
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Price Chart")
        price_chart = create_price_chart(
            selected_symbol, 
            st.session_state.kafka_fetcher.stock_data,
            st.session_state.kafka_fetcher.source_filter
        )
        print(price_chart)
        if price_chart:
            st.plotly_chart(price_chart, use_container_width=True)
        else:
            st.info(f"No data available for {selected_symbol} with selected source filter")
    
    with col2:
        st.subheader("Technical Analysis")
        tech_chart = create_technical_chart(
            selected_symbol,
            st.session_state.kafka_fetcher.stock_data,
            st.session_state.kafka_fetcher.indicators,
            st.session_state.kafka_fetcher.source_filter
        )
        if tech_chart:
            st.plotly_chart(tech_chart, use_container_width=True)
    
    # Alerts Panel
    st.subheader("Recent Alerts")
    
    alerts_df = pd.DataFrame(st.session_state.kafka_fetcher.alerts)
    if not alerts_df.empty:
        alerts_df['timestamp'] = pd.to_datetime(alerts_df['timestamp'])
        alerts_df = alerts_df.sort_values('timestamp', ascending=False).head(10)
        
        for _, alert in alerts_df.iterrows():
            alert_class = "alert-high" if alert['priority'] == 'high' else "alert-medium"
            st.markdown(f"""
            <div class="metric-card {alert_class}">
                <strong>{alert['symbol']}</strong> - {alert['alert_type'].replace('_', ' ').title()}<br>
                {alert['message']}<br>
                <small>{alert['timestamp'].strftime('%Y-%m-%d %H:%M:%S')} | Priority: {alert['priority']}</small>
            </div>
            """, unsafe_allow_html=True)
            st.write("")
    else:
        st.info("No alerts generated yet")
    
    # Portfolio Section
    with st.expander("Portfolio Tracker"):
        portfolio_positions = st.session_state.kafka_fetcher.portfolio_positions
        portfolio_summary = st.session_state.kafka_fetcher.portfolio_summary
        
        if portfolio_positions:
            portfolio_cols = st.columns(4)
            
            # Display individual positions
            for i, (symbol, position) in enumerate(portfolio_positions.items()):
                with portfolio_cols[i % 4]:
                    st.metric(
                        symbol,
                        f"${position['current_value']:.2f}",
                        f"{position['pnl_percent']:.2f}%",
                        help=f"Shares: {position['shares']} | Avg Price: ${position['avg_price']:.2f}"
                    )
            
            # Display total portfolio metrics
            if portfolio_summary:
                st.divider()
                col1, col2, col3 = st.columns(3)
                with col1:
                    st.metric("Total Cost", f"${portfolio_summary['total_cost']:.2f}")
                with col2:
                    st.metric("Current Value", f"${portfolio_summary['total_value']:.2f}")
                with col3:
                    st.metric(
                        "Total P&L", 
                        f"${portfolio_summary['total_pnl']:.2f}", 
                        f"{portfolio_summary['total_pnl_percent']:.2f}%"
                    )
        else:
            st.info("No portfolio data available. Make sure the portfolio tracker consumer is running.")
    
    # Auto-refresh
    st.markdown("---")
    refresh_interval = st.slider("Refresh interval (seconds)", 1, 10, 5)
    if st.button("Refresh Now"):
        st.rerun()
    
    # Auto-refresh logic
    time.sleep(refresh_interval)
    st.rerun()

if __name__ == "__main__":
    main()