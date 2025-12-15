#!/bin/bash

# Create directories
mkdir -p docker/kafka-config
mkdir -p producers
mkdir -p consumers
mkdir -p dashboard/components
mkdir -p common
mkdir -p tests

# Create files under docker
touch docker/docker-compose.yml
touch docker/kafka-config/.gitkeep

# Producers files
touch producers/yahoo_finance_producer.py
touch producers/alpha_vantage_producer.py
touch producers/simulated_market_producer.py
touch producers/producer_config.py

# Consumers files
touch consumers/technical_indicators_consumer.py
touch consumers/alert_generator_consumer.py
touch consumers/portfolio_tracker_consumer.py
touch consumers/consumer_config.py

# Dashboard files
touch dashboard/app.py
touch dashboard/components/charts.py
touch dashboard/components/alerts_panel.py
touch dashboard/components/portfolio_view.py
touch dashboard/utils.py

# Common files
touch common/schemas.py
touch common/constants.py
touch common/helpers.py

# Tests
touch tests/test_producers.py
touch tests/test_consumers.py

# Root-level files
touch requirements.txt
touch .env.example
touch README.md
touch docker-compose.yml

echo "✅ Project structure created successfully!"
