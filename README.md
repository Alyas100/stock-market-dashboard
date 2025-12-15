1.  define the docker compose using 3 services:
    -kafka
    -zookeeper (for managing nodes, act as leader to manage cluster)
    -kafka ui
    -postgre sql (used for historical naalysis later, complex queries for analyzing trends or comparison, backup, or reporting like daily/wekkly/montlyy from historical data)

2.  define the data schema for 3 stock source which are:
    -yahoo
    -alpha_vantage
    -simulated

3.  define the producer implementation (yahoo finance producer), which includes these companies symbol below:
    -'AAPL', 'GOOGL', 'MSFT', 'TSLA', 'AMZN'

4.  add simulated market producer

5.  add consumer with technican analysis

6.  add streamlit dashboard

7.  add feature implementation, 'Alert System with Email/SMS' under consumers

8.  add database integration (to connect and save data to postgre)

9.  HOW TO TEST:
    eg.
    -broker, which is a kafka server is listening on port that defined when command is run in the container
    -create 3 data streams, which by creating 'topics' in code
    -these 'topics' is used for producer to send messages which then will be read by consumer
    for example of these three topics:
    -raw_stock_data (For raw stock prices from producer → Has 4 partitions (high throughput))
    -processed_indicators (For analytics results (e.g., moving average) → 3 partitions)
    -alerts (For sending triggers (e.g., BUY / SELL signals) → 2 partitions)

    -Then for the consumer, i need to start consumers by executing any files under 'consumer' folder using python command

    -Then start dashboard (using streamlit command to execute app.py)

    ##TODO:

    2. add another 2 broker, jsut define it in docker compose file, for data replication, high availablity, and load distribution, and fault tolerance
    3.

    ## HOW app.py communicates with topic:

    Producer → raw_stock_data topic

    - in this case its either can be produced by simulated (fake one) for development purpose, or it can from yahoo or alpha vantage also. The data then will be produced into the topic as stated above, before consumed by below consumer.
      ↓

    Technical Indicators Consumer (separate process)

    - it consumes data from producer above by taking that topic, then applies various stock calculations, then after done it produces that calculated indicators (result) to 'processed_indicators' topic below. Then it also generate alerts based on the previous result or indicator and produce it into 'alerts' topic below

                  ↓ produces to

      processed_indicators topic + alerts topic

                  ↓

      Dashboard app.py (consumes from all 3 topics)

    - dashbaord needs again the 'raw stock data' topic altough it has been used before in previous phase is because of it need the data to displays price charts, show current price metrics and display raw movements all in visual in UI.

## steps to reproduce (testing)

# --START KAFKA CLUSTER

# Start Docker services

cd docker
docker-compose up -d

# Create topics

docker exec -it docker-kafka-1 kafka-topics --create \
 --topic raw_stock_data \
 --bootstrap-server localhost:9092 \
 --partitions 4 \
 --replication-factor 1

docker exec -it docker-kafka-1 kafka-topics --create \
 --topic processed_indicators \
 --bootstrap-server localhost:9092 \
 --partitions 3 \
 --replication-factor 1

docker exec -it docker-kafka-1 kafka-topics --create \
 --topic alerts \
 --bootstrap-server localhost:9092 \
 --partitions 2 \
 --replication-factor 1

docker exec -it docker-kafka-1 kafka-topics --create \
 --topic portfolio_updates \
 --bootstrap-server localhost:9092 \
 --partitions 2 \
 --replication-factor 1

docker exec -it docker-kafka-1 kafka-topics --create \
 --topic portfolio_summary \
 --bootstrap-server localhost:9092 \
 --partitions 1 \
 --replication-factor 1

# --START PRODUCERS

# Terminal 1

python producers/simulated_market_producer.py

# Terminal 2

python producers/yahoo_finance_producer.py

# --START CONSUMERS

# Terminal 3

python consumers/technical_indicators_consumer.py

# Terminal 4

python consumers/alert_notifier.py

# Terminal 5

python -m consumers.portfolio_tracker_consumer

# --START DASHBOARD

# Terminal 6

streamlit run dashboard/app.py
