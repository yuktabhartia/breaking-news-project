import os
import json
import time
import logging
from datetime import datetime, timedelta
import pandas as pd
from confluent_kafka import Producer
from dateutil import parser as date_parser

# Configure logging
logging.basicConfig(
    level=logging.WARNING,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)  # Keep our logs at INFO

# Configuration from environment variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'news-notifications')
NEWS_RATE_PER_SECOND = int(os.getenv('NEWS_RATE_PER_SECOND', '100'))
CSV_FILE_PATH = os.getenv('CSV_FILE_PATH', '/app/data.csv')


def delivery_report(err, msg):
    """Callback for message delivery reports."""
    if err is not None:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')


def load_and_filter_data(csv_path: str, days: int = 7) -> pd.DataFrame:
    """
    Load CSV and filter to specified number of days of data.
    
    Args:
        csv_path: Path to the CSV file
        days: Number of days of data to include
    
    Returns:
        Filtered DataFrame sorted by publication date
    """
    logger.info(f"Loading data from {csv_path}")
    
    # Load CSV
    df = pd.read_csv(csv_path)
    
    # Parse dates
    df['parsed_date'] = df['pubDate'].apply(lambda x: date_parser.parse(x))
    
    # Sort by date
    df = df.sort_values('parsed_date', ascending=True)
    
    # Get the date range
    max_date = df['parsed_date'].max()
    min_date_cutoff = max_date - timedelta(days=days)
    
    # Filter to one week
    df_filtered = df[df['parsed_date'] >= min_date_cutoff].copy()
    
    logger.info(f"Loaded {len(df_filtered)} news items from {min_date_cutoff} to {max_date}")
    
    return df_filtered


def create_producer() -> Producer:
    """Create and configure Kafka producer."""
    conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'news-producer',
        'acks': 'all',  # Wait for all replicas
        'retries': 3,
        'retry.backoff.ms': 1000,
    }
    
    return Producer(conf)


def produce_news(producer: Producer, df: pd.DataFrame):
    """
    Stream news items to Kafka topic.
    
    Args:
        producer: Kafka producer instance
        df: DataFrame containing news items
    """
    delay_between_messages = 1.0 / NEWS_RATE_PER_SECOND
    total_messages = len(df)
    
    logger.info(f"Starting to produce {total_messages} messages at {NEWS_RATE_PER_SECOND}/sec")
    
    start_time = time.time()
    messages_sent = 0
    
    for idx, row in df.iterrows():
        # Create message payload
        message = {
            'id': str(idx),
            'title': row['title'],
            'description': row.get('description', ''),
            'link': row.get('link', ''),
            'source': 'BBC News',
            'timestamp': row['parsed_date'].isoformat(),
            'ingested_at': datetime.utcnow().isoformat()
        }
        
        # Serialize to JSON
        message_json = json.dumps(message)
        
        # Produce message
        producer.produce(
            topic=KAFKA_TOPIC,
            key=message['id'].encode('utf-8'),
            value=message_json.encode('utf-8'),
            callback=delivery_report
        )
        
        messages_sent += 1
        
        # Poll to trigger delivery reports
        producer.poll(0)
        
        # Rate limiting
        time.sleep(delay_between_messages)
    
    # Wait for all messages to be delivered
    producer.flush()
    
    elapsed = time.time() - start_time
    logger.info(f"Completed: {messages_sent} messages in {elapsed:.1f}s")


def main():
    """Main entry point for the producer service."""
    logger.info("=" * 50)
    logger.info("NEWS PRODUCER SERVICE STARTING")
    logger.info("=" * 50)
    logger.info(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Topic: {KAFKA_TOPIC}")
    logger.info(f"Rate: {NEWS_RATE_PER_SECOND} messages/sec")
    
    # Wait for Kafka to be ready
    logger.info("Waiting for Kafka to be ready...")
    time.sleep(20)
    
    # Load data
    df = load_and_filter_data(CSV_FILE_PATH, days=7)
    
    # Create producer
    producer = create_producer()
    
    try:
        # Produce messages
        produce_news(producer, df)
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        producer.flush()
        logger.info("Producer shut down")


if __name__ == "__main__":
    main()
