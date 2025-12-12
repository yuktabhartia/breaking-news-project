import os
import json
import time
import logging
import hashlib
import requests
from datetime import datetime
from typing import Optional
from confluent_kafka import Consumer, KafkaError, KafkaException
import redis

# Configure logging
logging.basicConfig(
    level=logging.WARNING,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Configuration from environment variables
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'news-notifications')
KAFKA_GROUP_ID = os.getenv('KAFKA_GROUP_ID', 'breaking-news-consumers')
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', '6379'))
BREAKING_NEWS_TTL_SECONDS = int(os.getenv('BREAKING_NEWS_TTL_SECONDS', '3600'))
MODEL_SERVICE_URL = os.getenv('MODEL_SERVICE_URL', 'http://model:8000')


class BreakingNewsClassifier:
    """Classifier that calls the model service."""
    
    def __init__(self):
        self.classify_url = f"{MODEL_SERVICE_URL}/classify"
        self.health_url = f"{MODEL_SERVICE_URL}/health"
        logger.info(f"Classifier initialized - Model service: {MODEL_SERVICE_URL}")
        
        # Wait for model service to be ready
        self._wait_for_model_service()
    
    def _wait_for_model_service(self):
        """Wait for model service to be healthy."""
        logger.info("Waiting for model service to be ready...")
        for i in range(60):  # Wait up to 60 seconds
            try:
                response = requests.get(self.health_url, timeout=5)
                if response.status_code == 200:
                    data = response.json()
                    if data.get('model_loaded'):
                        logger.info("Model service is ready!")
                        return
            except:
                pass
            time.sleep(1)
        logger.warning("Model service may not be fully ready")
    
    def is_breaking(self, title: str, description: str = "") -> tuple[bool, str]:
        """Classify if news is breaking by calling model service."""
        text = title[:500]
        
        try:
            response = requests.post(
                self.classify_url,
                json={"text": text},
                timeout=30
            )
            
            if response.status_code != 200:
                logger.error(f"Model service error: {response.status_code}")
                return False, "error"
            
            result = response.json()
            is_breaking = result.get('is_breaking', False)
            confidence = result.get('confidence', 0.0)
            
            return is_breaking, f"{confidence:.2f}"
            
        except requests.exceptions.Timeout:
            logger.error("Model service timeout")
            return False, "timeout"
        except Exception as e:
            logger.error(f"Classification error: {e}")
            return False, "error"


class RedisStorage:
    """Handles storage and retrieval of breaking news in Redis."""
    
    def __init__(self, host: str, port: int, ttl_seconds: int):
        self.client = redis.Redis(host=host, port=port, decode_responses=True)
        self.ttl_seconds = ttl_seconds
        self.breaking_news_key = "breaking_news"
        self.news_prefix = "news:"
        
    def store_breaking_news(self, news_id: str, news_data: dict, matched_keywords: str):
        """Store a breaking news item in Redis."""
        title_hash = hashlib.md5(news_data['title'].encode()).hexdigest()[:8]
        unique_id = f"{news_id}_{title_hash}"
        
        news_key = f"{self.news_prefix}{unique_id}"
        news_record = {
            'id': unique_id,
            'title': news_data['title'],
            'description': news_data.get('description', ''),
            'link': news_data.get('link', ''),
            'source': news_data.get('source', 'Unknown'),
            'original_timestamp': news_data.get('timestamp', ''),
            'classified_at': datetime.utcnow().isoformat(),
            'matched_keywords': matched_keywords
        }
        
        pipe = self.client.pipeline()
        pipe.hset(news_key, mapping=news_record)
        pipe.expire(news_key, self.ttl_seconds)
        
        score = time.time()
        pipe.zadd(self.breaking_news_key, {unique_id: score})
        
        pipe.execute()
    
    def cleanup_expired(self):
        """Remove expired entries from the sorted set."""
        cutoff = time.time() - self.ttl_seconds
        self.client.zremrangebyscore(self.breaking_news_key, '-inf', cutoff)
    
    def get_stats(self) -> dict:
        """Get current statistics."""
        return {
            'active_breaking_news': self.client.zcard(self.breaking_news_key)
        }


def create_consumer() -> Consumer:
    """Create and configure Kafka consumer."""
    conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': KAFKA_GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 5000,
        'session.timeout.ms': 30000,
        'max.poll.interval.ms': 600000,  # 10 minutes for slow ML inference
    }
    
    return Consumer(conf)


def process_message(
    message_value: str,
    classifier: BreakingNewsClassifier,
    storage: RedisStorage
) -> bool:
    """Process a single news message."""
    try:
        news_data = json.loads(message_value)
        
        is_breaking, matched_keywords = classifier.is_breaking(
            news_data.get('title', ''),
            news_data.get('description', '')
        )
        
        if is_breaking:
            storage.store_breaking_news(
                news_data.get('id', 'unknown'),
                news_data,
                matched_keywords
            )
            return True
        
        return False
        
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse message: {e}")
        return False


def main():
    """Main entry point for the consumer service."""
    logger.info("=" * 50)
    logger.info("NEWS CONSUMER SERVICE STARTING")
    logger.info("=" * 50)
    logger.info(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Topic: {KAFKA_TOPIC}")
    logger.info(f"Consumer Group: {KAFKA_GROUP_ID}")
    logger.info(f"Redis: {REDIS_HOST}:{REDIS_PORT}")
    logger.info(f"TTL: {BREAKING_NEWS_TTL_SECONDS}s")
    
    # Wait for dependencies
    logger.info("Waiting for Kafka and Redis to be ready...")
    time.sleep(10)
    
    # Initialize components
    classifier = BreakingNewsClassifier()
    storage = RedisStorage(REDIS_HOST, REDIS_PORT, BREAKING_NEWS_TTL_SECONDS)
    consumer = create_consumer()
    
    # Subscribe to topic
    consumer.subscribe([KAFKA_TOPIC])
    logger.info(f"Subscribed to topic: {KAFKA_TOPIC}")
    logger.info("Waiting for messages...")
    
    # Metrics
    messages_processed = 0
    breaking_news_count = 0
    start_time = time.time()
    last_log_time = start_time
    last_cleanup_time = start_time
    
    try:
        while True:
            # Poll for messages
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                # No message, but keep running
                current_time = time.time()
                if current_time - last_log_time >= 60:
                    stats = storage.get_stats()
                    logger.info(f"Waiting... Processed: {messages_processed} | Breaking: {breaking_news_count} | Active: {stats['active_breaking_news']}")
                    last_log_time = current_time
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition, but keep running
                    continue
                elif msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logger.warning("Topic not available yet, waiting...")
                    time.sleep(2)
                    continue
                else:
                    raise KafkaException(msg.error())
            
            # Process message
            is_breaking = process_message(
                msg.value().decode('utf-8'),
                classifier,
                storage
            )
            
            messages_processed += 1
            if is_breaking:
                breaking_news_count += 1
            
            # Log progress every 10 messages
            if messages_processed % 10 == 0:
                stats = storage.get_stats()
                logger.info(
                    f"Processed: {messages_processed} | "
                    f"Breaking: {breaking_news_count} | "
                    f"Active: {stats['active_breaking_news']}"
                )
            
            # Cleanup expired entries every 60 seconds
            current_time = time.time()
            if current_time - last_cleanup_time >= 60:
                storage.cleanup_expired()
                last_cleanup_time = current_time
                
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        consumer.close()
        logger.info("Consumer shut down")


if __name__ == "__main__":
    main()
