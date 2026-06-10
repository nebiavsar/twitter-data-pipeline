#!/usr/bin/env python3
"""
Kafka Producer for Twitter Data Streaming
Reads Tweets.csv and publishes messages to Kafka topic: tweets_topic
"""
import csv
import json
import time
import random
import sys
from kafka import KafkaProducer
from kafka.errors import KafkaError

def create_producer():
    """Create and return a Kafka producer"""
    max_retries = 30
    retry_delay = 5
    
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=['kafka:29092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3,
                max_in_flight_requests_per_connection=1,
                request_timeout_ms=30000
            )
            print("✓ Connected to Kafka broker")
            return producer
        except Exception as e:
            print(f"✗ Attempt {attempt + 1}/{max_retries} failed: {e}")
            if attempt < max_retries - 1:
                print(f"  Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                print("✗ Failed to connect to Kafka after all retries")
                raise

def parse_tweet(row):
    """Parse a CSV row into a tweet dictionary"""
    try:
        return {
            'tweet_id': row[0],
            'airline_sentiment': row[1],
            'airline_sentiment_confidence': float(row[2]) if row[2] else 0.0,
            'negativereason': row[3],
            'negativereason_confidence': float(row[4]) if row[4] else 0.0,
            'airline': row[5],
            'airline_sentiment_gold': row[6],
            'name': row[7],
            'negativereason_gold': row[8],
            'retweet_count': int(row[9]) if row[9] else 0,
            'text': row[10],
            'tweet_coord': row[11],
            'tweet_created': row[12],
            'tweet_location': row[13],
            'user_timezone': row[14]
        }
    except (IndexError, ValueError) as e:
        print(f"✗ Error parsing row: {e}")
        return None

def stream_tweets(csv_file, topic='tweets_topic', delay_range=(0.05, 0.2)):
    """Stream tweets from CSV to Kafka topic"""
    producer = create_producer()
    
    try:
        sent_count = 0
        error_count = 0
        
        with open(csv_file, 'r', encoding='utf-8') as f:
            reader = csv.reader(f)
            header = next(reader)  # Skip header
            print(f"✓ Opened CSV file: {csv_file}")
            print(f"✓ Streaming to topic: {topic}")
            print("-" * 60)
            
            for row in reader:
                tweet = parse_tweet(row)
                
                if tweet:
                    try:
                        # Send to Kafka
                        future = producer.send(topic, value=tweet)
                        # Wait for confirmation
                        record_metadata = future.get(timeout=10)
                        sent_count += 1
                        
                        if sent_count % 100 == 0:
                            print(f"✓ Sent {sent_count} tweets | Latest: [{tweet['airline']}] {tweet['airline_sentiment']}")
                        
                        # Simulate streaming delay (0.1 second)
                        time.sleep(0.1)
                        
                    except KafkaError as e:
                        error_count += 1
                        print(f"✗ Kafka error: {e}")
                else:
                    error_count += 1
        
        print("-" * 60)
        print(f"✓ Streaming completed!")
        print(f"  Total sent: {sent_count}")
        print(f"  Errors: {error_count}")
        
    except FileNotFoundError:
        print(f"✗ Error: File not found: {csv_file}")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n✗ Streaming interrupted by user")
    finally:
        producer.flush()
        producer.close()
        print("✓ Producer closed")

if __name__ == "__main__":
    csv_path = "/data/Tweets.csv"
    
    print("=" * 60)
    print("   Twitter Data Kafka Producer")
    print("=" * 60)
    print("   Sending rate: 1 tweet every 0.1 seconds (10 tweets/sec)")
    print("=" * 60)
    
    stream_tweets(csv_path, topic='tweets_topic', delay_range=(0.1, 0.1))
