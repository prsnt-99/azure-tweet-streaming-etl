from confluent_kafka import Producer
import json, time, random, os
from dotenv import load_dotenv

load_dotenv()

conf = {
    'bootstrap.servers': os.getenv("KAFKA_BROKER"),
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': '$ConnectionString',
    'sasl.password': os.getenv("EVENT_HUB_CONN_STR"),
    'client.id': 'producer-1'
}

producer = Producer(conf)
topic = os.getenv("TOPIC_NAME")

users = ["john_doe", "data_guru", "ai_expert", "cloud_dev"]
hashtags = ["#AI", "#Azure", "#Kafka", "#Spark", "#BigData"]

positive_words = ["good", "great", "awesome", "amazing"]
negative_words = ["bad", "terrible", "worst", "poor"]

def generate_tweet():
    sentiment_type = random.choice(["positive", "negative", "neutral"])

    if sentiment_type == "positive":
        word = random.choice(positive_words)
    elif sentiment_type == "negative":
        word = random.choice(negative_words)
    else:
        word = "okay"

    hashtag = random.choice(hashtags)

    text = f"This is a {word} day working with {hashtag} and streaming data!"

    return {
        "user": random.choice(users),
        "text": text,
        "sentiment": sentiment_type,
        "timestamp": time.time()
    }

def delivery_report(err, msg):
    if err:
        print("❌ Failed:", err)
    else:
        print(f"✅ Sent to {msg.topic()}")

while True:
    tweet = generate_tweet()
    producer.produce(topic, json.dumps(tweet), callback=delivery_report)
    producer.flush()
    print("tweet sent:", tweet)
    time.sleep(2)