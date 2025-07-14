from kafka import KafkaProducer
from faker import Faker
import json
import time
import logging
from datetime import datetime, timedelta

#  Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("RetailKafkaProducer")
today = datetime.today().date()

#  Faker instance
fake = Faker()

#  Kafka Producer setup
producer = KafkaProducer(
    bootstrap_servers='127.0.0.1:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    api_version=(3, 5, 1)
)

#  Continuously send fake sales data
try:
    logger.info("📡 Starting Kafka producer for topic 'sales_data'...")
    while True:
        sale = {
            "sale_id": fake.uuid4(),
            "customer_id": fake.random_int(1000, 1100),
            "store_id": fake.random_int(1, 5),
            "product_id": fake.random_int(100, 200),
            "price": round(fake.random_number(digits=4), 2),
            "timestamp": str(datetime.combine(today, fake.time_object()))
        }

        #  Send to Kafka
        try:
            producer.send("sales_stream", sale)
            logger.info(f" Sent: {sale}")
        except Exception as send_err:
            logger.error(f"  Failed to send message: {send_err}")

        time.sleep(2)

except KeyboardInterrupt:
    logger.info(" Keyboard interrupt received. Shutting down producer...")

finally:
    producer.flush()
    producer.close()
    logger.info("👋 Producer closed cleanly.")
