import logging
import os
from uuid import uuid4

from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringSerializer,
)


from admin import Admin
from producer import ProducerClass
from schema_client_registry import schemaClient
from confluent_kafka import KafkaException


class User:
    def __init__(
        self,
        user_id,
        first_name=None,
        middle_name=None,
        last_name=None,
        age=None,
        email=None,
    ):
        self.user_id = user_id
        self.first_name = first_name
        self.middle_name = middle_name
        self.last_name = last_name
        self.age = age
        self.email = email


def user_to_dict(user):
    """Return a dictionary representation of a User instance  for
    serialization."""
    return dict(
        first_name=user.first_name,
        middle_name=user.middle_name,
        last_name=user.last_name,
        age=user.age
    )





class AvroProducer(ProducerClass):
    def __init__(self, bootstrap_server, topic, schema_registry_client, schema_str):
        super().__init__(bootstrap_server, topic)
        self.schema_registry_client = schema_registry_client
        self.schema_str = schema_str
        # Note: AvroSerializer usually needs a to_dict function if passing objects,
        # but since you pass a dict directly in send_message, this is fine.
        self.value_serializer = AvroSerializer(schema_registry_client, schema_str)

    def send_message(self, message):
        try:
            # Create serialization context
            ctx = SerializationContext(self.topic, MessageField.VALUE)
            avro_byte_message = self.value_serializer(message, ctx)

            # Produce message
            self.producer.produce(topic=self.topic, value=avro_byte_message)

            # Serve delivery callbacks (Crucial for async producers)
            self.producer.poll(0)
            print(f"Message for {message['first_name']} queued...")
        except Exception as e:
            print(f"Unexpected Error: {str(e)}")



if __name__ == '__main__':
    # Configuration - Ensure these match your Docker 'external' listeners
    BOOTSTRAP_SERVER = "localhost:9092"
    SCHEMA_REGISTRY_URL = "http://localhost:8081"  # Added http://
    TOPIC = "test-topic"

    try:
        admin_instance = Admin(BOOTSTRAP_SERVER)
        admin_instance.create_topic(TOPIC)

        with open('schema.avsc', 'r') as f:
            avro_schema = f.read()

        # Initialize Schema Client
        schema_client = schemaClient(
            SCHEMA_REGISTRY_URL,
            TOPIC,
            avro_schema,
            "AVRO"
        )
        schema_client.register_schema()

        producer = AvroProducer(
            BOOTSTRAP_SERVER,
            TOPIC,
            schema_client.schema_client,
            avro_schema
        )

        print("Producer started. Press Ctrl+C to stop.")
        while True:
            first_name = input("Enter first name: ")
            middle_name = input("Enter middle name: ")
            last_name = input("Enter last name: ")
            try:
                age = int(input("Enter age: "))
            except ValueError:
                print("Invalid age. Please enter an integer.")
                continue

            user_data = {
                'first_name': first_name,
                'middle_name': middle_name,
                'last_name': last_name,
                'age': age
            }

            producer.send_message(user_data)

    except KeyboardInterrupt:
        print("\nFlushing messages and terminating...")
        producer.commit()  # Ensure final messages are sent
    except Exception as e:
        print(f"Unexpected error: {e}")