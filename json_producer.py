import json
from producer import ProducerClass
import admin
import jsonschema

schema = {
    "title": "User",
    "type": "object",
    "properties": {
        "first_name": {"type": "string"},
        "middle_name": {"type": "string"},
        "last_name": {"type": "string"},
        "age": {"type": "integer", "minimum": 0}
    }
}


class User:
    def __init__(self, first_name, middle_name, last_name, age):
        self.first_name = first_name
        self.middle_name = middle_name
        self.last_name = last_name
        self.age = age


def user_to_dict(user):
    return {
        'first_name': user.first_name,
        'middle_name': user.middle_name,
        'last_name': user.last_name,
        'age': user.age
    }


class JSONProducerClass(ProducerClass):
    def __init__(self, bootstrap_server, topic):
        super().__init__(bootstrap_server, topic)
        self.value_serializer = lambda v: json.dumps(v)
        self.schema = schema  # Set the schema here

    def send_message(self, message):
        try:
            jsonschema.validate(message, self.schema)
            json_message = self.value_serializer(message)
            self.producer.produce(self.topic, json_message)
            print("Message sent")
        except jsonschema.exceptions.ValidationError as e:
            print(f"Validation Error: {e.message}")
        except Exception as e:
            print(f"Unexpected Error: {str(e)}")

    def commit(self):
        self.producer.flush()


if __name__ == '__main__':
    try:
        admin_instance = admin.Admin('localhost:9092')
        admin_instance.create_topic("test-topic")

        producer = JSONProducerClass('localhost:9092', "test-topic")

        while True:
            first_name = input("Enter your first name: ")
            middle_name = input("Enter your middle name: ")
            last_name = input("Enter your last name: ")
            try:
                age = int(input("Enter your age: "))
            except ValueError:
                print("Invalid age. Please enter a valid integer.")
                continue

            user = User(first_name, middle_name, last_name, age)
            producer.send_message(user_to_dict(user))

    except KeyboardInterrupt:
        print("Terminating the program gracefully.")
    except Exception as e:
        print(f"Unexpected error: {e}")

    producer.commit()