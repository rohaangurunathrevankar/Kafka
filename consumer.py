from confluent_kafka import Consumer


class ConsumerClass:
    def __init__(self,bootstrap_server,topic,group_id):
        self.bootstrap_server=bootstrap_server
        self.group_id=group_id
        self.topic=topic
        self.consumer = Consumer({'bootstrap.servers': self.bootstrap_server,"group.id": self.group_id})

    def consumer_message(self):
        self.consumer.subscribe([self.topic])
        try:
            while True:
                msg=self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    print("Consumer error: {}".format(msg.error()))
                    continue
                print("Received message: {}".format(msg.value().decode('utf-8')))
        except KeyboardInterrupt:
            print("Stopping consumer")
        finally:
            self.consumer.close()

if __name__ == '__main__':
    bootstrap_server='localhost:9092'
    topic='test-topic'
    group_id='test-topic'
    consumer = ConsumerClass(bootstrap_server,topic,group_id)
    consumer.consumer_message()

