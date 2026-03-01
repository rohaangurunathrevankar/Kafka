from confluent_kafka import Producer
import admin


class ProducerClass:
    def __init__(self,bootstrap_server,topic):
        self.bootstrap_server = bootstrap_server
        self.topic = topic
        self.producer = Producer({'bootstrap.servers': self.bootstrap_server})

    def send_message(self,message):
        try:
            self.producer.produce(self.topic,message)
        except Exception as e:
            print(e)

    def commit(self):
        self.producer.flush()

if __name__ == '__main__':
    admin = admin.Admin('localhost:9092')
    admin.create_topic("test-topic")
    producer = ProducerClass('localhost:9092',"test-topic")
    try:
        while True:
            message=input("Enter the message:")
            producer.send_message(message)
    except Exception as e:
        print(e)
    producer.commit()






