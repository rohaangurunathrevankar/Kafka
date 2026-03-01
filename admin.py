from confluent_kafka.admin import AdminClient

class Admin:
    def __init__(self, bootstrap_server):
        self.bootstrap_server = bootstrap_server
        self.admin=AdminClient({'bootstrap.servers': self.bootstrap_server})

    def topic_exists(self, topic):
        all_topics=self.admin.list_topics()
        return topic in all_topics.topics.keys()

    def create_topic(self, topic):
        if not self.topic_exists(topic):
            self.admin.create_topics([topic])
            print('Created topic {}'.format(topic))
        else:
            print('Topic {} already exists'.format(topic))