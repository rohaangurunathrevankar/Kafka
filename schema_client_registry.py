from confluent_kafka.schema_registry import SchemaRegistryClient,Schema
from confluent_kafka.schema_registry.error import SchemaRegistryError


class schemaClient:
    def __init__(self,schema_url,subject_name,schema_str,schema_type):
        self.schema_url=schema_url
        self.subject_name=subject_name
        self.schema_type=schema_type
        self.schema_str=schema_str
        self.schema_client = SchemaRegistryClient({"url":self.schema_url})
    def schema_exists_in_registry(self):
        try:
            self.schema_client.get_latest_version(self.subject_name)
            return True
        except SchemaRegistryError as s:
            print("Schema registry client failed to get latest version")
            return False
    def register_schema(self):
        if not self.schema_exists_in_registry():
            try:
                schema=Schema(self.schema_str,self.schema_type)
                self.schema_client.register_schema(self.subject_name,schema)
                print("Schema registered")
            except SchemaRegistryError as s:
                print("Schema registry client failed to register schema")


if __name__ == "__main__":
    topic = "test-topic"
    schema_type = "AVRO"
    schema_url = "http://localhost:8081"
    with open("schema.avsc","r") as json_schema:
        schema_str =json_schema.read()
    schema_client = schemaClient(schema_url,topic,schema_str,schema_type)
    schema_client.register_schema()