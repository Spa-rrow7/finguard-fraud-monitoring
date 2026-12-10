from confluent_kafka.admin import AdminClient, NewTopic


conf = {'bootstrap.servers': 'localhost:29092'}
admin_client = AdminClient(conf)

topics = [
    NewTopic("transactions.events", num_partitions=3, replication_factor=1),
    NewTopic("authorization.events", num_partitions=3, replication_factor=1),
    NewTopic("device.events", num_partitions=3, replication_factor=1)
]

fs = admin_client.create_topics(topics)
for topic, f in fs.items():
        try:
            f.result()
            print(f"Топик {topic} успешно создан")
        except Exception as e:
            print(f"Топик {topic} уже существует или ошибка {e}")

