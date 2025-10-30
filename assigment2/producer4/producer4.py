import os
import time
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
import random
  
def gerar_power():
    while True:
        valor_gerado = round(random.normalvariate(media_power, std_power), 2) 
        valor = max(min(valor_gerado, power_range[1]), power_range[0])
        timestamp = time.time_ns()
        field_name = "power_usage"
        mensagem = f"{nome_topico}  {field_name}={valor} {timestamp}".encode('utf-8')
        producer.send(nome_topico, mensagem)
        producer.flush()
        print(f"Mensagem enviada: {mensagem.decode('utf-8')}")
        time.sleep(20)

if __name__ == "__main__":
    media_power = float(os.getenv('MEAN_POWER'))
    std_power = float(os.getenv('STD_POWER'))
    nome_topico = os.getenv('TOPIC_NAME')
    power_range = (100, 2000)
    producer = KafkaProducer(bootstrap_servers='kafka:9092')
    print("Starting producer script...")
    try:
        admin = KafkaAdminClient(bootstrap_servers='kafka:9092')
        print('KafkaAdminClient passed!')
        topic = NewTopic(name=nome_topico, num_partitions=1, replication_factor=1)
        admin.create_topics([topic])
        print('New topic created')
    except Exception:
        pass
    gerar_power()
