import os
import time
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
import random
  
def gerar_cooling():
    while True:
        valor_gerado = round(random.normalvariate(media_cooling, std_cooling), 2) 
        valor = max(min(valor_gerado, cooling_range[1]), cooling_range[0])
        timestamp = time.time_ns()
        field_name = "cooling_efficiency" 
        mensagem = f"{nome_topico}  {field_name}={valor} {timestamp}".encode('utf-8')
        producer.send(nome_topico, mensagem)
        producer.flush()
        print(f"Mensagem enviada: {mensagem.decode('utf-8')}")
        time.sleep(60)

if __name__ == "__main__":
    media_cooling = float(os.getenv('MEAN_COOLING'))
    std_cooling = float(os.getenv('STD_COOLING'))
    nome_topico = os.getenv('TOPIC_NAME')
    cooling_range = (5,20)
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
    gerar_cooling()

