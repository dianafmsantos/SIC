# -*- coding: utf-8 -*-
"""
Created on Mon Oct 14 16:12:05 2024

@author: User
"""

import os
import random
import json
import pika
import time
from datetime import datetime

#------------------------------------------------------------------------------ 
# Carregar as vari�veis de ambiente (Passadas para 
#o container em execu��o atrav�s do ficheiro
#docker-compose.yaml.)

NUM_SESSIONS = int(os.getenv('NUM_SESSIONS'))  
# Define quantas sess�es v�o ser simuladas
SESSION_DELAY = int(os.getenv('SESSION_DELAY')) 
# Especifica o delay m�ximo (em segundos) entre o
#in�cio e o fim da sess�o. Simula a dura��o da sess�o
AMQP_SERVER = os.getenv('AMQP_SERVER')  
# hostname do RabbitMQ server, usado para conectar 
#o message broker e publicar os eventos de sess�o

#------------------------------------------------------------------------------ 
# Estabelecer a conex�o com RabbitMQ
def conectar_rabbit(AMQP_SERVER):
    connection = pika.BlockingConnection(pika.ConnectionParameters(AMQP_SERVER))
    channel = connection.channel()
    channel.queue_declare(queue='session_queue', durable=True)  
    # Declarar a queue para garantir que existe
    return connection, channel

#------------------------------------------------------------------------------ 
# Publicar eventos de sess�o no RabbitMQ
def publish_event(channel, routing_key, message):
    # O m�todo basic_publish � usado para publicar
    # uma mensagem na queue
    channel.basic_publish(
        exchange='',  # Default exchange
        routing_key=routing_key,  # Nome da queue
        body=message,
        properties=pika.BasicProperties(delivery_mode=2)  
        # Mensagem persistente
    )
    print(f"Published message to {routing_key}")

#------------------------------------------------------------------------------ 
# Simular as sess�es
def simular_sessoes(channel, NUM_SESSIONS, SESSION_DELAY):
    for _ in range(NUM_SESSIONS):
        session_id = f"session_{datetime.now().strftime('%H:%M:%S')}_{random.randint(1, 100)}"
        start_time = datetime.now().isoformat()
        start_event = {
            'session_id': session_id,
            'start_time': start_time,
            'user_id': f"user_{random.randint(1, 100)}"
        }
        publish_event(channel, 'session_queue', json.dumps(start_event))
        print(f"Session {session_id} started at {start_time}")

        time.sleep(random.randint(1, SESSION_DELAY))  # Simula a dura��o da sess�o

        end_time = datetime.now().isoformat()
        end_event = {
            'session_id': session_id,
            'end_time': end_time
        }
        publish_event(channel, 'session_queue', json.dumps(end_event))
        print(f"Session {session_id} ended at {end_time}")

#------------------------------------------------------------------------------ 
# Fechar a conex�o ao RabbitMQ
if __name__ == "__main__":
    connection, channel = conectar_rabbit(AMQP_SERVER)
    simular_sessoes(channel, NUM_SESSIONS, SESSION_DELAY)
    connection.close()  # Fechar a conex�o corretamente
