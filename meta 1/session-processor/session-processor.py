# -*- coding: utf-8 -*-
"""
Created on Tue Oct 15 14:34:53 2024

@author: User
"""
import os
import pymongo 
import json
import pika
from datetime import datetime

#------------------------------------------------------------------------------
#Carregar as variáveis de ambiente 
AMQP_SERVER = os.getenv('AMQP_SERVER','rabbitmq') 
#hostname do servidor RabbitMQ, usado para conectar o RabbitMQ
MONGO_SERVER = os.getenv('MONGO_SERVER','mongodb') 
#hostname do servidor MongoDB, usado para conectar o MongoDB
MONGO_DATABASE = os.getenv('MONGO_DATABASE','db') 
#Nome da MongoDB database onde os dados da sessão são armazenados
print(f"AMQP_SERVER: {AMQP_SERVER}")
print(f"MONGO_SERVER: {MONGO_SERVER}")
print(f"MONGO_DATABASE: {MONGO_DATABASE}")

#------------------------------------------------------------------------------
#Conectar ao MongoDB armazenar os dados de sessão na coleção sessions
mongo_client = pymongo.MongoClient(f"mongodb://{MONGO_SERVER}:27017/{MONGO_DATABASE}")
db = mongo_client[MONGO_DATABASE]
sessions_collection = db['sessions']  # Criar a coleção 'sessions'
#Quando uma sessão for totalmente processada (ou seja, ambos os eventos de início e fim 
#forem recebidos), os dados da sessão são armazenados nesta coleção.

#-----------------------------------------------------------------------------
#Processar eventos de sessão
#Para cada mensagem, a função callback é executada, processando a mensagem.
#A mensagem contém um evento de início de sessão ou um evento de fim de sessão.
#Quando um evento de início de sessão é recebido, o ID da sessão e a hora de início são armazenados na memória (num dicionário chamado session_store).
#Quando um evento de fim de sessão é recebido, o script recupera a hora de início do armazenamento em memória. A duração da sessão é calculada como a diferença entre a hora de início e a hora de fim. Os dados da sessão (ID, hora de início, hora de fim e duração) são então armazenados no MongoDB.
session_store = {}
def callback(ch, method, properties, body):
    message = json.loads(body) 
    session_id = message.get('session_id')
    if 'start_time' in message:
        start_time = message['start_time']
        session_store[session_id] = start_time
        print(f"Session {session_id} started at {start_time}.")
    elif 'end_time' in message:
        end_time = message['end_time']
        start_time = session_store.pop(session_id, None)  # Remover e obter a hora de início
        if start_time:
            # Calcular a duração da sessão
            start = datetime.fromisoformat(start_time)
            end = datetime.fromisoformat(end_time)
            session_duration = (end - start).total_seconds()
            # Store session data in MongoDB 
            session_data = { 'session_id': session_id, 
                            'start_time': start_time, 
                            'end_time': end_time, 
                            'session_duration': session_duration
            }
            sessions_collection.insert_one(session_data)
            print(f"Session {session_id} processed. Duration:{session_duration} seconds.")
            
#------------------------------------------------------------------------------
#Listening to RabbitMQ
# Estabelecer a conexão com RabbitMQ
connection = pika.BlockingConnection(pika.ConnectionParameters(host=AMQP_SERVER))
channel = connection.channel()

# Declarar a queue para garantir que existe
channel.queue_declare(queue='session_queue', durable=True)

#Começar a consumir mensagens do RabbitMQ
channel.basic_consume(queue='session_queue',on_message_callback=callback, auto_ack=True)
print('Waiting for messages. To exit press CTRL+C')
channel.start_consuming()
#Ambos os eventos são publicados no RabbitMQ em sequência, com um atraso aleatório entre eles para simular a duração da sessão.

