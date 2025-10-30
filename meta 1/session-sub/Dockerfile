FROM python:3.9
WORKDIR /usr/src/app
# Copiar o script para o container
COPY session-pub.py .
RUN pip install pika
CMD ["python3", "-u", "session-pub.py"]
