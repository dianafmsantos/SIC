FROM python:3
WORKDIR /usr/src/app
COPY session-processor.py .
RUN pip install pika pymongo
CMD ["python3", "-u", "session-processor.py"] 