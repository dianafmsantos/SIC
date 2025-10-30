FROM python:3.11
WORKDIR /usr/src/app
COPY producer3.py . 
RUN pip install kafka-python
CMD ["python3", "-u", "producer3.py"]