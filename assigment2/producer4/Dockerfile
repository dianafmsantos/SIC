FROM python:3.11
WORKDIR /usr/src/app
COPY producer4.py . 
RUN pip install kafka-python
CMD ["python3", "-u", "producer4.py"]