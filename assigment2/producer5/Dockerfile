FROM python:3.11
WORKDIR /usr/src/app
COPY producer5.py . 
RUN pip install kafka-python
CMD ["python3", "-u", "producer5.py"]