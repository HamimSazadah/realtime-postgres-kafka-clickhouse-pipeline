FROM python:3.12-slim
WORKDIR /app
RUN pip install psycopg2-binary faker
COPY faker-generator.py .
CMD ["python", "faker-generator.py"]