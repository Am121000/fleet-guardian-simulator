FROM python:3.9-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=120 --retries=10 -r requirements.txt
COPY main.py .
COPY sim sim
# Configure with environment variables (see .env.example); on Condense set OUTPUT=kafka.
CMD ["python", "main.py"]
