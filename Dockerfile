FROM python:3.9-slim
WORKDIR /app
# Dependencies are vendored in wheels/ (Linux x86-64, Python 3.9) so the build does not need access to the package index.
COPY requirements.txt .
COPY wheels wheels
RUN pip install --no-cache-dir --no-index --find-links=wheels -r requirements.txt
COPY main.py .
COPY sim sim
# Configure with environment variables (see .env.example); on Condense set OUTPUT=kafka.
CMD ["python", "main.py"]
