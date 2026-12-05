FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ ./

EXPOSE 5683/udp
CMD ["python", "probe_server.py"]
