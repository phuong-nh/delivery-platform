FROM docker.io/library/python:3.12.16-slim-trixie

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --system app

COPY . .
USER app

# The consumer. compose.services.yaml runs the API from the same image
CMD ["python", "main.py"]
