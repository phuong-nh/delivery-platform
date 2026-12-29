FROM docker.io/library/python:3.12.16-slim-trixie

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --system app

COPY . .
USER app

# The API. compose.services.yaml runs consumer.py and timeouts.py from the same image
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
