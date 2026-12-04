# The forecast map: static page + a stdlib server reading latest/forecast.json from the serving bucket.
FROM python:3.14-slim

RUN useradd --system --uid 10001 map
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --require-virtualenv=false -r requirements.txt
COPY server.py .
COPY static/ static/

USER map
ENV PYTHONUNBUFFERED=1 PORT=8080
EXPOSE 8080
CMD ["python", "server.py"]
