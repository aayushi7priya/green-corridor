FROM python:3.12-slim

WORKDIR /app

COPY green_corridor/requirements.txt ./green_corridor/requirements.txt
RUN pip install --no-cache-dir -r green_corridor/requirements.txt

COPY green_corridor/ ./green_corridor/

ENV PYTHONUNBUFFERED=1

CMD ["python", "-m", "green_corridor.condense_bridge"]
