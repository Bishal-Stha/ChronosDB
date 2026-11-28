FROM python:3.11-slim

WORKDIR /app

COPY chronos/ /app/chronos/
RUN pip install --no-cache-dir fastapi uvicorn httpx pydantic

ENV NODE_ID=node1
ENV PORT=8000
ENV TCP_PORT=9000
ENV PEERS=""

EXPOSE 8000 9000

CMD ["uvicorn", "chronos.gateway:app", "--host", "0.0.0.0", "--port", "8000"]
