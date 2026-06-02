# RabbitMQ Async End-to-End Demo

This project shows an end-to-end RabbitMQ flow in Python using AMQP and `aio-pika`:

- a producer generates events asynchronously
- RabbitMQ persists and routes the messages
- a consumer processes them asynchronously with configurable worker concurrency

The goal is to demonstrate a realistic messaging pipeline rather than a toy hello-world example.

## Architecture

```mermaid
sequenceDiagram
    participant Producer
    participant RabbitMQ
    participant Consumer
    participant Workers

    loop generate events asynchronously
        Producer->>RabbitMQ: publish persistent JSON message
        RabbitMQ-->>Consumer: deliver message from durable queue
        Consumer->>Workers: dispatch to async worker pool
        Workers-->>RabbitMQ: ack after successful processing
    end
```

## What the demo covers

- Durable exchange and queue declaration
- Persistent messages with publisher confirms
- Async producer and async consumer built on `asyncio`
- Backpressure via queue prefetch and bounded in-memory handoff
- Retry handling with a retry queue and bounded retry count
- Dead-letter delivery after retry exhaustion
- Graceful shutdown and error handling with message republishing
- Scalability knobs for horizontal and vertical scaling

## Project layout

- `rabbitmq_demo/config.py` - environment-driven configuration
- `rabbitmq_demo/messages.py` - event schema and JSON serialization helpers
- `rabbitmq_demo/health.py` - consumer health snapshot model
- `rabbitmq_demo/producer.py` - asynchronous event generator
- `rabbitmq_demo/consumer.py` - asynchronous consumer with worker pool
- `rabbitmq_demo/demo.py` - optional local orchestration entry point
- `docker-compose.yml` - local RabbitMQ broker with management UI

## How the data flows

The producer creates `WorkEvent` records with a unique id, sequence number, timestamp, and payload. Each event is serialized to JSON and published to a durable topic exchange. RabbitMQ stores the message until the queue delivers it to an active consumer.

The consumer subscribes to the queue, places incoming messages onto a bounded async work queue, and lets a configurable number of worker tasks process them. Each worker deserializes the message, simulates application logic, and acknowledges the message only after successful processing. If processing fails, the consumer republishes the message to a retry queue with an incremented retry header. When the retry budget is exhausted, the consumer publishes the message to a dead-letter queue.

This decouples generation from consumption. The producer can burst messages quickly, while the consumer scales independently based on processing cost and queue depth.

## Performance considerations

### Producer side

- Reuses a single AMQP connection and channel for many publishes.
- Uses publisher confirms so the producer can verify broker acceptance.
- Can publish in bursts with configurable concurrency.
- Uses persistent delivery mode so messages survive broker restarts when queues are durable.

### Consumer side

- Uses `basic.qos` prefetch to limit unacked messages per consumer.
- Uses a bounded internal queue to avoid memory growth when downstream work is slower than delivery.
- Separates message intake from message processing so I/O waits do not block delivery handling.
- Can increase worker count or run more consumer processes to scale out.

### Broker and deployment

- Durability ensures messages are not lost on broker restart.
- Horizontal scale comes from multiple consumer replicas consuming the same queue.
- Vertical scale comes from increasing worker count, prefetch, or broker resources.
- For high throughput, keep message payloads compact and offload large blobs to object storage.

## Retry and dead-letter flow

Failed messages carry an `x-retry-attempt` header.

- If the attempt count is below `MAX_RETRIES`, the consumer republishes the message to the retry exchange and the retry queue holds it for `RETRY_DELAY_MS` before routing it back to the main exchange.
- If the attempt count reaches `MAX_RETRIES`, the consumer republishes the message to the dead-letter exchange and the message lands in the dead-letter queue for later inspection or manual repair.
- The original message is acknowledged only after the republish succeeds, which keeps the pipeline moving without duplicating the same failure forever.

## Scalability guidance

- Increase consumer replicas when processing is I/O bound.
- Increase worker count cautiously when processing is mostly waiting on remote services.
- Keep prefetch aligned with worker capacity to balance throughput and fairness.
- Partition work across routing keys or separate queues when one queue becomes a hotspot.
- Add idempotency to the consumer if duplicate delivery must be tolerated, which is common in at-least-once messaging.

## Local run

### 1. Start RabbitMQ

```bash
docker compose up -d
```

RabbitMQ management UI is available at http://localhost:15672 with user `demo` and password `demo`.

### 2. Create an environment and install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Start the consumer

```bash
python -m rabbitmq_demo.consumer --workers 8 --prefetch 32
```

### 4. Start the producer in another terminal

```bash
python -m rabbitmq_demo.producer --count 1000 --concurrency 50
```

### 5. Run the containerized services

```bash
docker compose up --build rabbitmq consumer producer
```

The `consumer` and `producer` services use the same Docker image and run different commands, so they can be deployed independently in Kubernetes, ECS, or any other scheduler that starts containers from the same image.

## Optional demo mode

You can run a single combined demo process if you want a one-command smoke test.

```bash
python -m rabbitmq_demo.demo --count 100
```

## Integration tests

The integration suite boots a real RabbitMQ container with Docker Compose, publishes live messages, and verifies both the retry path and the dead-letter path.

```bash
pytest -m integration
```

If Docker is not available, the tests skip cleanly.

## Consumer healthcheck

The consumer exposes a JSON health snapshot that reports connection state, queue depth, inbox usage, and message counters.

```bash
python -m rabbitmq_demo.consumer --healthcheck
```

This is useful for container health probes and for debugging backpressure during load tests.

## Tuning suggestions

- For low-latency workloads, keep the message body small and prefer short-lived processing.
- For bursty workloads, raise producer concurrency and consumer prefetch gradually and observe queue depth.
- For CPU-heavy consumers, use fewer asyncio workers per process and scale by process count instead.
- For unreliable downstream calls, add retries with jitter and dead-letter queues.
