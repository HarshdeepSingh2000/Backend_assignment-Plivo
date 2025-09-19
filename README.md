# In-Memory Pub/Sub System

A simplified in-memory Pub/Sub system built with Python, FastAPI, and WebSockets. This system provides real-time messaging capabilities with topic-based publishing and subscribing, all running in memory without external dependencies.

## Features

- **WebSocket Communication**: Real-time publish/subscribe over WebSocket connections
- **REST API Management**: Topic creation, deletion, and system observability via HTTP REST APIs
- **Thread-Safe Operations**: Concurrent access handling with proper locking mechanisms
- **No External Dependencies**: Pure in-memory storage without Redis, Kafka, or RabbitMQ
- **Docker Support**: Containerized deployment with Docker and Docker Compose
- **Health Monitoring**: Built-in health checks and statistics endpoints

## Architecture

### Core Components

1. **PubSubSystem**: Central in-memory storage and message routing
2. **WebSocket Handler**: Real-time communication for publishers and subscribers
3. **REST API**: Management and monitoring endpoints
4. **Connection Manager**: WebSocket connection lifecycle management

### Design Decisions

#### Thread Safety
- Uses `threading.RLock()` for thread-safe operations
- Separate locks for different operations to minimize contention
- Atomic operations for critical sections

#### Backpressure Policy
- **Bounded Queues**: Per-subscriber queues with configurable maximum size (default: 1000)
- **SLOW_CONSUMER Error**: When queue overflows, subscribers receive error notification
- **Disconnect Handling**: Failed message deliveries automatically remove disconnected subscribers
- **Memory Management**: Topics and connections are cleaned up on disconnect

#### Message Delivery
- **At-Most-Once**: Messages are delivered once per subscriber
- **Historical Replay**: New subscribers can request last N messages via `last_n` parameter
- **No Persistence**: Messages are not stored permanently, only cached for replay
- **Immediate Delivery**: No queuing or batching of messages

#### Error Handling
- **Standardized Error Codes**: BAD_REQUEST, TOPIC_NOT_FOUND, SLOW_CONSUMER, INTERNAL
- **Request Correlation**: All requests include optional `request_id` for tracking
- **Graceful WebSocket Disconnection**: Automatic cleanup of failed connections
- **Comprehensive Error Logging**: Detailed error information for debugging

## API Reference

### WebSocket Endpoint (`/ws`)

#### Subscribe to Topic
```json
{
  "type": "subscribe",
  "topic": "orders",
  "client_id": "s1",
  "last_n": 5,
  "request_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

#### Unsubscribe from Topic
```json
{
  "type": "unsubscribe",
  "topic": "orders",
  "client_id": "s1",
  "request_id": "340e8400-e29b-41d4-a716-4466554480098"
}
```

#### Publish Message
```json
{
  "type": "publish",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {
      "order_id": "ORD-123",
      "amount": "99.5",
      "currency": "USD"
    }
  },
  "request_id": "340e8400-e29b-41d4-a716-4466554480098"
}
```

#### Ping/Pong
```json
{
  "type": "ping",
  "request_id": "570t8400-e29b-41d4-a716-4466554412345"
}
```

#### Server Response Types

**Acknowledgment:**
```json
{
  "type": "ack",
  "request_id": "550e8400-e29b-41d4-a716-446655440000",
  "topic": "orders",
  "status": "ok",
  "ts": "2025-08-25T10:00:00Z"
}
```

**Event (Published Message):**
```json
{
  "type": "event",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.5,
      "currency": "USD"
    }
  },
  "ts": "2025-08-25T10:01:00Z"
}
```

**Error:**
```json
{
  "type": "error",
  "request_id": "req-67890",
  "error": {
    "code": "BAD_REQUEST",
    "message": "message.id must be a valid UUID"
  },
  "ts": "2025-08-25T10:02:00Z"
}
```

**Pong:**
```json
{
  "type": "pong",
  "request_id": "ping-abc",
  "ts": "2025-08-25T10:03:00Z"
}
```

### REST API Endpoints

#### Topic Management

- `POST /topics` - Create a new topic
- `GET /topics` - List all topics with subscriber counts
- `DELETE /topics/{topic_name}` - Delete a topic

#### System Monitoring

- `GET /health` - Health check
- `GET /stats` - System-wide statistics with topic details

## Quick Start

### Using Docker (Recommended)

1. **Build and run with Docker Compose:**
```bash
docker-compose up --build
```

2. **Or build and run manually:**
```bash
docker build -t pubsub-system .
docker run -p 8080:8080 pubsub-system
```

### Local Development

1. **Install dependencies:**
```bash
pip install -r requirements.txt
```

2. **Run the server:**
```bash
python main.py
```

3. **Access the system:**
- WebSocket: `ws://localhost:8080/ws`
- REST API: `http://localhost:8080`
- Health Check: `http://localhost:8080/health`

## Usage Examples

### WebSocket Client (Python)

```python
import asyncio
import websockets
import json

async def websocket_client():
    uri = "ws://localhost:8080/ws"
    
    async with websockets.connect(uri) as websocket:
        # Subscribe to a topic
        await websocket.send(json.dumps({
            "type": "subscribe",
            "topic": "news",
            "client_id": "my-client",
            "last_n": 5,
            "request_id": str(uuid.uuid4())
        }))
        
        # Listen for messages
        async for message in websocket:
            data = json.loads(message)
            if data.get("type") == "event":
                print(f"Received: {data['message']['payload']}")

asyncio.run(websocket_client())
```

### Publisher (Python)

```python
import asyncio
import websockets
import json

async def publisher():
    uri = "ws://localhost:8080/ws"
    
    async with websockets.connect(uri) as websocket:
        # Publish a message
        await websocket.send(json.dumps({
            "type": "publish",
            "topic": "news",
            "message": {
                "id": str(uuid.uuid4()),
                "payload": {
                    "headline": "Breaking News",
                    "content": "This is a test message"
                }
            },
            "request_id": str(uuid.uuid4())
        }))

asyncio.run(publisher())
```

### REST API Usage

```bash
# Create a topic
curl -X POST http://localhost:8080/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "news"}'

# List topics
curl http://localhost:8080/topics

# Get system statistics
curl http://localhost:8080/stats

# Health check
curl http://localhost:8080/health
```

## Configuration

### Environment Variables

- `PORT`: Server port (default: 8080)

### Docker Environment

- `PORT`: Container port (default: 8080)

## Monitoring and Observability

### Health Check
- **Endpoint**: `GET /health`
- **Response**: System status, uptime, topic count, subscriber count
- **Use Case**: Load balancer health checks

### System Statistics
- **Endpoint**: `GET /stats`
- **Metrics**: Per-topic message counts and subscriber counts
- **Use Case**: System monitoring and alerting

## Limitations

1. **No Persistence**: All data is lost on restart
2. **Memory Only**: Limited by available RAM
3. **Single Instance**: No clustering or horizontal scaling
4. **No Message Ordering**: Messages may arrive out of order
5. **No Message Durability**: Failed deliveries are not retried

## Performance Considerations

- **Concurrent Connections**: Limited by system resources
- **Message Throughput**: Depends on network and CPU capacity
- **Memory Usage**: Grows with number of topics and active connections
- **WebSocket Overhead**: Each connection maintains a persistent connection

## Security Considerations

- **No Authentication**: All endpoints are publicly accessible
- **No Authorization**: No access control mechanisms
- **CORS Enabled**: Cross-origin requests are allowed
- **No Rate Limiting**: No built-in rate limiting

## Development

### Project Structure
```
.
├── main.py              # Main application file
├── requirements.txt     # Python dependencies
├── Dockerfile          # Docker configuration
├── docker-compose.yml  # Docker Compose configuration
└── README.md           # This file
```

### Adding Features

1. **New WebSocket Actions**: Add handlers in the WebSocket endpoint
2. **New REST Endpoints**: Add routes in the FastAPI app
3. **New Statistics**: Extend the PubSubSystem class
4. **New Message Types**: Modify the message handling logic

