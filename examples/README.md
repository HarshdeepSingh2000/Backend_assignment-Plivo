# Pub/Sub System Examples

This directory contains example clients and test scripts for the Pub/Sub system.

## Files

### `websocket_client.py`
Interactive WebSocket client for testing real-time messaging.

**Usage:**
```bash
# Interactive mode (default)
python examples/websocket_client.py

# Demo mode with automated testing
python examples/websocket_client.py --mode demo

# Connect to custom server
python examples/websocket_client.py --uri ws://your-server:8080/ws
```

**Features:**
- Subscribe/unsubscribe to topics
- Publish messages
- Ping/pong testing
- Interactive command interface
- Real-time message display

### `rest_client.py`
REST API client for topic management and system monitoring.

**Usage:**
```bash
# Interactive mode (default)
python examples/rest_client.py

# Demo mode with automated testing
python examples/rest_client.py --mode demo

# Connect to custom server
python examples/rest_client.py --url http://your-server:8080/api
```

**Features:**
- Create/delete topics
- List all topics
- Get topic statistics
- System health monitoring
- System-wide statistics

### `test_script.py`
Comprehensive test suite that validates the entire system.

**Usage:**
```bash
python examples/test_script.py
```

**Features:**
- REST API functionality testing
- WebSocket functionality testing
- Load testing with multiple publishers/subscribers
- Performance metrics collection
- Automated test scenarios

## Prerequisites

Install the required dependencies:

```bash
pip install websockets requests
```

## Quick Start

1. **Start the Pub/Sub server:**
```bash
python main.py
```

2. **Run the test suite:**
```bash
python examples/test_script.py
```

3. **Test WebSocket functionality:**
```bash
python examples/websocket_client.py --mode demo
```

4. **Test REST API:**
```bash
python examples/rest_client.py --mode demo
```

## Example Scenarios

### Scenario 1: Basic Pub/Sub
1. Start the server
2. Run `websocket_client.py` in interactive mode
3. Subscribe to a topic: `subscribe news`
4. In another terminal, publish a message: `publish news "Hello World"`
5. See the message appear in the subscriber

### Scenario 2: Topic Management
1. Start the server
2. Run `rest_client.py` in interactive mode
3. Create a topic: `create my-topic`
4. List topics: `list`
5. Get topic stats: `stats my-topic`
6. Delete topic: `delete my-topic`

### Scenario 3: Load Testing
1. Start the server
2. Run `test_script.py`
3. Watch the automated load test with multiple publishers and subscribers
4. Review the performance metrics

## Troubleshooting

### Connection Issues
- Ensure the server is running on the correct port (default: 8080)
- Check firewall settings
- Verify the server URL/URI

### WebSocket Issues
- Check if the WebSocket endpoint is accessible
- Ensure proper JSON message format
- Check for network connectivity issues

### REST API Issues
- Verify the API base URL
- Check HTTP status codes in responses
- Ensure proper JSON request format

## Customization

### Custom Message Formats
Modify the message structure in the clients to match your requirements:

```python
# Custom message format
message = {
    "action": "publish",
    "topic": "my-topic",
    "data": {
        "user_id": "123",
        "event": "user_login",
        "metadata": {"ip": "192.168.1.1"}
    }
}
```

### Custom Topics
Use meaningful topic names for your use case:

```python
topics = [
    "user-events",
    "system-alerts", 
    "data-updates",
    "notifications"
]
```

### Error Handling
Add custom error handling for your specific needs:

```python
try:
    response = await websocket.send(json.dumps(message))
except websockets.exceptions.ConnectionClosed:
    print("Connection lost, attempting to reconnect...")
    # Add reconnection logic
except Exception as e:
    print(f"Unexpected error: {e}")
```
