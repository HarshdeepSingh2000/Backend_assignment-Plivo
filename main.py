import asyncio
import json
import logging
import os
import signal
import sys
import uuid
from typing import Dict, Set, Any, Optional, List
from datetime import datetime
import threading
from collections import defaultdict, deque

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import uvicorn

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Pydantic models for API
class TopicCreate(BaseModel):
    name: str

class Message(BaseModel):
    id: str
    payload: Any

class WebSocketMessage(BaseModel):
    type: str  # subscribe, unsubscribe, publish, ping
    topic: Optional[str] = None
    message: Optional[Message] = None
    client_id: Optional[str] = None
    last_n: Optional[int] = 0
    request_id: Optional[str] = None

class ServerMessage(BaseModel):
    type: str  # ack, event, error, pong, info
    request_id: Optional[str] = None
    topic: Optional[str] = None
    message: Optional[Message] = None
    error: Optional[Dict[str, str]] = None
    ts: Optional[str] = None
    status: Optional[str] = None
    msg: Optional[str] = None

class TopicStats(BaseModel):
    name: str
    subscribers: int
    messages_published: int
    messages_delivered: int
    created_at: str

class SystemStats(BaseModel):
    total_topics: int
    total_subscribers: int
    total_messages_published: int
    total_messages_delivered: int
    uptime_seconds: float

# Core Pub/Sub System
class PubSubSystem:
    def __init__(self, max_queue_size: int = 1000):
        self.topics: Dict[str, Set[WebSocket]] = {}
        self.topic_stats: Dict[str, Dict[str, Any]] = {}
        self.topic_messages: Dict[str, deque] = {}  # Store last N messages per topic
        self.client_queues: Dict[WebSocket, Dict[str, deque]] = defaultdict(lambda: defaultdict(lambda: deque(maxlen=max_queue_size)))
        self.system_stats = {
            'total_messages_published': 0,
            'total_messages_delivered': 0,
            'start_time': datetime.now()
        }
        self.max_queue_size = max_queue_size
        self.lock = threading.RLock()
        self.shutdown_flag = False
        
    def create_topic(self, topic_name: str) -> bool:
        """Create a new topic if it doesn't exist"""
        with self.lock:
            if topic_name not in self.topics:
                self.topics[topic_name] = set()
                self.topic_stats[topic_name] = {
                    'subscribers': 0,
                    'messages_published': 0,
                    'messages_delivered': 0,
                    'created_at': datetime.now().isoformat()
                }
                self.topic_messages[topic_name] = deque(maxlen=self.max_queue_size)
                logger.info(f"Created topic: {topic_name}")
                return True
            return False
    
    def delete_topic(self, topic_name: str) -> bool:
        """Delete a topic and disconnect all subscribers"""
        with self.lock:
            if topic_name in self.topics:
                # Notify all subscribers about topic deletion
                for websocket in self.topics[topic_name].copy():
                    try:
                        info_message = {
                            "type": "info",
                            "topic": topic_name,
                            "msg": "topic_deleted",
                            "ts": datetime.now().isoformat()
                        }
                        asyncio.create_task(websocket.send_text(json.dumps(info_message)))
                    except Exception as e:
                        logger.error(f"Error sending topic deletion notice: {e}")
                
                # Close all WebSocket connections for this topic
                for websocket in self.topics[topic_name].copy():
                    try:
                        asyncio.create_task(websocket.close())
                    except Exception as e:
                        logger.error(f"Error closing websocket: {e}")
                
                del self.topics[topic_name]
                del self.topic_stats[topic_name]
                if topic_name in self.topic_messages:
                    del self.topic_messages[topic_name]
                logger.info(f"Deleted topic: {topic_name}")
                return True
            return False
    
    def list_topics(self) -> list:
        """List all topics"""
        with self.lock:
            return list(self.topics.keys())
    
    def subscribe(self, websocket: WebSocket, topic_name: str, client_id: str = None, last_n: int = 0) -> bool:
        """Subscribe a WebSocket to a topic"""
        with self.lock:
            if topic_name not in self.topics:
                return False
            
            self.topics[topic_name].add(websocket)
            self.topic_stats[topic_name]['subscribers'] = len(self.topics[topic_name])
            
            # Store historical messages for replay
            if last_n > 0 and topic_name in self.topic_messages:
                historical_messages = list(self.topic_messages[topic_name])[-last_n:]
                for msg in historical_messages:
                    self.client_queues[websocket][topic_name].append(msg)
            
            logger.info(f"Subscribed to topic: {topic_name} (client: {client_id}, last_n: {last_n})")
            return True
    
    def unsubscribe(self, websocket: WebSocket, topic_name: str, client_id: str = None) -> bool:
        """Unsubscribe a WebSocket from a topic"""
        with self.lock:
            if topic_name in self.topics and websocket in self.topics[topic_name]:
                self.topics[topic_name].discard(websocket)
                self.topic_stats[topic_name]['subscribers'] = len(self.topics[topic_name])
                
                # Clean up client queue for this topic
                if websocket in self.client_queues and topic_name in self.client_queues[websocket]:
                    del self.client_queues[websocket][topic_name]
                
                logger.info(f"Unsubscribed from topic: {topic_name} (client: {client_id})")
                return True
            return False
    
    async def publish(self, topic_name: str, message: dict) -> int:
        """Publish a message to a topic and return number of subscribers reached"""
        with self.lock:
            if topic_name not in self.topics:
                return 0
            
            subscribers = self.topics[topic_name].copy()
            self.topic_stats[topic_name]['messages_published'] += 1
            self.system_stats['total_messages_published'] += 1
            
            # Store message for historical replay
            if topic_name in self.topic_messages:
                self.topic_messages[topic_name].append(message)
        
        # Send message to all subscribers (outside of lock to avoid blocking)
        delivered_count = 0
        for websocket in subscribers:
            try:
                # Check for backpressure
                if websocket in self.client_queues and topic_name in self.client_queues[websocket]:
                    queue = self.client_queues[websocket][topic_name]
                    if len(queue) >= self.max_queue_size:
                        # Send SLOW_CONSUMER error
                        error_message = {
                            "type": "error",
                            "topic": topic_name,
                            "error": {
                                "code": "SLOW_CONSUMER",
                                "message": "Subscriber queue overflow"
                            },
                            "ts": datetime.now().isoformat()
                        }
                        await websocket.send_text(json.dumps(error_message))
                        continue
                
                await websocket.send_text(json.dumps(message))
                delivered_count += 1
            except Exception as e:
                logger.error(f"Error sending message to subscriber: {e}")
                # Remove disconnected websocket
                with self.lock:
                    if topic_name in self.topics:
                        self.topics[topic_name].discard(websocket)
                        self.topic_stats[topic_name]['subscribers'] = len(self.topics[topic_name])
        
        # Update stats
        with self.lock:
            self.topic_stats[topic_name]['messages_delivered'] += delivered_count
            self.system_stats['total_messages_delivered'] += delivered_count
        
        logger.info(f"Published message to {delivered_count} subscribers on topic: {topic_name}")
        return delivered_count
    
    def get_topic_stats(self, topic_name: str) -> Dict[str, Any]:
        """Get statistics for a specific topic"""
        with self.lock:
            if topic_name not in self.topic_stats:
                return None
            return self.topic_stats[topic_name].copy()
    
    def get_system_stats(self) -> Dict[str, Any]:
        """Get system-wide statistics"""
        with self.lock:
            total_topics = len(self.topics)
            total_subscribers = sum(len(subscribers) for subscribers in self.topics.values())
            uptime = (datetime.now() - self.system_stats['start_time']).total_seconds()
            
            return {
                'total_topics': total_topics,
                'total_subscribers': total_subscribers,
                'total_messages_published': self.system_stats['total_messages_published'],
                'total_messages_delivered': self.system_stats['total_messages_delivered'],
                'uptime_seconds': uptime
            }
    
    def shutdown(self):
        """Gracefully shutdown the system"""
        with self.lock:
            self.shutdown_flag = True
            logger.info("Shutting down Pub/Sub system...")
            
            # Send info message to all connected clients
            for topic_name, subscribers in self.topics.items():
                for websocket in subscribers:
                    try:
                        info_message = {
                            "type": "info",
                            "msg": "server_shutdown",
                            "ts": datetime.now().isoformat()
                        }
                        asyncio.create_task(websocket.send_text(json.dumps(info_message)))
                    except Exception as e:
                        logger.error(f"Error sending shutdown notice: {e}")
            
            # Close all WebSocket connections
            for topic_subscribers in self.topics.values():
                for websocket in topic_subscribers:
                    try:
                        asyncio.create_task(websocket.close())
                    except Exception as e:
                        logger.error(f"Error closing websocket during shutdown: {e}")

# Global Pub/Sub system instance
pubsub_system = PubSubSystem()

# FastAPI app
app = FastAPI(title="In-Memory Pub/Sub System", version="1.0.0")

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# WebSocket connection manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()
        self.connection_topics: Dict[WebSocket, Set[str]] = defaultdict(set)
    
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)
        logger.info("New WebSocket connection established")
    
    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.discard(websocket)
            # Unsubscribe from all topics
            for topic in self.connection_topics[websocket]:
                pubsub_system.unsubscribe(websocket, topic)
            del self.connection_topics[websocket]
            logger.info("WebSocket connection closed")
    
    def add_topic(self, websocket: WebSocket, topic: str):
        self.connection_topics[websocket].add(topic)
    
    def remove_topic(self, websocket: WebSocket, topic: str):
        self.connection_topics[websocket].discard(topic)

manager = ConnectionManager()

# WebSocket endpoint
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    
    try:
        while True:
            data = await websocket.receive_text()
            message = json.loads(data)
            
            # Validate message structure
            if "type" not in message:
                await send_error(websocket, "BAD_REQUEST", "Missing 'type' field", message.get("request_id"))
                continue
            
            message_type = message.get("type")
            request_id = message.get("request_id")
            topic = message.get("topic")
            client_id = message.get("client_id")
            
            if message_type == "subscribe":
                if not topic:
                    await send_error(websocket, "BAD_REQUEST", "Topic is required for subscribe", request_id)
                    continue
                
                if not client_id:
                    await send_error(websocket, "BAD_REQUEST", "client_id is required for subscribe", request_id)
                    continue
                
                # Create topic if it doesn't exist
                pubsub_system.create_topic(topic)
                
                last_n = message.get("last_n", 0)
                if pubsub_system.subscribe(websocket, topic, client_id, last_n):
                    manager.add_topic(websocket, topic)
                    await send_ack(websocket, "subscribe", topic, request_id)
                else:
                    await send_error(websocket, "TOPIC_NOT_FOUND", f"Failed to subscribe to topic: {topic}", request_id)
            
            elif message_type == "unsubscribe":
                if not topic:
                    await send_error(websocket, "BAD_REQUEST", "Topic is required for unsubscribe", request_id)
                    continue
                
                if not client_id:
                    await send_error(websocket, "BAD_REQUEST", "client_id is required for unsubscribe", request_id)
                    continue
                
                if pubsub_system.unsubscribe(websocket, topic, client_id):
                    manager.remove_topic(websocket, topic)
                    await send_ack(websocket, "unsubscribe", topic, request_id)
                else:
                    await send_error(websocket, "TOPIC_NOT_FOUND", f"Failed to unsubscribe from topic: {topic}", request_id)
            
            elif message_type == "publish":
                if not topic:
                    await send_error(websocket, "BAD_REQUEST", "Topic is required for publish", request_id)
                    continue
                
                message_data = message.get("message")
                if not message_data:
                    await send_error(websocket, "BAD_REQUEST", "Message is required for publish", request_id)
                    continue
                
                # Validate message structure
                if "id" not in message_data:
                    await send_error(websocket, "BAD_REQUEST", "message.id is required", request_id)
                    continue
                
                # Create topic if it doesn't exist
                pubsub_system.create_topic(topic)
                
                # Create event message
                event_message = {
                    "type": "event",
                    "topic": topic,
                    "message": message_data,
                    "ts": datetime.now().isoformat()
                }
                
                delivered_count = await pubsub_system.publish(topic, event_message)
                await send_ack(websocket, "publish", topic, request_id, {"delivered_to": delivered_count})
            
            elif message_type == "ping":
                await send_pong(websocket, request_id)
            
            else:
                await send_error(websocket, "BAD_REQUEST", f"Unknown message type: {message_type}", request_id)
    
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        manager.disconnect(websocket)

async def send_ack(websocket: WebSocket, action: str, topic: str, request_id: str = None, extra_data: dict = None):
    """Send acknowledgment message"""
    ack_message = {
        "type": "ack",
        "topic": topic,
        "status": "ok",
        "ts": datetime.now().isoformat()
    }
    if request_id:
        ack_message["request_id"] = request_id
    if extra_data:
        ack_message.update(extra_data)
    
    await websocket.send_text(json.dumps(ack_message))

async def send_error(websocket: WebSocket, code: str, message: str, request_id: str = None):
    """Send error message"""
    error_message = {
        "type": "error",
        "error": {
            "code": code,
            "message": message
        },
        "ts": datetime.now().isoformat()
    }
    if request_id:
        error_message["request_id"] = request_id
    
    await websocket.send_text(json.dumps(error_message))

async def send_pong(websocket: WebSocket, request_id: str = None):
    """Send pong message"""
    pong_message = {
        "type": "pong",
        "ts": datetime.now().isoformat()
    }
    if request_id:
        pong_message["request_id"] = request_id
    
    await websocket.send_text(json.dumps(pong_message))

# REST API endpoints
@app.post("/topics")
async def create_topic(topic: TopicCreate):
    """Create a new topic"""
    if pubsub_system.create_topic(topic.name):
        return {"status": "created", "topic": topic.name}
    else:
        raise HTTPException(status_code=409, detail=f"Topic '{topic.name}' already exists")

@app.get("/topics")
async def list_topics():
    """List all topics with subscriber counts"""
    topics = pubsub_system.list_topics()
    topic_list = []
    for topic_name in topics:
        stats = pubsub_system.get_topic_stats(topic_name)
        topic_list.append({
            "name": topic_name,
            "subscribers": stats["subscribers"] if stats else 0
        })
    return {"topics": topic_list}

@app.delete("/topics/{topic_name}")
async def delete_topic(topic_name: str):
    """Delete a topic"""
    if pubsub_system.delete_topic(topic_name):
        return {"status": "deleted", "topic": topic_name}
    else:
        raise HTTPException(status_code=404, detail=f"Topic '{topic_name}' not found")

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    stats = pubsub_system.get_system_stats()
    return {
        "uptime_sec": int(stats["uptime_seconds"]),
        "topics": stats["total_topics"],
        "subscribers": stats["total_subscribers"]
    }

@app.get("/stats")
async def get_system_stats():
    """Get system-wide statistics"""
    stats = pubsub_system.get_system_stats()
    topics = pubsub_system.list_topics()
    
    topic_stats = {}
    for topic_name in topics:
        topic_stat = pubsub_system.get_topic_stats(topic_name)
        if topic_stat:
            topic_stats[topic_name] = {
                "messages": topic_stat["messages_published"],
                "subscribers": topic_stat["subscribers"]
            }
    
    return {"topics": topic_stats}

# Graceful shutdown handler
def signal_handler(signum, frame):
    logger.info("Received shutdown signal")
    pubsub_system.shutdown()
    sys.exit(0)

if __name__ == "__main__":
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Get port from environment variable
    port = int(os.getenv("PORT", 8080))
    
    logger.info(f"Starting Pub/Sub system on port {port}")
    logger.info(f"WebSocket endpoint: ws://localhost:{port}/ws")
    logger.info(f"REST API endpoint: http://localhost:{port}/api")
    
    uvicorn.run(app, host="0.0.0.0", port=port)
