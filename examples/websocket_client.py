#!/usr/bin/env python3
"""
WebSocket client example for the Pub/Sub system.
This script demonstrates how to connect, subscribe, and receive messages.
"""

import asyncio
import json
import websockets
import argparse
import signal
import sys
import uuid
from datetime import datetime

class PubSubClient:
    def __init__(self, uri="ws://localhost:8080/ws"):
        self.uri = uri
        self.websocket = None
        self.running = True
        
    async def connect(self):
        """Connect to the WebSocket server"""
        try:
            self.websocket = await websockets.connect(self.uri)
            print(f"✅ Connected to {self.uri}")
            return True
        except Exception as e:
            print(f"❌ Failed to connect: {e}")
            return False
    
    async def disconnect(self):
        """Disconnect from the WebSocket server"""
        if self.websocket:
            await self.websocket.close()
            print("🔌 Disconnected from server")
    
    async def subscribe(self, topic, client_id="default", last_n=0):
        """Subscribe to a topic"""
        message = {
            "type": "subscribe",
            "topic": topic,
            "client_id": client_id,
            "last_n": last_n,
            "request_id": str(uuid.uuid4())
        }
        await self.websocket.send(json.dumps(message))
        print(f"📡 Subscribed to topic: {topic} (client: {client_id}, last_n: {last_n})")
    
    async def unsubscribe(self, topic, client_id="default"):
        """Unsubscribe from a topic"""
        message = {
            "type": "unsubscribe",
            "topic": topic,
            "client_id": client_id,
            "request_id": str(uuid.uuid4())
        }
        await self.websocket.send(json.dumps(message))
        print(f"📡 Unsubscribed from topic: {topic} (client: {client_id})")
    
    async def publish(self, topic, message_id, payload):
        """Publish a message to a topic"""
        message = {
            "type": "publish",
            "topic": topic,
            "message": {
                "id": message_id,
                "payload": payload
            },
            "request_id": str(uuid.uuid4())
        }
        await self.websocket.send(json.dumps(message))
        print(f"📤 Published to topic '{topic}': {payload}")
    
    async def ping(self):
        """Send a ping to the server"""
        message = {
            "type": "ping",
            "request_id": str(uuid.uuid4())
        }
        await self.websocket.send(json.dumps(message))
        print("🏓 Ping sent")
    
    async def listen(self):
        """Listen for incoming messages"""
        try:
            async for message in self.websocket:
                data = json.loads(message)
                timestamp = datetime.now().strftime("%H:%M:%S")
                
                if data.get("type") == "pong":
                    print(f"[{timestamp}] 🏓 Pong received")
                elif data.get("type") == "ack":
                    print(f"[{timestamp}] ✅ Acknowledged: {data.get('status')} for {data.get('topic')}")
                elif data.get("type") == "error":
                    error_info = data.get("error", {})
                    print(f"[{timestamp}] ❌ Error: {error_info.get('code')} - {error_info.get('message')}")
                elif data.get("type") == "event":
                    # This is a published message
                    message_data = data.get("message", {})
                    print(f"[{timestamp}] 📨 [{data['topic']}] {message_data.get('payload')}")
                elif data.get("type") == "info":
                    print(f"[{timestamp}] ℹ️  Info: {data.get('msg')}")
                else:
                    print(f"[{timestamp}] 📨 {data}")
                    
        except websockets.exceptions.ConnectionClosed:
            print("🔌 Connection closed by server")
        except Exception as e:
            print(f"❌ Error listening: {e}")
    
    async def interactive_mode(self):
        """Interactive mode for manual testing"""
        print("\n🎮 Interactive Mode - Available commands:")
        print("  subscribe <topic> [client_id] [last_n] - Subscribe to a topic")
        print("  unsubscribe <topic> [client_id]        - Unsubscribe from a topic")
        print("  publish <topic> <message_id> <payload> - Publish a message")
        print("  ping                                    - Send ping to server")
        print("  quit                                    - Exit the client")
        print()
        
        while self.running:
            try:
                command = input("pubsub> ").strip().split()
                if not command:
                    continue
                
                if command[0] == "quit":
                    break
                elif command[0] == "subscribe" and len(command) > 1:
                    topic = command[1]
                    client_id = command[2] if len(command) > 2 else "default"
                    last_n = int(command[3]) if len(command) > 3 else 0
                    await self.subscribe(topic, client_id, last_n)
                elif command[0] == "unsubscribe" and len(command) > 1:
                    topic = command[1]
                    client_id = command[2] if len(command) > 2 else "default"
                    await self.unsubscribe(topic, client_id)
                elif command[0] == "publish" and len(command) > 3:
                    topic = command[1]
                    message_id = command[2]
                    payload = " ".join(command[3:])
                    await self.publish(topic, message_id, {"message": payload})
                elif command[0] == "ping":
                    await self.ping()
                else:
                    print("❌ Invalid command. Type 'quit' to exit.")
                    
            except KeyboardInterrupt:
                break
            except Exception as e:
                print(f"❌ Error: {e}")

async def demo_mode():
    """Demo mode with automated testing"""
    client = PubSubClient()
    
    if not await client.connect():
        return
    
    try:
        # Subscribe to demo topics
        await client.subscribe("news", "demo-client-1", 5)
        await client.subscribe("weather", "demo-client-1", 3)
        
        # Wait a bit for subscription confirmation
        await asyncio.sleep(1)
        
        # Publish some demo messages
        await client.publish("news", str(uuid.uuid4()), {
            "headline": "Breaking News",
            "content": "This is a demo message from the client"
        })
        
        await client.publish("weather", str(uuid.uuid4()), {
            "location": "New York",
            "temperature": "72°F",
            "condition": "Sunny"
        })
        
        # Send ping
        await client.ping()
        
        # Listen for a few seconds
        print("👂 Listening for messages for 10 seconds...")
        await asyncio.sleep(10)
        
    finally:
        await client.disconnect()

def signal_handler(signum, frame):
    """Handle Ctrl+C gracefully"""
    print("\n🛑 Shutting down...")
    sys.exit(0)

async def main():
    parser = argparse.ArgumentParser(description="Pub/Sub WebSocket Client")
    parser.add_argument("--uri", default="ws://localhost:8080/ws", help="WebSocket URI")
    parser.add_argument("--mode", choices=["interactive", "demo"], default="interactive", 
                       help="Client mode")
    
    args = parser.parse_args()
    
    # Set up signal handler
    signal.signal(signal.SIGINT, signal_handler)
    
    if args.mode == "demo":
        await demo_mode()
    else:
        client = PubSubClient(args.uri)
        
        if not await client.connect():
            return
        
        try:
            # Start listening in background
            listen_task = asyncio.create_task(client.listen())
            
            # Run interactive mode
            await client.interactive_mode()
            
            # Cancel listen task
            listen_task.cancel()
            
        finally:
            await client.disconnect()

if __name__ == "__main__":
    asyncio.run(main())
