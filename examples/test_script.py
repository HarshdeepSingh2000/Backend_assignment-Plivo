#!/usr/bin/env python3
"""
Test script that demonstrates the full Pub/Sub system functionality.
This script creates multiple publishers and subscribers to test the system.
"""

import asyncio
import websockets
import json
import requests
import time
import random
import uuid
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

class PubSubTester:
    def __init__(self, base_url="http://localhost:8080", ws_url="ws://localhost:8080/ws"):
        self.base_url = base_url
        self.ws_url = ws_url
        self.api_url = base_url
        self.received_messages = []
        self.test_results = {}
    
    async def create_test_topics(self):
        """Create test topics via REST API"""
        topics = ["test-topic-1", "test-topic-2", "test-topic-3"]
        
        print("📝 Creating test topics...")
        for topic in topics:
            try:
                response = requests.post(f"{self.api_url}/topics", json={"name": topic})
                if response.status_code == 200:
                    print(f"✅ Created topic: {topic}")
                else:
                    print(f"⚠️  Topic {topic} may already exist")
            except Exception as e:
                print(f"❌ Failed to create topic {topic}: {e}")
    
    async def subscriber(self, subscriber_id, topics, duration=10):
        """Simulate a subscriber"""
        try:
            async with websockets.connect(self.ws_url) as websocket:
                print(f"👤 Subscriber {subscriber_id} connected")
                
                # Subscribe to topics
                for topic in topics:
                    await websocket.send(json.dumps({
                        "type": "subscribe",
                        "topic": topic,
                        "client_id": f"sub-{subscriber_id}",
                        "last_n": 0,
                        "request_id": str(uuid.uuid4())
                    }))
                    print(f"👤 Subscriber {subscriber_id} subscribed to {topic}")
                
                # Listen for messages
                start_time = time.time()
                message_count = 0
                
                while time.time() - start_time < duration:
                    try:
                        message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                        data = json.loads(message)
                        
                        if data.get("type") == "event" and "topic" in data and "message" in data:
                            message_count += 1
                            self.received_messages.append({
                                "subscriber_id": subscriber_id,
                                "topic": data["topic"],
                                "message": data["message"],
                                "timestamp": data.get("ts")
                            })
                            print(f"👤 Subscriber {subscriber_id} received: {data['message'].get('payload')}")
                            
                    except asyncio.TimeoutError:
                        continue
                    except Exception as e:
                        print(f"❌ Subscriber {subscriber_id} error: {e}")
                        break
                
                print(f"👤 Subscriber {subscriber_id} finished. Received {message_count} messages")
                return message_count
                
        except Exception as e:
            print(f"❌ Subscriber {subscriber_id} failed to connect: {e}")
            return 0
    
    async def publisher(self, publisher_id, topics, message_count=20):
        """Simulate a publisher"""
        try:
            async with websockets.connect(self.ws_url) as websocket:
                print(f"📤 Publisher {publisher_id} connected")
                
                for i in range(message_count):
                    topic = random.choice(topics)
                    message_data = {
                        "id": str(uuid.uuid4()),
                        "payload": {
                            "publisher_id": publisher_id,
                            "message_id": i,
                            "content": f"Test message {i} from publisher {publisher_id}",
                            "timestamp": datetime.now().isoformat()
                        }
                    }
                    
                    await websocket.send(json.dumps({
                        "type": "publish",
                        "topic": topic,
                        "message": message_data,
                        "request_id": str(uuid.uuid4())
                    }))
                    
                    print(f"📤 Publisher {publisher_id} published to {topic}: {message_data['payload']['content']}")
                    await asyncio.sleep(random.uniform(0.1, 0.5))  # Random delay
                
                print(f"📤 Publisher {publisher_id} finished publishing")
                
        except Exception as e:
            print(f"❌ Publisher {publisher_id} failed: {e}")
    
    def get_system_stats(self):
        """Get system statistics"""
        try:
            response = requests.get(f"{self.api_url}/stats")
            if response.status_code == 200:
                return response.json()
        except Exception as e:
            print(f"❌ Failed to get system stats: {e}")
        return None
    
    
    async def run_load_test(self):
        """Run a load test with multiple publishers and subscribers"""
        print("🚀 Starting Pub/Sub Load Test")
        print("=" * 50)
        
        # Create test topics
        await self.create_test_topics()
        
        topics = ["test-topic-1", "test-topic-2", "test-topic-3"]
        
        # Get initial stats
        initial_stats = self.get_system_stats()
        if initial_stats:
            print("\n📊 Initial System Stats:")
            print(json.dumps(initial_stats, indent=2))
        
        # Start subscribers
        print(f"\n👥 Starting 5 subscribers for {len(topics)} topics...")
        subscriber_tasks = []
        for i in range(5):
            task = asyncio.create_task(self.subscriber(f"sub-{i+1}", topics, duration=15))
            subscriber_tasks.append(task)
        
        # Wait a bit for subscribers to connect
        await asyncio.sleep(2)
        
        # Start publishers
        print(f"\n📤 Starting 3 publishers...")
        publisher_tasks = []
        for i in range(3):
            task = asyncio.create_task(self.publisher(f"pub-{i+1}", topics, message_count=10))
            publisher_tasks.append(task)
        
        # Wait for all tasks to complete
        print("\n⏳ Running test for 15 seconds...")
        await asyncio.gather(*subscriber_tasks, *publisher_tasks)
        
        # Get final stats
        final_stats = self.get_system_stats()
        if final_stats:
            print("\n📊 Final System Stats:")
            print(json.dumps(final_stats, indent=2))
        
        # Print test results
        print(f"\n📈 Test Results:")
        print(f"Total messages received: {len(self.received_messages)}")
        
        # Group by topic
        topic_counts = {}
        for msg in self.received_messages:
            topic = msg["topic"]
            topic_counts[topic] = topic_counts.get(topic, 0) + 1
        
        for topic, count in topic_counts.items():
            print(f"  {topic}: {count} messages")
        
        # System stats include topic stats
        print(f"\n📊 System Stats (includes topic stats):")
        if final_stats:
            print(json.dumps(final_stats, indent=2))
    
    async def run_websocket_test(self):
        """Test WebSocket functionality"""
        print("🔌 Testing WebSocket Functionality")
        print("=" * 50)
        
        try:
            async with websockets.connect(self.ws_url) as websocket:
                print("✅ Connected to WebSocket")
                
                # Test ping/pong
                await websocket.send(json.dumps({
                    "type": "ping",
                    "request_id": str(uuid.uuid4())
                }))
                response = await websocket.recv()
                data = json.loads(response)
                print(f"🏓 Ping/Pong test: {data}")
                
                # Test subscribe
                await websocket.send(json.dumps({
                    "type": "subscribe",
                    "topic": "websocket-test",
                    "client_id": "test-client",
                    "last_n": 0,
                    "request_id": str(uuid.uuid4())
                }))
                response = await websocket.recv()
                data = json.loads(response)
                print(f"📡 Subscribe test: {data}")
                
                # Test publish
                await websocket.send(json.dumps({
                    "type": "publish",
                    "topic": "websocket-test",
                    "message": {
                        "id": str(uuid.uuid4()),
                        "payload": {"message": "WebSocket test message"}
                    },
                    "request_id": str(uuid.uuid4())
                }))
                response = await websocket.recv()
                data = json.loads(response)
                print(f"📤 Publish test: {data}")
                
                # Test unsubscribe
                await websocket.send(json.dumps({
                    "type": "unsubscribe",
                    "topic": "websocket-test",
                    "client_id": "test-client",
                    "request_id": str(uuid.uuid4())
                }))
                response = await websocket.recv()
                data = json.loads(response)
                print(f"📡 Unsubscribe test: {data}")
                
        except Exception as e:
            print(f"❌ WebSocket test failed: {e}")
    
    def run_rest_api_test(self):
        """Test REST API functionality"""
        print("🌐 Testing REST API Functionality")
        print("=" * 50)
        
        # Health check
        try:
            response = requests.get(f"{self.api_url}/health")
            if response.status_code == 200:
                print("✅ Health check passed")
                print(json.dumps(response.json(), indent=2))
            else:
                print(f"❌ Health check failed: {response.status_code}")
        except Exception as e:
            print(f"❌ Health check error: {e}")
        
        # Create topic
        try:
            response = requests.post(f"{self.api_url}/topics", json={"name": "rest-test"})
            if response.status_code == 200:
                print("✅ Topic creation test passed")
                print(json.dumps(response.json(), indent=2))
            else:
                print(f"⚠️  Topic creation: {response.status_code}")
        except Exception as e:
            print(f"❌ Topic creation error: {e}")
        
        # List topics
        try:
            response = requests.get(f"{self.api_url}/topics")
            if response.status_code == 200:
                print("✅ Topic listing test passed")
                print(json.dumps(response.json(), indent=2))
            else:
                print(f"❌ Topic listing failed: {response.status_code}")
        except Exception as e:
            print(f"❌ Topic listing error: {e}")
        
        # Get system stats
        try:
            response = requests.get(f"{self.api_url}/stats")
            if response.status_code == 200:
                print("✅ System stats test passed")
                print(json.dumps(response.json(), indent=2))
            else:
                print(f"❌ System stats failed: {response.status_code}")
        except Exception as e:
            print(f"❌ System stats error: {e}")

async def main():
    tester = PubSubTester()
    
    print("🧪 Pub/Sub System Test Suite")
    print("=" * 50)
    
    # Test REST API
    tester.run_rest_api_test()
    
    # Test WebSocket
    await tester.run_websocket_test()
    
    # Run load test
    await tester.run_load_test()
    
    print("\n✅ All tests completed!")

if __name__ == "__main__":
    asyncio.run(main())
