#!/usr/bin/env python3
"""
REST API client example for the Pub/Sub system.
This script demonstrates how to use the REST API for topic management and monitoring.
"""

import requests
import json
import time
import argparse
from datetime import datetime

class PubSubRESTClient:
    def __init__(self, base_url="http://localhost:8080"):
        self.base_url = base_url
        self.session = requests.Session()
    
    def health_check(self):
        """Check system health"""
        try:
            response = self.session.get(f"{self.base_url}/health")
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"❌ Health check failed: {e}")
            return None
    
    def create_topic(self, topic_name):
        """Create a new topic"""
        try:
            response = self.session.post(
                f"{self.base_url}/topics",
                json={"name": topic_name}
            )
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"❌ Failed to create topic '{topic_name}': {e}")
            return None
    
    def list_topics(self):
        """List all topics"""
        try:
            response = self.session.get(f"{self.base_url}/topics")
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"❌ Failed to list topics: {e}")
            return None
    
    def delete_topic(self, topic_name):
        """Delete a topic"""
        try:
            response = self.session.delete(f"{self.base_url}/topics/{topic_name}")
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"❌ Failed to delete topic '{topic_name}': {e}")
            return None
    
    def get_system_stats(self):
        """Get system-wide statistics"""
        try:
            response = self.session.get(f"{self.base_url}/stats")
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"❌ Failed to get system stats: {e}")
            return None

def print_json(data, title=""):
    """Pretty print JSON data"""
    if title:
        print(f"\n📊 {title}")
        print("=" * 50)
    print(json.dumps(data, indent=2))

def demo_mode():
    """Run a demo of the REST API"""
    client = PubSubRESTClient()
    
    print("🚀 Pub/Sub REST API Demo")
    print("=" * 50)
    
    # Health check
    health = client.health_check()
    if health:
        print_json(health, "Health Check")
    else:
        print("❌ Server is not responding. Make sure the server is running.")
        return
    
    # Create some topics
    topics_to_create = ["news", "weather", "sports", "tech"]
    print(f"\n📝 Creating topics: {', '.join(topics_to_create)}")
    
    for topic in topics_to_create:
        result = client.create_topic(topic)
        if result:
            print(f"✅ {result.get('message', 'Topic created successfully')}")
        else:
            print(f"❌ Failed to create topic: {topic}")
    
    # List topics
    topics = client.list_topics()
    if topics:
        print_json(topics, "All Topics")
    
    # Get system stats (includes topic stats)
    system_stats = client.get_system_stats()
    if system_stats:
        print_json(system_stats, "System Statistics")
    
    # Wait a bit
    print("\n⏳ Waiting 5 seconds...")
    time.sleep(5)
    
    # Get updated stats
    updated_stats = client.get_system_stats()
    if updated_stats:
        print_json(updated_stats, "Updated System Statistics")
    
    # Delete a topic
    topic_to_delete = "sports"
    print(f"\n🗑️  Deleting topic: {topic_to_delete}")
    result = client.delete_topic(topic_to_delete)
    if result:
        print(f"✅ {result.get('message', 'Topic deleted successfully')}")
    
    # List topics again
    topics = client.list_topics()
    if topics:
        print_json(topics, "Topics After Deletion")

def interactive_mode():
    """Interactive mode for manual testing"""
    client = PubSubRESTClient()
    
    print("\n🎮 Interactive REST API Mode")
    print("Available commands:")
    print("  health                    - Check system health")
    print("  create <topic>           - Create a topic")
    print("  list                     - List all topics")
    print("  system-stats             - Get system statistics")
    print("  delete <topic>           - Delete a topic")
    print("  quit                     - Exit")
    print()
    
    while True:
        try:
            command = input("rest> ").strip().split()
            if not command:
                continue
            
            if command[0] == "quit":
                break
            elif command[0] == "health":
                result = client.health_check()
                if result:
                    print_json(result)
            elif command[0] == "create" and len(command) > 1:
                result = client.create_topic(command[1])
                if result:
                    print(f"✅ {result.get('message', 'Topic created successfully')}")
            elif command[0] == "list":
                result = client.list_topics()
                if result:
                    print_json(result)
            elif command[0] == "system-stats":
                result = client.get_system_stats()
                if result:
                    print_json(result)
            elif command[0] == "delete" and len(command) > 1:
                result = client.delete_topic(command[1])
                if result:
                    print(f"✅ {result.get('message', 'Topic created successfully')}")
            else:
                print("❌ Invalid command. Type 'quit' to exit.")
                
        except KeyboardInterrupt:
            break
        except Exception as e:
            print(f"❌ Error: {e}")

def main():
    parser = argparse.ArgumentParser(description="Pub/Sub REST API Client")
    parser.add_argument("--url", default="http://localhost:8080", 
                       help="Base URL for the REST API")
    parser.add_argument("--mode", choices=["interactive", "demo"], default="interactive",
                       help="Client mode")
    
    args = parser.parse_args()
    
    # Update client with custom URL
    global client
    client = PubSubRESTClient(args.url)
    
    if args.mode == "demo":
        demo_mode()
    else:
        interactive_mode()

if __name__ == "__main__":
    main()
