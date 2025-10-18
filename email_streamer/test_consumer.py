#!/usr/bin/env python3
"""
Test script for the email consumer.
This script demonstrates the consume_loop functionality.
"""

import asyncio
import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from producer.synthetic import send_synthetic
from worker.consumer import consume_loop

async def test_consumer():
    """Test the consumer by sending some emails and consuming them."""
    print("Testing Email Consumer...")
    
    # Start the consumer loop in the background
    consumer_task = asyncio.create_task(consume_loop())
    
    # Give the consumer a moment to start
    await asyncio.sleep(1)
    
    # Send some test emails
    print("Sending 3 test emails...")
    await send_synthetic(3)
    
    # Let the consumer process them
    print("Waiting for consumer to process emails...")
    await asyncio.sleep(2)
    
    # Cancel the consumer task
    consumer_task.cancel()
    try:
        await consumer_task
    except asyncio.CancelledError:
        pass
    
    print("Test completed!")

if __name__ == "__main__":
    asyncio.run(test_consumer())
