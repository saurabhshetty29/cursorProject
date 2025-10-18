#!/usr/bin/env python3
"""
Email Streamer Setup Test
This script tests if all dependencies are properly installed and configured.
"""

import sys
import os
from pathlib import Path

def test_imports():
    """Test if all required modules can be imported."""
    print("Testing imports...")
    
    try:
        import fastapi
        print("✓ FastAPI imported successfully")
    except ImportError as e:
        print(f"✗ FastAPI import failed: {e}")
        return False
    
    try:
        import redis
        print("✓ Redis imported successfully")
    except ImportError as e:
        print(f"✗ Redis import failed: {e}")
        return False
    
    try:
        import pydantic
        print("✓ Pydantic imported successfully")
    except ImportError as e:
        print(f"✗ Pydantic import failed: {e}")
        return False
    
    try:
        import faker
        print("✓ Faker imported successfully")
    except ImportError as e:
        print(f"✗ Faker import failed: {e}")
        return False
    
    return True

def test_redis_connection():
    """Test Redis connection."""
    print("\nTesting Redis connection...")
    
    try:
        import redis.asyncio as redis
        import asyncio
        
        async def test_redis():
            try:
                client = redis.Redis(host='localhost', port=6379, db=0)
                await client.ping()
                await client.close()
                return True
            except Exception as e:
                print(f"✗ Redis connection failed: {e}")
                return False
        
        result = asyncio.run(test_redis())
        if result:
            print("✓ Redis connection successful")
        return result
        
    except Exception as e:
        print(f"✗ Redis test failed: {e}")
        return False

def test_project_structure():
    """Test if project structure is correct."""
    print("\nTesting project structure...")
    
    required_files = [
        "src/app.py",
        "src/stream/redis_stream.py",
        "src/producer/synthetic.py",
        "src/worker/consumer.py",
        "src/utils/schemas.py",
        "src/utils/settings.py",
        "public/index.html",
        "requirements.txt",
        ".env"
    ]
    
    all_exist = True
    for file_path in required_files:
        if Path(file_path).exists():
            print(f"✓ {file_path} exists")
        else:
            print(f"✗ {file_path} missing")
            all_exist = False
    
    return all_exist

def test_app_import():
    """Test if the main app can be imported."""
    print("\nTesting app import...")
    
    try:
        # Add src to path
        src_dir = Path(__file__).parent / "src"
        sys.path.insert(0, str(src_dir))
        
        from app import app
        print("✓ Main app imported successfully")
        return True
        
    except Exception as e:
        print(f"✗ App import failed: {e}")
        return False

def main():
    """Run all tests."""
    print("Email Streamer Setup Test")
    print("=" * 40)
    
    tests = [
        test_imports,
        test_redis_connection,
        test_project_structure,
        test_app_import
    ]
    
    passed = 0
    total = len(tests)
    
    for test in tests:
        if test():
            passed += 1
        print()
    
    print("=" * 40)
    print(f"Tests passed: {passed}/{total}")
    
    if passed == total:
        print("✓ All tests passed! Setup is complete.")
        print("\nTo start the application, run:")
        print("  python run.py")
        print("\nOr:")
        print("  cd src && python app.py")
    else:
        print("✗ Some tests failed. Please check the errors above.")
        return 1
    
    return 0

if __name__ == "__main__":
    sys.exit(main())
