import json
import os
import subprocess
import sys
import time

def run_command(cmd):
    """Run a command and return the result"""
    print(f"Running: {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    print(f"Exit code: {result.returncode}")
    if result.stdout:
        print(f"Stdout: {result.stdout}")
    if result.stderr:
        print(f"Stderr: {result.stderr}")
    print("-" * 40)
    return result

def main():
    if os.path.exists("jobs.json"):
        os.remove("jobs.json")
    if os.path.exists("dlq.json"):
        os.remove("dlq.json")
    
    print("=== QueueCTL Simple Test ===\n")
    
    print("1. Enqueuing a simple job...")
    cmd = f'{sys.executable} queuectl.py enqueue "{{\\"id\\":\\"test1\\",\\"command\\":\\"echo Hello World\\"}}"'
    run_command(cmd)
    
    print("2. Checking status...")
    cmd = f'{sys.executable} queuectl.py status'
    run_command(cmd)
    
    print("3. Listing jobs...")
    cmd = f'{sys.executable} queuectl.py list'
    run_command(cmd)
    
    print("4. Listing pending jobs...")
    cmd = f'{sys.executable} queuectl.py list --state pending'
    run_command(cmd)
    
    print("Simple test completed!")

if __name__ == "__main__":
    main()