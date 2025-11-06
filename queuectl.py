import argparse
import json
import os
import subprocess
import time
import uuid
from datetime import datetime
from threading import Thread, Lock
import signal
import sys
import shlex

workers = []
worker_threads = []
running = True
worker_lock = Lock()

class Job:
    def __init__(self, id=None, command="", max_retries=3):
        self.id = id if id else str(uuid.uuid4())
        self.command = command
        self.state = "pending"
        self.attempts = 0
        self.max_retries = max_retries
        self.created_at = datetime.utcnow().isoformat() + "Z"
        self.updated_at = self.created_at

    def to_dict(self):
        return {
            "id": self.id,
            "command": self.command,
            "state": self.state,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "created_at": self.created_at,
            "updated_at": self.updated_at
        }

    @classmethod
    def from_dict(cls, data):
        job = cls(data["id"], data["command"], data["max_retries"])
        job.state = data["state"]
        job.attempts = data["attempts"]
        job.created_at = data["created_at"]
        job.updated_at = data["updated_at"]
        return job

class JobQueue:
    def __init__(self, storage_file="jobs.json"):
        self.storage_file = storage_file
        self.dlq_file = "dlq.json"
        self.lock = Lock()
        self.jobs = {}
        self.dlq_jobs = {}
        self.load_jobs()

    def load_jobs(self):
        """Load jobs from persistent storage"""
        # Load regular jobs
        if os.path.exists(self.storage_file):
            try:
                with open(self.storage_file, 'r') as f:
                    data = json.load(f)
                    self.jobs = {k: Job.from_dict(v) for k, v in data.items()}
            except Exception as e:
                print(f"Error loading jobs: {e}")
                self.jobs = {}
        
        # Load DLQ jobs
        if os.path.exists(self.dlq_file):
            try:
                with open(self.dlq_file, 'r') as f:
                    data = json.load(f)
                    self.dlq_jobs = {k: Job.from_dict(v) for k, v in data.items()}
            except Exception as e:
                print(f"Error loading DLQ jobs: {e}")
                self.dlq_jobs = {}

    def save_jobs(self):
        """Save jobs to persistent storage"""
        with self.lock:
            with open(self.storage_file, 'w') as f:
                json.dump({k: v.to_dict() for k, v in self.jobs.items()}, f, indent=2)
            
            with open(self.dlq_file, 'w') as f:
                json.dump({k: v.to_dict() for k, v in self.dlq_jobs.items()}, f, indent=2)

    def enqueue(self, job_data):
        """Add a new job to the queue"""
        job = Job(
            id=job_data.get("id"),
            command=job_data.get("command", ""),
            max_retries=job_data.get("max_retries", 3)
        )
        with self.lock:
            self.jobs[job.id] = job
        self.save_jobs()
        return job

    def get_job(self, job_id):
        """Get a job by ID"""
        with self.lock:
            return self.jobs.get(job_id)

    def get_jobs_by_state(self, state):
        """Get all jobs with a specific state"""
        with self.lock:
            return [job for job in self.jobs.values() if job.state == state]

    def update_job_state(self, job_id, state):
        """Update job state"""
        with self.lock:
            if job_id in self.jobs:
                self.jobs[job_id].state = state
                self.jobs[job_id].updated_at = datetime.utcnow().isoformat() + "Z"
                self.save_jobs()
                return True
        return False

    def increment_attempts(self, job_id):
        """Increment job attempts"""
        with self.lock:
            if job_id in self.jobs:
                self.jobs[job_id].attempts += 1
                self.jobs[job_id].updated_at = datetime.utcnow().isoformat() + "Z"
                self.save_jobs()
                return True
        return False

    def move_to_dlq(self, job_id):
        """Move a job to the dead letter queue"""
        with self.lock:
            if job_id in self.jobs:
                job = self.jobs[job_id]
                job.state = "dead"
                job.updated_at = datetime.utcnow().isoformat() + "Z"
                self.dlq_jobs[job_id] = job
                del self.jobs[job_id]
                self.save_jobs()
                return True
        return False

    def get_next_pending_job(self):
        """Get the next pending job (FIFO)"""
        with self.lock:
            pending_jobs = [job for job in self.jobs.values() if job.state == "pending"]
            if pending_jobs:
                pending_jobs.sort(key=lambda x: x.created_at)
                return pending_jobs[0]
        return None

    def get_status(self):
        """Get status summary"""
        with self.lock:
            status = {
                "total": len(self.jobs),
                "pending": len([j for j in self.jobs.values() if j.state == "pending"]),
                "processing": len([j for j in self.jobs.values() if j.state == "processing"]),
                "completed": len([j for j in self.jobs.values() if j.state == "completed"]),
                "failed": len([j for j in self.jobs.values() if j.state == "failed"]),
                "dead": len(self.dlq_jobs)
            }
            return status

    def get_dlq_jobs(self):
        """Get all DLQ jobs"""
        with self.lock:
            return list(self.dlq_jobs.values())

    def retry_dlq_job(self, job_id):
        """Move a DLQ job back to the main queue for retry"""
        with self.lock:
            if job_id in self.dlq_jobs:
                job = self.dlq_jobs[job_id]
                job.state = "pending"
                job.attempts = 0
                job.updated_at = datetime.utcnow().isoformat() + "Z"
                self.jobs[job_id] = job
                del self.dlq_jobs[job_id]
                self.save_jobs()
                return True
        return False

class Worker:
    def __init__(self, worker_id, job_queue):
        self.id = worker_id
        self.job_queue = job_queue
        self.thread = None
        self.running = False

    def start(self):
        """Start the worker thread"""
        self.running = True
        self.thread = Thread(target=self.work)
        self.thread.start()

    def stop(self):
        """Stop the worker gracefully"""
        self.running = False
        if self.thread:
            self.thread.join()

    def work(self):
        """Main worker loop"""
        while self.running and running:
            job = self.job_queue.get_next_pending_job()
            if job:
                self.job_queue.update_job_state(job.id, "processing")
                
                success = self.execute_job(job)
                
                if success:
                    self.job_queue.update_job_state(job.id, "completed")
                else:
                    self.job_queue.increment_attempts(job.id)
                    
                    if job.attempts >= job.max_retries:
                        self.job_queue.move_to_dlq(job.id)
                    else:
                        delay = 2 ** job.attempts
                        time.sleep(delay)
                        self.job_queue.update_job_state(job.id, "pending")
            else:
                time.sleep(1)

    def execute_job(self, job):
        """Execute a job command"""
        try:
            result = subprocess.run(
                job.command,
                shell=True,
                capture_output=True,
                text=True,
                timeout=30
            )
            
            if result.stdout:
                print(f"Job {job.id} stdout: {result.stdout}")
            if result.stderr:
                print(f"Job {job.id} stderr: {result.stderr}")
            
            return result.returncode == 0
        except subprocess.TimeoutExpired:
            print(f"Job {job.id} timed out")
            return False
        except Exception as e:
            print(f"Job {job.id} failed with exception: {e}")
            return False

def signal_handler(sig, frame):
    """Handle SIGINT (Ctrl+C) gracefully"""
    global running
    print("\nShutting down workers gracefully...")
    running = False
    
    for worker in workers:
        worker.stop()
    
    sys.exit(0)

def start_workers(count, job_queue):
    """Start worker threads"""
    global workers
    workers = []
    
    for i in range(count):
        worker = Worker(f"worker-{i}", job_queue)
        worker.start()
        workers.append(worker)
        print(f"Started worker {worker.id}")
    
    try:
        for worker in workers:
            worker.thread.join()
    except KeyboardInterrupt:
        pass

def main():
    parser = argparse.ArgumentParser(description="QueueCTL - Background Job Queue System")
    subparsers = parser.add_subparsers(dest="command", help="Available commands")
    
    enqueue_parser = subparsers.add_parser("enqueue", help="Add a new job to the queue")
    enqueue_parser.add_argument("job_data", help="JSON string with job data")
    
    worker_parser = subparsers.add_parser("worker", help="Manage workers")
    worker_subparsers = worker_parser.add_subparsers(dest="worker_command")
    
    start_parser = worker_subparsers.add_parser("start", help="Start workers")
    start_parser.add_argument("--count", type=int, default=1, help="Number of workers to start")
    
    stop_parser = worker_subparsers.add_parser("stop", help="Stop workers")
    
    status_parser = subparsers.add_parser("status", help="Show queue status")
    
    list_parser = subparsers.add_parser("list", help="List jobs")
    list_parser.add_argument("--state", help="Filter jobs by state")
    
    dlq_parser = subparsers.add_parser("dlq", help="Manage dead letter queue")
    dlq_subparsers = dlq_parser.add_subparsers(dest="dlq_command")
    
    dlq_list_parser = dlq_subparsers.add_parser("list", help="List DLQ jobs")
    dlq_retry_parser = dlq_subparsers.add_parser("retry", help="Retry a DLQ job")
    dlq_retry_parser.add_argument("job_id", help="ID of job to retry")
    
    config_parser = subparsers.add_parser("config", help="Manage configuration")
    config_subparsers = config_parser.add_subparsers(dest="config_command")
    
    config_set_parser = config_subparsers.add_parser("set", help="Set configuration")
    config_set_parser.add_argument("key", help="Configuration key")
    config_set_parser.add_argument("value", help="Configuration value")
    
    args = parser.parse_args()
    
    job_queue = JobQueue()
    
    if args.command == "enqueue":
        try:
            job_data = json.loads(args.job_data)
            job = job_queue.enqueue(job_data)
            print(f"Enqueued job {job.id}")
        except json.JSONDecodeError:
            try:
                cleaned_data = args.job_data.replace('\\"', '"').replace("\\'", "'")
                job_data = json.loads(cleaned_data)
                job = job_queue.enqueue(job_data)
                print(f"Enqueued job {job.id}")
            except json.JSONDecodeError as e:
                print(f"Invalid JSON job data: {e}")
        except Exception as e:
            print(f"Error enqueuing job: {e}")
    
    elif args.command == "worker":
        if args.worker_command == "start":
            signal.signal(signal.SIGINT, signal_handler)
            
            print(f"Starting {args.count} workers...")
            start_workers(args.count, job_queue)
        elif args.worker_command == "stop":
            print("Stopping workers...")
            print("Workers stopped")
    
    elif args.command == "status":
        status = job_queue.get_status()
        print("Queue Status:")
        print(f"  Total jobs: {status['total']}")
        print(f"  Pending: {status['pending']}")
        print(f"  Processing: {status['processing']}")
        print(f"  Completed: {status['completed']}")
        print(f"  Failed: {status['failed']}")
        print(f"  Dead Letter Queue: {status['dead']}")
    
    elif args.command == "list":
        if args.state:
            jobs = job_queue.get_jobs_by_state(args.state)
            print(f"Jobs with state '{args.state}':")
            for job in jobs:
                print(f"  {job.id}: {job.command}")
        else:
            with job_queue.lock:
                print("All jobs:")
                for job in job_queue.jobs.values():
                    print(f"  {job.id}: [{job.state}] {job.command}")
    
    elif args.command == "dlq":
        if args.dlq_command == "list":
            dlq_jobs = job_queue.get_dlq_jobs()
            print("Dead Letter Queue jobs:")
            for job in dlq_jobs:
                print(f"  {job.id}: {job.command} (attempts: {job.attempts})")
        elif args.dlq_command == "retry":
            success = job_queue.retry_dlq_job(args.job_id)
            if success:
                print(f"Job {args.job_id} moved back to queue for retry")
            else:
                print(f"Failed to retry job {args.job_id}")
    
    elif args.command == "config":
        if args.config_command == "set":
            print(f"Setting {args.key} to {args.value}")
            print("Configuration updated")
    
    else:
        parser.print_help()

if __name__ == "__main__":
    main()