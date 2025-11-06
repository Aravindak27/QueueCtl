# QueueCTL - Background Job Queue System

A CLI-based background job queue system implemented in Python that manages background jobs with worker processes, handles retries using exponential backoff, and maintains a Dead Letter Queue (DLQ) for permanently failed jobs.

## Features

- Enqueue and manage background jobs
- Run multiple worker processes
- Automatic retry with exponential backoff
- Dead Letter Queue for permanently failed jobs
- Persistent job storage across restarts
- Configurable retry count and backoff base
- Graceful shutdown of workers

## System Requirements

- Python 3.6 or higher

## Installation

1. Clone this repository:
   ```bash
   git clone <repository-url>
   cd queuectl
   ```

2. Make the script executable (Linux/Mac):
   ```bash
   chmod +x queuectl.py
   ```

## Usage

### Enqueue a Job

```bash
python queuectl.py enqueue '{"id":"job1","command":"echo Hello World"}'
```

### Start Workers

```bash
python queuectl.py worker start --count 3
```

### Stop Workers

```bash
python queuectl.py worker stop
```

### View Queue Status

```bash
python queuectl.py status
```

### List Jobs by State

```bash
python queuectl.py list --state pending
```

### Dead Letter Queue Management

List DLQ jobs:
```bash
python queuectl.py dlq list
```

Retry a DLQ job:
```bash
python queuectl.py dlq retry job1
```

### Configuration

Set configuration values:
```bash
python queuectl.py config set max-retries 5
```

## Job Lifecycle

| State | Description |
|-------|-------------|
| `pending` | Waiting to be picked up by a worker |
| `processing` | Currently being executed |
| `completed` | Successfully executed |
| `failed` | Failed, but retryable |
| `dead` | Permanently failed (moved to DLQ) |

## Persistence

Job data is stored in JSON files:
- `jobs.json` - Active jobs
- `dlq.json` - Dead letter queue jobs

## Architecture Overview

### Job Structure

Each job contains:
```json
{
  "id": "unique-job-id",
  "command": "echo 'Hello World'",
  "state": "pending",
  "attempts": 0,
  "max_retries": 3,
  "created_at": "2025-11-04T10:30:00Z",
  "updated_at": "2025-11-04T10:30:00Z"
}
```

### Retry Mechanism

Failed jobs are retried with exponential backoff:
```
delay = 2 ^ attempts
```

After max_retries is exceeded, jobs are moved to the Dead Letter Queue.

### Worker Management

- Multiple workers can process jobs in parallel
- Workers use locking to prevent duplicate processing
- Graceful shutdown waits for current jobs to complete

## Testing

### Automated Tests

Run the comprehensive test suite:
```bash
python simple_test.py
```

This will test:
- Basic job enqueue and processing
- Worker functionality with multiple jobs
- DLQ functionality with failing jobs

### Manual Testing

To test the functionality manually:

1. Enqueue a few jobs:
   ```bash
   python queuectl.py enqueue '{"id":"test1","command":"echo Test Job 1"}'
   python queuectl.py enqueue '{"id":"test2","command":"timeout 2 >nul && echo Test Job 2"}'
   ```

2. Start workers:
   ```bash
   python queuectl.py worker start --count 2
   ```

3. Check status:
   ```bash
   python queuectl.py status
   ```
