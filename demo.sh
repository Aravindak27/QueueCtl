echo "QueueCTL Demo Script"
echo "==================="

rm -f jobs.json dlq.json

echo "1. Enqueuing jobs..."
python queuectl.py enqueue '{"id":"job1","command":"echo Hello from Job 1"}'
python queuectl.py enqueue '{"id":"job2","command":"sleep 2 && echo Hello from Job 2"}'
python queuectl.py enqueue '{"id":"job3","command":"echo Hello from Job 3"}'

echo ""
echo "2. Checking queue status..."
python queuectl.py status

echo ""
echo "3. Listing pending jobs..."
python queuectl.py list --state pending

echo ""
echo "4. Starting 2 workers..."
python queuectl.py worker start --count 2 &

echo ""
echo "5. Waiting for jobs to complete..."
sleep 5

echo ""
echo "6. Checking final status..."
python queuectl.py status

echo ""
echo "Demo completed!"