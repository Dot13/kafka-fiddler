# Send single message
curl -X POST "http://localhost:8081/api/producer/single?topic=tpx"

# Send bulk messages (1000 messages, 4 threads)
curl -X POST "http://localhost:8081/api/producer/bulk?topic=tpx&messageCount=10"

# Check producer stats
curl "http://localhost:8081/api/producer/stats"

# Check consumer stats
curl "http://localhost:8081/api/consumer/stats"