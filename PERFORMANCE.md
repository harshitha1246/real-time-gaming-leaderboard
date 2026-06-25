# Performance Test Plan and Baseline

## Methodology

1. Start the Docker Compose stack.
2. Load a few hundred player profiles into `player-profiles`.
3. Run the event simulator with at least 5,000 unique players and continuous event generation for at least 10 minutes.
4. Use the ksqlDB CLI to inspect the persistent query state and identify the consumer group for `leaderboard` with `DESCRIBE EXTENDED leaderboard;`.
5. Measure consumer lag with `kafka-consumer-groups.sh` while the simulator is running.

## What To Record

- Total number of generated events.
- Processing lag before the test, during the test, and after the test.
- Whether lag grows steadily or stays bounded.
- Whether the leaderboard remains responsive under load.

## Baseline Observation Template

- Events generated:
- Duration:
- Peak lag:
- Steady-state lag:
- Bottleneck notes:

## Expected Scaling Considerations

At much larger scales, likely bottlenecks are Kafka partition count, ksqlDB query parallelism, network throughput, and the number of materialized aggregations maintained per event.
