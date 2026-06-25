# Real-Time Gaming Leaderboard

This repository contains a Dockerized Kafka + ksqlDB stack, a Node.js dashboard API, a browser UI, and producer scripts for a real-time gaming leaderboard.

## Run The Stack

1. Copy `.env.example` to `.env`.
2. Start the infrastructure and app containers:
   ```bash
   docker compose up -d
   ```
3. Open the ksqlDB CLI:
   ```bash
   docker compose exec ksqldb-cli ksql http://ksqldb-server:8088
   ```
4. Apply the ksql scripts in order:
   ```bash
   CREATE STREAM and TABLE definitions from ksql/01-create-sources.ksql
   CREATE STREAM AS SELECT from ksql/02-enrich-stream.ksql
   CREATE TABLE AS SELECT from ksql/03-leaderboard.ksql
   CREATE TABLE AS SELECT from ksql/04-bot-detection.ksql
   ```
5. Install dependencies and start the API if you are running it outside Docker:
   ```bash
   npm install
   npm start
   ```

## ksqlDB Scripts

- `ksql/01-create-sources.ksql`
- `ksql/02-enrich-stream.ksql`
- `ksql/03-leaderboard.ksql`
- `ksql/04-bot-detection.ksql`

## Pull Query vs Push Query

Pull queries are the right fit for a one-off lookup such as reading a single player's current score. They execute as a short request and return the latest materialized state at the moment the query completes.

Push queries are the right fit for live dashboards and alerts. They keep a streaming connection open and forward new results as ksqlDB processes events, which makes them eventually consistent from the client perspective.

Implementation-wise, pull queries use one HTTP request to the ksqlDB query endpoint, while push queries use a long-lived streaming request to `/query-stream`.

## Scripts

- `scripts/load-profiles.js` publishes player profiles to the `player-profiles` topic.
- `scripts/simulate-events.js` publishes live match events to the `match-events` topic.
- `scripts/simulate-bot.sh` and `scripts/simulate-bot.js` publish many `KILL` events for one player to trigger suspicious activity.

## API Endpoints

- `GET /player/:playerId/score` returns a single player's current score.
- `GET /api/player/:playerId` is an alternate lookup endpoint.
- `GET /api/health` is a simple health probe.
- `ws://localhost:3000/ws/leaderboard` streams leaderboard updates.
- `ws://localhost:3000/ws/bot-alerts` streams suspicious-activity alerts.

## Performance Notes

See `PERFORMANCE.md` for the required load-testing methodology and measurement template.
