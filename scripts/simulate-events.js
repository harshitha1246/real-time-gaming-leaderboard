const { Kafka } = require('kafkajs');

const brokers = (process.env.KAFKA_BOOTSTRAP_SERVERS || 'localhost:9092').split(',').map((entry) => entry.trim());
const topic = process.env.KAFKA_TOPIC_MATCH_EVENTS || 'match-events';
const players = Number(process.env.PLAYER_COUNT || 5000);
const eventsPerPlayer = Number(process.env.EVENTS_PER_PLAYER || 2);
const delayMs = Number(process.env.EVENT_DELAY_MS || 20);
const regions = ['NA', 'EU', 'APAC'];
const eventTypes = [
  { type: 'KILL', score: 15 },
  { type: 'DEATH', score: -5 },
  { type: 'ASSIST', score: 3 },
  { type: 'WIN', score: 25 },
  { type: 'LOSS', score: -12 },
];

function pickPlayer(index) {
  return `player_${String((index % players) + 1).padStart(4, '0')}`;
}

function createEvent(playerId, index) {
  const template = eventTypes[index % eventTypes.length];
  return {
    player_id: playerId,
    match_id: `match_${String(index % 100000).padStart(6, '0')}`,
    event_type: template.type,
    score_delta: template.score,
    region: regions[index % regions.length],
    event_timestamp: Date.now(),
  };
}

function sleep(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function main() {
  const kafka = new Kafka({ clientId: 'event-simulator', brokers });
  const producer = kafka.producer();

  await producer.connect();

  for (let eventIndex = 0; eventIndex < players * eventsPerPlayer; eventIndex += 1) {
    const playerId = pickPlayer(eventIndex);
    await producer.send({
      topic,
      messages: [{ key: playerId, value: JSON.stringify(createEvent(playerId, eventIndex)) }],
    });

    if (delayMs > 0) {
      await sleep(delayMs);
    }
  }

  await producer.disconnect();
  console.log(`Simulated events for ${players} players into ${topic}`);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
