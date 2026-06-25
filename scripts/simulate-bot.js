const { Kafka } = require('kafkajs');

const brokers = (process.env.KAFKA_BOOTSTRAP_SERVERS || 'localhost:9092').split(',').map((entry) => entry.trim());
const topic = process.env.KAFKA_TOPIC_MATCH_EVENTS || 'match-events';
const playerId = process.argv[2];
const totalEvents = Number(process.env.BOT_EVENT_COUNT || 160);
const delayMs = Number(process.env.BOT_EVENT_DELAY_MS || 15);

if (!playerId) {
  console.error('Usage: simulate-bot.sh <player_id>');
  process.exit(1);
}

function sleep(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function main() {
  const kafka = new Kafka({ clientId: 'bot-simulator', brokers });
  const producer = kafka.producer();

  await producer.connect();

  for (let index = 0; index < totalEvents; index += 1) {
    await producer.send({
      topic,
      messages: [{
        key: playerId,
        value: JSON.stringify({
          player_id: playerId,
          match_id: `bot_${Date.now()}_${index}`,
          event_type: 'KILL',
          score_delta: 15,
          region: 'NA',
          event_timestamp: Date.now(),
        }),
      }],
    });

    if (delayMs > 0) {
      await sleep(delayMs);
    }
  }

  await producer.disconnect();
  console.log(`Sent ${totalEvents} KILL events for ${playerId}`);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});