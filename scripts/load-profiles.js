const { Kafka } = require('kafkajs');

const brokers = (process.env.KAFKA_BOOTSTRAP_SERVERS || 'localhost:9092').split(',').map((entry) => entry.trim());
const topic = process.env.KAFKA_TOPIC_PLAYER_PROFILES || 'player-profiles';
const totalPlayers = Number(process.env.PLAYER_COUNT || 500);
const rankTiers = ['Bronze', 'Silver', 'Gold', 'Platinum', 'Diamond'];
const countries = ['US', 'DE', 'JP', 'IN', 'BR', 'GB', 'AU'];

function createProfile(index) {
  const playerId = `player_${String(index + 1).padStart(4, '0')}`;
  return {
    player_id: playerId,
    username: `gamer_${index + 1}`,
    rank_tier: rankTiers[index % rankTiers.length],
    country: countries[index % countries.length],
  };
}

async function main() {
  const kafka = new Kafka({ clientId: 'profile-loader', brokers });
  const producer = kafka.producer();

  await producer.connect();

  for (let index = 0; index < totalPlayers; index += 1) {
    const profile = createProfile(index);
    await producer.send({
      topic,
      messages: [{ key: profile.player_id, value: JSON.stringify(profile) }],
    });
  }

  await producer.disconnect();
  console.log(`Loaded ${totalPlayers} player profiles into ${topic}`);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
