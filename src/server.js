const http = require('http');
const path = require('path');
const express = require('express');
const cors = require('cors');
const WebSocket = require('ws');

const APP_PORT = Number(process.env.APP_PORT || 3000);
const KSQLDB_URL = process.env.KSQLDB_URL || 'http://localhost:8088';
const PUBLIC_DIR = path.join(__dirname, '..', 'public');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(PUBLIC_DIR));

function parseKsqlJsonLines(text) {
  return text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => JSON.parse(line));
}

async function fetchKsql(query, accept = 'application/json') {
  const response = await fetch(`${KSQLDB_URL}/query`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/vnd.ksql.v1+json',
      Accept: accept,
    },
    body: JSON.stringify({
      ksql: query,
      streamsProperties: { 'ksql.streams.auto.offset.reset': 'earliest' },
    }),
  });

  if (!response.ok) {
    throw new Error(`ksqlDB query failed with status ${response.status}`);
  }

  return response.text();
}

app.get('/api/player/:playerId', async (req, res) => {
  try {
    const { playerId } = req.params;
    const text = await fetchKsql(`SELECT player_id, username, total_score FROM leaderboard WHERE player_id = '${playerId}' LIMIT 1;`);
    const rows = parseKsqlJsonLines(text);
    const dataRow = rows.find((row) => row.row && Array.isArray(row.row.columns));
    if (!dataRow) {
      return res.status(404).json({ message: 'Player not found' });
    }

    const [returnedPlayerId, username, totalScore] = dataRow.row.columns;
    res.json({ playerId: returnedPlayerId, username, total_score: totalScore });
  } catch (error) {
    res.status(502).json({ message: error.message });
  }
});

app.get('/player/:playerId/score', async (req, res) => {
  try {
    const { playerId } = req.params;
    const text = await fetchKsql(`SELECT player_id, username, total_score FROM leaderboard WHERE player_id = '${playerId}' LIMIT 1;`);
    const rows = parseKsqlJsonLines(text);
    const dataRow = rows.find((row) => row.row && Array.isArray(row.row.columns));
    if (!dataRow) {
      return res.status(404).json({ message: 'Player not found' });
    }

    const [returnedPlayerId, username, totalScore] = dataRow.row.columns;
    res.json({ playerId: returnedPlayerId, username, total_score: totalScore });
  } catch (error) {
    res.status(502).json({ message: error.message });
  }
});

app.get('/api/health', (req, res) => {
  res.json({ ok: true });
});

app.get('/api/queries/compare', (req, res) => {
  res.json({
    pull: {
      useCases: ['single-player lookup', 'current score page', 'admin search'],
      consistency: 'Returns the latest materialized state at request time.',
      implementation: 'One short-lived HTTP request to /query.',
    },
    push: {
      useCases: ['live leaderboard', 'dashboard streaming', 'alerts'],
      consistency: 'Eventually consistent, delivered as updates are processed.',
      implementation: 'Long-lived streaming connection to /query-stream.',
    },
  });
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });
const leaderboardClients = new Set();
const alertClients = new Set();

function sleep(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function streamQuery(sql, onRow) {
  while (true) {
    try {
      const response = await fetch(`${KSQLDB_URL}/query-stream`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/vnd.ksql.v1+json',
          Accept: 'application/json',
        },
        body: JSON.stringify({
          sql,
          streamsProperties: { 'ksql.streams.auto.offset.reset': 'earliest' },
        }),
      });

      if (!response.ok || !response.body) {
        throw new Error(`ksqlDB stream failed with status ${response.status}`);
      }

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';

      while (true) {
        const { value, done } = await reader.read();
        if (done) {
          break;
        }

        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split(/\r?\n/);
        buffer = lines.pop() || '';

        for (const line of lines) {
          const trimmed = line.trim();
          if (!trimmed) {
            continue;
          }

          try {
            const parsed = JSON.parse(trimmed);
            if (parsed.row && Array.isArray(parsed.row.columns)) {
              onRow(parsed.row.columns);
            }
          } catch {
            continue;
          }
        }
      }
    } catch (error) {
      console.error('ksql stream reconnecting:', error.message);
      await sleep(2000);
    }
  }
}

wss.on('connection', (socket, request) => {
  if (request.url === '/ws/leaderboard') {
    leaderboardClients.add(socket);
    socket.on('close', () => leaderboardClients.delete(socket));
    return;
  }

  if (request.url === '/ws/bot-alerts') {
    alertClients.add(socket);
    socket.on('close', () => alertClients.delete(socket));
    return;
  }

  socket.close();
});

server.listen(APP_PORT, () => {
  console.log(`Dashboard API listening on ${APP_PORT}`);
});

streamQuery('SELECT player_id, username, rank_tier, country, total_score FROM leaderboard EMIT CHANGES;', (columns) => {
  const message = JSON.stringify({
    player_id: columns[0],
    username: columns[1],
    rank_tier: columns[2],
    country: columns[3],
    total_score: columns[4],
  });

  for (const client of leaderboardClients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  }
}).catch((error) => {
  console.error('Leaderboard stream failed to start', error.message);
});

streamQuery('SELECT player_id, username, kill_count FROM suspicious_activity EMIT CHANGES;', (columns) => {
  const message = JSON.stringify({
    player_id: columns[0],
    username: columns[1],
    kill_count: columns[2],
  });

  for (const client of alertClients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  }
}).catch((error) => {
  console.error('Suspicious activity stream failed to start', error.message);
});
