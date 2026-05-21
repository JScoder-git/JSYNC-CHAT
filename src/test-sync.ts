/**
 * JSync Chat - Realtime chat between multiple PCs
 * 
 * PC 1: npm run pc1
 * PC 2: npm run pc2
 */

import { SyncedDatabase } from 'jsync-engine';
import * as readline from 'node:readline';

import * as os from 'node:os';

const deviceId = process.argv[2] || `${os.hostname()}-${os.userInfo().username}`;
const SERVER_URL = 'ws://15.207.175.114:3001/sync';

async function main() {
  console.log(`\n💬 JSync Chat`);
  console.log(`👤 You: ${deviceId}`);
  console.log(`─`.repeat(40));

  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
    prompt: `${deviceId} > `,
  });

  const db = new SyncedDatabase({
    serverUrl: SERVER_URL,
    deviceId,
    dbName: `chat-${deviceId}`,
    conflictConfig: { defaultStrategy: 'merge' },
    retry: { maxRetries: 5, baseDelay: 1000, maxDelay: 30000 },
    batchSize: 50,
  });

  await db.initialize();

  db.createTable({
    name: 'messages',
    primaryKey: 'id',
    columns: [
      { name: 'id', type: 'TEXT' },
      { name: 'sender', type: 'TEXT' },
      { name: 'text', type: 'TEXT' },
      { name: 'timestamp', type: 'INTEGER' },
    ],
  });

  let connected = false;

  db.on('onStateChange', (state) => {
    if (state.connected && !connected) {
      connected = true;
      console.log(`✅ Online\n`);
      rl.prompt();
    } else if (!state.connected && connected) {
      connected = false;
      console.log(`❌ Offline`);
    }
  });

  db.on('onSyncComplete', () => {});

  db.on('onRemoteChange', (change) => {
    if (change.table === 'messages' && change.operation === 'insert') {
      const sender = change.changes.sender as string;
      const text = change.changes.text as string;
      if (sender && sender !== deviceId) {
        process.stdout.clearLine(0);
        process.stdout.cursorTo(0);
        console.log(`${sender} > ${text}`);
        rl.prompt();
      }
    }
  });

  db.on('onError', () => {});

  db.connect();

  rl.on('line', (line: string) => {
    const text = line.trim();
    if (!text) {
      rl.prompt();
      return;
    }

    if (text === '/quit') {
      db.close();
      process.exit(0);
    }

    if (text === '/history') {
      const msgs = db.query('messages');
      console.log('');
      msgs.forEach((m: any) => {
        const time = new Date(m.timestamp).toLocaleTimeString();
        console.log(`[${time}] ${m.sender}: ${m.text}`);
      });
      console.log('');
      rl.prompt();
      return;
    }

    db.insert('messages', {
      id: `${deviceId}-${Date.now()}`,
      sender: deviceId,
      text,
      timestamp: Date.now(),
    });

    rl.prompt();
  });

  rl.on('close', () => {
    db.close();
    process.exit(0);
  });
}

main().catch((err) => {
  console.error('Fatal:', err);
  process.exit(1);
});
