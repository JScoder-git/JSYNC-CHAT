/**
 * JSync Chat - Realtime chat between multiple PCs
 * 
 * Run on any PC: npm start
 * Auto-generates device ID from hostname + username
 * 
 * Features:
 * - Realtime messaging
 * - Offline support: missed messages sync when you come back online
 */

import { SyncedDatabase } from 'jsync-engine';
import * as readline from 'node:readline';
import * as os from 'node:os';
import * as fs from 'node:fs';
import * as path from 'node:path';

const deviceId = process.argv[2] || `${os.hostname()}-${os.userInfo().username}`;
const SERVER_URL = 'ws://15.207.175.114:3001/sync';
const STATE_FILE = path.join(process.cwd(), `.sync-state-${deviceId}.json`);

// Load last known server version (for pull on reconnect)
function loadLastVersion(): number {
  try {
    if (fs.existsSync(STATE_FILE)) {
      const data = JSON.parse(fs.readFileSync(STATE_FILE, 'utf-8'));
      return data.lastVersion || 0;
    }
  } catch {}
  return 0;
}

function saveLastVersion(version: number): void {
  try {
    fs.writeFileSync(STATE_FILE, JSON.stringify({ lastVersion: version, updatedAt: Date.now() }));
  } catch {}
}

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
    retry: { maxRetries: 10, baseDelay: 1000, maxDelay: 30000 },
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
  let lastVersion = loadLastVersion();

  db.on('onStateChange', (state) => {
    if (state.connected && !connected) {
      connected = true;
      console.log(`✅ Online`);

      // Pull missed messages from server
      pullMissedMessages(db);

      rl.prompt();
    } else if (!state.connected && connected) {
      connected = false;
      console.log(`❌ Offline (messages will sync when back online)`);
    }
  });

  db.on('onSyncComplete', () => {});

  db.on('onRemoteChange', (change) => {
    if (change.table === 'messages' && change.operation === 'insert') {
      const sender = change.changes.sender as string;
      const text = change.changes.text as string;
      const timestamp = change.changes.timestamp as number;

      // Track the version for next pull
      if (change.version && change.version > lastVersion) {
        lastVersion = change.version;
        saveLastVersion(lastVersion);
      }

      if (sender && sender !== deviceId) {
        process.stdout.clearLine(0);
        process.stdout.cursorTo(0);
        const time = new Date(timestamp).toLocaleTimeString();
        console.log(`  [${time}] ${sender}: ${text}`);
        rl.prompt();
      }
    }
  });

  db.on('onError', () => {});

  // Connect AFTER all listeners registered
  db.connect();

  // Pull missed messages on connect
  function pullMissedMessages(db: SyncedDatabase) {
    try {
      // Send a pull request to get messages we missed while offline
      const pullMessage = {
        type: 'pull' as const,
        payload: {
          type: 'pull' as const,
          since: { messages: lastVersion },
        },
        deviceId,
        timestamp: Date.now(),
      };

      // Use forceSync to trigger pull - the transport will send buffered + pull
      db.forceSync();
    } catch {}
  }

  // Handle user input
  rl.on('line', (line: string) => {
    const text = line.trim();
    if (!text) {
      rl.prompt();
      return;
    }

    if (text === '/quit') {
      saveLastVersion(lastVersion);
      db.close();
      process.exit(0);
    }

    if (text === '/history') {
      const msgs = db.query('messages', undefined, { orderBy: 'timestamp' });
      console.log('');
      msgs.forEach((m: any) => {
        const time = new Date(m.timestamp).toLocaleTimeString();
        const tag = m.sender === deviceId ? ' (you)' : '';
        console.log(`  [${time}] ${m.sender}${tag}: ${m.text}`);
      });
      console.log('');
      rl.prompt();
      return;
    }

    if (text === '/status') {
      const state = db.getState();
      console.log(`\n  Connected: ${state.connected}`);
      console.log(`  Pending: ${state.pendingCount}`);
      console.log(`  Last sync: ${state.lastSyncAt ? new Date(state.lastSyncAt).toISOString() : 'never'}`);
      console.log(`  Last version: ${lastVersion}\n`);
      rl.prompt();
      return;
    }

    // Send message
    db.insert('messages', {
      id: `${deviceId}-${Date.now()}`,
      sender: deviceId,
      text,
      timestamp: Date.now(),
    });

    rl.prompt();
  });

  rl.on('close', () => {
    saveLastVersion(lastVersion);
    db.close();
    process.exit(0);
  });
}

main().catch((err) => {
  console.error('Fatal:', err);
  process.exit(1);
});
