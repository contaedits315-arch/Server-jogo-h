import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import WebSocket from 'ws';

const port = 18547;
const child = spawn(process.execPath, ['server.js'], {
  cwd: new URL('.', import.meta.url),
  env: { ...process.env, PORT: String(port) },
  stdio: ['ignore', 'pipe', 'inherit']
});
let logs = '';
child.stdout.on('data', d => { logs += d.toString(); });
const sockets = [];
function client() {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}`);
    ws.inbox = [];
    ws.waiters = [];
    ws.on('message', raw => {
      let msg;
      try { msg = JSON.parse(raw.toString()); } catch { return; }
      const index = ws.waiters.findIndex(w => w.predicate(msg));
      if (index >= 0) ws.waiters.splice(index, 1)[0].resolve(msg);
      else ws.inbox.push(msg);
    });
    sockets.push(ws);
    ws.on('open', () => resolve(ws));
    ws.on('error', reject);
  });
}
function receive(ws, predicate, timeout = 5000) {
  const index = ws.inbox.findIndex(predicate);
  if (index >= 0) return Promise.resolve(ws.inbox.splice(index, 1)[0]);
  return new Promise((resolve, reject) => {
    const waiter = { predicate, resolve: msg => { clearTimeout(timer); resolve(msg); } };
    const timer = setTimeout(() => {
      ws.waiters = ws.waiters.filter(w => w !== waiter);
      reject(new Error('timeout waiting for server packet'));
    }, timeout);
    ws.waiters.push(waiter);
  });
}
async function main() {
  for (let i = 0; i < 50 && !logs.includes('room server on'); i++) await delay(100);
  if (!logs.includes('room server on')) throw new Error('room server did not start');
  const owner = await client();
  await receive(owner, m => m.type === 'welcome');
  owner.send(JSON.stringify({ type: 'room_create', roomName: 'Sala protegida', password: 'senha123' }));
  const missingName = await receive(owner, m => m.type === 'room_error');
  if (!missingName.message.includes('nome')) throw new Error('missing player name was accepted');
  owner.send(JSON.stringify({ type: 'room_create', playerName: 'Host', roomName: 'Sala protegida', password: 'senha123' }));
  const created = await receive(owner, m => m.type === 'room_joined');
  if (!created.code || created.roomName !== 'Sala protegida') throw new Error('protected room was not created');

  const wrong = await client();
  await receive(wrong, m => m.type === 'welcome');
  wrong.send(JSON.stringify({ type: 'room_join', code: created.code, password: 'errada', name: 'Errado' }));
  const badPass = await receive(wrong, m => m.type === 'room_error');
  if (!badPass.message.includes('Senha')) throw new Error('wrong password was not rejected');
  const members = [owner];
  for (let i = 1; i < 10; i++) {
    const ws = await client();
    await receive(ws, m => m.type === 'welcome');
    ws.send(JSON.stringify({ type: 'room_join', code: created.code, password: 'senha123', playerName: `Piloto ${i}` }));
    const joined = await receive(ws, m => m.type === 'room_joined');
    if (Object.keys(joined.players).length !== i + 1) throw new Error(`roster mismatch at ${i + 1}`);
    members.push(ws);
  }
  const extra = await client();
  await receive(extra, m => m.type === 'welcome');
  extra.send(JSON.stringify({ type: 'room_join', code: created.code, password: 'senha123', name: 'Piloto extra' }));
  const full = await receive(extra, m => m.type === 'room_error');
  if (!full.message.includes('10')) throw new Error('11th player was not rejected');

  extra.send(JSON.stringify({ type: 'room_list' }));
  const protectedList = await receive(extra, m => m.type === 'room_list');
  const protectedCard = protectedList.rooms.find(r => r.code === created.code);
  if (!protectedCard || protectedCard.players !== 10 || !protectedCard.hasPassword || protectedCard.name !== 'Sala protegida')
    throw new Error('public room list did not include protected room name/count/lock');

  const openOwner = await client();
  await receive(openOwner, m => m.type === 'welcome');
  openOwner.send(JSON.stringify({ type: 'room_create', playerName: 'Lia', roomName: 'Sala aberta' }));
  const openCreated = await receive(openOwner, m => m.type === 'room_joined');
  extra.send(JSON.stringify({ type: 'room_list' }));
  const listWithOpen = await receive(extra, m => m.type === 'room_list');
  const openCard = listWithOpen.rooms.find(r => r.code === openCreated.code);
  if (!openCard || openCard.players !== 1 || openCard.hasPassword) throw new Error('open room missing from room list');

  const openGuest = await client();
  await receive(openGuest, m => m.type === 'welcome');
  openGuest.send(JSON.stringify({ type: 'room_join', code: openCreated.code, playerName: 'Rafa' }));
  const openJoined = await receive(openGuest, m => m.type === 'room_joined');
  if (openJoined.roomName !== 'Sala aberta' || Object.keys(openJoined.players).length !== 2)
    throw new Error('open room did not accept player directly');

  const chatReceived = receive(members[1], m => m.type === 'chat' && m.text === 'teste de chat');
  members[0].send(JSON.stringify({ type: 'chat', text: 'teste de chat' }));
  await chatReceived;
  console.log('PASS: nomes obrigatórios, lista pública/contagem, entrada sem senha, senha, limite 10 e chat.');
}
main().catch(err => { console.error(err); process.exitCode = 1; }).finally(async () => {
  for (const ws of sockets) { try { ws.close(); } catch {} }
  await delay(150);
  child.kill('SIGTERM');
});
