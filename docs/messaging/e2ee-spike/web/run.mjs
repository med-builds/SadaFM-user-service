import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync, readFileSync, createReadStream } from 'node:fs';
import { createServer } from 'node:http';
import { randomBytes } from 'node:crypto';
import { createInterface } from 'node:readline';
import { chromium } from 'playwright-core';

const base = 'http://127.0.0.1:18081';
const ns = '/_matrix/client/v3';
const root = new URL('../', import.meta.url).pathname;
const proof = label => console.log('PASS', label);
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function api(method, path, body, session) {
  const response = await fetch(base + path, { method,
    headers: {...(body ? {'Content-Type':'application/json'} : {}),
      ...(session ? {Authorization:'Bearer '+session.access_token} : {})},
    ...(body ? {body:JSON.stringify(body)} : {}), signal:AbortSignal.timeout(10000) });
  return {status:response.status, data:await response.json()};
}
const id = randomBytes(5).toString('hex');
const identities = Object.fromEntries(['alice','bob','outsider'].map(k=>[k,{name:k+id,pass:randomBytes(18).toString('hex')}]));
async function login(account, device) {
  const {status,data}=await api('POST',ns+'/login',{type:'m.login.password',
    identifier:{type:'m.id.user',user:account.name},password:account.pass,device_id:device});
  assert.equal(status,200,'fixture login'); return data;
}
const fixture = createServer((req,res)=>{
  const assets = {
    '/':['index.html','text/html'],
    '/client.bundle.js':['client.bundle.js','text/javascript'],
    '/pkg/matrix_sdk_crypto_wasm_bg.wasm':['node_modules/@matrix-org/matrix-sdk-crypto-wasm/pkg/matrix_sdk_crypto_wasm_bg.wasm','application/wasm'],
  };
  if (!Object.hasOwn(assets, req.url)) {res.writeHead(404).end();return;}
  const [path,type]=assets[req.url];
  res.setHeader('content-type',type);
  createReadStream(new URL(path, import.meta.url)).pipe(res);
});
let browser, dart;
const stderr = [];
try {
  await new Promise(resolve=>fixture.listen(18082,'127.0.0.1',resolve));
  for (const {name,pass} of Object.values(identities)) {
    execFileSync(root+'.venv/bin/register_new_matrix_user',['-c',root+'server/homeserver.yaml','--no-admin','-u',name,'-p',pass,base],{stdio:'ignore'});
  }
  const alice=await login(identities.alice,'WEB');
  const bob=await login(identities.bob,'DART');
  const outsider=await login(identities.outsider,'OUT');
  const childEnv={...process.env,HOME:root+'dart-home',PUB_CACHE:root+'pub',DART_SUPPRESS_ANALYTICS:'true',
    SADA_TEST_SESSION:JSON.stringify(bob)};
  dart=spawn(root+'dart-sdk/bin/dart',['run','bin/client.dart'],{cwd:root+'dart',env:childEnv});
  const messages=[];
  let childDead=false; dart.once('exit',()=>childDead=true);
  dart.stderr.on('data',d=>stderr.push(d.toString()));
  createInterface({input:dart.stdout}).on('line',line=>{
    try{ const reply=JSON.parse(line); if ('ready' in reply || 'ok' in reply) messages.push(reply); }catch{}
  });
  async function dartNext(){
    for(let i=0;i<650;i++){
      if(messages.length)return messages.shift();
      if(childDead)throw Error('Dart test client exited: '+stderr.join('').slice(0,2000));
      await sleep(100);
    }
    throw Error('Timed out waiting for Dart: '+stderr.join('').slice(0,1800));
  }
  async function command(op,room,extra={}){
    dart.stdin.write(JSON.stringify({op,room,...extra})+'\n');
    const result=await dartNext();
    assert.equal(result.ok,true,op+' '+(result.error??'')+' '+(result.detail??''));
    return result.value;
  }
  browser = await chromium.launch({executablePath:root+'chrome-headless-shell-linux64/chrome-headless-shell',headless:true,
    args:['--disable-background-networking']});
  const context=await browser.newContext();
  const page=await context.newPage();
  page.on('pageerror',err=>console.error('test browser:',err.message));
  await page.goto('http://127.0.0.1:18082');
  await page.waitForFunction(()=>!!globalThis.poc);
  await page.evaluate(s=>poc.start(s),alice);
  assert.equal((await dartNext()).ready,true);
  const room=await page.evaluate(peer=>poc.create(peer),bob.user_id);
  const policyFile=root+'server/policy.json'; const policy=JSON.parse(readFileSync(policyFile));
  policy[room]={members:[alice.user_id,bob.user_id],blocked:false};
  const save=()=>writeFileSync(policyFile,JSON.stringify(policy));
  save();
  await command('join',room);
  await page.evaluate(r=>poc.prepare(r),room);
  const members=await api('GET',ns+'/rooms/'+encodeURIComponent(room)+'/joined_members',null,alice);
  assert.deepEqual(Object.keys(members.data.joined).sort(),[alice.user_id,bob.user_id].sort());
  const browserText='synthetic_web_'+randomBytes(8).toString('hex');
  const nativeText='synthetic_dart_'+randomBytes(8).toString('hex');
  const start=performance.now();
  const a=await page.evaluate(({room,t})=>poc.send(room,t),{room,t:browserText});
  assert.equal(await command('read',room,{id:a}),browserText);
  proof('Chromium → Dart encrypted send and decryption');
  const b=await command('send',room,{text:nativeText});
  await page.waitForFunction(({id,t})=>poc.get(id)===t,{id:b,t:nativeText});
  proof('Dart → Chromium encrypted send and decryption');
  const wire=await api('GET',ns+'/rooms/'+encodeURIComponent(room)+'/event/'+encodeURIComponent(a),null,bob);
  assert.equal(wire.status,200); assert.equal(wire.data.type,'m.room.encrypted');
  assert.equal(typeof wire.data.content.ciphertext,'string'); assert(!JSON.stringify(wire.data).includes(browserText));
  proof('Homeserver response contains ciphertext, not the message body');
  const forbidden=await api('GET',ns+'/rooms/'+encodeURIComponent(room)+'/event/'+encodeURIComponent(a),null,outsider);
  assert([403,404].includes(forbidden.status)); proof('Non-member cannot retrieve the event');
  const drop=await api('PUT',ns+'/rooms/'+encodeURIComponent(room)+'/send/m.room.message/'+id,{msgtype:'m.text',body:'plaintext_fixture'},alice);
  assert.equal(drop.status,403); proof('Homeserver rejects plaintext chat events');
  await page.evaluate(()=>poc.stop());
  const later='synthetic_offline_'+randomBytes(8).toString('hex');
  const c=await command('send',room,{text:later});
  await page.reload();await page.waitForFunction(()=>!!globalThis.poc);
  await page.evaluate(s=>poc.start(s),alice);
  await page.waitForFunction(({id,t})=>poc.get(id)===t,{id:c,t:later});
  proof('Browser recovered a missed encrypted message after reload with its local keys');
  policy[room].blocked=true; save();
  const denied1=await page.evaluate(async ({room})=>{try{await poc.send(room,'fixture blocked web');return false;}catch(e){return e.httpStatus===403 || e.errcode==='M_FORBIDDEN';}},{room});
  assert(denied1,'blocked encrypted web send must fail at server');
  dart.stdin.write(JSON.stringify({op:'send',room,text:'fixture blocked dart'})+'\n');
  assert.equal((await dartNext()).ok,false);
  proof('Homeserver rejects encrypted sends in both directions after fixture block');
  const logout=await api('POST',ns+'/logout',{},bob);
  assert.equal(logout.status,200);
  assert.equal((await api('GET',ns+'/account/whoami',null,bob)).status,401);
  proof('Revoked device token can no longer authenticate');
  execFileSync(root+'.venv/bin/python',['-c',
    'import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); rows=c.execute("select json from event_json").fetchall(); assert not any(t in row[0] for t in sys.argv[2:] for row in rows)',
    root+'server/homeserver.db',browserText,nativeText,later],{stdio:'inherit'});
  proof('Synthetic message bodies are absent from stored homeserver event JSON');
} finally {
  if(browser) await browser.close();
  if(dart) { dart.stdin.end(); dart.kill(); }
  fixture.close();
}
