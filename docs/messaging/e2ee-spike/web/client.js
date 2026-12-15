import { createClient, ClientEvent, EventType } from 'matrix-js-sdk';
import { logger } from 'matrix-js-sdk/lib/logger.js';
logger.setLevel('silent');

const seen = new Map();
let client;
globalThis.poc = {
  async start(session) {
    client = createClient({
      baseUrl: 'http://127.0.0.1:18081',
      accessToken: session.access_token,
      userId: session.user_id,
      deviceId: session.device_id,
      timelineSupport: true,
    });
    client.on(ClientEvent.Event, event => {
      if (event.isEncrypted()) {
        const read = () => {
          if (event.getType() === 'm.room.message' && event.getContent().msgtype === 'm.text')
            seen.set(event.getId(), event.getContent().body);
        };
        event.on('Event.decrypted', read);
        read();
      }
    });
    await client.initRustCrypto({useIndexedDB:true});
    const ready = new Promise((resolve,reject) => {
      const listener = (state, _, info) => {
        if (state === 'PREPARED') {
          client.off(ClientEvent.Sync, listener); resolve();
        } else if (state === 'ERROR') {
          client.off(ClientEvent.Sync, listener); reject(info?.error ?? Error('Sync failed'));
        }
      };
      client.on(ClientEvent.Sync, listener);
    });
    await client.startClient({initialSyncLimit:20});
    await ready;
  },
  async create(peer) {
    return (await client.createRoom({
      preset:'private_chat', is_direct:true, invite:[peer],
      creation_content:{'m.federate':false},
      initial_state:[{type:EventType.RoomEncryption,state_key:'',
        content:{algorithm:'m.megolm.v1.aes-sha2'}}],
    })).room_id;
  },
  async send(room, text) { return (await client.sendTextMessage(room,text)).event_id; },
  async prepare(room) {
    for(let i=0;i<80;i++){
      const target=client.getRoom(room);
      if(target){
        await target.loadMembersIfNeeded();
        return;
      }
      await new Promise(resolve=>setTimeout(resolve,250));
    }
    throw Error('room did not synchronize on web');
  },
  get(id) { return seen.get(id) ?? null; },
  stop() { client.stopClient(); },
};
