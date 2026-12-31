const MiniMqtt = {
  connect(urls, clientId, onOpen, onMsg, onFail) {
    let idx = 0, ws = null, ping = null;
    let openedOnce = false, stopped = false, pktId = 1;
    let sessionOpen = false, flushing = false;
    const enc = new TextEncoder(), dec = new TextDecoder();
    const outQueue = [], activeSubs = new Set();
    let rxBuf = new Uint8Array(0);

    const strBytes = (s) => {
      const b = enc.encode(s);
      return [b.length >> 8, b.length & 255, ...b];
    };

    const pack = (type, body) => {
      const lenBytes = [];
      let x = body.length;
      do {
        let d = x % 128;
        x = Math.floor(x / 128);
        if (x > 0) d |= 128;
        lenBytes.push(d);
      } while (x > 0);
      return Uint8Array.of(type, ...lenBytes, ...body);
    };

    const sendSub = (topic) => {
      if (!ws || ws.readyState !== 1 || !sessionOpen) return;
      const id = ++pktId;
      const body = [(id >> 8) & 255, id & 255, ...strBytes(topic), 0];
      ws.send(pack(0x82, body));
    };

    const flushOut = () => {
      if (flushing || outQueue.length === 0 || stopped) return;
      if (!ws || ws.readyState !== 1 || !sessionOpen) {
        flushing = true;
        setTimeout(() => { flushing = false; flushOut(); }, 150);
        return;
      }
      flushing = true;
      const item = outQueue.shift();
      try {
        const hdr = item.retain ? 0x31 : 0x30;
        const payload = [...strBytes(item.t), ...enc.encode(item.msg)];
        ws.send(pack(hdr, payload));
      } catch (e) {
        outQueue.unshift(item);
      }
      setTimeout(() => { flushing = false; flushOut(); }, 35);
    };
    const tryBroker = () => {
      if (stopped) return;
      if (idx >= urls.length) {
        if (!openedOnce) { if (onFail) onFail(); return; }
        idx = 0;
      }
      sessionOpen = false;
      rxBuf = new Uint8Array(0);
      try {
        ws = new WebSocket(urls[idx], 'mqtt');
      } catch (e) {
        idx++;
        setTimeout(tryBroker, 300);
        return;
      }
      ws.binaryType = 'arraybuffer';
      const failTimer = setTimeout(() => {
        if (!sessionOpen) { try { ws.close(); } catch (e) {} }
      }, 4000);

      ws.onopen = () => {
        const vh = Array.of(0, 4, 77, 81, 84, 84, 4, 2, 0, 30);
        ws.send(pack(0x10, [...vh, ...strBytes(clientId)]));
      };

      ws.onmessage = (ev) => {
        const chunk = new Uint8Array(ev.data);
        const merged = new Uint8Array(rxBuf.length + chunk.length);
        merged.set(rxBuf);
        merged.set(chunk, rxBuf.length);
        rxBuf = merged;

        let pos = 0;
        while (pos < rxBuf.length) {
          if (pos + 2 > rxBuf.length) break;
          const hdr = rxBuf[pos];
          let mult = 1, rem = 0, b, p = pos + 1, ok = false;
          while (p < rxBuf.length) {
            b = rxBuf[p++];
            rem += (b & 127) * mult;
            mult *= 128;
            if ((b & 128) === 0) { ok = true; break; }
          }
          if (!ok || p + rem > rxBuf.length) break;
          const end = p + rem;

          if ((hdr & 0xf0) === 0x20 && !sessionOpen) {
            sessionOpen = true;
            openedOnce = true;
            clearTimeout(failTimer);
            activeSubs.forEach(t => sendSub(t));
            ping = setInterval(() => {
              if (ws && ws.readyState === 1) ws.send(Uint8Array.of(0xc0, 0));
            }, 10000);
            if (onOpen) onOpen();
            flushOut();
          } else if ((hdr & 0xf0) === 0x30) {
            const tLen = (rxBuf[p] << 8) | rxBuf[p + 1];
            let pStart = p + 2 + tLen;
            if ((hdr & 0x06) > 0) pStart += 2;
            const text = dec.decode(rxBuf.slice(pStart, end));
            if (onMsg) onMsg(text);
          }
          pos = end;
        }
        rxBuf = rxBuf.slice(pos);
      };

      ws.onerror = () => {};
      ws.onclose = () => {
        sessionOpen = false;
        clearTimeout(failTimer);
        clearInterval(ping);
        if (stopped) return;
        if (!openedOnce) { idx++; tryBroker(); }
        else { setTimeout(tryBroker, 500); }
      };
    };

    tryBroker();
    return {
      sub: (t) => { activeSubs.add(t); sendSub(t); },
      pub: (t, msg, retain = false) => {
        outQueue.push({ t, msg, retain });
        flushOut();
      },
      close: () => {
        stopped = true;
        sessionOpen = false;
        clearInterval(ping);
        try { ws.close(); } catch (e) {}
      }
    };
  }
};
const Network = {
  sock: null,
  roomCode: '',
  myId: '',
  connections: {},
  lastPackets: {},
  lastBroadcastRaw: null,
  syncLoop: null,
  seqNum: 0,
  msgSeq: 0,
  seenMsgs: new Set(),

  brokers() {
    return [
      'wss://broker.emqx.io:8084/mqtt',
      'wss://https://hivemq.com',
      'wss://test.mosquitto.org:8081/mqtt'
    ];
  },

  generateCode() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return code;
  },

  initHost(preferredCode, onDataReceived, onPlayerLeave) {
    this.roomCode = preferredCode || this.generateCode();
    this.seenMsgs.clear();
    this.seqNum = 0;
    this.lastBroadcastRaw = null;
    const rnd = Math.random().toString(16).slice(2, 6);
    const cid = 'ny27h_' + this.roomCode + '_' + rnd;

    clearInterval(this.syncLoop);
    this.syncLoop = setInterval(() => {
      if (!this.sock) return;
      if (this.lastBroadcastRaw) {
        this.sock.pub(`ny27/${this.roomCode}/all`, this.lastBroadcastRaw, true);
      }
      Object.keys(this.connections).forEach(peerId => {
        if (this.lastPackets[peerId]) {
          this.sock.pub(`ny27/${this.roomCode}/p/${peerId}`, this.lastPackets[peerId], false);
        }
      });
    }, 3000);

    this.sock = MiniMqtt.connect(
      this.brokers(),
      cid,
      () => {
        this.sock.sub(`ny27/${this.roomCode}/host`);
        if (window.onRoomReady) window.onRoomReady(this.roomCode);
      },
      (raw) => {
        try {
          const pkt = JSON.parse(raw);
          if (!pkt || !pkt.from || !pkt.payload) return;
          if (pkt.mid) {
            if (this.seenMsgs.has(pkt.mid)) return;
            this.seenMsgs.add(pkt.mid);
          }
          this.connections[pkt.from] = true;
          if (pkt.payload.type === 'LEAVE') {
            delete this.connections[pkt.from];
            delete this.lastPackets[pkt.from];
            if (onPlayerLeave) onPlayerLeave(pkt.from);
          } else {
            if (pkt.payload.type === 'SYNC_ME') this.resendTo(pkt.from);
            if (onDataReceived) onDataReceived(pkt.from, pkt.payload);
          }
        } catch (e) {}
      },
      () => alert('Не удалось подключиться к серверу игры. Проверьте интернет.')
    );
  },
  sendToPlayer(peerId, payload) {
    if (!this.sock) return;
    const packet = Object.assign({}, payload);
    const eph = ['TIMER_START', 'TIMER_STOP', 'RESET_GAME', 'JOINED', 'FROZEN'];
    if (!eph.includes(packet.type)) {
      packet._seq = ++this.seqNum;
      const raw = JSON.stringify(packet);
      this.lastPackets[peerId] = raw;
      if (this.lastBroadcastRaw) {
        this.lastBroadcastRaw = null;
        this.sock.pub(`ny27/${this.roomCode}/all`, '', true);
      }
      this.sock.pub(`ny27/${this.roomCode}/p/${peerId}`, raw, false);
    } else {
      this.sock.pub(`ny27/${this.roomCode}/p/${peerId}`, JSON.stringify(packet), false);
    }
  },

  resendTo(peerId) {
    if (!this.sock) return;
    if (this.lastPackets[peerId]) {
      this.sock.pub(`ny27/${this.roomCode}/p/${peerId}`, this.lastPackets[peerId], false);
    } else if (this.lastBroadcastRaw) {
      this.sock.pub(`ny27/${this.roomCode}/all`, this.lastBroadcastRaw, true);
    }
  },

  broadcast(payload) {
    if (!this.sock) return;
    const packet = Object.assign({}, payload);
    const eph = ['TIMER_START', 'TIMER_STOP', 'RESET_GAME', 'JOINED'];
    if (!eph.includes(packet.type)) {
      packet._seq = ++this.seqNum;
      const raw = JSON.stringify(packet);
      this.lastBroadcastRaw = raw;
      Object.keys(this.connections).forEach(pid => {
        this.lastPackets[pid] = raw;
      });
      this.sock.pub(`ny27/${this.roomCode}/all`, raw, true);
    } else {
      this.sock.pub(`ny27/${this.roomCode}/all`, JSON.stringify(packet), false);
    }
  },

  connectToHost(code, onConnected, onDataFromHost, onDisconnected, onError) {
    this.roomCode = code.trim().toUpperCase();
    if (!this.myId) {
      this.myId = 'u_' + Math.random().toString(36).substring(2, 9);
    }
    this.msgSeq = 0;
    let maxSeq = 0;
    if (this.sock) this.sock.close();
    let firstJoin = true, everConnected = false;
    const rnd = Math.random().toString(16).slice(2, 5);

    this.sock = MiniMqtt.connect(
      this.brokers(),
      'ny27c_' + this.myId + '_' + rnd,
      () => {
        this.sock.sub(`ny27/${this.roomCode}/p/${this.myId}`);
        this.sock.sub(`ny27/${this.roomCode}/all`);
        if (firstJoin) {
          firstJoin = false;
          everConnected = true;
          setTimeout(() => { if (onConnected) onConnected(); }, 200);
        } else {
          const jp = window.__ny27JoinPayload || null;
          setTimeout(() => {
            if (jp) this.sendToHost(jp);
            this.sendToHost({ type: 'SYNC_ME' });
          }, 200);
        }
      },
      (raw) => {
        if (!raw) return;
        try {
          const data = JSON.parse(raw);
          if (data.type === 'RESET_GAME') maxSeq = 0;
          if (data._seq) {
            if (data._seq <= maxSeq) return;
            maxSeq = data._seq;
          }
          if (onDataFromHost) onDataFromHost(data);
        } catch (e) {}
      },
      () => {
        if (!everConnected && onError) onError();
        else if (onDisconnected) onDisconnected();
      }
    );
  },

  sendToHost(payload) {
    if (!this.sock) return;
    const mid = this.myId + '_' + (++this.msgSeq);
    const raw = JSON.stringify({ from: this.myId, mid: mid, payload: payload });
    const topic = `ny27/${this.roomCode}/host`;
    this.sock.pub(topic, raw, false);
    setTimeout(() => { if (this.sock) this.sock.pub(topic, raw, false); }, 500);
  }
};

document.addEventListener('visibilitychange', () => {
  if (document.visibilityState === 'visible' && Network.myId && Network.sock) {
    Network.sendToHost({ type: 'SYNC_ME' });
  }
});

window.addEventListener('beforeunload', () => {
  if (Network.myId && Network.sock) Network.sendToHost({ type: 'LEAVE' });
});
