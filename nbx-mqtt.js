/* NbxMqtt: cliente MQTT 3.1.1 minimo sobre WebSocket, ES5 puro (anda en Chromium 59).
   Soporta: CONNECT (clean session + LWT), SUBSCRIBE QoS0, PUBLISH QoS0 (retain), PINGREQ. */
(function (global) {
  'use strict';
  function utf8Encode(str) {
    var out = [], i, c, c2, cp;
    for (i = 0; i < str.length; i++) {
      c = str.charCodeAt(i);
      if (c < 0x80) out.push(c);
      else if (c < 0x800) { out.push(0xC0 | (c >> 6), 0x80 | (c & 63)); }
      else if (c >= 0xD800 && c <= 0xDBFF && i + 1 < str.length) {
        c2 = str.charCodeAt(i + 1);
        cp = 0x10000 + ((c - 0xD800) << 10) + (c2 - 0xDC00);
        out.push(0xF0 | (cp >> 18), 0x80 | ((cp >> 12) & 63), 0x80 | ((cp >> 6) & 63), 0x80 | (cp & 63));
        i++;
      } else { out.push(0xE0 | (c >> 12), 0x80 | ((c >> 6) & 63), 0x80 | (c & 63)); }
    }
    return out;
  }
  function utf8Decode(bytes) {
    var s = '', i = 0, c, c2, c3, c4, cp;
    while (i < bytes.length) {
      c = bytes[i++];
      if (c < 0x80) s += String.fromCharCode(c);
      else if ((c & 0xE0) === 0xC0 && i < bytes.length) { c2 = bytes[i++]; s += String.fromCharCode(((c & 31) << 6) | (c2 & 63)); }
      else if ((c & 0xF0) === 0xE0 && i + 1 < bytes.length) { c2 = bytes[i++]; c3 = bytes[i++]; s += String.fromCharCode(((c & 15) << 12) | ((c2 & 63) << 6) | (c3 & 63)); }
      else if ((c & 0xF8) === 0xF0 && i + 2 < bytes.length) {
        c2 = bytes[i++]; c3 = bytes[i++]; c4 = bytes[i++];
        cp = (((c & 7) << 18) | ((c2 & 63) << 12) | ((c3 & 63) << 6) | (c4 & 63)) - 0x10000;
        s += String.fromCharCode(0xD800 + (cp >> 10), 0xDC00 + (cp & 1023));
      }
    }
    return s;
  }
  function encodeLen(n) {
    var out = [], d;
    do { d = n % 128; n = Math.floor(n / 128); if (n > 0) d = d | 128; out.push(d); } while (n > 0);
    return out;
  }
  function strBuf(s) { var b = utf8Encode(s); return [b.length >> 8, b.length & 255].concat(b); }
  function arrCat() { var out = [], i, j, p; for (i = 0; i < arguments.length; i++) { p = arguments[i]; for (j = 0; j < p.length; j++) out.push(p[j]); } return out; }

  function Client(url, opts) {
    opts = opts || {};
    this.url = url;
    this.opts = opts;
    this.ws = null;
    this.connected = false;
    this.buf = [];
    this.onConnect = null; this.onMessage = null; this.onClose = null; this.onError = null;
    this.pingTimer = null;
    this.clientId = opts.clientId || ('nbx-' + Math.random().toString(16).slice(2, 10));
    this._open();
  }
  Client.prototype._open = function () {
    var self = this;
    var ws = null;
    try { ws = new WebSocket(this.url, ['mqtt']); } catch (e) { ws = null; }
    if (!ws) { try { ws = new WebSocket(this.url, 'mqtt'); } catch (e2) { if (self.onError) self.onError(e2); return; } }
    ws.binaryType = 'arraybuffer';
    this.ws = ws;
    ws.onopen = function () {
      var flags = 0x02;
      var payload = strBuf(self.clientId);
      if (self.opts.will) {
        flags |= 0x04 | (self.opts.will.retain ? 0x20 : 0);
        payload = arrCat(payload, strBuf(self.opts.will.topic), strBuf(self.opts.will.payload));
      }
      var body = arrCat(strBuf('MQTT'), [4, flags, 0, 60], payload);
      ws.send(new Uint8Array(arrCat([0x10], encodeLen(body.length), body)).buffer);
    };
    ws.onmessage = function (ev) {
      var data = ev.data, bytes, i;
      if (data instanceof ArrayBuffer) bytes = new Uint8Array(data);
      else if (data && data.buffer) bytes = new Uint8Array(data.buffer);
      else return;
      for (i = 0; i < bytes.length; i++) self.buf.push(bytes[i]);
      self._parse();
    };
    ws.onclose = function () {
      self.connected = false;
      if (self.pingTimer) { clearInterval(self.pingTimer); self.pingTimer = null; }
      if (self.onClose) self.onClose();
    };
    ws.onerror = function (e) { if (self.onError) self.onError(e); };
  };
  Client.prototype._sendRaw = function (arr) {
    if (this.ws && this.ws.readyState === 1) this.ws.send(new Uint8Array(arr).buffer);
  };
  Client.prototype._parse = function () {
    var buf = this.buf;
    for (;;) {
      if (buf.length < 2) break;
      var mul = 1, len = 0, idx = 1, byte, ok = false;
      while (idx < buf.length) {
        byte = buf[idx++];
        len += (byte & 127) * mul;
        mul *= 128;
        if (!(byte & 128)) { ok = true; break; }
      }
      if (!ok) break;
      var total = idx + len;
      if (buf.length < total) break;
      var hdr = buf[0];
      var body = buf.slice(idx, total);
      buf = buf.slice(total);
      this._handle(hdr, body);
    }
    this.buf = buf;
  };
  Client.prototype._handle = function (hdr, body) {
    var type = hdr >> 4, self = this;
    if (type === 2) {
      if (body.length >= 2 && body[1] === 0) {
        this.connected = true;
        this.pingTimer = setInterval(function () { self._sendRaw([0xC0, 0]); }, 25000);
        if (this.onConnect) this.onConnect();
      } else if (this.onError) {
        this.onError(new Error('CONNACK ' + (body[1] || 0)));
      }
    } else if (type === 3) {
      var qos = (hdr >> 1) & 3;
      var retained = (hdr & 1) === 1;
      var tl = (body[0] << 8) | body[1];
      var topic = utf8Decode(body.slice(2, 2 + tl));
      var pos = 2 + tl;
      if (qos > 0) pos += 2;
      var payload = utf8Decode(body.slice(pos));
      if (this.onMessage) this.onMessage(topic, payload, retained);
    }
  };
  Client.prototype.subscribe = function (topic) {
    var body = arrCat([0, 1], strBuf(topic), [0]);
    this._sendRaw(arrCat([0x82], encodeLen(body.length), body));
  };
  Client.prototype.publish = function (topic, payload, opts) {
    opts = opts || {};
    var body = arrCat(strBuf(topic), utf8Encode(payload == null ? '' : String(payload)));
    var hdr = 0x30 | (opts.retain ? 1 : 0);
    this._sendRaw(arrCat([hdr], encodeLen(body.length), body));
  };
  Client.prototype.end = function () {
    try { this._sendRaw([0xE0, 0]); } catch (e) {}
    try { if (this.ws) this.ws.close(); } catch (e) {}
  };

  global.NbxMqtt = { connect: function (url, opts) { return new Client(url, opts); } };
})(window);
