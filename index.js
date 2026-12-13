const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || 'ac7f08f1-28a2-4e1e-b7f0-2daeabd8369b').toLowerCase();
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

function buildSub(req) {
  const host = req.headers.host || 'localhost';
  const domains = [
    { domain: process.env.DOMAIN_US || host, name: '美国中部机房一', uuid: UUID },
    { domain: process.env.DOMAIN_SG || host, name: '美国中部机房二', uuid: UUID },
    { domain: 'xray-rvmowtdw-workspace-t700we.cloady.io', name: '美国西部机房', uuid: '3f372b13-22ec-41fe-bd6e-28eaab5bedba' },
  ];
  const links = domains.map(({ domain, name, uuid }) =>
    `vless://${uuid}@${domain}:443?encryption=none&security=tls&type=ws&host=${domain}&path=%2Fws#${encodeURIComponent(name)}`
  );
  return Buffer.from(links.join('\n')).toString('base64');
}

function buildClash(req) {
  const host = req.headers.host || 'localhost';
  const domains = [
    { domain: process.env.DOMAIN_US || host, name: '美国中部机房一', uuid: UUID },
    { domain: process.env.DOMAIN_SG || host, name: '美国中部机房二', uuid: UUID },
    { domain: 'xray-rvmowtdw-workspace-t700we.cloady.io', name: '美国西部机房', uuid: '3f372b13-22ec-41fe-bd6e-28eaab5bedba' },
  ];
  const proxies = domains.map(({ domain, name, uuid }) => `  - name: ${name}
    type: vless
    server: ${domain}
    port: 443
    uuid: ${uuid}
    network: ws
    tls: true
    servername: ${domain}
    ws-opts:
      path: /ws
      headers:
        Host: ${domain}`).join('\n');
  const names = domains.map(({ name }) => `      - ${name}`).join('\n');
  return `mixed-port: 7890
allow-lan: false
mode: rule
log-level: info
geodata-mode: true
geo-auto-update: true
proxies:
${proxies}
proxy-groups:
  - name: 节点选择
    type: select
    proxies:
${names}
      - DIRECT
rules:
  - GEOSITE,private,DIRECT
  - GEOSITE,cn,DIRECT
  - GEOIP,private,DIRECT,no-resolve
  - GEOIP,CN,DIRECT
  - MATCH,节点选择
`;
}

const server = http.createServer((req, res) => {
  if (req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (req.url === '/sub') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(buildSub(req));
  } else if (req.url === '/clash') {
    res.writeHead(200, { 'Content-Type': 'text/yaml; charset=utf-8' });
    res.end(buildClash(req));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  if (req.url === '/ws') {
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
  } else {
    socket.destroy();
  }
});

wss.on('connection', (ws) => {
  ws.once('message', (data) => {
    try {
      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
      // VLESS header: version(1) uuid(16) addonsLen(1) addons cmd(1) port(2) addrType(1) addr
      if (buf.length < 24) return ws.close();
      const version = buf[0];
      if (!buf.subarray(1, 17).equals(UUID_BYTES)) return ws.close();
      let offset = 17;
      const addonsLen = buf[offset++];
      offset += addonsLen;
      const cmd = buf[offset++];
      if (cmd !== 1) return ws.close(); // TCP only
      const port = buf.readUInt16BE(offset); offset += 2;
      const addrType = buf[offset++];
      let host;
      if (addrType === 1) {
        host = [...buf.subarray(offset, offset + 4)].join('.');
        offset += 4;
      } else if (addrType === 2) {
        const len = buf[offset++];
        host = buf.subarray(offset, offset + len).toString();
        offset += len;
      } else if (addrType === 3) {
        const parts = [];
        for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(offset + i * 2).toString(16));
        host = parts.join(':');
        offset += 16;
      } else {
        return ws.close();
      }
      const payload = buf.subarray(offset);
      const tcp = net.connect(port, host, () => {
        ws.send(Buffer.from([version, 0]));
        if (payload.length) tcp.write(payload);
        ws.on('message', (msg) => tcp.write(msg));
        tcp.on('data', (chunk) => { if (ws.readyState === ws.OPEN) ws.send(chunk); });
      });
      tcp.on('error', () => ws.close());
      tcp.on('close', () => ws.close());
      ws.on('close', () => tcp.destroy());
      ws.on('error', () => tcp.destroy());
    } catch (e) {
      ws.close();
    }
  });
});

server.listen(PORT, () => console.log(`listening on ${PORT}`));
