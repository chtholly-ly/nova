import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const preferredPort = Number(process.env.PORT || 5173);

const mimeTypes = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.mp4': 'video/mp4'
};

function resolvePath(url) {
  const cleanUrl = decodeURIComponent(url.split('?')[0]);
  const requestedPath = normalize(join(root, cleanUrl === '/' ? 'index.html' : cleanUrl));
  if (!requestedPath.startsWith(root)) {
    return join(root, 'index.html');
  }
  if (existsSync(requestedPath)) {
    return requestedPath;
  }
  return join(root, 'index.html');
}

const server = createServer(async (request, response) => {
  try {
    const filePath = resolvePath(request.url || '/');
    const body = await readFile(filePath);
    response.writeHead(200, {
      'Content-Type': mimeTypes[extname(filePath)] || 'application/octet-stream',
      'Cache-Control': 'no-store'
    });
    response.end(body);
  } catch (error) {
    response.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    response.end(`Dev server error: ${error.message}`);
  }
});

let currentPort = preferredPort;

server.on('error', error => {
  if (error.code === 'EADDRINUSE' && currentPort < preferredPort + 20) {
    currentPort += 1;
    server.listen(currentPort, '127.0.0.1');
    return;
  }
  throw error;
});

server.on('listening', () => {
  console.log(`Frontend dev server running at http://127.0.0.1:${currentPort}`);
});

server.listen(currentPort, '127.0.0.1');
