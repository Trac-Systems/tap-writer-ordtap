import http from 'node:http';

export function createExportRequest({ baseUrl, fetchImpl = globalThis.fetch } = {}) {
  if (!baseUrl) throw new Error('baseUrl is required');
  const endpoint = parseExportEndpoint(baseUrl);

  if (endpoint.kind === 'http') {
    if (typeof fetchImpl !== 'function') throw new Error('fetch implementation is required');
    return async (path, options = {}) => fetchImpl(`${endpoint.baseUrl}${path}`, options);
  }

  return async (path, options = {}) => requestOverSocket(endpoint, path, options);
}

export function parseExportEndpoint(raw) {
  const value = String(raw ?? '').trim();
  if (!value) throw new Error('baseUrl is required');

  if (value.startsWith('http://') || value.startsWith('https://')) {
    return {
      kind: 'http',
      baseUrl: value.replace(/\/+$/, '')
    };
  }

  if (value.startsWith('tcp://')) {
    const url = new URL(value);
    return {
      kind: 'http',
      baseUrl: `http://${url.host}${url.pathname === '/' ? '' : url.pathname}`.replace(/\/+$/, '')
    };
  }

  if (value.startsWith('http+unix://') || value.startsWith('unix://')) {
    const socketPath = value.replace(/^http\+unix:\/\//, '').replace(/^unix:\/\//, '');
    if (!socketPath.startsWith('/')) {
      throw new Error('Unix socket export endpoint must use an absolute path');
    }
    return { kind: 'socket', socketPath };
  }

  if (value.startsWith('npipe://')) {
    const pipePath = value
      .replace(/^npipe:\/\//, '')
      .replace(/\//g, '\\');
    const socketPath = pipePath.startsWith('\\\\.\\pipe\\')
      ? pipePath
      : `\\\\.\\pipe\\${pipePath.replace(/^\\+/, '').replace(/^\.\\pipe\\/, '')}`;
    return { kind: 'socket', socketPath };
  }

  if (value.startsWith('npipe:')) {
    const socketPath = value.slice('npipe:'.length);
    if (!socketPath.startsWith('\\\\.\\pipe\\')) {
      throw new Error('Windows named pipe export endpoint must use \\\\.\\pipe\\...');
    }
    return { kind: 'socket', socketPath };
  }

  throw new Error(`unsupported ord-tap export endpoint: ${value}`);
}

async function requestOverSocket(endpoint, path, options) {
  const requestPath = normalizeRequestPath(path);
  const body = await new Promise((resolve, reject) => {
    const request = http.request({
      socketPath: endpoint.socketPath,
      method: options.method ?? 'GET',
      path: requestPath,
      headers: options.headers ?? {}
    }, response => {
      const chunks = [];
      response.on('data', chunk => chunks.push(Buffer.from(chunk)));
      response.on('end', () => {
        resolve({
          statusCode: response.statusCode ?? 0,
          headers: response.headers,
          body: Buffer.concat(chunks).toString('utf8')
        });
      });
    });

    request.on('error', reject);
    if (options.signal) {
      if (options.signal.aborted) {
        request.destroy(new Error('request aborted'));
      } else {
        options.signal.addEventListener('abort', () => {
          request.destroy(new Error('request aborted'));
        }, { once: true });
      }
    }
    request.end();
  });

  return {
    ok: body.statusCode >= 200 && body.statusCode < 300,
    status: body.statusCode,
    headers: body.headers,
    async text() {
      return body.body;
    },
    async json() {
      return JSON.parse(body.body);
    }
  };
}

function normalizeRequestPath(path) {
  const url = new URL(path, 'http://localhost');
  return `${url.pathname}${url.search}`;
}

export function assertLoopbackTcpEndpoint(raw) {
  const endpoint = parseExportEndpoint(raw);
  if (endpoint.kind !== 'http') return endpoint;
  const url = new URL(endpoint.baseUrl);
  const host = url.hostname.replace(/^\[|\]$/g, '');
  if (host !== 'localhost' && host !== '127.0.0.1' && host !== '::1') {
    throw new Error(`TCP export endpoint must be loopback-only, got ${url.hostname}`);
  }
  return endpoint;
}
