import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const TAP_READER_COVERED_BY = Object.freeze([
  'tap-reader-api-inventory',
  'tap-reader-inventory-parity',
  'copied-regtest-inventory-smoke'
]);

export async function generateTapReaderCoverage({
  tapReaderSrc = path.resolve(process.cwd(), '../tap-reader/src')
} = {}) {
  const resolvedTapReaderSrc = path.resolve(tapReaderSrc);
  const [restSource, wsSource, protocolSource] = await Promise.all([
    fs.readFile(path.join(resolvedTapReaderSrc, 'RestModule.mjs'), 'utf8'),
    fs.readFile(path.join(resolvedTapReaderSrc, 'WebsocketModule.mjs'), 'utf8'),
    fs.readFile(path.join(resolvedTapReaderSrc, 'TapProtocol.mjs'), 'utf8')
  ]);

  const protocolMethods = tapProtocolMethods(protocolSource);
  const protocolMethodMap = new Map(protocolMethods.map(method => [method.name, method]));
  return {
    tapReaderSrc: path.relative(process.cwd(), resolvedTapReaderSrc) || '.',
    rest: restRoutes(restSource).map(route => decorateTapReaderCall(route, protocolMethodMap)),
    websocket: websocketCommands(wsSource).map(command => decorateTapReaderCall(command, protocolMethodMap)),
    tapProtocol: {
      count: protocolMethods.length,
      methods: protocolMethods
    }
  };
}

export function restRoutes(source) {
  const matches = [...source.matchAll(/fastify\.get\(\s*["']([^"']+)["']/g)];
  return matches.map((match, index) => {
    const route = match[1];
    const end = index + 1 < matches.length ? matches[index + 1].index : source.length;
    const body = source.slice(match.index, end);
    return {
      route,
      methods: unique([...body.matchAll(/tapProtocol\.([A-Za-z0-9_]+)\s*\(/g)].map(found => found[1]))
    };
  });
}

export function websocketCommands(source) {
  const matches = [...source.matchAll(/case\s+"([^"]+)":/g)];
  return matches.map((match, index) => {
    const command = match[1];
    const end = index + 1 < matches.length ? matches[index + 1].index : source.length;
    const body = source.slice(match.index, end);
    const arity = body.match(/cmd\.args\.length\s*!=\s*(\d+)/)?.[1] ?? null;
    return {
      command,
      arity: arity === null ? null : Number(arity),
      methods: unique([...body.matchAll(/tapProtocol\.([A-Za-z0-9_]+)\s*\(/g)].map(found => found[1]))
    };
  });
}

export function tapProtocolMethods(source) {
  const methods = [];
  const matches = [...source.matchAll(/(?:^|\n)\s*async\s+([A-Za-z0-9_]+)\s*\(/g)];
  for (const match of matches) {
    const name = match[1];
    const open = source.indexOf('{', match.index);
    if (open === -1) continue;
    const close = findMatchingBrace(source, open);
    if (close === -1) continue;
    const body = source.slice(open + 1, close);
    methods.push({
      name,
      directGets: unique(callExpressions(body, /bee\.get\s*\(/g).map(compactExpression)),
      lengthKeys: unique(callArgumentLists(body, /getLength\s*\(/g)
        .map(args => args[0])
        .filter(Boolean)
        .map(compactExpression)),
      listKeys: unique(callArgumentLists(body, /getListRecords\s*\(/g)
        .map(args => args.length >= 2 ? [
          compactExpression(args[0]),
          compactExpression(args[1])
        ] : null)
        .filter(Boolean)),
      nestedMethods: unique([...body.matchAll(/this\.([A-Za-z0-9_]+)\s*\(/g)]
        .map(found => found[1])
        .filter(found => found !== name && found !== 'getLength' && found !== 'getListRecords'))
    });
  }
  return methods;
}

export function resolveMethodKeyReads(methodName, protocolMethodMap, seen = new Set()) {
  if (seen.has(methodName)) return emptyKeyReads();
  seen.add(methodName);
  const method = protocolMethodMap.get(methodName);
  if (!method) return emptyKeyReads();

  const reads = {
    directGets: [...method.directGets],
    lengthKeys: [...method.lengthKeys],
    listKeys: [...method.listKeys]
  };
  for (const nestedMethod of method.nestedMethods) {
    mergeKeyReads(reads, resolveMethodKeyReads(nestedMethod, protocolMethodMap, seen));
  }
  return dedupeKeyReads(reads);
}

function decorateTapReaderCall(entry, protocolMethodMap) {
  const keyReads = dedupeKeyReads(entry.methods.reduce((reads, methodName) => {
    mergeKeyReads(reads, resolveMethodKeyReads(methodName, protocolMethodMap));
    return reads;
  }, emptyKeyReads()));

  return {
    ...entry,
    coveredBy: [...TAP_READER_COVERED_BY],
    keyReads,
    ordTapExportKeyExpressions: keyReads
  };
}

function emptyKeyReads() {
  return {
    directGets: [],
    lengthKeys: [],
    listKeys: []
  };
}

function mergeKeyReads(target, source) {
  target.directGets.push(...source.directGets);
  target.lengthKeys.push(...source.lengthKeys);
  target.listKeys.push(...source.listKeys);
}

function dedupeKeyReads(reads) {
  return {
    directGets: unique(reads.directGets),
    lengthKeys: unique(reads.lengthKeys),
    listKeys: unique(reads.listKeys)
  };
}

function callExpressions(source, pattern) {
  const expressions = [];
  for (const match of source.matchAll(pattern)) {
    const open = match.index + match[0].length - 1;
    const close = findMatchingParen(source, open);
    if (close === -1) continue;
    expressions.push(source.slice(open + 1, close));
  }
  return expressions;
}

function callArgumentLists(source, pattern) {
  return callExpressions(source, pattern).map(splitTopLevelArgs);
}

function splitTopLevelArgs(source) {
  const args = [];
  let start = 0;
  let depth = 0;
  let quote = null;
  let escaped = false;
  for (let i = 0; i < source.length; i += 1) {
    const ch = source[i];
    if (quote) {
      if (escaped) {
        escaped = false;
      } else if (ch === '\\') {
        escaped = true;
      } else if (ch === quote) {
        quote = null;
      }
      continue;
    }
    if (ch === '"' || ch === "'" || ch === '`') {
      quote = ch;
      continue;
    }
    if (ch === '(' || ch === '[' || ch === '{') {
      depth += 1;
      continue;
    }
    if (ch === ')' || ch === ']' || ch === '}') {
      depth -= 1;
      continue;
    }
    if (ch === ',' && depth === 0) {
      args.push(source.slice(start, i));
      start = i + 1;
    }
  }
  args.push(source.slice(start));
  return args.map(arg => arg.trim()).filter(arg => arg.length > 0);
}

function findMatchingBrace(source, open) {
  let depth = 0;
  let quote = null;
  let escaped = false;
  for (let i = open; i < source.length; i += 1) {
    const ch = source[i];
    if (quote) {
      if (escaped) {
        escaped = false;
      } else if (ch === '\\') {
        escaped = true;
      } else if (ch === quote) {
        quote = null;
      }
      continue;
    }
    if (ch === '"' || ch === "'" || ch === '`') {
      quote = ch;
      continue;
    }
    if (ch === '{') depth += 1;
    if (ch === '}') {
      depth -= 1;
      if (depth === 0) return i;
    }
  }
  return -1;
}

function findMatchingParen(source, open) {
  let depth = 0;
  let quote = null;
  let escaped = false;
  for (let i = open; i < source.length; i += 1) {
    const ch = source[i];
    if (quote) {
      if (escaped) {
        escaped = false;
      } else if (ch === '\\') {
        escaped = true;
      } else if (ch === quote) {
        quote = null;
      }
      continue;
    }
    if (ch === '"' || ch === "'" || ch === '`') {
      quote = ch;
      continue;
    }
    if (ch === '(') depth += 1;
    if (ch === ')') {
      depth -= 1;
      if (depth === 0) return i;
    }
  }
  return -1;
}

function compactExpression(value) {
  return value.replace(/\s+/g, ' ').trim();
}

function unique(values) {
  const seen = new Set();
  const out = [];
  for (const value of values) {
    const key = JSON.stringify(value);
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(value);
  }
  return out;
}

const currentFile = fileURLToPath(import.meta.url);
if (process.argv[1] && path.resolve(process.argv[1]) === currentFile) {
  const tapReaderSrc = process.argv[2]
    ? path.resolve(process.argv[2])
    : path.resolve(process.cwd(), '../tap-reader/src');
  const coverage = await generateTapReaderCoverage({ tapReaderSrc });
  console.log(JSON.stringify(coverage, null, 2));
}
