import { existsSync, globSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { BASE } from './site.mjs';

const DIST = path.join(import.meta.dirname, 'dist');
const BASE_PREFIX = BASE.endsWith('/') ? BASE : `${BASE}/`;

function stripNonProse(html) {
  return html.replace(/<(script|style|pre|svg)\b[\s\S]*?<\/\1>/gi, '');
}

export function findInlineSpacingIssues(html) {
  const clean = stripNonProse(html);
  const issues = [];
  const patterns = [
    /([A-Za-z0-9.,;:!?])(<(?:a|code|strong|em)\b[^>]*>)/g,
    /(<\/(?:a|code|strong|em)>)([A-Za-z0-9])/g,
  ];
  for (const pattern of patterns) {
    for (const match of clean.matchAll(pattern)) {
      const start = Math.max(0, match.index - 20);
      const end = Math.min(clean.length, match.index + match[0].length + 20);
      issues.push(clean.slice(start, end).replaceAll(/\s+/g, ' ').trim());
    }
  }
  return issues;
}

function resolveDistTarget(urlPath, distDir) {
  let rel = urlPath;
  if (rel === BASE) rel = '';
  else if (rel.startsWith(BASE_PREFIX)) rel = rel.slice(BASE_PREFIX.length);
  else return null;

  rel = decodeURIComponent(rel).replace(/^\/+/, '');
  const exact = path.join(distDir, rel);
  if (rel && existsSync(exact) && !rel.endsWith('/')) return exact;
  const indexFile = path.join(distDir, rel, 'index.html');
  if (existsSync(indexFile)) return indexFile;
  return undefined;
}

export function checkBuiltSite(distDir = DIST) {
  const htmlFiles = globSync('**/*.html', { cwd: distDir });
  const idCache = new Map();
  const errors = [];

  const getIds = (file) => {
    if (idCache.has(file)) return idCache.get(file);
    const content = readFileSync(file, 'utf8');
    const ids = new Set([...content.matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]));
    idCache.set(file, ids);
    return ids;
  };

  for (const rel of htmlFiles) {
    const file = path.join(distDir, rel);
    const html = readFileSync(file, 'utf8');

    for (const snippet of findInlineSpacingIssues(html)) {
      errors.push(`${rel}: missing space around inline tag: ${snippet}`);
    }

    const bodyHtml = html.replace(/<(script|style)\b[\s\S]*?<\/\1>/gi, '');
    for (const match of bodyHtml.matchAll(/\b(?:href|src)="([^"]+)"/g)) {
      const raw = match[1];
      if (!raw.startsWith(BASE)) continue;
      const [pathWithQuery, fragment] = raw.split('#', 2);
      const urlPath = pathWithQuery.split('?', 1)[0];
      const resolved = resolveDistTarget(urlPath, distDir);
      if (resolved === undefined) {
        errors.push(`${rel}: broken internal asset/route '${raw}'`);
        continue;
      }
      if (fragment && resolved?.endsWith('.html') && !getIds(resolved).has(fragment)) {
        errors.push(`${rel}: broken internal fragment '${raw}'`);
      }
    }
  }

  return errors;
}

if (import.meta.main) {
  const errors = checkBuiltSite();
  if (errors.length > 0) {
    for (const error of errors) console.error(error);
    process.exit(1);
  }
  console.log('Built HTML checks passed.');
}
