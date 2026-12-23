import { cpSync, globSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { BASE, REPO_URL } from './site.mjs';

const root = path.resolve(import.meta.dirname, '../..');
const alerts = {
  NOTE: 'note',
  TIP: 'tip',
  IMPORTANT: 'note[Important]',
  WARNING: 'caution[Warning]',
  CAUTION: 'danger[Caution]',
};

function rewrite(target, rel, repoRoot) {
  if (/^(?:[a-z]+:|#|\/)/i.test(target)) return target;
  const [file, suffix = ''] = target.split(/(?=[#?])/, 2);
  const dest = path.posix.join('docs', path.posix.dirname(rel), file);
  if (dest === 'README.md' || dest === 'docs/index.md') return `${BASE}/getting-started/${suffix}`;
  if (dest.startsWith('docs/')) {
    if (!dest.endsWith('.md')) return target;
    const route = dest.slice('docs/'.length, -3).replace(/\/index$/, '');
    return `${BASE}/${route}/${suffix}`;
  }
  const info = statSync(path.join(repoRoot, dest), { throwIfNoEntry: false });
  return `${REPO_URL}/${info?.isDirectory() ? 'tree' : 'blob'}/main/${dest}${suffix}`;
}

// Keep the originals readable on GitHub, including repository-relative links.
export function transformMarkdown(markdown, rel, { repoRoot = root } = {}) {
  const lines = markdown.replaceAll('\r\n', '\n').split('\n');
  const title = lines[0].startsWith('# ')
    ? lines.shift().slice(2).replaceAll('`', '')
    : path.posix.basename(rel, '.md').replace(/\.github$/, ' (GitHub)');
  const editUrl = `${REPO_URL}/edit/main/docs/${rel}`;
  const out = ['---', `title: ${JSON.stringify(rel === 'index.md' ? 'Getting started' : title)}`,
    `editUrl: ${JSON.stringify(editUrl)}`, '---'];
  if (lines[0] !== '') out.push('');

  let fence;
  let inAlert = false;
  for (let line of lines) {
    if (inAlert && !line.startsWith('>')) {
      out.push(':::');
      inAlert = false;
    }
    if (inAlert) line = line.replace(/^> ?/, '');
    const marker = line.match(/^\s*(`{3,}|~{3,})/)?.[1];
    if (fence || marker) {
      if (!fence) fence = marker;
      else if (marker?.startsWith(fence) && marker === line.trim()) fence = undefined;
      out.push(line);
      continue;
    }
    const alert = line.match(/^>\s*\[!(\w+)\]\s*$/)?.[1];
    if (!inAlert && Object.hasOwn(alerts, alert)) {
      out.push(`:::${alerts[alert]}`);
      inAlert = true;
      continue;
    }
    out.push(line.replace(/(?<!!)\[([^\]]+)\]\(([^)\s]+)\)/g,
      (_, label, target) => `[${label}](${rewrite(target, rel, repoRoot)})`));
  }
  if (inAlert) out.push(':::');
  return out.join('\n');
}

if (import.meta.main) {
  const source = path.join(root, 'docs');
  const generated = path.join(import.meta.dirname, 'src/content/docs');
  rmSync(generated, { recursive: true, force: true });
  cpSync(path.join(source, 'images'), path.join(generated, 'images'), { recursive: true });
  for (const file of globSync('**/*.md', { cwd: source })) {
    const rel = file.replaceAll('\\', '/');
    const dest = path.join(generated, rel === 'index.md' ? 'getting-started.md' : rel);
    mkdirSync(path.dirname(dest), { recursive: true });
    const markdown = readFileSync(path.join(source, file), 'utf8');
    writeFileSync(dest, transformMarkdown(markdown, rel));
  }
}
