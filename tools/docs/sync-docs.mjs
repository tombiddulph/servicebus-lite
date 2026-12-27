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

const SHELL_LABEL = {
  bash: 'Bash',
  pwsh: 'PowerShell',
};

const SHELL_HEADING = {
  '**Bash**': 'bash',
  '**PowerShell**': 'pwsh',
};

export function isPublishedDoc(rel) {
  const normalized = rel.replaceAll('\\', '/');
  if (normalized.startsWith('design/') || normalized.startsWith('maintainers/')) return false;
  if (/^release-notes\/.*\.github\.md$/i.test(normalized)) return false;
  if (/^release-notes\/.*-preview\..*\.md$/i.test(normalized)) return false;
  return true;
}

function rewrite(target, rel, repoRoot) {
  if (/^(?:[a-z]+:|#|\/)/i.test(target)) return target;
  const [file, suffix = ''] = target.split(/(?=[#?])/, 2);
  const dest = path.posix.join('docs', path.posix.dirname(rel), file);
  if (dest === 'README.md' || dest === 'docs/index.md') return `${BASE}/getting-started/${suffix}`;
  if (dest.startsWith('docs/')) {
    if (!dest.endsWith('.md')) return target;
    const docRel = dest.slice('docs/'.length);
    if (!isPublishedDoc(docRel)) {
      return `${REPO_URL}/blob/main/${dest}${suffix}`;
    }
    const route = docRel.slice(0, -3).replace(/\/index$/, '');
    return `${BASE}/${route}/${suffix}`;
  }
  const info = statSync(path.join(repoRoot, dest), { throwIfNoEntry: false });
  return `${REPO_URL}/${info?.isDirectory() ? 'tree' : 'blob'}/main/${dest}${suffix}`;
}

function parseShellBlock(lines, startIndex) {
  let i = startIndex;
  let headingLang = null;
  const trimmed = lines[i]?.trim();
  if (trimmed && Object.hasOwn(SHELL_HEADING, trimmed)) {
    headingLang = SHELL_HEADING[trimmed];
    i++;
    while (i < lines.length && lines[i].trim() === '') i++;
  }
  const open = lines[i]?.match(/^(`{3,}|~{3,})(bash|pwsh)\s*$/);
  if (!open) return null;
  const [, fence, lang] = open;
  if (headingLang && headingLang !== lang) return null;

  let j = i + 1;
  while (j < lines.length && lines[j].trim() !== fence) j++;
  if (j >= lines.length) return null;

  return {
    lang,
    codeLines: lines.slice(i, j + 1),
    nextIndex: j + 1,
  };
}

function convertShellPairs(lines) {
  const out = [];
  let hasTabs = false;
  let i = 0;

  while (i < lines.length) {
    const first = parseShellBlock(lines, i);
    if (first) {
      let gap = first.nextIndex;
      while (gap < lines.length && lines[gap].trim() === '') gap++;
      const second = parseShellBlock(lines, gap);
      if (second && second.lang !== first.lang) {
        hasTabs = true;
        const ordered = first.lang === 'bash' ? [first, second] : [second, first];
        out.push('<Tabs syncKey="shell">');
        for (const block of ordered) {
          out.push(`<TabItem label="${SHELL_LABEL[block.lang]}">`);
          out.push('');
          out.push(...block.codeLines);
          out.push('');
          out.push('</TabItem>');
        }
        out.push('</Tabs>');
        i = second.nextIndex;
        continue;
      }
    }
    out.push(lines[i]);
    i++;
  }

  return { lines: out, hasTabs };
}

// Keep the originals readable on GitHub, including repository-relative links.
export function transformMarkdown(markdown, rel, { repoRoot = root } = {}) {
  const lines = markdown.replaceAll('\r\n', '\n').split('\n');
  const title = lines[0].startsWith('# ')
    ? lines.shift().slice(2).replaceAll('`', '')
    : path.posix.basename(rel, '.md').replace(/\.github$/, ' (GitHub)');
  const editUrl = `${REPO_URL}/edit/main/docs/${rel}`;
  const frontmatter = [
    '---',
    `title: ${JSON.stringify(rel === 'index.md' ? 'Getting started' : title)}`,
    `editUrl: ${JSON.stringify(editUrl)}`,
    '---',
  ];

  const body = [];
  let fence;
  let inAlert = false;
  for (let line of lines) {
    if (inAlert && !line.startsWith('>')) {
      body.push(':::');
      inAlert = false;
    }
    if (inAlert) line = line.replace(/^> ?/, '');
    const marker = line.match(/^\s*(`{3,}|~{3,})/)?.[1];
    if (fence || marker) {
      if (!fence) fence = marker;
      else if (marker?.startsWith(fence) && marker === line.trim()) fence = undefined;
      body.push(line);
      continue;
    }
    const alert = line.match(/^>\s*\[!(\w+)\]\s*$/)?.[1];
    if (!inAlert && Object.hasOwn(alerts, alert)) {
      body.push(`:::${alerts[alert]}`);
      inAlert = true;
      continue;
    }
    body.push(line.replace(/(?<!!)\[([^\]]+)\]\(([^)\s]+)\)/g,
      (_, label, target) => `[${label}](${rewrite(target, rel, repoRoot)})`));
  }
  if (inAlert) body.push(':::');

  const { lines: withTabs, hasTabs } = convertShellPairs(body);
  const out = [...frontmatter];
  if (hasTabs) {
    out.push('', "import { Tabs, TabItem } from '@astrojs/starlight/components';");
  }
  if (withTabs[0] !== '') out.push('');
  out.push(...withTabs);
  return out.join('\n');
}

export function hasShellTabs(transformed) {
  return transformed.includes('<Tabs syncKey="shell">');
}

if (import.meta.main) {
  const source = path.join(root, 'docs');
  const generated = path.join(import.meta.dirname, 'src/content/docs');
  rmSync(generated, { recursive: true, force: true });
  cpSync(path.join(source, 'images'), path.join(generated, 'images'), { recursive: true });
  for (const file of globSync('**/*.md', { cwd: source })) {
    const rel = file.replaceAll('\\', '/');
    if (!isPublishedDoc(rel)) continue;
    const markdown = readFileSync(path.join(source, file), 'utf8');
    const transformed = transformMarkdown(markdown, rel);
    const targetRel = rel === 'index.md' ? 'getting-started.md' : rel;
    const ext = hasShellTabs(transformed) ? '.mdx' : '.md';
    const dest = path.join(generated, targetRel.replace(/\.md$/, ext));
    mkdirSync(path.dirname(dest), { recursive: true });
    writeFileSync(dest, transformed);
  }
}
