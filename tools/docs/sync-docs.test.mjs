import assert from 'node:assert/strict';
import { existsSync, globSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { hasShellTabs, isPublishedDoc, transformMarkdown } from './sync-docs.mjs';
import { findInlineSpacingIssues } from './check-dist.mjs';

const EDIT = 'https://github.com/tombiddulph/servicebus-lite/edit/main/docs/';
const REPO = 'https://github.com/tombiddulph/servicebus-lite';
const REPO_ROOT = path.resolve(import.meta.dirname, '../..');

test('promotes the H1 title, rewrites internal and repo links, and keeps code fences', () => {
  const markdown = [
    '# Using `Bus`',
    '',
    'See [other](other.md#part), [old home](index.md), and [security](../SECURITY.md#top).',
    '',
    '```md',
    '# Not a title',
    '> [!NOTE]',
    '> [kept](kept.md)',
    '```',
    '',
  ].join('\n');

  const output = transformMarkdown(markdown, 'guide.md');

  assert.equal(
    output,
    [
      '---',
      'title: "Using Bus"',
      `editUrl: "${EDIT}guide.md"`,
      '---',
      '',
      'See [other](/servicebus-lite/other/#part), [old home](/servicebus-lite/getting-started/), and [security](' +
        `${REPO}/blob/main/SECURITY.md#top).`,
      '',
      '```md',
      '# Not a title',
      '> [!NOTE]',
      '> [kept](kept.md)',
      '```',
      '',
    ].join('\n'),
  );
  assert.equal(hasShellTabs(output), false);
});

test('converts GitHub alerts into Starlight asides', () => {
  const markdown = [
    '# Note',
    '',
    '> [!NOTE]',
    '> Read [filters](filters.md).',
    '',
    '> [!WARNING]',
    '> Careful.',
    '',
  ].join('\n');

  const output = transformMarkdown(markdown, 'tls-and-sas.md');

  assert.match(
    output,
    /:::note\nRead \[filters\]\(\/servicebus-lite\/filters\/\)\.\n:::\n\n:::caution\[Warning\]\nCareful\.\n:::\n/,
  );
});

test('uses tree links for repo directories and maps repo README to getting-started', () => {
  const root = mkdtempSync(path.join(os.tmpdir(), 'sbl-docs-'));
  try {
    mkdirSync(path.join(root, 'samples'));
    const markdown = [
      '# Page',
      '',
      'See [sample](../../../README.md#quick-start), [dir](../../../samples/), and [config](../../../samples/Config.json).',
      '',
    ].join('\n');

    const output = transformMarkdown(markdown, 'design/proposals/page.md', { repoRoot: root });
    assert.match(output, new RegExp(`\\[sample\\]\\(/servicebus-lite/getting-started/#quick-start\\)`));
    assert.match(output, new RegExp(`\\[dir\\]\\(${REPO}/tree/main/samples/\\)`));
    assert.match(output, new RegExp(`\\[config\\]\\(${REPO}/blob/main/samples/Config\\.json\\)`));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('excludes design, maintainers, github templates, and previews from published docs and rewrites links to GitHub', () => {
  assert.equal(isPublishedDoc('design/architecture.md'), false);
  assert.equal(isPublishedDoc('maintainers/release-runbook.md'), false);
  assert.equal(isPublishedDoc('release-notes/0.2.0.github.md'), false);
  assert.equal(isPublishedDoc('release-notes/0.2.0-preview.1.md'), false);
  assert.equal(isPublishedDoc('release-notes/0.2.0.md'), true);
  assert.equal(isPublishedDoc('configuration.md'), true);

  const output = transformMarkdown(
    '# Guide\n\nSee [arch](design/architecture.md#layers) and [runbook](maintainers/release-runbook.md).\n',
    'guide.md',
  );
  assert.match(output, new RegExp(`\\[arch\\]\\(${REPO}/blob/main/docs/design/architecture\\.md#layers\\)`));
  assert.match(output, new RegExp(`\\[runbook\\]\\(${REPO}/blob/main/docs/maintainers/release-runbook\\.md\\)`));
});

test('converts paired Bash and PowerShell blocks into synced Starlight Tabs', () => {
  const markdown = [
    '# Demo',
    '',
    '**Bash**',
    '',
    '```bash',
    'curl -fsS http://127.0.0.1:5300/health',
    '```',
    '',
    '**PowerShell**',
    '',
    '```pwsh',
    'Invoke-RestMethod http://127.0.0.1:5300/health',
    '```',
    '',
  ].join('\n');

  const output = transformMarkdown(markdown, 'demo.md');
  assert.equal(hasShellTabs(output), true);
  assert.match(output, /import \{ Tabs, TabItem \} from '@astrojs\/starlight\/components';/);
  assert.match(output, /<Tabs syncKey="shell">\n<TabItem label="Bash">\n\n```bash\ncurl -fsS/);
  assert.match(output, /<TabItem label="PowerShell">\n\n```pwsh\nInvoke-RestMethod/);
});

test('preserves dotted document routes in rewritten links', () => {
  const output = transformMarkdown(
    '# Notes\n\n[release](release-notes/0.1.0.md#changes)\n',
    'roadmap.md',
  );
  assert.match(
    output,
    /\[release\]\(\/servicebus-lite\/release-notes\/0\.1\.0\/#changes\)/,
  );
});

test('derives fallback titles for release-note files without an H1', () => {
  const output = transformMarkdown('Body only.\n', 'release-notes/0.1.0.github.md');
  assert.match(output, /^---\ntitle: "0\.1\.0 \(GitHub\)"\n/);
  assert.ok(!output.includes('# '));
});

test('detects missing spaces around inline HTML tags without flagging valid spacing or pre blocks', () => {
  assert.equal(findInlineSpacingIssues('<p>Follow the <a href="/x">guide</a> today.</p>').length, 0);
  assert.equal(findInlineSpacingIssues('<pre><code>foo<a>bar</a>baz</code></pre>').length, 0);
  assert.equal(findInlineSpacingIssues('<p>Follow the<a href="/x">guide</a>for Windows.</p>').length, 2);
  assert.equal(findInlineSpacingIssues('<p>Trusted machine.<a href="/s">Security</a></p>').length, 1);
});

test('every published doc is in the Starlight sidebar and vice versa', () => {
  const docsDir = path.join(REPO_ROOT, 'docs');
  const publishedSlugs = new Set(
    globSync('**/*.md', { cwd: docsDir })
      .map((f) => f.replaceAll('\\', '/'))
      .filter((rel) => isPublishedDoc(rel))
      .map((rel) => {
        if (rel === 'index.md') return 'getting-started';
        return rel.replace(/\.md$/, '').replace(/\/index$/, '');
      }),
  );

  const astroConfig = readFileSync(path.join(import.meta.dirname, 'astro.config.mjs'), 'utf8');
  const sidebarSlugs = new Set([...astroConfig.matchAll(/slug:\s*'([^']+)'/g)].map((m) => m[1]));

  const missingFromSidebar = [...publishedSlugs].filter((s) => !sidebarSlugs.has(s)).sort();
  const missingFromDocs = [...sidebarSlugs].filter((s) => !publishedSlugs.has(s)).sort();

  assert.deepEqual(missingFromSidebar, [], `Published docs missing from sidebar: ${missingFromSidebar.join(', ')}`);
  assert.deepEqual(missingFromDocs, [], `Sidebar slugs missing from docs/: ${missingFromDocs.join(', ')}`);
});

test('published docs have single H1s, valid relative links, standard shell fences, and British English', () => {
  const docsDir = path.join(REPO_ROOT, 'docs');
  const files = [
    path.join(REPO_ROOT, 'README.md'),
    ...globSync('**/*.md', { cwd: docsDir })
      .map((f) => f.replaceAll('\\', '/'))
      .filter((rel) => isPublishedDoc(rel))
      .map((rel) => path.join(docsDir, rel)),
  ];

  const usSpelling = /\b(behavior|behaviors|behavioral|initialize|initialized|initializing|serialize|serialized|serializer|normalize|normalized|authorize|authorized|authorization|sanitize|sanitized|artifact|artifacts)\b/i;

  const anchorCache = new Map();
  const slugify = (heading) =>
    heading
      .toLowerCase()
      .replaceAll('`', '')
      .replace(/[^\p{L}\p{N}\s-]/gu, '')
      .trim()
      .replace(/\s+/g, '-');

  const getAnchors = (targetFile) => {
    if (anchorCache.has(targetFile)) return anchorCache.get(targetFile);
    const anchors = new Set();
    const counts = new Map();
    let fenced = false;
    for (const rawLine of readFileSync(targetFile, 'utf8').replaceAll('\r\n', '\n').split('\n')) {
      if (/^\s*```/.test(rawLine)) {
        fenced = !fenced;
        continue;
      }
      if (fenced) continue;
      const headingMatch = rawLine.match(/^#{1,6}\s+(.+)/);
      if (headingMatch) {
        let slug = slugify(headingMatch[1]);
        const count = counts.get(slug) ?? 0;
        counts.set(slug, count + 1);
        if (count > 0) slug = `${slug}-${count}`;
        anchors.add(slug);
      }
    }
    anchorCache.set(targetFile, anchors);
    return anchors;
  };

  for (const file of files) {
    const rel = path.relative(REPO_ROOT, file).replaceAll('\\', '/');
    const isReleaseNote = rel.startsWith('docs/release-notes/');
    const lines = readFileSync(file, 'utf8').replaceAll('\r\n', '\n').split('\n');

    let inFence = false;
    let h1Count = 0;

    for (let idx = 0; idx < lines.length; idx++) {
      const line = lines[idx];
      const fenceMatch = line.match(/^\s*```(\S*)/);
      if (fenceMatch) {
        if (!inFence) {
          const lang = fenceMatch[1];
          if (!isReleaseNote && (lang === 'sh' || lang === 'powershell' || lang === 'shell')) {
            assert.fail(`${rel}:${idx + 1}: use 'bash' or 'pwsh' instead of '${lang}'`);
          }
          inFence = true;
        } else {
          inFence = false;
        }
        continue;
      }
      if (inFence) continue;

      if (line.startsWith('# ')) h1Count++;

      // Check relative links and heading anchors exist
      for (const m of line.matchAll(/(?<!!)\[[^\]]+\]\(([^)\s]+)\)/g)) {
        const target = m[1];
        if (/^(?:https?:|mailto:)/i.test(target)) continue;
        const [filePart, fragment] = target.split('#', 2);
        const resolved = filePart ? path.resolve(path.dirname(file), filePart.split('?', 1)[0]) : file;
        assert.ok(existsSync(resolved), `${rel}:${idx + 1}: broken link target '${target}'`);
        if (fragment && !isReleaseNote && resolved.endsWith('.md')) {
          assert.ok(
            getAnchors(resolved).has(fragment),
            `${rel}:${idx + 1}: broken heading anchor '${target}'`,
          );
        }
      }

      if (!isReleaseNote) {
        const withoutInlineCode = line.replace(/`[^`]+`/g, '').replace(/https?:\/\/\S+/g, '');
        const match = withoutInlineCode.match(usSpelling);
        assert.equal(match, null, `${rel}:${idx + 1}: US spelling '${match?.[0]}' found`);
      }
    }

    if (!isReleaseNote) {
      assert.equal(h1Count, 1, `${rel}: expected exactly 1 H1 heading, found ${h1Count}`);
    }
  }
});
