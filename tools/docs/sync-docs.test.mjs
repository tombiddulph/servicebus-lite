import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { transformMarkdown } from './sync-docs.mjs';

const EDIT = 'https://github.com/tombiddulph/servicebus-lite/edit/main/docs/';
const REPO = 'https://github.com/tombiddulph/servicebus-lite';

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

test('preserves dotted document routes in rewritten links', () => {
  const output = transformMarkdown(
    '# Notes\n\n[preview](release-notes/0.1.0-preview.2.md#changes)\n',
    'roadmap.md',
  );
  assert.match(
    output,
    /\[preview\]\(\/servicebus-lite\/release-notes\/0\.1\.0-preview\.2\/#changes\)/,
  );
});

test('derives fallback titles for release-note files without an H1', () => {
  const output = transformMarkdown('Body only.\n', 'release-notes/0.1.0-preview.2.github.md');
  assert.match(output, /^---\ntitle: "0\.1\.0-preview\.2 \(GitHub\)"\n/);
  assert.ok(!output.includes('# '));
});
