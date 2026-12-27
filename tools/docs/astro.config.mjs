import { defineConfig } from 'astro/config';
import { unified } from '@astrojs/markdown-remark';
import starlight from '@astrojs/starlight';
import { BASE, REPO_URL } from './site.mjs';

export default defineConfig({
  site: 'https://tombiddulph.github.io',
  base: BASE,
  markdown: {
    processor: unified(),
  },
  integrations: [
    starlight({
      title: 'Service Bus Lite',
      description: 'A lightweight Azure Service Bus emulator for local development and testing.',
      customCss: ['./src/styles/site.css'],
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: REPO_URL,
        },
      ],
      sidebar: [
        { label: 'Getting started', slug: 'getting-started' },
        {
          label: 'Guides',
          items: [
            { label: 'SDK compatibility', slug: 'compatibility' },
            {
              label: '.NET messaging frameworks',
              items: [
                { label: 'Compatibility matrix', slug: 'integrations' },
                { label: 'MassTransit', slug: 'integrations/masstransit' },
                { label: 'Wolverine', slug: 'integrations/wolverine' },
                { label: 'NServiceBus prerequisites', slug: 'integrations/nservicebus' },
              ],
            },
            { label: 'Migration & troubleshooting', slug: 'migration' },
            { label: 'Project scope', slug: 'scope' },
            { label: 'Roadmap', slug: 'roadmap' },
            {
              label: 'Broker features',
              items: [
                { label: 'Filters & SQL rules', slug: 'filters' },
                { label: 'Duplicate detection', slug: 'duplicate-detection' },
                { label: 'Local TLS & SAS', slug: 'tls-and-sas' },
                { label: 'HTTPS administration', slug: 'https' },
                { label: 'Synthetic managed identity', slug: 'managed-identity' },
                { label: 'Telemetry & diagnostics', slug: 'telemetry' },
              ],
            },
          ],
        },
        {
          label: 'Explorer & API',
          items: [
            { label: 'Explorer guide', slug: 'management-ui' },
            { label: 'Diagnostic workflows', slug: 'diagnostic-workflows' },
            { label: 'Local JSON API', slug: 'management-api' },
            { label: 'MCP server', slug: 'mcp' },
            { label: 'Browser safety', slug: 'browser-safety' },
          ],
        },
        {
          label: 'Hosting',
          items: [
            { label: 'In-process testing', slug: 'testing' },
            { label: 'Native downloads', slug: 'native-binaries' },
            { label: '.NET tool', slug: 'dotnet-tool' },
            { label: 'Docker', slug: 'docker' },
            { label: 'Azure Functions', slug: 'functions' },
            {
              label: 'Aspire',
              items: [
                { label: 'Aspire tool hosting', slug: 'aspire-tool' },
                { label: 'Aspire topology', slug: 'aspire-topology' },
                { label: 'Aspire dashboard', slug: 'aspire-dashboard' },
                { label: 'Aspire exports', slug: 'aspire-exports' },
              ],
            },
          ],
        },
        {
          label: 'Design',
          collapsed: true,
          items: [
            { label: 'Architecture', slug: 'design/architecture' },
            { label: 'ADR: Native AOT broker', slug: 'design/adr-native-aot' },
            { label: 'Message lifecycle', slug: 'design/message-lifecycle' },
            { label: 'Management specification', slug: 'design/management-spec' },
            { label: 'ADR: Blazor hosting', slug: 'design/adr-blazor-hosting' },
            { label: 'ADR: Explorer layout', slug: 'design/adr-explorer-layout' },
            { label: 'Private generation reset', slug: 'design/private-reset' },
            {
              label: 'Proposals',
              items: [
                { label: 'Aspire Azure adapter', slug: 'design/proposals/aspire-azure' },
                { label: 'Test scenarios', slug: 'design/proposals/test-scenarios' },
              ],
            },
          ],
        },
        {
          label: 'Maintainers',
          collapsed: true,
          items: [
            { label: 'Native ARM64 verification', slug: 'maintainers/arm64' },
            { label: 'Release policy', slug: 'maintainers/release-policy' },
            { label: 'Release runbook', slug: 'maintainers/release-runbook' },
            { label: 'Differential conformance', slug: 'maintainers/differential-conformance' },
            { label: 'Reference traces', slug: 'maintainers/reference-traces' },
            { label: 'Explorer accessibility', slug: 'maintainers/explorer-accessibility' },
            { label: 'Management performance', slug: 'maintainers/management-performance' },
            { label: 'Startup packaging (R2R & AOT)', slug: 'maintainers/startup-packaging' },
            {
              label: 'Release notes',
              items: [
                { label: '0.2.0', slug: 'release-notes/0.2.0' },
                {
                  label: '0.2.0 (GitHub)',
                  slug: 'release-notes/0.2.0.github',
                },
                { label: '0.1.1', slug: 'release-notes/0.1.1' },
                {
                  label: '0.1.1 (GitHub)',
                  slug: 'release-notes/0.1.1.github',
                },
                { label: '0.1.0', slug: 'release-notes/0.1.0' },
                {
                  label: '0.1.0 (GitHub)',
                  slug: 'release-notes/0.1.0.github',
                },
                { label: '0.1.0-preview.2', slug: 'release-notes/0.1.0-preview.2' },
                {
                  label: '0.1.0-preview.2 (GitHub)',
                  slug: 'release-notes/0.1.0-preview.2.github',
                },
                { label: '0.1.0-preview.1', slug: 'release-notes/0.1.0-preview.1' },
                {
                  label: '0.1.0-preview.1 (GitHub)',
                  slug: 'release-notes/0.1.0-preview.1.github',
                },
              ],
            },
          ],
        },
      ],
    }),
  ],
});
