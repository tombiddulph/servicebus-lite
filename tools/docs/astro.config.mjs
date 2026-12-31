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
        { label: 'Configuration', slug: 'configuration' },
        {
          label: 'Hosting',
          items: [
            { label: 'Native downloads', slug: 'native-binaries' },
            { label: '.NET tool', slug: 'dotnet-tool' },
            { label: 'Docker', slug: 'docker' },
            { label: 'Testcontainers', slug: 'testcontainers' },
            { label: 'In-process testing', slug: 'testing' },
            { label: 'Message journey assertions', slug: 'message-journey-assertions' },
            { label: 'Azure Functions', slug: 'functions' },
            {
              label: 'Aspire',
              items: [
                { label: 'Aspire overview', slug: 'aspire' },
                { label: 'Aspire tool hosting', slug: 'aspire-tool' },
                { label: 'Aspire topology', slug: 'aspire-topology' },
                { label: 'Aspire dashboard', slug: 'aspire-dashboard' },
                { label: 'Aspire exports', slug: 'aspire-exports' },
              ],
            },
          ],
        },
        {
          label: 'Explorer, MCP & API',
          items: [
            { label: 'Explorer guide', slug: 'management-ui' },
            { label: 'Messaging dependencies', slug: 'dependencies' },
            { label: 'Diagnostic workflows', slug: 'diagnostic-workflows' },
            { label: 'Local JSON API', slug: 'management-api' },
            { label: 'MCP server', slug: 'mcp' },
            { label: 'Browser safety', slug: 'browser-safety' },
          ],
        },
        {
          label: 'Broker features',
          items: [
            { label: 'Filters & SQL rules', slug: 'filters' },
            { label: 'Duplicate detection', slug: 'duplicate-detection' },
            { label: 'Offline config validation', slug: 'config-validation' },
            { label: 'Manual broker clock', slug: 'manual-clock' },
            { label: 'Local TLS & SAS', slug: 'tls-and-sas' },
            { label: 'HTTPS administration', slug: 'https' },
            { label: 'Synthetic managed identity', slug: 'managed-identity' },
            { label: 'Telemetry & diagnostics', slug: 'telemetry' },
            { label: 'Local lifecycle recovery', slug: 'local-recovery' },
          ],
        },
        {
          label: 'Compatibility & frameworks',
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
          ],
        },
        {
          label: 'Release notes',
          collapsed: true,
          items: [
            { label: '0.3.0', slug: 'release-notes/0.3.0' },
            { label: '0.2.0', slug: 'release-notes/0.2.0' },
            { label: '0.1.1', slug: 'release-notes/0.1.1' },
            { label: '0.1.0', slug: 'release-notes/0.1.0' },
          ],
        },
      ],
    }),
  ],
});
