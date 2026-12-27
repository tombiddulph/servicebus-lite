import { defineCollection } from 'astro:content';
import { docsLoader } from '@astrojs/starlight/loaders';
import { docsSchema } from '@astrojs/starlight/schema';

// Preserve dotted release-note filenames as routes; Starlight's default slugifier strips dots.
function preservePath({ entry }: { entry: string }) {
  return entry
    .replace(/\\/g, '/')
    .replace(/\.mdx?$/i, '')
    .replace(/\/index$/, '');
}

export const collections = {
  docs: defineCollection({
    loader: docsLoader({ generateId: preservePath }),
    schema: docsSchema(),
  }),
};
