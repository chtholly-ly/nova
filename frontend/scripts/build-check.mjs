import { access } from 'node:fs/promises';

await Promise.all([
  access(new URL('../index.html', import.meta.url)),
  access(new URL('../src/main.js', import.meta.url)),
  access(new URL('../src/styles.css', import.meta.url))
]);

console.log('Static frontend files are ready.');
