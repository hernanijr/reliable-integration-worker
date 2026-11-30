import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // Integration tests share one Redis; each test isolates itself with a unique queue prefix.
    testTimeout: 20_000,
    hookTimeout: 20_000,
  },
});
