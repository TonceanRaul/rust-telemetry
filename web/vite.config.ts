import { defineConfig } from 'vite';

// `npm run dev` serves the app locally; /api calls go to the deployed CloudFront site.
// Set API_ORIGIN to its URL (printed as the SiteUrl output of `cdk deploy`).
export default defineConfig({
  server: {
    proxy: process.env.API_ORIGIN ? { '/api': { target: process.env.API_ORIGIN, changeOrigin: true } } : undefined,
  },
  build: { outDir: 'dist', emptyOutDir: true, sourcemap: false },
});
