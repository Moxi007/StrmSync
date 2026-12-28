import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { resolve } from 'node:path'

export default defineConfig(({ mode }) => {
  if (mode === 'iframe') {
    return {
      root: resolve(__dirname, 'src'),
      base: './',
      plugins: [react()],
      build: {
        outDir: resolve(__dirname, 'dist-iframe'),
        emptyOutDir: true,
        rollupOptions: {
          input: resolve(__dirname, 'src/iframe.html'),
        },
      },
    }
  }

  // 同源 Shadow DOM 挂载产物（mount(container, ctx) + dist/style.css）
  return {
    base: './',
    plugins: [react()],
    define: {
      'process.env.NODE_ENV': JSON.stringify('production'),
    },
    build: {
      outDir: resolve(__dirname, 'dist'),
      emptyOutDir: true,
      lib: {
        entry: resolve(__dirname, 'src/main-shadow.tsx'),
        formats: ['es'],
        fileName: () => 'index.mjs',
      },
      rollupOptions: {
        output: {
          assetFileNames: asset =>
            asset.name?.endsWith('.css') ? 'style.css' : 'assets/[name][extname]',
        },
      },
    },
  }
})
