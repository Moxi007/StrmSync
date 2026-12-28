import { cp, rename, rm } from 'node:fs/promises'
import { existsSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { build } from 'vite'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
process.chdir(root)

// 清理上一次产物，避免旧哈希资源残留
await rm(resolve(root, 'dist-iframe'), { recursive: true, force: true })
await rm(resolve(root, 'dist'), { recursive: true, force: true })
await rm(resolve(root, 'assets'), { recursive: true, force: true })
await rm(resolve(root, 'index.html'), { force: true })

// 1. Community 沙箱 iframe 入口：先输出到 dist-iframe
await build({ mode: 'iframe', configFile: resolve(root, 'vite.config.ts') })
const iframeHtml = resolve(root, 'dist-iframe/iframe.html')
const iframeAssets = resolve(root, 'dist-iframe/assets')
if (!existsSync(iframeHtml)) {
  throw new Error('iframe 构建未产出 dist-iframe/iframe.html')
}
await rename(iframeHtml, resolve(root, 'index.html'))
if (existsSync(iframeAssets)) {
  await cp(iframeAssets, resolve(root, 'assets'), { recursive: true })
}
await rm(resolve(root, 'dist-iframe'), { recursive: true, force: true })

// 2. Shadow DOM ESM 入口：输出 ui/dist/index.mjs 与 ui/dist/style.css
await build({ mode: 'shadow', configFile: resolve(root, 'vite.config.ts') })

console.log('[build] 产物已生成: index.html, assets/, dist/index.mjs, dist/style.css')
