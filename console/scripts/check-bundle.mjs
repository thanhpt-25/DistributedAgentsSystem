// Fails when the Overview's initial JavaScript grows more than 5 % over the budget in bundle-budget.json
// (das-quality Req 9.4). The initial JavaScript is the entry chunk and the chunks it imports statically, gzipped as a
// server would send them. Run after `npm run build`; `--write` records the current size as the new budget.
import { readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { gzipSync } from 'node:zlib'

const ROOT = fileURLToPath(new URL('..', import.meta.url))
const DIST = join(ROOT, 'dist')
const BUDGET_FILE = join(ROOT, 'bundle-budget.json')
const TOLERANCE = 1.05

const manifest = JSON.parse(readFileSync(join(DIST, '.vite', 'manifest.json'), 'utf8'))
const entry = Object.keys(manifest).find((k) => manifest[k].isEntry)
if (!entry) throw new Error('no entry chunk in dist/.vite/manifest.json')

const files = new Set()
const visit = (key) => {
  const chunk = manifest[key]
  if (!chunk || files.has(chunk.file)) return
  files.add(chunk.file)
  for (const next of chunk.imports ?? []) visit(next)
}
visit(entry)

const gzip = [...files].filter((f) => f.endsWith('.js')).reduce((sum, f) => sum + gzipSync(readFileSync(join(DIST, f)), { level: 9 }).length, 0)

if (process.argv.includes('--write')) {
  writeFileSync(BUDGET_FILE, `${JSON.stringify({ overview_initial_js_gzip_bytes: gzip }, null, 2)}\n`)
  console.log(`bundle budget set to ${gzip} bytes`)
  process.exit(0)
}
const budget = JSON.parse(readFileSync(BUDGET_FILE, 'utf8')).overview_initial_js_gzip_bytes
const limit = Math.round(budget * TOLERANCE)
console.log(`Overview initial JavaScript: ${gzip} bytes gzipped, budget ${budget} (limit ${limit}), ${files.size} file(s)`)
if (gzip > limit) {
  console.error(`The Overview's initial JavaScript grew past the budget. Shrink it, or raise bundle-budget.json in a reviewed change.`)
  process.exit(1)
}
