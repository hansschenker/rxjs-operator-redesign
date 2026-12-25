// Keep the tested module's named imports intact when opened offline.
import { readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'

const root = new URL('../../', import.meta.url)
const read = path => readFileSync(new URL(path, root), 'utf8')
const target = new URL('dist/rd-08/counter.html', root)
const template = read('research/rd-08-counter.html')
const bundle = read('node_modules/rxjs/dist/bundles/rxjs.umd.min.js').replace(/^\/\/# sourceMappingURL=.*$/m, '')
const license = read('node_modules/rxjs/LICENSE.txt')

// Expose the installed bundle as an ES module without a network request.
const moduleUrl = code => 'data:text/javascript;charset=utf-8,' + encodeURIComponent(code)
const names = Object.keys(createRequire(import.meta.url)('rxjs'))
const imports = {
  rxjs: moduleUrl(`export const { ${names.join(', ')} } = globalThis.rxjs`),
  'rd-08/counter': moduleUrl(read('dist/rd-08/counter.js'))
}

if (!template.includes('/* RXJS_BUNDLE */') || !template.includes('<script type="importmap">{}</script>')) {
  throw new Error('Missing a script placeholder in the counter template')
}

const html = template
  .replace('/* RXJS_BUNDLE */', () => `/* RxJS 7.8.2\n${license}\n*/\n${bundle}`)
  .replace('<script type="importmap">{}</script>', () => `<script type="importmap">${JSON.stringify({ imports })}</script>`)

writeFileSync(target, html)
console.log('Open', fileURLToPath(target))
