// Build a single local file from the tested module and the installed RxJS distribution.
import { readFileSync, writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

const root = new URL('../../', import.meta.url)
const read = path => readFileSync(new URL(path, root), 'utf8')
const target = new URL('dist/rd-08/counter.html', root)
const template = read('research/rd-08-counter.html')
const rx = read('node_modules/rxjs/dist/bundles/rxjs.umd.min.js').replace(/^\/\/# sourceMappingURL=.*$/m, '')
const license = read('node_modules/rxjs/LICENSE.txt')
const module = read('dist/rd-08/counter.js')
if (!template.includes('/* RXJS_BUNDLE */') || !template.includes('/* COUNTER_MODULE */')) {
  throw new Error('Missing a script placeholder in the counter template')
}
const html = template.replace('/* RXJS_BUNDLE */', () => '/* RxJS 7.8.2\n' + license + '\n*/\n' + rx).replace('/* COUNTER_MODULE */', () => module)
writeFileSync(target, html)
console.log('Open', fileURLToPath(target))
