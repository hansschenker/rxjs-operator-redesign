// Audit the pinned public entry points; no private RxJS modules are imported.
import assert from 'node:assert/strict'
import { readFileSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
const require = createRequire(import.meta.url)
const pkg = require('rxjs/package.json')
const root = require('rxjs')
const operators = require('rxjs/operators')
const source = readFileSync(join(dirname(require.resolve('rxjs/package.json')), 'src/index.ts'), 'utf8')
const names = text => [...text.matchAll(/^export \{ (\w+)[^}]*\} from/gm)].map(m => m[1])
const rootPipe = names(source.split('/* Operators */')[1])
const staticCreation = names(source.split('/* Static observable creation exports */')[1].split('/* Constants */')[0])
const staticNames = [...staticCreation, 'animationFrames', 'EMPTY', 'NEVER']
const pipeNames = [...new Set([...rootPipe,...Object.keys(operators)])].sort()
const tsv = readFileSync(new URL('family-candidates.tsv', import.meta.url), 'utf8').trimEnd().split('\n')
const [head,...rows] = tsv
const families = rows.map(line => {
 const fields = line.split('\t')
 assert.equal(fields.length, head.split('\t').length)
 const [id,family,candidate,p,s,policy,params,contract,boundary] = fields
 const split = s => s === '-' ? [] : s.split(' ')
 return {id,family,candidate,pipeable:split(p),static:split(s),policy,params,contract,boundary}
})
assert.equal(pkg.version,'7.8.2')
assert.equal(new Set(families.map(f=>f.id)).size,families.length)
const classify = (kind, expected) => {
 const assigned = families.flatMap(f=>f[kind].map(name=>[name,f.id]))
 assert.equal(new Set(assigned.map(([n])=>n)).size,assigned.length,'Duplicate '+kind)
 assert.deepEqual(assigned.map(([n])=>n).sort(),[...expected].sort(),'Incomplete '+kind)
 return new Map(assigned)
}
const p = classify('pipeable',pipeNames)
const s = classify('static',staticNames)
assert(rootPipe.every(n=>typeof root[n]==='function'))
assert(Object.keys(operators).every(n=>typeof operators[n]==='function'))
assert(staticNames.every(n=>root[n]!==undefined))
const identityGroups = new Map()
for(const name of pipeNames){
 const f = rootPipe.includes(name) ? root[name] : operators[name]
 if(rootPipe.includes(name) && name in operators) assert.equal(root[name],operators[name])
 const a=identityGroups.get(f)??[]
 a.push(name);identityGroups.set(f,a)
}
const aliases=[...identityGroups.values()].filter(a=>a.length>1)
for(const a of aliases) assert.equal(new Set(a.map(n=>p.get(n))).size,1,'Aliases split across families')
const collisions=staticNames.filter(n=>p.has(n)).sort()
const bindings = [
 ...pipeNames.map(name=>({name,role:'pipeable',family:p.get(name),entrypoints:[...(rootPipe.includes(name)?['rxjs']:[]),...(name in operators?['rxjs/operators']:[])]})),
 ...staticNames.sort().map(name=>({name,role:['EMPTY','NEVER'].includes(name)?'source constant':'source/static',family:s.get(name),entrypoints:['rxjs']}))
].sort((a,b)=>a.name.localeCompare(b.name)||a.role.localeCompare(b.role))
const excluded=Object.keys(root).filter(n=>!rootPipe.includes(n)&&!staticNames.includes(n)).sort()
const ports=[['rxjs/ajax','ajax'],['rxjs/fetch','fromFetch'],['rxjs/webSocket','webSocket']]
for (const [module,name] of ports) assert.equal(typeof require(module)[name],'function')
const report={version:pkg.version,counts:{families:families.length,pipeableNames:pipeNames.length,distinctPipeableFunctionIdentities:identityGroups.size,rootPipeableBindings:rootPipe.length,subpathPipeableBindings:Object.keys(operators).length,staticFunctions:staticNames.length-2,sourceConstants:2,classifiedSemanticBindings:bindings.length,staticPipeableCollisions:collisions.length},aliases,collisions,excludedInfrastructure:excluded,domainPorts:ports.map(([entrypoint,name])=>({entrypoint,name,classification:name==='webSocket'?'duplex adapter outside core operator inventory':'source adapter (F01), outside core entry points'})),families,bindings}
if(process.argv.includes('--write')){
 writeFileSync(new URL('inventory.json',import.meta.url),JSON.stringify(report,null,2)+'\n')
 const md = ['# Complete public operator inventory — RxJS 7.8.2','','Generated from [family-candidates.tsv](family-candidates.tsv) by [inventory.mjs](inventory.mjs). Each name/role has exactly one primary family; cross-family relationships live in the candidate contracts.','', '| Name | Role | Public entry point(s) | Candidate family |','| --- | --- | --- | --- |',...bindings.map(b=>'| `'+b.name+'` | '+b.role+' | '+b.entrypoints.map(e=>'`'+e+'`').join(', ')+' | '+b.family+' |'),'','## Exact pipeable aliases','',''+aliases.map(a=>a.map(n=>'`'+n+'`').join(' = ')).join('\n\n'),'','## Infrastructure excluded from operator count','',''+excluded.map(n=>'`'+n+'`').join(', '),'','## Additional domain adapters','',''+report.domainPorts.map(p=>'- `'+p.entrypoint+'`: `'+p.name+'` — '+p.classification).join('\n'),''].join('\n')
 writeFileSync(new URL('INVENTORY.md',import.meta.url),md)
} else {
 assert.deepEqual(report,JSON.parse(readFileSync(new URL('inventory.json',import.meta.url),'utf8')),'Stale inventory; regenerate')
}
console.log(JSON.stringify(report.counts))
