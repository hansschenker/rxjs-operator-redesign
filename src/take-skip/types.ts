import { of, type Observable } from 'rxjs'
import { takeD, skipD } from './index.js'
const a: Observable<number> = of(1,2,3).pipe(takeD('while', n => n < 3))
const b: Observable<number> = of(1,2,3).pipe(skipD('while', n => n < 3))
const c: Observable<number> = of(1,2,3).pipe(takeD('count', 2))
const d: Observable<number> = of(1,2,3).pipe(skipD('count', 2))
const e: Observable<number> = of(1,2,3).pipe(takeD('until',of(false)))
const guard = (v: string | number): v is string => typeof v === 'string'
const f: Observable<string> = of('a', 1).pipe(takeD('while', guard))
const g: Observable<string | number> = of('a',1).pipe(takeD('while',guard,true))
// @ts-expect-error a count cannot be a predicate
takeD('count', (n: number) => n > 0)
// @ts-expect-error inclusive belongs only to takeWhile
skipD('while', (n: number) => n < 2, true)
