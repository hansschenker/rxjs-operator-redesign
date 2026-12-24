import { concat, of, throwError } from 'rxjs'
import { defaultIf } from './index.js'

type Item = Readonly<{ id: number; name: string }>
type Result = Readonly<{ items: readonly Item[]; reason: string }>

// Simulated failed request. Replace with your own Observable of items.
const request$ = concat(
  of<readonly Item[]>([{ id: 1, name: 'Cached item' }]),
  throwError(() => new Error('Request timed out'))
)

request$.pipe(defaultIf('error', [])).subscribe({
  next: items => console.log(items),
  complete: () => console.log('completed')
})

// A lazily computed fallback may also preserve the reason for failure.
const failed$ = throwError(() => new Error('Request timed out'))
failed$.pipe(defaultIf('error', (error?: unknown): Result => ({
  items: [],
  reason: error instanceof Error ? error.message : String(error)
}))).subscribe(console.log)
