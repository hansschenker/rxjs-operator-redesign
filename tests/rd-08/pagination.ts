import { defer, of, queueScheduler, startWith, type Observable } from 'rxjs'
import { aggregateD, distinctD, errorD, flattenD, mapD, scheduleD, shareD, takeD } from '../../dist/index.js'

export type Query = Readonly<{
  page: number
  pageSize: number
  filter: string
  sort: 'asc' | 'desc'
}>
export type Page<Row> = Readonly<{ rows: readonly Row[], total: number }>
type Ready<Row> = Readonly<{ kind: 'ready', query: Query, page: Page<Row> }>
export type View<Row> =
  | Readonly<{ kind: 'loading', query: Query }>
  | Ready<Row>
  | Readonly<{ kind: 'failure', query: Query, error: unknown }>

export type Direction = 'first' | 'backward' | 'forward' | 'last'
export type QueryAction =
  | { kind: 'filter', value: string }
  | { kind: 'pageSize', value: number }
  | { kind: 'sort', value: Query['sort'] }
  | { kind: 'move', direction: Direction, from: Ready<unknown> }

const positive = (n: number) => Number.isSafeInteger(n) && n > 0

// One-based pages. Page 1 is the empty result's sole position.
// Pass the exact ready view that supplied the navigation controls.
function update(query: Query, action: QueryAction): Query {
  switch (action.kind) {
    case 'filter':
      return query.filter === action.value ? query : { ...query, filter: action.value, page: 1 }
    case 'pageSize':
      return !positive(action.value) || query.pageSize === action.value
        ? query : { ...query, pageSize: action.value, page: 1 }
    case 'sort':
      return query.sort === action.value ? query : { ...query, sort: action.value, page: 1 }
    case 'move': {
      if (action.from.query !== query) return query // a control from an obsolete view
      const last = Math.max(1, Math.ceil(action.from.page.total / query.pageSize))
      // If the total shrank, Forward must never send us backward. Last can recover.
      if (action.direction === 'forward' && query.page >= last) return query
      const targets = { first: 1, backward: query.page - 1, forward: query.page + 1, last }
      const page = Math.max(1, Math.min(last, targets[action.direction]))
      return page === query.page ? query : { ...query, page }
    }
  }
}

export function queries(actions$: Observable<QueryAction>, initial: Query): Observable<Query> {
  return defer(() => {
    if (!positive(initial.page) || !positive(initial.pageSize)) {
      throw new RangeError('Use a positive page number and page size')
    }
    const seed = { ...initial }
    return actions$.pipe(
      aggregateD('scan', update, seed),
      startWith(seed),
      distinctD('consecutive'), // update retains the same object for every no-op
      // Connect the controls before delivering the seed, even for synchronous replies.
      scheduleD('activate', queueScheduler),
      scheduleD('deliver', queueScheduler)
    )
  })
}

// A request supplies one Page with the filtered total, or fails.
// A new query cancels the previous Branch, including any pending response.
export function pageViews<Row>(
  actions$: Observable<QueryAction>,
  initial: Query,
  request: (query: Query) => Observable<Page<Row>>,
  stop$: Observable<unknown>
): Observable<View<Row>> {
  function load(query: Query): Observable<View<Row>> {
    const loading: View<Row> = { kind: 'loading', query }
    return defer(() => request(query)).pipe(
      mapD('project', (page): Ready<Row> => {
        if (!Number.isSafeInteger(page.total) || page.total < 0) {
          throw new RangeError('Expected a non-negative total from the server')
        }
        return { kind: 'ready', query, page }
      }),
      errorD('catch', error => of<View<Row>>({ kind: 'failure', query, error })),
      startWith(loading)
    )
  }

  return queries(actions$, initial).pipe(
    flattenD('switch', load),
    takeD('until', stop$),
    shareD('replay', { bufferSize: 1, refCount: true })
  )
}
