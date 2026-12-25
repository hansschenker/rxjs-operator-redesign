import { merge, type Observable } from 'rxjs'
import { aggregateD, filterD, mapD, takeD } from '../../dist/index.js'

export type Direction = 'right' | 'down' | 'left' | 'up'
export type Move = Readonly<{ x: number, y: number, heading: Direction }>

type Action = { kind: 'turn', heading: Direction } | { kind: 'tick' }
type State = Readonly<{ head: Move, pending?: Direction, moved: boolean }>

const steps = { right: [1, 0], down: [0, 1], left: [-1, 0], up: [0, -1] } as const
const opposite: Record<Direction, Direction> = {
  right: 'left', left: 'right', up: 'down', down: 'up'
}
const initial: State = { head: { x: 0, y: 0, heading: 'right' }, moved: false }

// A key can reserve the next turn. Only a tick commits it and moves the head.
function update({ head, pending }: State, action: Action): State {
  if (action.kind === 'turn') {
    const wanted = action.heading
    const legal = wanted !== head.heading && wanted !== opposite[head.heading]
    return { head, pending: pending ?? (legal ? wanted : undefined), moved: false }
  }
  const heading = pending ?? head.heading
  const [dx, dy] = steps[heading]
  return { head: { x: head.x + dx, y: head.y + dy, heading }, moved: true }
}

export function snakeMoves(
  keys$: Observable<Direction>, ticks$: Observable<unknown>, stop$: Observable<unknown>
): Observable<Move> {
  const turns$ = keys$.pipe(mapD('project', (heading): Action => ({ kind: 'turn', heading })))
  const steps$ = ticks$.pipe(mapD('constant', { kind: 'tick' } as const))
  return merge(turns$, steps$).pipe(
    aggregateD('scan', update, initial),
    filterD('predicate', state => state.moved),
    mapD('project', state => state.head),
    takeD('until', stop$)
  )
}
