/**
 * Reconciliation: proving the mirror matches, and repairing it when it doesn't.
 *
 * Every other mechanism in the engine reduces drift; none of them detect it.
 * The failure modes that matter are all silent — a missed delete leaves a row
 * that no future event will ever correct, a list endpoint's default filter
 * quietly excludes a category of object, a bad deploy writes nulls for an hour.
 * Sequin and comparable engines alike discovered their worst sync bugs through
 * reconciliation rather than error reports.
 *
 * Three tiers, cheapest first:
 *   1. freshness  — per-stream lag and liveness. Continuous.
 *   2. counts     — row counts against the API. Daily.
 *   3. id diff    — full set difference. Weekly, or after any incident.
 *
 * Only the id diff finds missed deletes: a deleted object is not returned by
 * any list endpoint, so no amount of re-listing will ever surface its absence.
 *
 * A page budget bounds one `reconcile()` call the way it bounds a backfill,
 * with one difference. The diff is a set difference against the whole
 * listing, so a listing cannot stop partway: every object on the pages a
 * budget cut off would read as a missed delete, and `repair` would tombstone
 * objects that exist upstream. The budget therefore decides whether the next
 * stream starts, never where a listing stops. A stream that starts runs to
 * its last page, unless its own listing passes the budget's `max`: a stream
 * that size could never finish inside a slot of that size, so it is
 * abandoned there, nothing staged is kept, and `OversizedStreamError` says
 * so. A call therefore overshoots by at most `max` pages, and the streams
 * not started are left for a later call with `resume`.
 */
import type { Destination, FreshnessRow, IdDiff, Row } from '../destination.js'
import type { PageBudget } from './backfill.js'
import type { WorkOSClient } from '../workos/client.js'
import type { Logger, StreamDef } from '../types.js'
import { redacting } from '../redact.js'
import { keyPayload, remoteKey } from './diff.js'
import { listRateKey, parentTargets } from './parents.js'

export async function freshness(
  destination: Destination,
  env: string,
  streams: StreamDef[],
  lagWindowHours = 24,
): Promise<FreshnessRow[]> {
  const out: FreshnessRow[] = []
  for (const s of streams) out.push(await destination.freshness(s, env, lagWindowHours))
  return out
}

export interface DiffResult {
  stream: string
  matched: number
  /** In the mirror but not upstream: missed deletes. */
  localOnly: string[]
  /** Upstream but not in the mirror: missed creates or backfill gaps. */
  remoteOnly: string[]
  repaired?: { deleted: number; inserted: number }
  /** Pages this call fetched for the stream. */
  pages: number
  /**
   * True when the stream was diffed, or has nothing to diff. False when the
   * page budget was spent before it started, or it failed; a call with
   * `resume` comes back to it.
   */
  complete: boolean
  /**
   * True when the stream's diff threw: a refused statement, a dropped
   * connection, a timeout. `complete` is false and `skippedReason` carries
   * the error. A stream a page budget left for later was merely not reached;
   * this one was tried and nothing about it is known, so a run with a failed
   * stream cannot vouch for the mirror, and the command exits 1.
   */
  failed?: boolean
  /**
   * True when the stream's own listing needs more pages than `maxPages`, so
   * it was abandoned, or skipped on `resume` because an earlier call
   * abandoned it. `complete` is false. A call with `resume` comes back to it
   * only with a larger `maxPages` or none; a call without `resume` tries it
   * again.
   */
  oversized?: boolean
  skippedReason?: string
}

/** Whether a stream has a listing to diff against. */
export function diffable(stream: StreamDef): boolean {
  return Boolean(stream.list) && stream.mode !== 'append'
}

/**
 * Thrown by `diffStream` when a stream's listing passes the budget's `max`.
 * The diff is abandoned where it stands: the destination's transaction
 * rolls back, so nothing is staged or repaired, and the engine records the
 * stream as oversized rather than trying it again in every later slice.
 */
export class OversizedStreamError extends Error {
  constructor(
    readonly stream: string,
    readonly pages: number,
    readonly maxPages: number,
  ) {
    super(`stream ${stream} needs more than ${maxPages} pages — reconcile it without maxPages, or with a larger one`)
    this.name = 'OversizedStreamError'
  }
}

/**
 * Full id-set difference for one stream.
 *
 * Note the asymmetry in what each direction means: `localOnly` rows are almost
 * always missed deletes, `remoteOnly` rows are missed creates. They have
 * different causes and different fixes, so they are reported separately rather
 * than as a single drift number.
 *
 * The difference itself is the destination's job (`Destination.diffIds`): the
 * remote pages are streamed to it and it diffs them against the live rows in
 * the database, so this function never holds more than one page. Holding the
 * whole stream here is what made a million-user directory a memory problem.
 */
export async function diffStream(
  destination: Destination,
  api: WorkOSClient,
  env: string,
  stream: StreamDef,
  opts: {
    repair?: boolean
    logger?: Logger
    budget?: PageBudget
    /** Receives the page count as pages arrive, so it survives a failure. */
    progress?: { pages: number }
  } = {},
): Promise<DiffResult> {
  // Record this time before the live set and before the first page. The
  // membership repairs use it; see `repair`.
  const observedAt = new Date().toISOString()
  destination = redacting(destination)
  api = api.withPhase('reconcile')
  if (!stream.list || stream.mode === 'append') {
    return {
      stream: stream.name,
      matched: 0,
      localOnly: [],
      remoteOnly: [],
      pages: 0,
      complete: true,
      skippedReason:
        stream.mode === 'append'
          ? 'append-only stream: nothing to reconcile'
          : 'no list endpoint upstream: drift cannot be detected for this stream',
    }
  }

  // The shared budget is consulted once, here. A stream that starts runs
  // to its last page, for the reason in the module comment, unless it alone
  // passes the budget's `max`; see `charge` below.
  const budget = opts.budget
  if (budget !== undefined && budget.remaining <= 0) {
    return {
      stream: stream.name,
      matched: 0,
      localOnly: [],
      remoteOnly: [],
      pages: 0,
      complete: false,
      skippedReason: 'page budget spent before this stream — resume to continue',
    }
  }

  const list = stream.list
  const rateKey = listRateKey(stream)

  // The parent ids, and the parent payloads a `context` needs, are read
  // here, before the diff starts, never from inside the generator below.
  // The destination drains the pages while holding one pinned connection
  // (its staging table is per session), so a read that went through the
  // pool from inside the generator would wait for a free connection while
  // the diff waited for the next page. With a pool of one
  // that is a deadlock, and the reconcile never finishes.
  //
  // The cost of reading them here, rather than after the destination has
  // captured its live set, is a window of a few statements in which the tail
  // can land a new parent and its first child: the child is then in the live
  // set, the parent is not in this list, and the child reports `localOnly`.
  // The window is milliseconds against a listing that takes minutes; closing
  // it needs a parent read on the diff's own connection, which the interface
  // does not offer.
  const parents = list.parent ? await parentTargets(destination, stream, env) : []

  // Charged as each page arrives, before the destination stages it, the way
  // a backfill charges a page before its write. The count lives in the
  // caller's `progress` when one is given, so a stream that fails partway
  // can still report the pages it drew on the budget.
  //
  // A listing that passes the budget's `max` could never finish inside a
  // slot of that size. Run to its end it would be cut off by the host with
  // nothing recorded, and every later slice would start it over; abandoned
  // here, the throw unwinds the destination's transaction, so nothing staged
  // survives, and the engine records the verdict.
  const progress = opts.progress ?? { pages: 0 }
  const limit = budget?.max
  const charge = () => {
    progress.pages++
    if (budget) budget.remaining--
    if (limit !== undefined && progress.pages > limit) {
      throw new OversizedStreamError(stream.name, progress.pages, limit)
    }
  }

  /**
   * The remote side, one page at a time. The pagination — the per-parent
   * loop, the rate keys — is exactly what it was when the diff ran here in
   * memory; it is a generator so the destination can consume each page as it
   * arrives instead of this function collecting them all first. It talks to
   * the API only, for the reason above. A stream with `list.map` gives the
   * changed rows. Then the destination finds each key at its catalog path,
   * as for a row from an event.
   */
  const shape = (rows: Record<string, unknown>[], parent: Record<string, string>) =>
    list.map ? rows.map((data) => list.map!(data, parent)) : rows
  async function* remotePages(): AsyncGenerator<Record<string, unknown>[]> {
    if (list.parent) {
      for (const target of parents) {
        for await (const page of api.paginate(target.path, target.params, target.rateKey, list.shape ?? 'list')) {
          charge()
          yield shape(page.rows as Record<string, unknown>[], target.context)
        }
      }
    } else {
      for await (const page of api.paginate(list.path, list.params ?? {}, rateKey, list.shape ?? 'list')) {
        charge()
        yield shape(page.rows as Record<string, unknown>[], {})
      }
    }
  }

  // A tombstoned row is not live, so one that still exists upstream reports
  // as `remoteOnly`, and repair upserts it without clearing the tombstone
  // (deletion is terminal). The in-memory diff behaved the same way; this
  // moves the diff, it does not decide that question. A membership is the
  // exception: it can come back, so repair relinks it. See `repair`.
  const diff = await destination.diffIds(stream, env, remotePages())
  const { matched, localOnly } = diff
  // A destination never returns an unkeyed payload; the filter is belt and braces.
  const remoteOnly = diff.remoteOnly.flatMap((data) => remoteKey(stream, data) ?? [])

  const result: DiffResult = {
    stream: stream.name,
    matched,
    localOnly,
    remoteOnly,
    pages: progress.pages,
    complete: true,
  }

  if (opts.repair && (localOnly.length > 0 || diff.remoteOnly.length > 0)) {
    result.repaired = await repair(destination, env, stream, diff, observedAt)
    opts.logger?.info('repaired drift', { stream: stream.name, ...result.repaired })
  }

  return result
}

/**
 * Repair the drift: tombstone the rows that are gone upstream, and insert
 * the rows that are missing here.
 *
 * A membership stream is different in three ways. Repair relinks a missing
 * row instead of an upsert, because only `relink` clears a tombstone, and a
 * tombstoned membership that is live upstream must come back. Repair
 * unlinks a gone row instead of a delete, because only `unlink` has a
 * staleness gate. Both writes use `observedAt`, the time the diff started,
 * not the time of the repair.
 *
 * A membership has no `updated_at`, and an event that WorkOS creates during
 * the listing is newer than `observedAt`. If the tail replays such a re-add
 * or removal after the repair, the event wins the staleness gate. If the
 * tail applies it before the repair, the repair loses the gate and changes
 * nothing. A `delete` there would tombstone a re-added membership after the
 * cursor passed its event, and no later tick would bring it back.
 */
async function repair(
  destination: Destination,
  env: string,
  stream: StreamDef,
  diff: IdDiff,
  observedAt: string,
): Promise<{ deleted: number; inserted: number }> {
  const now = stream.membership ? observedAt : new Date().toISOString()
  let deleted = 0
  let inserted = 0
  if (diff.localOnly.length > 0) {
    const rows = diff.localOnly.map((id) => ({ data: keyPayload(stream, id), updatedAt: now }))
    const s = stream.membership
      ? await destination.unlink(stream, env, rows)
      : await destination.delete(stream, env, rows)
    deleted = s.deleted
  }
  if (diff.remoteOnly.length > 0) {
    const s = stream.membership
      ? await destination.relink(
          stream,
          env,
          diff.remoteOnly.map((data) => ({ data, updatedAt: observedAt })),
        )
      : await destination.upsert(
          stream,
          env,
          diff.remoteOnly.map((data) => restRow(data, now)),
          'replace',
        )
    inserted = s.created + s.updated
  }
  return { deleted, inserted }
}

/** A REST object as a row, stamped with its own `updated_at`, else `created_at`, else `fallback`. */
const restRow = (data: Record<string, unknown>, fallback: string): Row => ({
  data,
  updatedAt:
    (typeof data['updated_at'] === 'string' && data['updated_at']) ||
    (typeof data['created_at'] === 'string' && data['created_at']) ||
    fallback,
})
