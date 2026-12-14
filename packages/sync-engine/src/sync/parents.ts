/**
 * The parents of a stream that the engine lists per parent: one request
 * target for each live parent row, for a backfill or a reconcile.
 *
 * Both callers read the parents before they get the first page. A reconcile
 * must do this: the destination reads the pages while it holds one pinned
 * connection, so a read from inside that listing can wait for the same
 * connection. See `diffStream`.
 */
import type { Destination } from '../destination.js'
import { streamByName } from '../catalog.js'
import { readPath } from '../rows.js'
import type { StreamDef } from '../types.js'
import { remoteKey } from './diff.js'

/** One parent of a stream that the engine lists per parent, and the request for its children. */
export interface ParentTarget {
  /** The key of the parent, encoded as `liveIds` encodes it. The backfill watermark compares these. */
  id: string
  /** The list path, with all placeholders filled. */
  path: string
  /** Query params for each page: those of the endpoint, and the parent id if it is not in the path. */
  params: Record<string, string>
  /** Rate-limit bucket. Per-directory limits do not add up, so each directory has its own bucket. */
  rateKey: string
  /** The values from this parent: its id under `parent.param`, and each `context` field. */
  context: Record<string, string>
}

/** The base rate-limit bucket for the list endpoint of a stream. */
export function listRateKey(stream: StreamDef): 'global' | 'user_management' | 'directory' {
  const key = stream.list?.rateKey
  return key === 'directory' || key === 'user_management' ? key : 'global'
}

/**
 * The live parents of `stream`, sorted by id, each with its request target.
 *
 * The sort is here, not in the destination: the backfill watermark compares
 * ids in the order of this sort, and a database collation can be different.
 * If the parent declares `context`, the values come from the stored payload
 * of the parent. A live parent without one of those fields is an error, not
 * a skip. In a reconcile, its children would all look like missed deletes,
 * and repair would tombstone rows that exist upstream.
 */
export async function parentTargets(destination: Destination, stream: StreamDef, env: string): Promise<ParentTarget[]> {
  const list = stream.list
  const parent = list?.parent
  if (!list || !parent) throw new Error(`stream ${stream.name} is not listed per parent`)
  const parentDef = streamByName(parent.stream)
  if (!parentDef) throw new Error(`stream ${stream.name} names an unknown parent stream: ${parent.stream}`)

  const ids = (await destination.liveIds(parentDef, env)).sort()
  const fields = Object.entries(parent.context ?? {})
  const payloads = new Map<string, Record<string, unknown>>()
  if (fields.length > 0) {
    for (const data of await destination.rawRows(parentDef, env)) {
      const key = remoteKey(parentDef, data)
      if (key !== undefined) payloads.set(key, data)
    }
  }

  const usePath = parent.from === 'path'
  const base = listRateKey(stream)
  return ids.map((id) => {
    const context: Record<string, string> = { [parent.param]: id }
    for (const [placeholder, field] of fields) {
      const value = readPath(payloads.get(id) ?? {}, field)
      if ((typeof value !== 'string' && typeof value !== 'number') || value === '') {
        throw new Error(
          `cannot list ${stream.name} for ${parent.stream} ${id}: its stored payload has no ${field}. ` +
            `Backfill ${parent.stream} to store the full object, then try again`,
        )
      }
      context[placeholder] = String(value)
    }

    let path = list.path
    for (const [placeholder, value] of Object.entries(context)) {
      if (placeholder === parent.param && !usePath) continue
      path = path.replaceAll(`{${placeholder}}`, encodeURIComponent(value))
    }
    const params: Record<string, string> = { ...list.params }
    if (!usePath) params[parent.param] = id
    return { id, path, params, rateKey: base === 'directory' ? `directory:${id}` : base, context }
  })
}
