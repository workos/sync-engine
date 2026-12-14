/**
 * The engine half of reconciliation: `diffStream` paginates the list endpoint
 * and hands the pages to the destination. The database half is covered in
 * sync-postgres/test/reconcile.test.ts, and drift and repair end to end in
 * sync-postgres/test/engine.test.ts.
 */
import { describe, it, expect } from 'vitest'
import { diffStream } from '../src/sync/reconcile.js'
import { WorkOSClient } from '../src/workos/client.js'
import { streamByName } from '../src/catalog.js'
import type { Destination } from '../src/destination.js'
import { emptyStats } from '../src/types.js'
import { encodeKey } from '../src/sync/diff.js'
import { FakeWorkOS, resetIds } from './helpers/fake-workos.js'

const memberships = streamByName('organization_memberships')!

describe('diffStream', () => {
  it('reads the parent ids before the destination starts draining the pages', async () => {
    resetIds()
    const fake = new FakeWorkOS()
    const org = fake.createOrganization()
    const user = fake.createUser()
    fake.createMembership(user['id'] as string, org['id'] as string)
    const api = new WorkOSClient({
      apiKey: 'sk_test_1',
      apiUrl: 'http://fake.workos.local',
      fetchImpl: fake.fetchImpl,
    })

    // A destination drains the pages while holding one pinned connection, so
    // a `liveIds` that arrived in the middle of `diffIds` would be a read
    // through the pool, waiting for the very connection the diff is holding.
    const calls: string[] = []
    const destination: Destination = {
      init: async () => {},
      close: async () => {},
      upsert: async () => emptyStats(),
      delete: async () => emptyStats(),
      relink: async () => emptyStats(),
      liveIds: async (stream) => {
        calls.push(`liveIds:${stream.name}`)
        return [org['id'] as string]
      },
      rawRows: async () => [],
      diffIds: async (_s, _e, remote) => {
        calls.push('diffIds')
        const seen: Record<string, unknown>[] = []
        for await (const page of remote) {
          calls.push('page')
          seen.push(...page)
        }
        return { matched: seen.length, localOnly: [], remoteOnly: [] }
      },
      freshness: async (s) => ({
        stream: s.name,
        rows: 0,
        deleted: 0,
        lastSyncedAt: null,
        stalenessSeconds: null,
        lagSeconds: null,
        lagSampleSize: 0,
      }),
      redact: async () => [],
      getState: async () => null,
      setState: async () => {},
      setStateIfHeld: async () => true,
      acquireLease: async (_e, holder) => ({ acquired: true, holder, expiresAt: null }),
      releaseLease: async () => {},
      getLease: async () => null,
      unlink: async () => emptyStats(),
      reject: async () => {},
      rejected: async () => [],
      rejectedCount: async () => 0,
      clearRejected: async () => 0,
    }

    const result = await diffStream(destination, api, 'prod', memberships)

    expect(calls.slice(0, 2)).toEqual(['liveIds:organizations', 'diffIds'])
    expect(calls.filter((c) => c.startsWith('liveIds'))).toHaveLength(1)
    expect(calls).toContain('page')
    expect(fake.userAgents.length).toBeGreaterThan(0)
    expect(fake.userAgents.every((ua) => ua.endsWith('(phase=reconcile)'))).toBe(true)
    expect(result).toEqual({
      stream: 'organization_memberships',
      matched: 1,
      localOnly: [],
      remoteOnly: [],
      pages: 1,
      complete: true,
    })
  })
})

describe('diffStream on group memberships', () => {
  const groupMemberships = streamByName('group_memberships')!

  it('diffs the listed members as id pairs and repairs both directions, stamped before the listing', async () => {
    resetIds()
    const fake = new FakeWorkOS()
    const org = fake.createOrganization()['id'] as string
    const group = fake.createGroup(org)
    const gid = group['id'] as string
    const om = () => fake.createMembership(fake.createUser()['id'] as string, org)['id'] as string
    const [kept, added] = [om(), om()]
    const gone = om()
    fake.addGroupMember(gid, kept)
    fake.addGroupMember(gid, added)

    let firstFetchAt = Infinity
    const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
      // Time passes before the first page, so a stamp taken any later than
      // the start of the listing shows up as one.
      if (firstFetchAt === Infinity) {
        await new Promise((r) => setTimeout(r, 20))
        firstFetchAt = Date.now()
      }
      return fake.fetchImpl(input, init)
    }) as typeof fetch
    const api = new WorkOSClient({ apiKey: 'sk_test_1', apiUrl: 'http://fake.workos.local', fetchImpl })

    const calls: string[] = []
    const staged: Record<string, unknown>[] = []
    const writes: Record<string, { data: Record<string, unknown>; updatedAt: string }[]> = {}
    const record =
      (kind: string) =>
      async (_s: unknown, _e: string, rows: { data: Record<string, unknown>; updatedAt: string }[]) => {
        writes[kind] = rows
        const removal = kind === 'delete' || kind === 'unlink'
        return { ...emptyStats(), created: removal ? 0 : rows.length, deleted: removal ? rows.length : 0 }
      }
    const destination: Destination = {
      init: async () => {},
      close: async () => {},
      upsert: record('upsert'),
      delete: record('delete'),
      relink: record('relink'),
      unlink: record('unlink'),
      liveIds: async (stream) => {
        calls.push(`liveIds:${stream.name}`)
        return [gid]
      },
      rawRows: async (stream) => {
        calls.push(`rawRows:${stream.name}`)
        return [group]
      },
      diffIds: async (_s, _e, remote) => {
        calls.push('diffIds')
        for await (const page of remote) staged.push(...page)
        // `kept` is live here too, `gone` is live only here, `added` only upstream.
        return {
          matched: 1,
          localOnly: [encodeKey([gid, gone])],
          remoteOnly: staged.filter((p) => p['organization_membership_id'] === added),
        }
      },
      freshness: async (s) => ({
        stream: s.name,
        rows: 0,
        deleted: 0,
        lastSyncedAt: null,
        stalenessSeconds: null,
        lagSeconds: null,
        lagSampleSize: 0,
      }),
      redact: async () => [],
      getState: async () => null,
      setState: async () => {},
      setStateIfHeld: async () => true,
      acquireLease: async (_e, holder) => ({ acquired: true, holder, expiresAt: null }),
      releaseLease: async () => {},
      getLease: async () => null,
      reject: async () => {},
      rejected: async () => [],
      rejectedCount: async () => 0,
      clearRejected: async () => 0,
    }

    const result = await diffStream(destination, api, 'prod', groupMemberships, { repair: true })

    // The parents and their payloads are read before the diff starts.
    expect(calls).toEqual(['liveIds:groups', 'rawRows:groups', 'diffIds'])
    expect(fake.requestLog.map((r) => r.split('?')[0])).toEqual([
      `/organizations/${org}/groups/${gid}/organization-memberships`,
    ])
    // The destination is handed the pairs, never the organization memberships.
    expect(staged).toEqual([kept, added].sort().map((id) => ({ group_id: gid, organization_membership_id: id })))
    expect(result).toMatchObject({
      matched: 1,
      localOnly: [encodeKey([gid, gone])],
      remoteOnly: [encodeKey([gid, added])],
      repaired: { deleted: 1, inserted: 1 },
      complete: true,
    })

    // The missing member is relinked, which clears a tombstone; nothing is upserted.
    // The gone member is unlinked, which a newer event can overrule; nothing is deleted.
    expect(writes['upsert']).toBeUndefined()
    expect(writes['delete']).toBeUndefined()
    expect(writes['relink']!.map((r) => r.data)).toEqual([{ group_id: gid, organization_membership_id: added }])
    expect(writes['unlink']!.map((r) => r.data)).toEqual([{ group_id: gid, organization_membership_id: gone }])
    const stamps = [...writes['relink']!, ...writes['unlink']!].map((r) => Date.parse(r.updatedAt))
    expect(stamps.every((t) => t < firstFetchAt)).toBe(true)
  })
})
