# Schema reference

Everything lives in a `workos` schema by default. Set `WORKOS_SYNC_SCHEMA` or
pass `--schema` to change it; the setting applies to both the DDL and every
query the engine issues.

Initialization runs in one transaction under a per-schema advisory lock,
taken before even creating the schema. Concurrent initializers wait, then
check the committed fingerprint rather than racing to create catalog objects.
Commit or rollback releases the lock; a fatal setup error rolls back its DDL.
Repair attempts use savepoints, so a refused view replacement or column repair
can still be handled without aborting the migration or releasing its lock.

To apply the schema through your own migration tooling instead, `init
--print-sql` prints the same DDL as one script and touches nothing; no
database or API key is needed. Apply it, then run `init` once anyway. The
script names the catalog fingerprint in its header but deliberately does not
record it: a recorded fingerprint means the live columns were checked against
the catalog, and only `init` can check. It finds the DDL in place, runs that
check, and records the fingerprint, after which later runs are no-ops. Like
`init`, the script refuses to replace a `_live` view it did not generate; it
carries that one check as SQL, since nothing else would make it.

## Columns every table has

| Column        | Type          | Meaning                                                                                                                    |
| ------------- | ------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `_env`        | `text`        | The environment label from your config. Part of every primary key.                                                         |
| `_raw`        | `jsonb`       | The object as WorkOS returned it, minus any credential the stream declares in `redact`. The only column the engine writes. |
| `_updated_at` | `timestamptz` | Source time. The staleness gate compares this.                                                                             |
| `_synced_at`  | `timestamptz` | Write time. Lag is `_synced_at - _updated_at`.                                                                             |
| `_deleted_at` | `timestamptz` | Tombstone. `null` means live. Absent on append-only tables.                                                                |

Everything else is `GENERATED ALWAYS AS ... STORED`, projected out of `_raw`.

Two consequences worth internalising:

- **Read the `_live` view** (next section) unless you specifically want
  deleted rows. On a base table, that means filtering `_deleted_at is null`.
- **Join on `_env` as well as the id.** Ids are unique within an environment,
  and one database can mirror several.

## Live views

Every table that has a `_deleted_at` column — every `mirror` and `poll`
stream — also gets a view named `<table>_live`:

```sql
CREATE VIEW workos.users_live AS
   SELECT * FROM workos.users WHERE _deleted_at IS NULL;
```

Forgetting the tombstone filter is the most common mistake made against the
mirror, so the view exists to make the common query the safe one:
`SELECT ... FROM workos.users_live` can only ever return live rows.

Things to know:

- **`select *` on the view omits nothing.** The view has exactly the columns of
  its table, in the same order — `_env`, `_raw`, the timestamps, every
  generated column, and `_deleted_at` itself (always `null` through the view).
  A column promoted later with `extraColumns` appears in the view after the
  next `init`, because the view is re-created every time the schema is applied.
- **The base table is still there, and still the only place that distinguishes
  "deleted" from "never seen".** A row absent from the view could be either;
  the table answers which, with the payload the object had when it was
  removed. The [Deleted objects](queries.md#deleted-objects) queries read the
  table on purpose.
- **The engine never reads or writes through the views.** Upserts, `redact`,
  `reconcile`, `status` and freshness all use the base tables, so the views are
  purely a convenience for your queries.
- **Do not edit them.** They are generated from the catalog, carry a comment
  saying so, and are re-created on every schema apply. A generated view you
  edited by hand while keeping its comment and its shape is simply overwritten
  on the next apply. Build your own views on top of the generated ones if you
  want different names or a separate schema; the engine never drops a view it
  did not create.
- **Rebuilding a view needs `--repair`.** If a generated view's shape can no
  longer be replaced in place (for instance it changed between releases), the
  engine does not rebuild it on its own: `create or replace view` keeps a
  view's grants, a drop and re-create does not, and re-granting a reader on a
  different definition is an authorization decision, not a repair. Instead
  `init` fails, names the view, and lists the grants it would have to carry
  over. Run `init --repair` (`repairViews: true` on `PostgresDestination`;
  the same flag also repairs drifted columns) to consent: the view is dropped
  and re-created in one transaction, those grants are re-applied and each is
  logged, and a re-create that fails leaves the old view where it was. Or drop the view by hand and grant selectively. Two kinds
  of view are never rebuilt, with or without `--repair`, and `init` fails
  asking you to rename or drop them: one without the generated comment, which
  is yours — even with the same shape, where Postgres itself would have
  overwritten it in place — and one with the comment but not the shape of
  `select *` over its table, which was rebuilt by hand. A view and its comment
  are created in one transaction, so an interrupted `init` cannot leave one
  without the other; should a view with exactly the generated definition and
  no comment at all exist anyway, `init` recognises it as its own and finishes
  it. One carrying another tool's comment is never adopted, whatever its
  definition: that comment is the other tool's claim on it.
- **Append-only streams have no view.** `events` and `auth_attempts` have no
  `_deleted_at` column, so there is nothing to filter.

## Bookkeeping tables

| Table         | Purpose                                                                                                                                                                                                                                                             |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `_sync_state` | Cursors and checkpoints, keyed by `(sync_id, env, stream)`. The tail position is the row with `stream = '__tail__'`; backfill progress is one row per stream.                                                                                                       |
| `_migrations` | Fingerprints of the schema versions that have been applied, so unchanged catalogs skip per-stream DDL.                                                                                                                                                              |
| `_sync_lease` | The single-writer lease for the events tail: one row per `(sync_id, env)` naming the holder and when its claim expires. `listen` and `tick` take it; the cursor checkpoint is refused unless the writer still holds it. See [Operations](operations.md#deployment). |
| `_rejected`   | Events the tail could not apply: one row per event that failed deterministically on two consecutive polls, with the error and the whole event in `_raw`. Keyed by `(sync_id, env, event_id)`; `rejected --replay` drains it.                                        |

## Stream modes

| Mode     | Behaviour                                                                |
| -------- | ------------------------------------------------------------------------ |
| `mirror` | Current state, upserted from events, repaired by backfill and reconcile. |
| `append` | Immutable log. Rows are never updated or deleted.                        |
| `poll`   | No events exist upstream. Only as fresh as the last `reconcile`.         |

## Which streams sync by default

Every stream that has events. That is everything below except the two
poll-only streams at the end, which cost a full re-list on every reconcile and
are only as fresh as that run, so they are opt-in:

```ts
import { defaultStreams } from "@workos/sync-postgres";

new SyncEngine({
  // ...
  streams: [...defaultStreams(), "fga_resources", "webhook_endpoints"],
});
```

Or on the command line, `--streams users,organizations,...`. The `events`
archive is always included, whatever you pass, because every event is written
there before it is routed.

`workos-sync-postgres streams` prints each stream with its group, mode,
whether it is on by default, and how it is backfilled.

## Tables

### Identity

| Table                      | Key  | Events                                       | Backfill                       | Notes                                                                                                                                                                                         |
| -------------------------- | ---- | -------------------------------------------- | ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `users`                    | `id` | `user.created/updated/deleted`               | `/user_management/users`       | Events carry the full object                                                                                                                                                                  |
| `organizations`            | `id` | `organization.created/updated/deleted`       | `/organizations`               | Events leave out deprecated fields. The DNS challenge inside each `domains` entry is stripped                                                                                                 |
| `organization_memberships` | `id` | `organization_membership.*`                  | per organization               | List requires a filter and defaults to active only; the engine asks for all statuses                                                                                                          |
| `organization_domains`     | `id` | `organization_domain.*` (5 types)            | embedded in organizations      | No standalone list endpoint, so `reconcile` cannot check it. `verification_token` and `verification_prefix` are stripped before the row is written, and from the events too, which carry them |
| `invitations`              | `id` | `invitation.created/accepted/resent/revoked` | `/user_management/invitations` | `token` and `accept_invitation_url` are stripped before the row is written; events never carry them                                                                                           |
| `sessions`                 | `id` | `session.created/revoked`                    | per user, active only          | Backfill is partial by construction                                                                                                                                                           |

### Directory Sync and SSO

| Table                         | Key                                       | Events                                     | Backfill            | Notes                                                                                                                    |
| ----------------------------- | ----------------------------------------- | ------------------------------------------ | ------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `directories`                 | `id`                                      | `dsync.activated`, `dsync.deleted`         | `/directories`      | **No `dsync.updated` exists.** A directory going `linked → invalid_credentials` emits nothing. Only `reconcile` sees it. |
| `directory_users`             | `id`                                      | `dsync.user.*`                             | `/directory_users`  | 4 req/s per directory; the REST object's `groups` array is omitted from events                                           |
| `directory_groups`            | `id`                                      | `dsync.group.created/updated/deleted`      | `/directory_groups` |                                                                                                                          |
| `directory_group_memberships` | `(directory_group_id, directory_user_id)` | `dsync.group.user_added/removed`           | none                | The membership has no upstream id; the pair is the key. Memberships that predate the sync are not mirrored.              |
| `connections`                 | `id`                                      | `connection.activated/deactivated/deleted` | `/connections`      | Certificate events are archived to `events` only                                                                         |

### Authorization

| Table                | Key                                      | Events                          | Backfill                     | Notes                                                                                                                                                      |
| -------------------- | ---------------------------------------- | ------------------------------- | ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `groups`             | `id`                                     | `group.created/updated/deleted` | per organization             |                                                                                                                                                            |
| `group_memberships`  | `(group_id, organization_membership_id)` | `group.member_added/removed`    | per group                    | Payload is ids only. Backfill and `reconcile` list the members of each group and keep the same pair of ids. Select `groups` too, or the stream is skipped. |
| `roles`              | `slug`                                   | `role.created/updated/deleted`  | `/authorization/roles`       | **Events carry no `id`**, so slug is the key. List is unpaginated.                                                                                         |
| `organization_roles` | `(organization_id, slug)`                | `organization_role.*`           | per organization             |                                                                                                                                                            |
| `permissions`        | `slug`                                   | `permission.*`                  | `/authorization/permissions` |                                                                                                                                                            |
| `feature_flags`      | `slug`                                   | `flag.*`                        | `/feature-flags`             | Flags are defined per project, so every environment key lists the same flags; each appears once per `_env`                                                 |

### Logs

| Table           | Key        | Contents                                                                                                  |
| --------------- | ---------- | --------------------------------------------------------------------------------------------------------- |
| `events`        | `id`       | Every event, including types with no mirror table, minus the credential paths of the stream it belongs to |
| `auth_attempts` | `event_id` | All 15 `authentication.*` types                                                                           |

`auth_attempts` deserves attention: **authentication events have no REST
endpoint anywhere in the WorkOS API.** There is no way to list sign-ins, so if
you do not capture them as they happen the history is gone after 90 days. Once
mirrored, it is an ordinary table:

```sql
SELECT email, COUNT(*) AS failures
   FROM workos.auth_attempts
   WHERE status = 'failed' AND created_at > NOW() - INTERVAL '1 hour'
   GROUP BY email
   HAVING COUNT(*) > 5;
```

### Poll-only (opt-in)

| Table               | Key  | Backfill                   | Notes                                                               |
| ------------------- | ---- | -------------------------- | ------------------------------------------------------------------- |
| `fga_resources`     | `id` | `/authorization/resources` | No events exist. Refreshed by `reconcile`, and exactly that stale.  |
| `webhook_endpoints` | `id` | `/webhook_endpoints`       | No events exist. The signing `secret` is stripped before any write. |

## What is not mirrored

| Object                                                                                | Why                                                                                                                                                             |
| ------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SSO profiles                                                                          | No list endpoint, no get-by-id, and no events. Only returned during a live sign-in.                                                                             |
| Audit log events                                                                      | Not listable and not evented. Use per-organization CSV exports or Log Streams.                                                                                  |
| Radar block/allow lists                                                               | Write-only endpoints.                                                                                                                                           |
| Vault values                                                                          | Should not leave Vault. Vault _activity_ events can be archived to `events` if you subscribe to them.                                                           |
| Portal links, widget tokens                                                           | Ephemeral credentials, not state.                                                                                                                               |
| Invitation acceptance tokens, webhook signing secrets, domain verification challenges | Live credentials. The REST objects carry them, and the domain events do too, so the engine strips them (`StreamDef.redact`) before any row or event is written. |

Events with no mirror table (certificate renewals, Vault activity, Radar,
agent, Pipes, API keys, password resets, and so on) are not fetched by default:
the subscription is only what the mirrored streams declare, because
`GET /events` requires an explicit list. Add their names to `eventTypes` and
they are archived verbatim to `workos.events`, where they stay queryable.

## Extending it

To project a field you care about that is not yet a typed column, pass it as
an extra column. The next `init` (or any engine method, since each applies the
schema first) issues `ALTER TABLE ... ADD COLUMN ... GENERATED ALWAYS AS ... STORED`,
which Postgres computes from data already in `_raw`. No backfill, no
downtime.

```ts
new SyncEngine({
  // ...
  extraColumns: {
    directory_users: [
      {
        name: "department",
        type: "text",
        path: ["custom_attributes", "department"],
        index: true,
      },
    ],
  },
});
```

Column types are `text`, `boolean`, `bigint`, `numeric`, `jsonb` and
`timestamptz`. The `path` is a top-level key or a list of keys to walk.

Until a column exists, query the field directly:

```sql
SELECT _raw->'custom_attributes'->>'department' AS department FROM workos.directory_users;
```

Changing or removing a column you added is covered next.

## Changing a column

The DDL is additive: `ADD COLUMN IF NOT EXISTS` does nothing for a column that
is already there. So when a release changes an existing catalog column's path
or type, or you edit an `extraColumns` entry, a database that already has the
column keeps the old projection, and nothing fails, because the engine only
ever writes `_raw`. That is **column drift**: a generated column that no longer
matches the catalog.

`init` (and every engine method but `status`, since each applies the schema
first) checks
for it whenever the catalog fingerprint is new. It builds the catalog's columns
on a temp table, reads that and the live table back through `pg_get_expr`, and
compares. Three kinds are reported:

| Kind         | Meaning                                                                  | With `--repair`                               |
| ------------ | ------------------------------------------------------------------------ | --------------------------------------------- |
| `expression` | The stored expression differs from the catalog's: a path changed.        | Rebuilt from `_raw`.                          |
| `type`       | The column type differs from the catalog's.                              | Rebuilt from `_raw`.                          |
| `orphan`     | A generated column the catalog no longer declares: an entry was removed. | Left alone. The `DROP COLUMN` DDL is printed. |

Without `--repair`, `init` logs every item at `error` with the exact repair
DDL, prints the report as JSON, exits 2, and **does not record the
fingerprint**, so every start keeps reporting it until it is fixed. Ingest
carries on meanwhile: `_raw` is still right, only the projection is stale.

```bash
npx @workos/sync-postgres init            # report; exits 2 on drift
npx @workos/sync-postgres init --repair   # rebuild drifted columns from _raw
```

The same flag also rebuilds a generated `_live` view that can no longer be
replaced in place (see [Live views](#live-views)); as a library the two are
separate options, `repairColumns` and `repairViews`.

`--repair` drops each drifted column and adds it back from the catalog, each
in its own savepoint within the migration transaction, then recreates its
index. `STORED` recomputes the new expression for every row already present,
so this is also the backfill. Nothing is lost because `_raw` holds all of it.
As a library, pass `repairColumns: true` to `PostgresDestination`.

Rebuilding a column also forgets every fingerprint recorded before it. A
fingerprint says the live columns were checked against that catalog, and that
is no longer true of any catalog checked before the rebuild. Rolling back to
an earlier release therefore runs the check again and reports the columns it
would need back, instead of trusting a fingerprint the table no longer
satisfies. Several processes sharing a database can start with `--repair` at
once: each column is rebuilt under a lock, and a process that arrives second
finds it already done and leaves it alone.

Four things are never repaired automatically. The DDL is printed and the
fingerprint stays withheld until an operator acts:

- **Key columns.** Dropping one drops the primary key, and between the drop
  and the re-add the table accepts duplicates. Run the printed DDL, which
  re-adds the key, in a maintenance window with ingest stopped.
- **A column with your own index or constraint on it.** `DROP COLUMN` takes
  a `UNIQUE`, a `CHECK`, or an index you added with it, silently, and the
  engine only knows how to put back the index the catalog declares. The
  report lists them under `dependents`. Drop them, repair, recreate them.
- **A column a view of yours depends on.** `DROP COLUMN` fails rather than
  cascades, because cascading would silently remove the view. Drop the view,
  repair, recreate the view. The stream's own `_live` view is not in the way:
  the repair sets it aside and puts it back, grants included, inside the same
  transaction, because the definition that comes back shows its readers
  exactly what they saw before.
- **A plain column with a catalog column's name.** Reported as `expression`
  drift with `actual: null`. It may hold data that is not in `_raw`, so
  dropping it is your call.

Orphans are only ever reported: a column the catalog does not know about is
one it cannot vouch for. They do not hold back the fingerprint, so they are
reported once per catalog change rather than on every start.
