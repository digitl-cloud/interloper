import { RESOURCE_KINDS } from '~/types/catalog'
import type { UsedByRef } from '~/utils/apiErrors'

/**
 * Usability state of a persisted component in this deployment.
 *
 * Mirrors `interloper_db.store.components.ComponentStatus` on the backend, derived from
 * the same checks loading gates on:
 *   - `ok`         — key resolves in the enabled catalog; live and runnable
 *   - `disabled`   — key exists in code but is not exposed by this deployment
 *   - `missing`    — key is gone from the code entirely; this is drift
 *   - `unreadable` — key resolves, but the stored config does not decrypt
 *                    under the server's encryption key (rotated or mismatched)
 */
export type ComponentStatus = 'ok' | 'disabled' | 'missing' | 'unreadable'

/**
 * A relation entry embedded on a component (`component.relations[name]`).
 *
 * `to_key` and `to_name` ride along so a surface can label what a component
 * is bound to without holding that component's own record.
 */
export interface RelationRef {
    to_id: string
    to_kind: string
    to_key: string
    to_name: string | null
}

/** `GET /components/delete-impact`: who refuses a deletion, who merely loses a binding. */
export interface DeleteImpact {
    blocking: UsedByRef[]
    detaching: UsedByRef[]
}

/** A standalone relation row from `GET /relations`. */
export interface Relation {
    from_id: string
    relation: string
    to_id: string
    from_kind: string
    to_kind: string
}

/** Mirrors the API's ComponentResponse — one shape for every kind. */
export interface ComponentRecord {
    id: string
    org_id: string
    kind: string
    key: string
    name: string | null
    discriminator: string | null
    status: ComponentStatus
    /**
     * Secret kinds (connection/config/resource): decoded in detail responses;
     * list responses carry only the schema's x-public subset (e.g. a
     * connection's auto_renew). Null when `status` is `unreadable`: nothing
     * was disclosed because nothing could be read.
     */
    config: Record<string, any> | null
    /** Runtime state, e.g. job {next_run_at, last_run_at}. */
    state: Record<string, any> | null
    encrypted: boolean

    /** Owning source id for source-owned assets. */
    parent_id: string | null
    relations: Record<string, RelationRef[]>
    /**
     * The components this one owns (a source's assets). The collection nests
     * them here and never repeats them at top level.
     */
    children: ComponentRecord[]
    created_at: string | null
    updated_at: string | null
}

/** Relation entry in create/update payloads. */
export interface RelationInput {
    to_id: string
}

/** Create/update payload. Each relations name listed is fully replaced. */
export interface ComponentInput {
    /** Create only: the id to create under, as a connection setup link carries one. */
    id?: string
    kind?: string
    key?: string
    name?: string
    config?: Record<string, any>
    encrypted?: boolean
    /** Sources: child asset keys to keep (omit = all catalog assets). */
    children?: string[]
    relations?: Record<string, RelationInput[]>
}

// ─── Helpers ─────────────────────────────────────────────────────────

/** Whether an operation executes (clients own `config.enabled`). */
export function enabled(c: ComponentRecord): boolean {
    return c.config?.enabled ?? true
}

/** Relation refs under a given name, e.g. `relationRefs(c, 'destinations')`. */
export function relationRefs(c: ComponentRecord, name: string): RelationRef[] {
    return c.relations?.[name] ?? []
}

/** Destination ids under a given relation name. */
export function relationIds(c: ComponentRecord, name: string): string[] {
    return relationRefs(c, name).map(r => r.to_id)
}

/**
 * Resource relations as a {name: to_id} map (the old `resources` field).
 *
 * Read off the bindings' own `to_kind`, not the definition's vocabulary, so
 * a component whose key has drifted out of the catalog still reports what it
 * is bound to.
 */
export function resourceMap(c: ComponentRecord): Record<string, string> {
    const map: Record<string, string> = {}
    for (const [name, refs] of Object.entries(c.relations ?? {})) {
        const [ref] = refs
        if (ref && RESOURCE_KINDS.some(kind => kind === ref.to_kind)) map[name] = ref.to_id
    }
    return map
}

// ─── Job accessors (config/state fields) ─────────────────────────────

export function jobCron(c: ComponentRecord): string {
    return c.config?.cron ?? ''
}

/** The IANA timezone a job's cron is evaluated in. */
export function jobTimezone(c: ComponentRecord): string {
    return c.config?.timezone ?? 'UTC'
}

export function jobTags(c: ComponentRecord): string[] {
    return c.config?.tags ?? []
}

export function jobEnabled(c: ComponentRecord): boolean {
    return c.config?.enabled ?? true
}

/** How many partitions each run of a partitioned job covers. */
export function jobLookback(c: ComponentRecord): number | null {
    return c.config?.lookback ?? null
}

/** How many partitions back from the current one a job's window ends. */
export function jobOffset(c: ComponentRecord): number {
    return c.config?.offset ?? 1
}

export function jobNextRunAt(c: ComponentRecord): string | null {
    return c.state?.next_run_at ?? null
}

export function jobLastRunAt(c: ComponentRecord): string | null {
    return c.state?.last_run_at ?? null
}

/** A job's target ids of a given kind ('source' | 'asset'). */
export function jobTargetIds(c: ComponentRecord, kind: string): string[] {
    return relationRefs(c, 'targets')
        .filter(r => r.to_kind === kind)
        .map(r => r.to_id)
}

// ─── Hook accessors (config fields) ──────────────────────────────────

export function hookEvents(c: ComponentRecord): string[] {
    return c.config?.events ?? []
}

export function hookEnabled(c: ComponentRecord): boolean {
    return c.config?.enabled ?? true
}
