import type { ComponentRef } from '~/types/component'

export interface Backfill {
    id: string
    org_id: string
    /** The target job (backfills are job-only); null if the job was deleted. */
    component: ComponentRef | null
    status: string
    start_key: string
    end_key: string
    concurrency: number
    fail_fast: boolean
    partitions: number
    started_at: string | null
    completed_at: string | null
    created_at: string | null
    run_counts?: Record<string, number>
}
