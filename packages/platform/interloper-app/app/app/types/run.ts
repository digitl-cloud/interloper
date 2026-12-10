import type { ComponentRef } from '~/types/component'

export interface Run {
    id: string
    org_id: string
    /** What the run targets; null if the target was deleted. */
    component: ComponentRef | null
    backfill_id: string | null
    partition_key: string | null
    status: string
    retry_of: string | null
    root_run_id: string | null
    attempt: number
    retry_scope: string | null
    scheduled_for: string | null
    started_at: string | null
    completed_at: string | null
    created_at: string | null
    error: string | null
    execution_counts?: Record<string, number>
}
