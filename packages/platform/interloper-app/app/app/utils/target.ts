import type { Run } from '~/types/run'
import type { Backfill } from '~/types/backfill'
import type { ComponentRef } from '~/types/component'

/** A record carrying a server-resolved target (runs, backfills). */
type Targeted = Pick<Run | Backfill, 'component'>

/** Display label for a component reference: its name, else its key. */
export function refLabel(component: ComponentRef): string {
    return component.name ?? component.key
}

/**
 * Display label for a run/backfill target.
 *
 * The target is nested on the record itself as a reference, so no component
 * lookup (and no loading race) is involved. It is null exactly when the
 * target was deleted.
 */
export function targetLabel(record: Targeted): string {
    if (!record.component) return 'Deleted'
    return refLabel(record.component)
}

/**
 * Icon for a run/backfill target: the timeline's job glyph for jobs, the
 * catalog's brand icon for everything else, the deleted marker when the
 * target is gone.
 */
export function targetIcon(record: Targeted): string {
    const { icons } = useAppConfig()
    if (!record.component) return icons.deleted
    return record.component.kind === 'job' ? icons.job : componentIcon(record.component.key)
}
