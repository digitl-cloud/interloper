/** A metric a platform publishes; `mapped_from` names the platform's own metric the organisation counts as it. */
export interface VocabularyMetric {
    name: string
    label: string
    unit: string | null
    comparable: boolean
    mapped_from: string | null
}

/** What one platform's star schema views publish. */
export interface PlatformVocabulary {
    platform: string
    metrics: VocabularyMetric[]
    dimensions: { name: string, comparable: boolean }[]
    derived_metrics: string[]
}

/** A row of the organisation's metric definitions the semantic layer left out, and why. */
export interface SkippedDefinition {
    /** Such as `mapping bing_ads.conversions -> purchases` or `metric cost_per_order`. */
    definition: string
    reason: string
    description: string | null
}

/** What the organisation's advertising data can answer, as `GET /recipes/vocabulary` describes it. */
export interface Vocabulary {
    status: 'success'
    platforms: PlatformVocabulary[]
    timezone: string
    organisation_metrics: { name: string, label: string, formula: string, unit: string, description: string | null }[]
    metric_mappings: { platform: string, source_metric: string, metric: string, description: string | null }[]
    skipped_definitions: SkippedDefinition[]
}
