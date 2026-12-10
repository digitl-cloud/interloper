<script setup lang="ts">
import type { AssetUIContext } from '~/composables/extensions'
import type { Vocabulary } from '~/types/vocabulary'

/**
 * The organisation's metric definitions as two lists: platform mappings, each a sentence
 * ("On Bing ads count conversions as purchases"), and KPIs, each a ratio of two metrics.
 * Every choice comes from the organisation's vocabulary, so only what the semantic layer
 * accepts can be picked: a mapping's source is one of the platform's own metrics that do not
 * compare across platforms, its target a metric in the same unit the platform does not publish;
 * a KPI's name is derived from its label and never clashes with a metric the vocabulary knows.
 * The rows are written whole in the table's shape, with the version they were read at, and the
 * source run as the grid editor does. After a save the vocabulary is read again, and any row the
 * semantic layer still skipped is listed with its reason and marked. Rows of no known kind are
 * kept as they are, for the table view to fix.
 */
const props = defineProps<{
    context: AssetUIContext
}>()

type Row = Record<string, unknown>

interface MappingDraft {
    uid: number
    platform: string | null
    sourceMetric: string | null
    metric: string | null
    description: string
}

interface KpiDraft {
    uid: number
    label: string
    name: string
    /** The name follows the label until a row is read whose name differs from it. */
    nameFollowsLabel: boolean
    numerator: string | null
    denominator: string | null
    scale: number | null
    description: string
}

interface Option {
    label: string
    value: string
}

const READ_LIMIT = 10_000
const PERCENTAGE = 100
/** Derived metrics the recipe engine ships, and names a recipe reserves: no KPI may take them. */
const BUILT_IN_METRICS = ['ctr', 'cpc', 'cpm', 'roas', 'cpa', 'conversion_roas']
const RESERVED = ['platform', 'date']
const NAME = /^[a-z][a-z0-9_]*$/

const { read, write, run } = useAssetRows()
const { apiFetch } = useOrgApi()
const catalogStore = useCatalogStore()
const appConfig = useAppConfig()
const toast = useToast()

const sourceName = computed(() => {
    const { source } = props.context
    return source.name ?? catalogStore.getSourceDefinition(source.key)?.name ?? source.key
})
const partitioned = computed(() =>
    catalogStore.getSourceDefinition(props.context.source.key)?.assets.some(asset => asset.partitioning) ?? false)
const runDialogOpen = ref(false)

// -- Loading ---------------------------------------------------------------------

const mappings = ref<MappingDraft[]>([])
const kpis = ref<KpiDraft[]>([])
/** Rows of no kind the editor knows, written back untouched. */
const otherRows = ref<Row[]>([])
const version = ref('')
const savedRows = ref('')
const loaded = ref(false)
const loading = ref(false)
const loadError = ref<unknown>(null)
const conflict = ref(false)
const tooLarge = ref(false)
const saving = ref(false)

const vocabulary = ref<Vocabulary>()
const vocabularyError = ref<unknown>(null)

let nextUid = 0
const text = (value: unknown) => typeof value === 'string' ? value.trim() : ''
const nullable = (value: unknown) => text(value) || null

function snakeCase(label: string): string {
    return label.normalize('NFKD').toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '')
}

function fromRows(rows: Row[]) {
    mappings.value = []
    kpis.value = []
    otherRows.value = []
    for (const row of rows) {
        const kind = text(row.kind).toLowerCase()
        if (kind === 'mapping') {
            mappings.value.push({
                uid: nextUid++,
                platform: nullable(row.platform),
                sourceMetric: nullable(row.source_metric),
                metric: nullable(row.metric),
                description: text(row.description),
            })
        }
        else if (kind === 'metric') {
            const label = text(row.label)
            const name = text(row.metric)
            kpis.value.push({
                uid: nextUid++,
                label: label || name.replace(/_/g, ' '),
                name,
                nameFollowsLabel: !name || name === snakeCase(label),
                numerator: nullable(row.numerator),
                denominator: nullable(row.denominator),
                scale: typeof row.scale === 'number' ? row.scale : null,
                description: text(row.description),
            })
        }
        else {
            otherRows.value.push(row)
        }
    }
}

async function loadVocabulary() {
    vocabularyError.value = null
    try {
        vocabulary.value = await apiFetch<Vocabulary>('/recipes/vocabulary')
    }
    catch (e) {
        vocabularyError.value = e
    }
}

async function load() {
    loading.value = true
    loadError.value = null
    tooLarge.value = false
    try {
        const [table] = await Promise.all([read(props.context.asset.id, { limit: READ_LIMIT }), loadVocabulary()])
        if (table.truncated) {
            tooLarge.value = true
            return
        }
        fromRows(table.rows)
        version.value = table.version ?? ''
        savedRows.value = JSON.stringify(rowsToWrite.value)
        loaded.value = true
        conflict.value = false
    }
    catch (e) {
        loadError.value = e
    }
    finally {
        loading.value = false
    }
}

watch(() => [props.context.asset.id, props.context.canEdit] as const, ([, canEdit]) => {
    if (canEdit) load()
}, { immediate: true })

/** Back from the table view: what it saved shows here, unless this view holds unsaved edits. */
let activatedOnce = false
onActivated(() => {
    if (activatedOnce && props.context.canEdit && !dirty.value) load()
    activatedOnce = true
})

const reloadActions = [{ label: 'Reload', icon: appConfig.ui.icons.reload, color: 'neutral' as const, variant: 'outline' as const, onClick: load }]

// -- Vocabulary ------------------------------------------------------------------

const platforms = computed(() => vocabulary.value?.platforms ?? [])
const words = (name: string) => name.replace(/_/g, ' ')
const platformName = (platform: string) => {
    const spaced = words(platform)
    return spaced.charAt(0).toUpperCase() + spaced.slice(1)
}
const platformOptions = computed<Option[]>(() => platforms.value.map(({ platform }) => ({ label: platformName(platform), value: platform })))

/** Each platform's own metrics, the organisation's mappings left out. */
const nativeMetrics = computed(() => Object.fromEntries(platforms.value.map(({ platform, metrics }) =>
    [platform, metrics.filter(metric => !metric.mapped_from)])))

/** Every metric some platform publishes itself, with its unit as the first platform by name gives it. */
const publishedUnits = computed(() => {
    const units = new Map<string, string | null>()
    for (const { platform } of [...platforms.value].sort((a, b) => a.platform.localeCompare(b.platform))) {
        for (const metric of nativeMetrics.value[platform] ?? []) {
            if (!units.has(metric.name)) units.set(metric.name, metric.unit)
        }
    }
    return units
})

/** Every column name the vocabulary already knows, dimensions included: no KPI may take one. */
const takenNames = computed(() => new Set([
    ...BUILT_IN_METRICS,
    ...RESERVED,
    ...platforms.value.flatMap(({ metrics, dimensions }) => [
        ...metrics.filter(metric => !metric.mapped_from).map(metric => metric.name),
        ...dimensions.map(dimension => dimension.name),
    ]),
]))

function nativeOf(platform: string | null, name: string | null) {
    return platform && name ? nativeMetrics.value[platform]?.find(metric => metric.name === name) : undefined
}

/** A platform's own metrics that do not compare across platforms: those a mapping can count as something else. */
function sourceOptions(mapping: MappingDraft): Option[] {
    if (!mapping.platform) return []
    return (nativeMetrics.value[mapping.platform] ?? [])
        .filter(metric => !metric.comparable || metric.name === mapping.sourceMetric)
        .map(metric => ({ label: words(metric.name), value: metric.name }))
}

/** Metrics in the source's unit that other platforms publish and this one does not. */
function targetOptions(mapping: MappingDraft): Option[] {
    const source = nativeOf(mapping.platform, mapping.sourceMetric)
    if (!source || !mapping.platform) return []
    const own = new Set((nativeMetrics.value[mapping.platform] ?? []).map(metric => metric.name))
    return [...publishedUnits.value]
        .filter(([name, unit]) => !own.has(name) && unit === source.unit)
        .map(([name]) => ({ label: words(name), value: name }))
}

/** Where each metric exists: the platforms publishing it, and those the mappings as they stand count it on. */
const availability = computed(() => {
    const where = new Map<string, { native: Set<string>, mapped: Set<string> }>()
    const entry = (name: string) => where.get(name) ?? where.set(name, { native: new Set(), mapped: new Set() }).get(name)!
    for (const { platform } of platforms.value) {
        for (const metric of nativeMetrics.value[platform] ?? []) entry(metric.name).native.add(platform)
    }
    mappings.value.forEach((mapping, index) => {
        if (mapping.platform && mapping.metric && !mappingErrors.value[index]) entry(mapping.metric).mapped.add(mapping.platform)
    })
    return where
})

/** Where a set of metrics all exist, as a short phrase: "all platforms", "Bing ads only", "Facebook ads and Bing ads". */
function availableOn(names: string[]): string {
    const sets = names.map(name => availability.value.get(name))
    if (!sets.length || sets.some(set => !set)) return ''
    const covered = platforms.value
        .map(({ platform }) => platform)
        .filter(platform => sets.every(set => set!.native.has(platform) || set!.mapped.has(platform)))
    const mapped = covered.filter(platform => sets.some(set => !set!.native.has(platform)))
    const note = mapped.length ? ` (${mapped.map(platformName).join(', ')} through your mapping)` : ''
    if (!covered.length) return 'no single platform'
    if (covered.length === platforms.value.length && platforms.value.length > 1) return `all platforms${note}`
    const labels = covered.map(platformName)
    return `${labels.length === 1 ? `${labels[0]} only` : labels.join(' and ')}${note}`
}

/** What a KPI may divide: every published metric, and the targets of the mappings as they stand, each saying where it exists. */
const operandOptions = computed<Option[]>(() =>
    [...availability.value.keys()].sort().map(name => ({ label: `${words(name)} · ${availableOn([name])}`, value: name })))

// -- Editing ---------------------------------------------------------------------

function addMapping() {
    mappings.value.push({ uid: nextUid++, platform: null, sourceMetric: null, metric: null, description: '' })
}

function setPlatform(mapping: MappingDraft, platform: string) {
    mapping.platform = platform
    if (!sourceOptions(mapping).some(option => option.value === mapping.sourceMetric)) mapping.sourceMetric = null
    if (!targetOptions(mapping).some(option => option.value === mapping.metric)) mapping.metric = null
}

function setSourceMetric(mapping: MappingDraft, sourceMetric: string) {
    mapping.sourceMetric = sourceMetric
    if (!targetOptions(mapping).some(option => option.value === mapping.metric)) mapping.metric = null
}

function addKpi() {
    kpis.value.push({
        uid: nextUid++, label: '', name: '', nameFollowsLabel: true, numerator: null, denominator: null, scale: null, description: '',
    })
}

function setLabel(kpi: KpiDraft, label: string) {
    kpi.label = label
    if (kpi.nameFollowsLabel) kpi.name = snakeCase(label)
}

function setPercentage(kpi: KpiDraft, percentage: boolean) {
    kpi.scale = percentage ? PERCENTAGE : null
}

function formula(kpi: KpiDraft): string {
    const ratio = `${kpi.numerator ?? '…'} / ${kpi.denominator ?? '…'}`
    return kpi.scale === null || kpi.scale === 1 ? ratio : `${ratio} × ${kpi.scale}`
}

// -- Validation: the semantic layer's own rules, said where they apply -------------

const mappingErrors = computed<(string | undefined)[]>(() => {
    const seen = new Set<string>()
    return mappings.value.map((mapping) => {
        if (!mapping.platform || !mapping.sourceMetric || !mapping.metric)
            return 'Choose the platform, its metric and the metric it counts as'
        if (!nativeMetrics.value[mapping.platform]) return `No platform ${mapping.platform} publishes a star schema`
        const source = nativeOf(mapping.platform, mapping.sourceMetric)
        if (!source) return `${platformName(mapping.platform)} publishes no metric ${words(mapping.sourceMetric)}`
        if (nativeOf(mapping.platform, mapping.metric))
            return `${platformName(mapping.platform)} already publishes ${words(mapping.metric)}`
        if (!publishedUnits.value.has(mapping.metric)) return `No platform publishes ${words(mapping.metric)}`
        if (publishedUnits.value.get(mapping.metric) !== source.unit)
            return `${words(mapping.sourceMetric)} and ${words(mapping.metric)} are in different units`
        const identity = `${mapping.platform}.${mapping.metric}`
        if (seen.has(identity)) return `${platformName(mapping.platform)} already counts a metric as ${words(mapping.metric)}`
        seen.add(identity)
        return undefined
    })
})

const kpiErrors = computed<{ label?: string, formula?: string }[]>(() => {
    const available = new Set(operandOptions.value.map(option => option.value))
    const seen = new Set<string>()
    return kpis.value.map((kpi) => {
        const errors: { label?: string, formula?: string } = {}
        if (!kpi.label.trim()) errors.label = 'Name the KPI'
        else if (!NAME.test(kpi.name)) errors.label = 'The name must start with a letter'
        else if (BUILT_IN_METRICS.includes(kpi.name)) errors.label = `${kpi.name} is a built-in metric; choose another name`
        else if (takenNames.value.has(kpi.name)) errors.label = `${kpi.name} is already a metric or dimension; choose another name`
        else if (seen.has(kpi.name)) errors.label = 'Another KPI already has this name'
        seen.add(kpi.name)
        if (!kpi.numerator || !kpi.denominator) errors.formula = 'Choose both metrics'
        else if (kpi.numerator === kpi.denominator) errors.formula = 'Divide two different metrics'
        else {
            const missing = [kpi.numerator, kpi.denominator].find(name => !available.has(name))
            if (missing) errors.formula = `${words(missing)} is no longer available`
        }
        return errors
    })
})

const valid = computed(() =>
    mappingErrors.value.every(error => !error) && kpiErrors.value.every(errors => !errors.label && !errors.formula))

/** The rows as the table holds them: every field of the schema, the ones a kind does not use null. */
const rowsToWrite = computed<Row[]>(() => [
    ...mappings.value.map(mapping => ({
        kind: 'mapping',
        platform: mapping.platform,
        source_metric: mapping.sourceMetric,
        metric: mapping.metric,
        label: null,
        numerator: null,
        denominator: null,
        scale: null,
        description: mapping.description.trim() || null,
    })),
    ...kpis.value.map(kpi => ({
        kind: 'metric',
        platform: null,
        source_metric: null,
        metric: kpi.name || null,
        label: kpi.label.trim() || null,
        numerator: kpi.numerator,
        denominator: kpi.denominator,
        scale: kpi.scale,
        description: kpi.description.trim() || null,
    })),
    ...otherRows.value,
])

const dirty = computed(() => loaded.value && JSON.stringify(rowsToWrite.value) !== savedRows.value)
const canSave = computed(() => dirty.value && valid.value && !conflict.value && !!vocabulary.value)

// -- Skipped definitions: what the semantic layer left out after the last save ----

const skipped = computed(() => vocabulary.value?.skipped_definitions ?? [])
const skippedReasons = computed(() => new Map(skipped.value.map(row => [row.definition, row.reason])))

function mappingSkipped(mapping: MappingDraft): string | undefined {
    return skippedReasons.value.get(`mapping ${mapping.platform ?? '?'}.${mapping.sourceMetric ?? '?'} -> ${mapping.metric ?? '?'}`)
}

function kpiSkipped(kpi: KpiDraft): string | undefined {
    return skippedReasons.value.get(`metric ${kpi.name || '?'}`)
}

// -- Saving ----------------------------------------------------------------------

async function save() {
    saving.value = true
    const rows = rowsToWrite.value
    try {
        version.value = (await write(props.context.asset.id, rows, version.value)).version ?? ''
        savedRows.value = JSON.stringify(rows)
    }
    catch (e) {
        const { status, statusCode } = e as { status?: number, statusCode?: number }
        if ((status ?? statusCode) !== 409) toast.add(errorToast(e, 'Couldn\'t save the definitions'))
        else if ((await read(props.context.asset.id, { limit: 1 }).catch(() => null))?.truncated) tooLarge.value = true
        else conflict.value = true
        return
    }
    finally {
        saving.value = false
    }
    await loadVocabulary()
    if (partitioned.value) {
        toast.add({ title: 'Definitions saved', color: 'success' })
        runDialogOpen.value = true
        return
    }
    try {
        const runId = await run(props.context.source.id)
        toast.add({ title: 'Definitions saved', description: `${sourceName.value} run queued (${shortId(runId)})`, color: 'success' })
    }
    catch (e) {
        toast.add(errorToast(e, `Definitions saved, but couldn't run ${sourceName.value}`))
    }
}
</script>

<template>
    <div v-if="!context.canEdit || tooLarge"
         class="flex flex-col gap-3">
        <UAlert v-if="tooLarge"
                color="warning"
                :icon="appConfig.ui.icons.warning"
                title="This table holds more than 10,000 rows and cannot be edited in the app" />
        <AssetsRowsTable :context="context" />
    </div>

    <div v-else
         class="flex flex-col gap-4">
        <AssetsUIActions>
            <UTooltip :text="valid ? `Saves the definitions, then runs ${sourceName}` : 'Fix the definitions marked in red first'">
                <UButton :icon="appConfig.icons.run"
                         label="Save and run"
                         :loading="saving"
                         :disabled="!canSave"
                         @click="save" />
            </UTooltip>
        </AssetsUIActions>

        <UAlert v-if="conflict"
                color="warning"
                :icon="appConfig.ui.icons.warning"
                title="Someone changed these definitions since you opened them"
                description="Reload them to see their changes; yours are discarded."
                :actions="reloadActions" />
        <LoadError v-if="loadError"
                   title="Couldn't load the definitions"
                   :error="loadError"
                   @retry="load" />
        <LoadError v-if="vocabularyError"
                   title="Couldn't load the metrics your platforms publish"
                   :error="vocabularyError"
                   @retry="loadVocabulary" />
        <UAlert v-if="skipped.length"
                color="warning"
                variant="subtle"
                :icon="appConfig.ui.icons.warning"
                :title="skipped.length === 1 ? 'One definition is not in use' : `${skipped.length} definitions are not in use`">
            <template #description>
                <ul class="flex flex-col gap-1">
                    <li v-for="row in skipped"
                        :key="`${row.definition}-${row.reason}`">
                        <span class="font-medium">{{ row.definition }}</span>: {{ row.reason }}
                    </li>
                </ul>
            </template>
        </UAlert>
        <UAlert v-if="otherRows.length"
                color="info"
                variant="subtle"
                :icon="appConfig.ui.icons.info"
                :title="otherRows.length === 1 ? 'One row has no kind this editor knows' : `${otherRows.length} rows have no kind this editor knows`"
                description="They are kept as they are; fix them in the table view." />

        <div v-if="!loaded && loading"
             class="flex items-center justify-center py-12">
            <UIcon :name="appConfig.ui.icons.loading"
                   class="size-5 animate-spin text-dimmed" />
        </div>

        <template v-else-if="loaded">
            <UCard class="animate-appear"
                   :ui="{ body: 'flex flex-col gap-2' }">
                <template #header>
                    <CardHeader title="Platform mappings"
                                description="Count a platform's own metric as one it does not publish, so it compares and sums with the platforms that do.">
                        <UButton :icon="appConfig.ui.icons.plus"
                                 label="Add mapping"
                                 color="neutral"
                                 variant="outline"
                                 size="sm"
                                 :disabled="!platforms.length"
                                 @click="addMapping" />
                    </CardHeader>
                </template>

                <UEmpty v-if="!mappings.length"
                        variant="naked"
                        size="sm"
                        :icon="appConfig.icons.mapping"
                        :title="platforms.length ? 'No mappings yet' : 'No platform publishes a star schema yet'"
                        :description="platforms.length ? 'Such as counting Bing conversions as purchases, so revenue and ROAS compare across platforms.' : undefined" />

                <UFormField v-for="(mapping, index) in mappings"
                            :key="mapping.uid"
                            :error="mappingErrors[index]">
                    <div class="flex flex-wrap items-center gap-2 rounded-lg bg-elevated p-3 text-sm">
                        <span>On</span>
                        <USelect :model-value="mapping.platform ?? undefined"
                                 :items="platformOptions"
                                 value-key="value"
                                 placeholder="Platform"
                                 aria-label="Platform"
                                 class="w-40"
                                 @update:model-value="setPlatform(mapping, String($event))" />
                        <span>count</span>
                        <USelect :model-value="mapping.sourceMetric ?? undefined"
                                 :items="sourceOptions(mapping)"
                                 value-key="value"
                                 :placeholder="mapping.platform && !sourceOptions(mapping).length ? 'Nothing to map' : 'Its metric'"
                                 aria-label="The platform's metric"
                                 :disabled="!mapping.platform || !sourceOptions(mapping).length"
                                 class="w-44"
                                 @update:model-value="setSourceMetric(mapping, String($event))" />
                        <span>as</span>
                        <USelect :model-value="mapping.metric ?? undefined"
                                 :items="targetOptions(mapping)"
                                 value-key="value"
                                 placeholder="Metric"
                                 aria-label="The metric it counts as"
                                 :disabled="!mapping.sourceMetric"
                                 class="w-40"
                                 @update:model-value="mapping.metric = String($event)" />
                        <UInput v-model="mapping.description"
                                placeholder="Description (optional)"
                                aria-label="Description"
                                class="min-w-48 flex-1" />
                        <UTooltip v-if="mappingSkipped(mapping)"
                                  :text="mappingSkipped(mapping)">
                            <UBadge color="warning"
                                    variant="soft"
                                    label="Not in use" />
                        </UTooltip>
                        <UButton :icon="appConfig.icons.delete"
                                 color="neutral"
                                 variant="ghost"
                                 size="sm"
                                 aria-label="Remove mapping"
                                 @click="mappings.splice(index, 1)" />
                    </div>
                </UFormField>
            </UCard>

            <UCard class="animate-appear"
                   :ui="{ body: 'flex flex-col gap-2' }">
                <template #header>
                    <CardHeader title="Our KPIs"
                                description="The organisation's own ratios of two metrics, asked for like CPC or ROAS.">
                        <UButton :icon="appConfig.ui.icons.plus"
                                 label="Add KPI"
                                 color="neutral"
                                 variant="outline"
                                 size="sm"
                                 :disabled="!platforms.length"
                                 @click="addKpi" />
                    </CardHeader>
                </template>

                <UEmpty v-if="!kpis.length"
                        variant="naked"
                        size="sm"
                        :icon="appConfig.icons.kpi"
                        title="No KPIs yet"
                        description="Such as cost per order: cost divided by purchases." />

                <div v-for="(kpi, index) in kpis"
                     :key="kpi.uid"
                     class="flex flex-col gap-3 rounded-lg bg-elevated p-3">
                    <div class="flex items-start gap-3">
                        <div class="grid min-w-0 flex-1 gap-3 sm:grid-cols-2">
                            <UFormField label="Name"
                                        :hint="kpi.name || undefined"
                                        :error="kpiErrors[index]?.label">
                                <UInput :model-value="kpi.label"
                                        placeholder="Cost per order"
                                        class="w-full"
                                        @update:model-value="setLabel(kpi, String($event))" />
                            </UFormField>
                            <UFormField label="Formula"
                                        :error="kpiErrors[index]?.formula">
                                <div class="flex items-center gap-2">
                                    <USelect :model-value="kpi.numerator ?? undefined"
                                 :items="operandOptions"
                                             value-key="value"
                                             placeholder="Numerator"
                                             aria-label="Numerator"
                                             class="min-w-0 flex-1"
                                             @update:model-value="kpi.numerator = String($event)" />
                                    <span class="text-muted">÷</span>
                                    <USelect :model-value="kpi.denominator ?? undefined"
                                 :items="operandOptions"
                                             value-key="value"
                                             placeholder="Denominator"
                                             aria-label="Denominator"
                                             class="min-w-0 flex-1"
                                             @update:model-value="kpi.denominator = String($event)" />
                                </div>
                            </UFormField>
                            <UFormField label="Description">
                                <UInput v-model="kpi.description"
                                        placeholder="What the KPI means for the organisation"
                                        class="w-full" />
                            </UFormField>
                            <div class="flex flex-col justify-end gap-2">
                                <USwitch :model-value="kpi.scale === PERCENTAGE"
                                         label="Show as percentage"
                                         @update:model-value="setPercentage(kpi, $event)" />
                            </div>
                        </div>
                        <UButton :icon="appConfig.icons.delete"
                                 color="neutral"
                                 variant="ghost"
                                 size="sm"
                                 aria-label="Remove KPI"
                                 @click="kpis.splice(index, 1)" />
                    </div>
                    <div class="flex flex-wrap items-center gap-2 text-sm text-muted">
                        <span><span class="font-medium text-highlighted">{{ kpi.label.trim() || 'Your KPI' }}</span> = {{ formula(kpi) }}</span>
                        <span v-if="kpi.numerator && kpi.denominator && availableOn([kpi.numerator, kpi.denominator])"
                              class="text-dimmed">· works on {{ availableOn([kpi.numerator, kpi.denominator]) }}</span>
                        <UTooltip v-if="kpiSkipped(kpi)"
                                  :text="kpiSkipped(kpi)">
                            <UBadge color="warning"
                                    variant="soft"
                                    label="Not in use" />
                        </UTooltip>
                    </div>
                </div>
            </UCard>
        </template>

        <ExecutionsRunModal v-if="runDialogOpen"
                            v-model:open="runDialogOpen"
                            :target="context.source"
                            partitioned />
    </div>
</template>
