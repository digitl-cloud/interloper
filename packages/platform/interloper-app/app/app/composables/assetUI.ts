import type { Component, InjectionKey, Ref } from 'vue'
import { LazyAssetsMetricDefinitionsEditor, LazyAssetsRowsTable, LazyAssetsTableEditor, LazyAssetsUIModal } from '#components'
import { extensionAssetUI } from '~/composables/extensions'
import { qualifiedKey } from '~/types/catalog'
import type { ComponentRecord } from '~/types/component'

/** Where the asset UI modal puts the shown tab's actions: its header, beside the close button. */
export const ASSET_UI_ACTIONS: InjectionKey<Ref<HTMLElement | undefined>> = Symbol('asset-ui-actions')

/**
 * Editors the app ships for editable references it knows, by qualified asset key, in place of the
 * grid editor; an extension's UI still wins over them.
 */
const BUILT_IN_EDITORS: Record<string, Component> = {
    'campaign_semantic_layer.metric_definitions': LazyAssetsMetricDefinitionsEditor,
}

/** How an asset shows in the asset UI modal: its tab, the action that opens it, and what the tab renders. */
export interface AssetUITab {
    asset: ComponentRecord
    /** What the tab renders: an extension's UI, an editable reference's editor (built in, else the grid), or an asset's rows. */
    kind: 'extension' | 'editor' | 'rows'
    /** The tab's label: the extension UI's own, else the asset's name. */
    label: string
    /** What the asset pane's button reads: the extension UI's label, "Edit" for an editable asset, "Rows" otherwise. */
    action: string
    icon: string
    /** Rendered with one prop, `context: AssetUIContext`. */
    component: Component
}

/**
 * The UIs an asset opens in, in one modal per source: the UI an extension
 * contributed, else the editor of an editable asset (one the app ships for it, else the grid),
 * else its row preview.
 */
export function useAssetUI() {
    const catalogStore = useCatalogStore()
    const appConfig = useAppConfig()
    const overlay = useOverlay()

    /** The UI an asset opens in; undefined when it has neither an extension's nor an editor. */
    function uiOf(source: ComponentRecord, asset: ComponentRecord): AssetUITab | undefined {
        const key = qualifiedKey(source.key, asset.key)
        const contributed = extensionAssetUI(key)
        if (contributed) {
            const { label, icon, component } = contributed
            return { asset, kind: 'extension', label, action: label, icon: icon ?? appConfig.icons.extension, component }
        }
        const definition = catalogStore.getAssetDefinition(key)
        if (definition?.editable)
            return { asset, kind: 'editor', label: definition.name, action: 'Edit', icon: appConfig.icons.edit, component: BUILT_IN_EDITORS[key] ?? LazyAssetsTableEditor }
        return undefined
    }

    /** What an asset opens in: its UI, else its row preview. */
    function tabOf(source: ComponentRecord, asset: ComponentRecord): AssetUITab {
        const name = catalogStore.getAssetDefinition(qualifiedKey(source.key, asset.key))?.name ?? asset.key
        return uiOf(source, asset) ?? { asset, kind: 'rows', label: name, action: 'Rows', icon: appConfig.icons.rows, component: LazyAssetsRowsTable }
    }

    /**
     * The modal's tabs when it opens on `opened`: every asset of the source
     * that has a UI, in the source definition's order, and `opened` itself,
     * as its row preview when it has none.
     */
    function tabsOf(source: ComponentRecord, opened: ComponentRecord): AssetUITab[] {
        const order = catalogStore.getSourceDefinition(source.key)?.assets.map(definition => definition.key) ?? []
        const rank = (asset: ComponentRecord) => {
            const index = order.indexOf(asset.key)
            return index < 0 ? order.length : index
        }
        return [...source.children]
            .sort((a, b) => rank(a) - rank(b))
            .flatMap((asset) => {
                const tab = asset.id === opened.id ? tabOf(source, asset) : uiOf(source, asset)
                return tab ? [tab] : []
            })
    }

    /** Open the asset UI modal on one asset of a source. */
    function open(source: ComponentRecord, asset: ComponentRecord) {
        overlay.create(LazyAssetsUIModal, { props: { source, asset }, destroyOnClose: true }).open()
    }

    return { uiOf, tabOf, tabsOf, open }
}
