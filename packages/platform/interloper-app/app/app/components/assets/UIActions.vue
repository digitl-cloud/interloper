<script setup lang="ts">
/**
 * An asset UI's actions, its Save and run: in the asset UI modal they render in the header,
 * between the title and the close button; anywhere else, where they stand. A tab the modal keeps
 * alive while another shows renders none.
 */
const target = inject(ASSET_UI_ACTIONS, undefined)
const inModal = target !== undefined
const shown = ref(true)

onActivated(() => {
    shown.value = true
})
onDeactivated(() => {
    shown.value = false
})
</script>

<template>
    <div v-if="!inModal"
         class="flex items-center justify-end gap-2">
        <slot />
    </div>
    <Teleport v-else-if="target && shown"
              :to="target">
        <slot />
    </Teleport>
</template>
