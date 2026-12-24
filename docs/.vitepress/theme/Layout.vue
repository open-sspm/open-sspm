<script setup lang="ts">
import { withBase } from "vitepress";
import DefaultTheme from "vitepress/theme";

const { Layout } = DefaultTheme;
function searchGuides() {
  document.querySelector<HTMLButtonElement>("#local-search button")?.click();
}
</script>

<template>
  <Layout>
    <template #not-found>
      <main class="guide-not-found vp-doc">
        <p>404</p>
        <h1>We couldn’t find this guide</h1>
        <p>Search by connector, command or setting.</p>
        <button type="button" class="guide-action" @click="searchGuides">Search docs</button>
        <a :href="withBase('/')">Back to the guide index</a>
      </main>
    </template>
  </Layout>
</template>
