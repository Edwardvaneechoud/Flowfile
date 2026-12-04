<template>
  <div class="parquet-table-settings">
    <div class="message">
      <h2>You are ready to flow!</h2>
      <p>
        Your Alteryx .yxdb setup is complete. Files from the classic and the AMP engine are both
        read.
      </p>
    </div>
  </div>
</template>

<script lang="ts" setup>
import { InputYxdbTable } from "../../../baseNode/nodeInput";

defineProps<{
  modelValue: InputYxdbTable;
}>();
</script>

<style scoped>
.parquet-table-settings {
  background: var(--color-background-secondary);
  border-radius: 8px;
  padding: 20px;
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.1);
  max-width: 600px;
  margin: 20px auto;
  text-align: center;
}

.message h2 {
  font-size: 24px;
  color: #3498db;
  margin-bottom: 10px;
}

.message p {
  font-size: 16px;
  color: var(--color-text-primary);
}
</style>
