<template>
  <p v-if="alarmEventId!=null && !isAlarmEventId(alarmEventId)" role="alert">事件编号无效，请核对原单链接。</p>
  <EventNoticeRawBoard v-else ref="board" :scope="scope" :active="active" :focus-event-id="alarmEventId ?? focusEventId" />
</template>
<script setup lang="ts">
import {ref} from 'vue';
import {alarmEventUrl,isAlarmEventId} from '../alarmEvent';
import {navigate} from '../navigation';
import EventNoticeRawBoard from './EventNoticeRawBoard.vue';
defineProps<{scope:string;active?:boolean;focusEventId?:string;alarmEventId?:string|null}>();
const board=ref<InstanceType<typeof EventNoticeRawBoard>>();
defineExpose({guardNavigation:()=>board.value?.guardNavigation()!==false});
</script>
