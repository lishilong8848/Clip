<script setup lang="ts">
import { nextTick, onBeforeUnmount, reactive, ref, shallowRef, watch } from 'vue';
import { ImagePlus, X } from 'lucide-vue-next';
import { answerImageAccept, answerImageLimit, answerImageSize, answerImageTotalSize, answerImageTypes, isHeifAnswerImage, supportedAnswerImage, type AnswerPicture } from '../learningAnswerImages';

const props = defineProps<{ pictures: AnswerPicture[]; editable?: boolean; disabled?: boolean }>();
const emit = defineEmits<{ change: [pictures: AnswerPicture[]] }>();
const input = ref<HTMLInputElement>(), preview = ref<HTMLDialogElement>();
const urls = shallowRef(new Map<File, string>());
const failedPreviews = reactive(new Set<string>());
const selected = ref<AnswerPicture>(), error = ref(''), dragging = ref(false);
let opener: HTMLElement | null = null;

function src(picture: AnswerPicture): string {
  if (picture.attachment && (!picture.file || isHeifAnswerImage(picture.file))) return picture.attachment.url;
  return picture.file ? urls.value.get(picture.file) || '' : '';
}
function name(picture: AnswerPicture): string {
  if (picture.attachment && isHeifAnswerImage(picture.file)) return picture.attachment.name;
  return picture.file?.name || picture.attachment?.name || '作答图片';
}
function pendingConversion(picture: AnswerPicture): boolean {
  return !picture.attachment && isHeifAnswerImage(picture.file);
}
watch(() => props.pictures, pictures => {
  const next = new Map<File, string>();
  for (const {file, attachment} of pictures) {
    if (file && !(attachment && isHeifAnswerImage(file)) && !next.has(file)) next.set(file, urls.value.get(file) || URL.createObjectURL(file));
  }
  for (const [file, url] of urls.value) if (!next.has(file)) URL.revokeObjectURL(url);
  urls.value = next;
  const currentSources = new Set(pictures.map(src));
  for (const failed of failedPreviews) if (!currentSources.has(failed)) failedPreviews.delete(failed);
  if (selected.value && !pictures.includes(selected.value)) preview.value?.close();
}, { immediate: true });

function add(files: File[]) {
  if (!props.editable || props.disabled || !files.length) return;
  const next = props.pictures.slice();
  const errors: string[] = [];
  let size = next.reduce((total, picture) => total + (picture.file?.size ?? picture.attachment?.size ?? 0), 0);
  for (const file of files) {
    if (!supportedAnswerImage(file)) errors.push(`${file.name} 格式不支持，请使用 PNG、JPEG、WebP 或 HEIC/HEIF。`);
    else if (!file.size || file.size > answerImageSize) errors.push(`${file.name}为空或超过 20 MiB。`);
    else if (next.length >= answerImageLimit) { errors.push('每题最多添加 10 张图片。'); break; }
    else if (size + file.size > answerImageTotalSize) errors.push('每题图片合计不能超过 100 MiB。');
    else { next.push({ file }); size += file.size; }
  }
  error.value = errors.join(' ');
  if (next.length !== props.pictures.length) emit('change', next);
}
function pick(event: Event) {
  const target = event.target as HTMLInputElement;
  add(Array.from(target.files || []));
  target.value = '';
}
function paste(event: ClipboardEvent) {
  if (!props.editable || props.disabled || !event.clipboardData) return;
  const files = Array.from(event.clipboardData.files).filter(file => file.type.startsWith('image/') || supportedAnswerImage(file));
  if (!files.length) {
    files.push(...Array.from(event.clipboardData.items).filter(item => item.kind === 'file' && item.type.startsWith('image/'))
      .flatMap(item => { const file = item.getAsFile(); return file ? [file] : []; }));
  }
  if (!files.length) return;
  event.preventDefault();
  event.stopPropagation();
  add(files.map(file => {
    if (!answerImageTypes.includes(file.type) || file.name.includes('.')) return file;
    return new File([file], '粘贴图片.' + file.type.split('/')[1].replace('-sequence', ''), { type: file.type, lastModified: file.lastModified });
  }));
}
function over(event: DragEvent) {
  if (!event.dataTransfer?.types.includes('Files')) return;
  event.preventDefault();
  dragging.value = !!props.editable && !props.disabled;
  event.dataTransfer.dropEffect = dragging.value ? 'copy' : 'none';
}
function drop(event: DragEvent) {
  const files = Array.from(event.dataTransfer?.files || []);
  dragging.value = false;
  if (!files.length) return;
  event.preventDefault(); event.stopPropagation(); add(files);
}
function remove(index: number) {
  if (!props.editable || props.disabled) return;
  error.value = '';
  emit('change', props.pictures.filter((_, position) => position !== index));
}
async function open(picture: AnswerPicture, event: MouseEvent) {
  opener = event.currentTarget as HTMLElement;
  selected.value = picture;
  await nextTick();
  if (preview.value && !preview.value.open) preview.value.showModal();
}
function closed() { selected.value = undefined; if (opener?.isConnected) opener.focus(); opener = null; }
onBeforeUnmount(() => { for (const url of urls.value.values()) URL.revokeObjectURL(url); });
</script>

<template>
  <div class="learning-answer-images" @paste="paste" @dragover="over" @drop="drop" @dragleave="dragging = false">
    <slot />
    <div v-if="editable" class="answer-image-drop" :class="{ dragging }">
      <button type="button" :disabled="disabled || pictures.length >= answerImageLimit" @click="input?.click()"><ImagePlus :size="17" />添加作答图片</button>
      <input ref="input" type="file" aria-label="选择作答图片" :accept="answerImageAccept" :disabled="disabled" multiple hidden @change="pick" />
      <small>支持 PNG、JPEG、WebP 和 HEIC/HEIF，可粘贴或拖入。单张 ≤20 MiB，合计 ≤100 MiB。{{ pictures.length }} / {{ answerImageLimit }} 张</small>
    </div>
    <p v-if="error" role="alert" class="answer-image-error">{{ error }}</p>
    <ul v-if="pictures.length" class="answer-image-list" aria-label="作答图片">
      <li v-for="(picture, i) in pictures" :key="i">
        <button v-if="src(picture) && !failedPreviews.has(src(picture))" type="button" class="answer-image-thumb" :aria-label="'预览作答图片：' + name(picture)" @click="open(picture, $event)">
          <img :key="src(picture)" :src="src(picture)" :alt="name(picture)" @error="failedPreviews.add(($event.target as HTMLImageElement).getAttribute('src') || '')" />
        </button>
        <span v-else class="answer-image-unavailable">{{ pendingConversion(picture) && !picture.conversionRejected ? '当前浏览器无法预览，上传后显示' : '图片暂无法预览' }}</span>
        <div><span>{{ name(picture) }}<small v-if="pendingConversion(picture)" :class="['answer-image-status', { 'answer-image-error': picture.conversionRejected }]">{{ picture.conversionRejected ? '转换失败，请移除或换图' : '待上传转换' }}</small></span><button v-if="editable" type="button" :disabled="disabled" :aria-label="'移除作答图片：' + name(picture)" @click="remove(i)"><X :size="16" /></button></div>
      </li>
    </ul>
    <dialog ref="preview" class="learning-answer-preview" aria-label="作答图片预览" @close="closed" @click.self="preview?.close()">
      <div v-if="selected"><header><strong>{{ name(selected) }}</strong><button type="button" aria-label="关闭作答图片预览" autofocus @click="preview?.close()"><X :size="20" /></button></header>
        <img :src="src(selected)" :alt="name(selected)" />
      </div>
    </dialog>
  </div>
</template>

<style scoped>
.learning-answer-images{min-width:0}
.answer-image-drop{display:flex;align-items:center;flex-wrap:wrap;gap:8px 12px;padding:10px;margin-top:10px;border:1px dashed var(--v2-border,var(--cf-border,#b6c4d4));border-radius:8px}
.answer-image-drop.dragging{background:var(--soft-key,#e9f3ff);border-color:var(--v2-blue,#326ab3)}
.answer-image-drop button,.answer-image-list li>div button,.learning-answer-preview button{display:inline-flex;align-items:center;justify-content:center;gap:6px;min-height:44px;border:1px solid var(--lp-line,var(--cf-border,#cbd5e1));border-radius:8px;background:var(--lp-face,var(--cf-surface,#fff));color:inherit;cursor:pointer}
.answer-image-drop button{padding:0 10px}
.answer-image-list li>div button,.learning-answer-preview button{flex:none;min-width:44px;border-color:transparent;background:transparent}
.answer-image-drop button:disabled,.answer-image-list li>div button:disabled{opacity:.55;cursor:default}
.answer-image-drop small{line-height:1.5;color:var(--v2-muted,#4f6275)}
.answer-image-error{color:var(--cf-danger,#a62838);overflow-wrap:anywhere}
.answer-image-list{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(114px,100%),1fr));gap:8px;margin:10px 0;padding:0;list-style:none}
.answer-image-list li{min-width:0;border:1px solid var(--v2-border,var(--cf-border,#cbd5e1));border-radius:8px;overflow:hidden}
.answer-image-thumb{display:block;width:100%;aspect-ratio:4/3;padding:0;border:0;cursor:zoom-in;background:var(--soft-field,#f1f5f9)}
.answer-image-thumb img{display:block;width:100%;height:100%;object-fit:contain}
.answer-image-unavailable{display:grid;place-content:center;aspect-ratio:4/3;padding:6px;text-align:center;background:var(--soft-field,#f1f5f9);font-size:.8em;color:var(--v2-muted,#4f6275)}
.answer-image-status{display:block;font-size:.8em}
.answer-image-status:not(.answer-image-error){color:var(--v2-muted,#4f6275)}
.answer-image-list li>div{display:flex;align-items:center;justify-content:space-between;gap:3px;padding:0 5px}
.answer-image-list span,.learning-answer-preview strong{min-width:0;overflow-wrap:anywhere}
.learning-answer-preview{max-width:calc(100vw - 24px);max-height:calc(100dvh - 24px);border:0;border-radius:12px;padding:12px;background:var(--cf-surface,#fff);color:var(--v2-ink,#23354b)}
.learning-answer-preview::backdrop{background:#121a29ab}
.learning-answer-preview header{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:8px}
.learning-answer-preview img{display:block;max-width:100%;max-height:calc(100dvh - 108px);margin:auto;object-fit:contain}
</style>
