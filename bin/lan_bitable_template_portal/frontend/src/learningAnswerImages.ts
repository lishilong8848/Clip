import { requestLearning } from './api/learning';
import { ApiError } from './api/client';

const heifImageTypes = ['image/heic', 'image/heif', 'image/heic-sequence', 'image/heif-sequence'];
export const answerImageTypes = ['image/png', 'image/jpeg', 'image/webp', ...heifImageTypes];
export const answerImageAccept = [...answerImageTypes, '.heic', '.heif'].join(',');
export const answerImageLimit = 10;
export const answerImageSize = 20 * 1024 * 1024;
export const answerImageTotalSize = 100 * 1024 * 1024;

export type AnswerImage = { id: string; name: string; url: string; size: number };
export type AnswerPicture = { file?: File; attachment?: AnswerImage; conversionRejected?: boolean };

export function readAnswerImages(value: unknown): AnswerImage[] {
  if (!Array.isArray(value)) return [];
  return value.filter((image): image is AnswerImage => typeof image?.id === 'string' && /^f_[a-f0-9]{32}$/.test(image.id)
    && Number.isSafeInteger(image.size) && image.size > 0 && image.size <= answerImageSize
    && typeof image.name === 'string' && image.url === '/api/learning/attachments/' + image.id);
}

export function supportedAnswerImage(file: File): boolean {
  return /\.(?:png|jpe?g|webp|heic|heif)$/i.test(file.name)
    && (!file.type || file.type === 'application/octet-stream' || answerImageTypes.includes(file.type));
}

export function isHeifAnswerImage(file: File | undefined): boolean {
  return !!file && /\.hei[cf]$/i.test(file.name);
}

type AnswerImageTarget = { question_id: string } & (
  { paper_id: string; person_id: string; question_version: string; batch_id?: never }
  | { batch_id: string; paper_id?: never }
);

export async function stageAnswerPictures(
  pictures: AnswerPicture[], target: AnswerImageTarget, onProgress: (pictures: AnswerPicture[]) => void, signal?: AbortSignal,
): Promise<string[]> {
  let staged = pictures.slice();
  for (const [index, picture] of pictures.entries()) {
    if (!picture.file || picture.attachment) continue;
    const form = new FormData();
    for (const [key, value] of Object.entries(target)) form.append(key, value);
    // One receipt per selection, since the server coalesces identical files.
    form.append('files', picture.file);
    const result = await requestLearning({ signal }, '/answer-images', 'POST', form).catch(error => {
      if (isHeifAnswerImage(picture.file) && error instanceof ApiError && [400, 413].includes(error.status)) {
        staged = staged.slice();
        staged[index] = { file: picture.file, conversionRejected: true };
        onProgress(staged);
      }
      throw error;
    });
    const attachments = readAnswerImages(result.attachments);
    if (attachments.length !== 1) throw new Error('图片上传回执不完整，原图片已保留。');
    staged = staged.slice();
    staged[index] = { file: picture.file, attachment: attachments[0] };
    onProgress(staged);
  }
  return [...new Set(staged.flatMap(picture => picture.attachment ? [picture.attachment.id] : []))];
}
