"""Meeting exercises, immutable per-person papers and durable delivery receipts."""
import copy
import datetime as dt
import hashlib
import hmac
import html
import json
import logging
import random
import re
import secrets
import unicodedata
from contextlib import closing

from .learning import BANKS, LearningError, TZ, canonical, now, problems, stamp

KINDS = {'sharing_batch', 'sharing_attempt', 'sharing_delivery'}
QUESTION_TYPES = {'single': '单选题', 'multiple': '多选题', 'interview': '问答题'}
EXERCISE_LABELS = {'sharing': '分享会练习', 'quiz': '随堂测验'}


def exercise_path(batch):
    return '/learning?tab=' + batch.get('exercise_kind', 'sharing') + '&batch_id=' + batch['id']


def published_in_week(batch, start, end):
    if not batch or batch.get('exercise_kind', 'sharing') != 'sharing' or batch.get('status') not in {'published', 'closed'}:
        return False
    try:
        instant = dt.datetime.fromisoformat(batch.get('published_at', ''))
    except (TypeError, ValueError):
        return False
    date = (instant.astimezone(TZ) if instant.tzinfo else instant).date().isoformat()
    return start <= date <= end


def weekly_report(batch, attempts, end):
    completed = [item for item in attempts if item['submitted_at'] and item['submitted_at'][:10] <= end]
    question_types = {q['id']: q['type'] for q in batch['questions']}
    results = [(item['correct'], sum(question_types[qid] != 'interview' for qid in item['question_ids']))
               for item in completed]
    scores = [correct * 100 / choices for correct, choices in results if choices]
    return {'batch_id': batch['id'], 'title': batch['title'], 'attendees': len(batch['participants']),
            'assigned': len(attempts), 'submitted': len(completed),
            'answered': sum(len(item['question_ids']) for item in completed),
            'choices': sum(choices for _, choices in results), 'correct': sum(correct for correct, _ in results),
            'average_accuracy': round(sum(scores) / len(scores), 1) if scores else None}


def selected_types(values):
    if (not isinstance(values, list) or not values or len(values) > 3
            or any(not isinstance(value, str) or value not in QUESTION_TYPES for value in values)
            or len(set(values)) != len(values)):
        raise LearningError('请至少选择一种题型：单选、多选或问答。')
    return [kind for kind in QUESTION_TYPES if kind in values]


def question_mix(count, types):
    kinds = selected_types(types)
    if type(count) is not int or not len(kinds) <= count <= 40:
        raise LearningError('题量不足以覆盖所选题型。')
    weights = {'single': 6, 'multiple': 3, 'interview': 1}
    total = sum(weights[kind] for kind in kinds)
    raw = {kind: count * weights[kind] / total for kind in kinds}
    amounts = {kind: max(1, int(raw[kind])) for kind in kinds}
    while sum(amounts.values()) < count:
        amounts[max(kinds, key=lambda kind: raw[kind] - amounts[kind])] += 1
    while sum(amounts.values()) > count:
        amounts[max((kind for kind in kinds if amounts[kind] > 1), key=lambda kind: amounts[kind] - raw[kind])] -= 1
    return [kind for kind in kinds for _ in range(amounts[kind])]


def sample_questions(questions, rng):
    manual = [q['id'] for q in questions if q.get('origin', 'ai') == 'manual']
    needed = max(0, 5 - len(manual))
    questions = [q for q in questions if q.get('origin', 'ai') == 'ai']
    if len(questions) < needed:
        raise LearningError('人工题不足5道时，需要足够的AI题补齐；请补充题目后发布。')
    if not needed:
        return manual
    kinds = [kind for kind in QUESTION_TYPES if any(q['type'] == kind for q in questions)]
    if needed < len(kinds):
        return manual + [q['id'] for q in rng.sample(questions, needed)]
    mix = question_mix(needed, kinds)
    chosen = list(manual)
    for kind in kinds:
        pool = [q['id'] for q in questions if q['type'] == kind]
        chosen.extend(rng.sample(pool, min(len(pool), mix.count(kind))))
    chosen.extend(rng.sample([q['id'] for q in questions if q['id'] not in chosen], max(0, 5 - len(chosen))))
    return chosen


def key(*parts):
    return hashlib.sha256(':'.join(parts).encode()).hexdigest()[:32]


def plain(value):
    return {'tag': 'plain_text', 'content': str(value)}


def normalized(value):
    return re.sub(r'\W+', '', value).lower()


def evidence_text(value):
    value = re.sub(r'\s+', ' ', unicodedata.normalize('NFKC', value)).strip()
    # Chinese line wraps are layout; keep separators between independent numbers/words.
    return re.sub(r'(?<=[\u3400-\u9fff]) +| +(?=[\u3400-\u9fff])', '', value)


def evidence_locations(batch, question):
    quote = question.get('evidence', '')
    if not quote:
        return []
    basis, result = evidence_text(quote), []
    source = batch.get('source') or {}
    for item in source.get('sources') or [source]:
        text = item.get('text', '')
        if basis not in evidence_text(text):
            continue
        references = [ref for ref in item.get('references', [])
                      if basis in evidence_text(text[ref.get('start', 0):ref.get('end', len(text))])]
        position = text.find(quote)
        result.append({'title': item.get('title') or batch['title'], 'url': item.get('url', ''),
                       'references': references, 'excerpt': text[max(0, position - 100):position + len(quote) + 100] if position >= 0 else quote})
    for image in source.get('images', []):
        if image['id'] in question.get('image_ids', []) and basis in evidence_text(image.get('text', '')):
            result.append({'title': image['label'], 'image_id': image['id'], 'excerpt': image['text'], 'references': []})
    return result


def validate_questions(questions, source, types=None, *, draft=False, images=(), quiz=False):
    minimum = 1 if quiz else 5
    if not isinstance(questions, list) or not (0 if draft else minimum) <= len(questions) <= 100:
        if quiz:
            raise LearningError('随堂测验发布时须有1至100道题。')
        raise LearningError('每批发布至少5题、合计最多100题；AI题最多40题。')
    if sum(isinstance(q, dict) and q.get('origin', 'ai') == 'ai' for q in questions) > 40:
        raise LearningError('AI题最多40题。')
    allowed = selected_types(types) if types is not None else list(QUESTION_TYPES)
    normalize = canonical if quiz else normalized
    result, seen = [], set()
    image_by_id = {image['id']: image for image in images}
    source_basis = evidence_text(source)
    image_basis = {image['id']: evidence_text(image.get('text', '')) if image.get('mode') in {'ocr', 'vision'} else '' for image in images}
    for index, q in enumerate(questions):
        if not isinstance(q, dict):
            raise LearningError('题目格式无效。')
        origin = q.get('origin', 'ai')
        if not isinstance(origin, str) or origin not in ({'bank', 'manual'} if quiz else {'ai', 'manual'}):
            raise LearningError('题目来源无效。')
        permitted_types = allowed if origin == 'ai' else list(QUESTION_TYPES)
        incomplete_draft = draft and origin != 'ai'
        values = {}
        if origin == 'bank':
            ref = q.get('bank_ref')
            if (not isinstance(ref, dict) or not all(isinstance(ref.get(k), str) and 0 < len(ref[k]) <= 256
                                                    for k in ('bank', 'id', 'version')) or ref['bank'] not in BANKS):
                raise LearningError(f'第{index + 1}题缺少题库来源，请重新抽题。')
            values['bank_ref'] = {k: ref[k] for k in ('bank', 'id', 'version')}
        for name, limit in (('stem', 500), ('explanation', 600)):
            value = q.get(name)
            required = not incomplete_draft and not (origin == 'bank' and name == 'explanation')
            if not isinstance(value, str) or (required and not value.strip()) or len(value) > limit:
                raise LearningError(f'第{index + 1}题的题干、解析或纪要依据缺失/过长。')
            values[name] = value.strip()
        evidence = q.get('evidence', '')
        if not isinstance(evidence, str) or len(evidence) > 800:
            raise LearningError('原文依据格式无效或超过800字。')
        values['evidence'] = evidence.strip()
        if 'origin' in q:
            values['origin'] = origin
        ids = q.get('image_ids', [])
        if (not isinstance(ids, list) or len(ids) > 3 or any(not isinstance(i, str) or i not in image_by_id for i in ids)
                or len(set(ids)) != len(ids)):
            raise LearningError(f'第{index + 1}题的图片必须从本批材料选择，最多3张且不能重复。')
        basis = evidence_text(values['evidence'])
        if origin == 'ai' and (len(basis) < 8 or not any(basis in text for text in [source_basis, *(image_basis[i] for i in ids)])):
            raise LearningError(f'第{index + 1}题的依据无法在纪要原文中核对，请修订后再发布。')
        if ids:
            confirmed = q.get('image_confirmed', False)
            if type(confirmed) is not bool:
                raise LearningError('题图核对状态无效。')
            if not draft and any(image_by_id[i].get('mode') == 'vision' for i in ids) and not confirmed:
                raise LearningError(f'第{index + 1}题包含图片识别内容，请对照原图核对题目与答案后再发布。')
            values.update(image_ids=ids, image_confirmed=confirmed)
        identity = normalize(values['stem'])
        if not identity and not incomplete_draft or identity and identity in seen:
            raise LearningError('存在重复题干，请修订；不通过改编号凑足题量。')
        if identity:
            seen.add(identity)
        options = q.get('options')
        correct = q.get('correct')
        if q.get('type') == 'interview':
            reference = q.get('reference_answer')
            if not isinstance(reference, str) or not reference.strip() and not incomplete_draft or len(reference) > 1000 or options not in (None, []) or correct not in (None, []):
                raise LearningError(f'第{index + 1}道问答题需填写参考答案（最多1000字），不能有选择题选项。')
            if 'interview' not in permitted_types:
                raise LearningError('生成题型不符合本批选择，请重新生成或核对题目。')
            result.append({**values, 'id': f'q{index + 1}', 'type': 'interview', 'options': [], 'correct': [], 'reference_answer': reference.strip()})
            continue
        if (not isinstance(options, list) or not 2 <= len(options) <= 6
                or any(not isinstance(o, str) or not o.strip() and not incomplete_draft or len(o) > 300 for o in options)
                or len({normalize(o) for o in options if o.strip()}) != len([o for o in options if o.strip()])):
            raise LearningError(f'第{index + 1}题须有2至6个不重复的非空选项。')
        if (not isinstance(correct, list) or not correct and not incomplete_draft or len(set(str(v) for v in correct)) != len(correct)
                or any(type(v) is not int or not 0 <= v < len(options) for v in correct)):
            raise LearningError(f'第{index + 1}题的正确选项无效。')
        kind = q.get('type', 'single') if incomplete_draft and not correct else 'single' if len(correct) == 1 else 'multiple'
        if kind not in permitted_types or q.get('type', kind) != kind:
            raise LearningError(f'第{index + 1}题的题型与正确选项数量或所选题型不一致。')
        result.append({**values, 'id': f'q{index + 1}', 'options': [o.strip() for o in options], 'correct': sorted(correct), 'type': kind})
    ai_types = {q['type'] for q in result if q.get('origin', 'ai') == 'ai'}
    if not draft and types is not None and ai_types and ai_types != set(allowed):
        raise LearningError('题目未包含所有已选题型，请补充题目后再发布。')
    return result


def _quiz_snapshot(question):
    """Convert a bank item without exposing its sync fields or dropping attachments."""
    if (not question or question.get('status') != 'published' or question.get('_dirty')
            or question.get('problems') or question.get('attachments')
            or not isinstance(question.get('bank'), str) or question['bank'] not in BANKS):
        return None
    try:
        if question.get('type') not in QUESTION_TYPES or problems(question):
            return None
        ref = {k: question[k] for k in ('bank', 'id', 'version')}
        item = {'origin': 'bank', 'bank_ref': ref, 'type': question['type'], 'stem': question['stem'],
                'explanation': question.get('analysis') or ''}
        if question['type'] == 'interview':
            item['reference_answer'] = question['answer_text']
        else:
            # Resolve stable option IDs in the current display order, never by answer letter.
            options = question['options']
            answers = set(question['correct_option_ids'])
            item['options'] = [o['text'] for o in options]
            item['correct'] = [i for i, o in enumerate(options) if o['id'] in answers]
        return validate_questions([item], '', quiz=True)[0]
    except (LearningError, KeyError, TypeError, AttributeError):
        # One incompatible item must not prevent a draw from the rest of the bank.
        return None


def read_source(portal, url):
    from openclaw_service.assistant.lighthouse_ai import AssistantError
    from openclaw_service.assistant.lighthouse_documents import document_reader, document_url
    if isinstance(url, str) and '/wiki/' in url:
        from .sharing_sources import resolve_document
        url, _original = resolve_document(portal, url)
    target = document_url(url)
    if not target:
        raise LearningError('请输入 vnet.feishu.cn/docx/ 开头的纪要链接。')
    base = 'https://open.feishu.cn/open-apis/docx/v1/documents/' + target.rsplit('/', 1)[1]
    request = document_reader(portal, '分享会练习读取纪要')

    def get(suffix='', params=None):
        try:
            value = request(base + suffix, params)
        except AssistantError as exc:
            raise LearningError(str(exc), exc.status) from None
        if not isinstance(value, dict) or value.get('code') != 0 or not isinstance(value.get('data'), dict):
            raise LearningError('飞书纪要读取失败，请核对应用的文档读取权限及此文档的访问授权。', 502)
        return value['data']

    document = get().get('document') or {}
    revision = document.get('revision_id')
    raw = get('/raw_content', {'lang': 1}).get('content')
    if not isinstance(raw, str) or not 200 <= len(raw) <= 24000 or not revision:
        raise LearningError('纪要须包含200至24000字有效正文；过长请拆分为独立分享会，不截断出题。')
    attendance = re.search(r'^\s*参会人[：:]([^\n]+)', raw, re.M)
    if not attendance:
        raise LearningError('纪要中未找到“参会人”名单，未猜测接收人。')
    names = [name.strip() for name in attendance[1].split('@') if name.strip()]

    source_blocks = []

    def mentions(id_type):
        found, cursor, seen, active = [], '', set(), False
        for _ in range(40):
            data = get('/blocks', {'page_size': 500, 'document_revision_id': revision, 'user_id_type': id_type,
                                  **({'page_token': cursor} if cursor else {})})
            if not isinstance(data.get('items'), list) or type(data.get('has_more')) is not bool:
                raise LearningError('纪要块分页不完整，未使用部分参会人名单。', 502)
            if id_type == 'open_id':
                source_blocks.extend(data['items'])
            for block in data['items']:
                for value in block.values():
                    if not isinstance(value, dict) or not isinstance(value.get('elements'), list):
                        continue
                    elements = value['elements']
                    text = ''.join(e.get('text_run', {}).get('content', '') for e in elements)
                    users = [e['mention_user'].get('user_id', '') for e in elements if isinstance(e.get('mention_user'), dict)]
                    if re.search(r'参会人[：:]', text):
                        active = True
                    elif re.sub(r'[\s,，、;；]+', '', text):
                        active = False
                    if active:
                        found.extend(users)
            if not data['has_more']:
                return found
            cursor = data.get('page_token')
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                break
            seen.add(cursor)
        raise LearningError('纪要分页未完成，未使用部分参会人名单。', 502)

    open_ids, union_ids = mentions('open_id'), mentions('union_id')
    if get().get('document', {}).get('revision_id') != revision:
        raise LearningError('读取期间纪要已变化，请重新导入。', 409)
    if not names or len(names) != len(open_ids) or len(open_ids) != len(union_ids):
        raise LearningError('参会人姓名与飞书人员引用无法完整对应；请使用真实@人员的纪要，不按同名猜测。')
    people = {}
    for name, oid, uid in zip(names, open_ids, union_ids):
        if not re.fullmatch(r'ou_[A-Za-z0-9]+', oid) or not re.fullmatch(r'on_[A-Za-z0-9]+', uid):
            raise LearningError('参会人缺少可核验的飞书标识，请核对应用权限。')
        if oid in people and people[oid]['union_id'] != uid:
            raise LearningError('纪要参会人身份有冲突，未发送。')
        people[oid] = {'open_id': oid, 'union_id': uid, 'name': name}
    if len({p['union_id'] for p in people.values()}) != len(people) or len(people) > 500:
        raise LearningError('参会名单身份有冲突或超过500人，未发送。')
    from .sharing_images import document_images
    images = document_images(source_blocks, target, revision, document.get('title') or '分享会纪要')
    return {'url': target, 'title': document.get('title') or '分享会纪要', 'revision': revision,
            'text': raw, 'participants': list(people.values()), 'read_at': stamp(), **({'images': images} if images else {})}


def assigned_participants(batch):
    excluded = set(batch.get('excluded_open_ids') or [])
    return [person for person in batch.get('participants', []) if person['open_id'] not in excluded]


class SharingExercises:
    def __init__(self, learning):
        self.learning = learning
        with learning.transaction() as conn:
            conn.execute("CREATE INDEX IF NOT EXISTS sharing_due ON documents(json_extract(payload,'$.status'),json_extract(payload,'$.due_at')) WHERE kind='sharing_delivery'")
            conn.execute("CREATE INDEX IF NOT EXISTS sharing_batch_status ON documents(json_extract(payload,'$.status')) WHERE kind='sharing_batch'")
            conn.execute("CREATE INDEX IF NOT EXISTS sharing_attempt_batch ON documents(json_extract(payload,'$.batch_id'),json_extract(payload,'$.open_id')) WHERE kind='sharing_attempt'")
            conn.execute("CREATE INDEX IF NOT EXISTS sharing_delivery_batch ON documents(json_extract(payload,'$.batch_id')) WHERE kind='sharing_delivery'")

    def batch(self, identity, conn=None):
        value = self.learning._get('sharing_batch', identity, conn)
        if not value or value.get('status') == 'deleted':
            raise LearningError('练习批次不存在。', 404)
        if value.get('status') == 'failed' and not value.get('participants'):
            value['participants'] = copy.deepcopy(value.get('requested_participants') or [])
        return value

    def changed(self, *dates):
        callback = getattr(self.learning, 'completion_changed', None)
        if callable(callback):
            try:
                callback(*dict.fromkeys(date for date in dates if date))
            except Exception:
                logging.warning('Sharing completion projection deferred after committed transaction')

    def changed_batch(self, batch, *dates):
        if batch.get('exercise_kind') == 'quiz':
            return
        published = ''
        try:
            value = dt.datetime.fromisoformat(str(batch.get('published_at') or '').replace('Z', '+00:00'))
            published = (value if value.tzinfo else value.replace(tzinfo=TZ)).astimezone(TZ).date().isoformat()
        except (TypeError, ValueError):
            pass
        self.changed(batch.get('business_date'), published, batch.get('date'), *dates)

    def people(self):
        rows, seen = [], set()
        for person in self.learning._all('person'):
            ids = person.get('login_ids') or []
            if not person.get('active') or len(ids) != 1 or not re.fullmatch(r'ou_[A-Za-z0-9]+', str(ids[0])):
                continue
            rows.append({'id': person['id'], 'person_id': person['id'], 'name': person.get('name', ''),
                         'open_id': ids[0], 'union_id': '',
                         'scope': person.get('scopes', [''])[0] if len(person.get('scopes', [])) == 1 else ''})
            if ids[0] in seen:
                raise LearningError('人员目录存在重复登录身份，请先核对目录。', 409)
            seen.add(ids[0])
        return rows

    def delete(self, identity, version, actor):
        self.learning._admin(actor)
        with self.learning.transaction() as conn:
            batch = self.learning._get('sharing_batch', identity, conn)
            if not batch:
                raise LearningError('练习批次不存在。', 404)
            if batch.get('status') == 'deleted':
                return {'id': identity, 'deleted': True}
            if version != batch['version']:
                raise LearningError('批次已变化，请刷新后再删除。', 409)
            # Keep the tombstone and delivery receipts for restore/idempotency; never delete bank records.
            batch.update(status='deleted', deleted_at=stamp(), deleted_by=actor['id'], version=batch['version'] + 1, progress='')
            self.learning._put('sharing_batch', identity, batch, conn)
            for row in conn.execute("SELECT key,payload FROM documents WHERE kind='sharing_delivery' AND json_extract(payload,'$.batch_id')=?", (identity,)).fetchall():
                job = json.loads(row[1])
                if job['status'] in {'pending', 'failed'}:
                    job.update(status='skipped', error='批次已删除，停止后续任务；已上传题目保留。')
                    self.learning._put('sharing_delivery', row[0], job, conn)
        self.changed_batch(batch, now().date().isoformat())
        return {'id': identity, 'deleted': True}

    def delete_participant(self, identity, open_id, version, actor):
        self.learning._admin(actor)
        if not isinstance(open_id, str) or not re.fullmatch(r'ou_[A-Za-z0-9]+', open_id):
            raise LearningError('参会人标识无效。')
        with self.learning.transaction() as conn:
            batch = self.batch(identity, conn)
            if type(version) is not int or version != batch['version']:
                raise LearningError('批次已变化，请刷新后再删除。', 409)
            if batch['status'] not in {'draft', 'published', 'closed'}:
                raise LearningError('该批次当前不能删除个人记录。', 409)
            if not any(p['open_id'] == open_id for p in batch['participants']):
                raise LearningError('本批次没有该参会人。', 404)
            aid = key(identity, open_id)
            dated = stamp()
            attempt = self.learning._get('sharing_attempt', aid, conn)
            if attempt:
                if attempt.get('batch_id') != identity or attempt.get('open_id') != open_id:
                    raise LearningError('答卷归属不一致，未删除。', 409)
                # Keep only ownership and a sync tombstone; no answers, score or usable ticket.
                tombstone = {k: attempt[k] for k in ('id', 'batch_id', 'open_id', 'person_id', 'scope', 'date', 'app_id') if k in attempt}
                tombstone.update(deleted_at=dated, deleted_by=actor['id'])
                self.learning._put('sharing_attempt', aid, tombstone, conn)
            batch['participants'] = [p for p in batch['participants'] if p['open_id'] != open_id]
            batch['requested_participants'] = [p for p in batch.get('requested_participants', []) if p['open_id'] != open_id]
            batch['excluded_open_ids'] = [oid for oid in batch.get('excluded_open_ids', []) if oid != open_id]
            batch.update(version=batch['version'] + 1, edited_at=dated, edited_by=actor['id'])
            self.learning._put('sharing_batch', identity, batch, conn)
            for row in conn.execute("""SELECT key,payload FROM documents WHERE kind='sharing_delivery'
                AND json_extract(payload,'$.batch_id')=? AND json_extract(payload,'$.attempt_id')=?
                AND json_extract(payload,'$.kind') IN ('paper','reminder','result')""", (identity, aid)).fetchall():
                job = json.loads(row[1])
                if job['status'] in {'pending', 'failed'}:
                    job.update(status='skipped', error='本场个人答题记录已删除，停止后续通知。')
                    self.learning._put('sharing_delivery', row[0], job, conn)
            audit_id = 'sharing_delete_participant:' + aid
            self.learning._put('audit', audit_id, {'id': audit_id, 'kind': 'sharing_delete_participant',
                'batch_id': identity, 'person_id': (attempt or {}).get('person_id', ''), 'open_id': open_id,
                'by': actor['id'], 'at': dated}, conn)
        self.changed_batch(batch, (attempt or {}).get('date'), now().date().isoformat())
        return {'id': identity, 'deleted': True}

    def draw_quiz(self, payload, actor):
        """Read-only preview. Only the reviewed snapshots are saved by create/edit."""
        from .learning_personal import candidates
        self.learning._admin(actor)
        count, bank = payload.get('count'), payload.get('bank', '')
        excluded = payload.get('exclude_stems', [])
        if type(count) is not int or not 1 <= count <= 100:
            raise LearningError('请输入1至100之间的整数题量。')
        if not isinstance(bank, str) or bank and bank not in BANKS:
            raise LearningError('请选择有效题库。')
        if (not isinstance(excluded, list) or len(excluded) + count > 100
                or any(not isinstance(stem, str) or len(stem) > 500 for stem in excluded)):
            raise LearningError('手动题和抽取题合计不能超过100道，请核对保留的题目。')
        if not self.learning._restored:
            raise LearningError('题库还在同步，请稍后再抽题。', 503)
        stems, pool = {canonical(s) for s in excluded if s.strip()}, []
        with closing(self.learning._connect()) as conn:
            available = candidates(self.learning, conn)
        # A retained manual stem also excludes rewrites of that question, in any bank.
        families = {q['family_id'] for q in available if stems and isinstance(q.get('family_id'), str)
                    and canonical(q.get('stem')) in stems}
        for source in available:
            if bank and source.get('bank') != bank:
                continue
            item = _quiz_snapshot(source)
            if not item:
                continue
            stem = canonical(item['stem'])
            family = source.get('family_id') or stem
            if stem in stems or not isinstance(family, str) or family in families:
                continue
            stems.add(stem)
            families.add(family)
            pool.append(item)
        if len(pool) < count:
            raise LearningError(f'去重后仅有 {len(pool)} 道可用题，无法抽取 {count} 道。请减少题量或更换题库。')
        picked = random.SystemRandom().sample(pool, count)
        return {'questions': [{**item, 'id': f'q{i}'} for i, item in enumerate(picked, 1)], 'available': len(pool)}

    def _check_quiz_sources(self, questions, conn):
        # A draft may outlive an edit or withdrawal in the source bank. Never silently redraw.
        families = set()
        for index, question in enumerate(questions, 1):
            if question.get('origin') != 'bank':
                continue
            ref = question['bank_ref']
            source = self.learning._get('question', ref['id'], conn)
            snapshot = _quiz_snapshot(source)
            if not snapshot or snapshot['bank_ref'] != ref:
                raise LearningError(f'第{index}题的题库原题已变更或不可用，请删除该题或重新抽题。', 409)
            family = source.get('family_id') or canonical(source['stem'])
            if not isinstance(family, str) or family in families:
                raise LearningError(f'第{index}题与本次测验中的题库题重复。')
            families.add(family)

    def create(self, url, operation_id, actor, question_types=None, *, material_urls=None, material_ids=None,
               participant_ids=None, auto_generate=True, title='', import_questions=False, initial_questions=None,
               exercise_kind='sharing'):
        self.learning._admin(actor)
        if not isinstance(exercise_kind, str) or exercise_kind not in EXERCISE_LABELS:
            raise LearningError('练习类型无效。')
        quiz = exercise_kind == 'quiz'
        if quiz and (auto_generate or import_questions or url or material_urls or material_ids):
            raise LearningError('随堂测验请手动录题或从题库抽题，并选择答题人员。')
        types = selected_types(question_types if question_types is not None else ['single'])
        from .sharing_sources import source_url
        target = source_url(url) if url is not None and url != '' else ''
        links, files, selected = [value if value is not None else [] for value in (material_urls, material_ids, participant_ids)]
        if (type(auto_generate) is not bool or type(import_questions) is not bool or not isinstance(title, str) or len(title) > 200
                or any(not isinstance(values, list) or len(values) != len(set(str(v) for v in values)) for values in (links, files, selected))
                or len(links) + len(files) > 10 or len(selected) > 500
                or any(not isinstance(value, str) for values in (links, files, selected) for value in values)):
            raise LearningError('材料或名单参数无效。')
        links = [source_url(link) for link in links]
        if import_questions and (not auto_generate or not (links or files or target)):
            raise LearningError('文件导入需要提供含有题目的材料。')
        initial = []
        if initial_questions is not None:
            if auto_generate or not isinstance(initial_questions, list) or any(
                    not isinstance(q, dict) or not (q.get('origin') == 'manual' or quiz and q.get('origin') == 'bank')
                    for q in initial_questions):
                raise LearningError('初始题目仅用于关闭AI生成后的人工出题草稿。')
            initial = validate_questions(initial_questions, '', draft=True, quiz=quiz)
        if (auto_generate and not (target or links or files)) or not isinstance(operation_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{16,80}', operation_id):
            raise LearningError('请选择出题资料，并重新提交。')
        if not target and not selected:
            raise LearningError('仅材料或人工录题时必须显式选择答题名单。')
        directory = {row['id']: row for row in self.people()} if selected else {}
        if any(pid not in directory for pid in selected):
            raise LearningError('所选人员不在当前有效名单中。', 403)
        request_parts = [target, types, links, files, selected, auto_generate, title]
        if import_questions or initial:
            request_parts += [import_questions, initial]
        fingerprint = hashlib.sha256(json.dumps(request_parts, ensure_ascii=False).encode()).hexdigest()
        identity = key(actor['id'], operation_id)
        with self.learning.transaction() as conn:
            prior = self.learning._get('sharing_batch', identity, conn)
            if prior:
                if (prior.get('exercise_kind', 'sharing') != exercise_kind
                        or prior['url'] != target or prior.get('question_types', ['single']) != types
                        or prior.get('request_fingerprint', fingerprint) != fingerprint
                        or not prior.get('request_fingerprint') and (links or files or selected or not auto_generate or title)):
                    raise LearningError('重复提交的练习内容已变化，请刷新。', 409)
                return {'id': identity}
            if quiz:
                self._check_quiz_sources(initial, conn)
            active = conn.execute("SELECT count(*) FROM documents WHERE kind='sharing_batch' AND json_extract(payload,'$.status') IN ('queued','generating')").fetchone()[0]
            if active >= 3 and (auto_generate or not selected):
                raise LearningError('已有纪要正在生成，请等待完成后再提交。', 429)
            batch = {'id': identity, 'url': target, 'title': '正在读取纪要', 'status': 'queued', 'version': 1,
                     'owner': actor['id'], 'created_at': stamp(), 'date': now().date().isoformat(), 'questions': initial, 'participants': [], 'question_types': types}
            batch.update(exercise_kind=exercise_kind, material_urls=links, material_ids=files, requested_participants=[directory[pid] for pid in selected],
                         auto_generate=auto_generate, requested_title=title.strip(), request_fingerprint=fingerprint,
                         import_questions=import_questions)
            batch['participants'] = copy.deepcopy(batch['requested_participants'])
            if not auto_generate and selected and not (target or links or files):
                batch.update(status='draft', title=title.strip() or ('随堂测验' if quiz else '手动录题'), questions=initial, source={'text': '', 'sources': []})
            self.learning._put('sharing_batch', identity, batch, conn)
            self.learning._put('local', 'self_practice_sync', {'enabled': True}, conn, False)
        return {'id': identity}

    def attempts(self, identity, conn=None, *, summary=False):
        own = conn is None
        conn = conn or self.learning._connect()
        try:
            projection = "json_remove(payload,'$.answers','$.draft_answers','$.saved_operations','$.ticket'),(SELECT count(*) FROM json_each(documents.payload,'$.draft_answers'))" if summary else 'payload'
            rows = conn.execute("SELECT " + projection + " FROM documents WHERE kind='sharing_attempt' AND json_extract(payload,'$.batch_id')=? AND COALESCE(json_extract(payload,'$.deleted_at'),'')='' ORDER BY key", (identity,))
            return [{**json.loads(row[0]), **({'saved_count': row[1]} if summary else {})} for row in rows]
        finally:
            if own: conn.close()

    def permitted(self, actor, person):
        return bool(actor.get('is_admin') or person.get('open_id') == actor['id']
                    or actor.get('shared_account') and actor.get('scope') and actor['scope'] == person.get('scope'))

    def detail(self, identity, actor, *, progress_only=False, compact=False):
        batch = self.batch(identity)
        participants = [p for p in batch['participants'] if self.permitted(actor, p)]
        if not actor.get('is_admin') and (not participants or batch['status'] not in {'published', 'closed'}):
            raise LearningError('无权查看此练习。', 403)
        all_attempts = self.attempts(identity, summary=progress_only or compact)
        attempts = [p for p in all_attempts if self.permitted(actor, p)]
        values = {p['open_id']: p for p in attempts}
        with closing(self.learning._connect()) as conn:
            delivery = [json.loads(row[0]) for row in conn.execute("""SELECT payload FROM (
                SELECT payload,ROW_NUMBER() OVER (PARTITION BY json_extract(payload,'$.attempt_id'),json_extract(payload,'$.kind')
                    ORDER BY COALESCE(json_extract(payload,'$.date'),'') DESC,updated DESC,key DESC) AS latest
                FROM documents WHERE kind='sharing_delivery' AND json_extract(payload,'$.batch_id')=?
                    AND json_extract(payload,'$.kind') IN ('paper','reminder','result')) WHERE latest=1""", (identity,))]
            recallable = set()
            retryable = set()
            active_attempts = {p['id']: p for p in all_attempts}
            today = now().date().isoformat()
            if actor.get('is_admin'):
                for row in conn.execute("""SELECT json_extract(payload,'$.attempt_id'),json_extract(payload,'$.message_id'),
                    json_extract(payload,'$.status'),json_extract(payload,'$.error'),
                    json_extract(payload,'$.kind'),json_extract(payload,'$.date'),json_extract(payload,'$.retry_queued')
                    FROM documents WHERE kind='sharing_delivery' AND json_extract(payload,'$.batch_id')=?
                      AND json_extract(payload,'$.kind') IN ('paper','reminder','result')
                      AND json_extract(payload,'$.status') IN ('sent','failed','pending')""", (identity,)):
                    item = active_attempts.get(row[0], {})
                    if (not row[1] and not row[6] and (row[2] == 'failed' or row[2] == 'pending' and row[3])
                            and (row[4] == 'result' or batch['status'] == 'published' and not item.get('submitted_at')
                                 and (row[4] != 'reminder' or row[5] == today))):
                        retryable.add(row[0])
                    if row[2] == 'sent' and isinstance(row[1], str) and re.fullmatch(r'om_[A-Za-z0-9]+', row[1]):
                        recallable.add(row[0])
        # Original task receipts repair older mixed status fields without resending anything.
        by_attempt = {p['id']: p for p in attempts}
        for job in delivery:
            attempt = by_attempt.get(job.get('attempt_id'))
            if attempt:
                prefix = {'paper': 'delivery', 'reminder': 'reminder_delivery', 'result': 'result_delivery'}[job['kind']]
                attempt.update({prefix + '_status': job['status'], prefix + '_error': job.get('error', ''), prefix + '_at': job.get('sent_at', '')})
        question_by_id = {q['id']: q for q in batch['questions']}
        excluded = set(batch.get('excluded_open_ids') or [])
        participants = [{k: p.get(k, '') for k in ('name', 'person_id', 'scope', 'open_id')} | {
            'exempted': p['open_id'] in excluded,
            **({'can_recall': values.get(p['open_id'], {}).get('id') in recallable,
                'can_retry_delivery': values.get(p['open_id'], {}).get('id') in retryable
                and not values.get(p['open_id'], {}).get('notifications_recalled')} if actor.get('is_admin') else {}),
            'submitted_at': values.get(p['open_id'], {}).get('submitted_at', ''),
            'correct': values.get(p['open_id'], {}).get('correct'),
            'choice_count': sum(question_by_id.get(qid, {}).get('type') in {'single', 'multiple'} for qid in values.get(p['open_id'], {}).get('question_ids', [])),
            'delivery_error': values.get(p['open_id'], {}).get('delivery_error', ''),
            'delivery_status': values.get(p['open_id'], {}).get('delivery_status', 'pending'),
            **{prefix + suffix: values.get(p['open_id'], {}).get(prefix + suffix, '')
               for prefix in ('delivery', 'reminder_delivery', 'result_delivery') for suffix in ('_error', '_at', '_status')
               if prefix != 'delivery' or suffix != '_status'},
            'question_count': len(values.get(p['open_id'], {}).get('question_ids', [])),
            'saved_count': values.get(p['open_id'], {}).get('saved_count', len(values.get(p['open_id'], {}).get('draft_answers', {}))),
        } for p in participants]
        result = {k: batch.get(k, '') for k in ('id', 'title', 'url', 'status', 'version', 'created_at', 'published_at', 'error', 'progress', 'generation_note')}
        if batch.get('revised_at'):
            result['revised_at'] = batch['revised_at']
        result.update(exercise_kind=batch.get('exercise_kind', 'sharing'), participants=participants, question_count=len(batch['questions']),
                      completed=sum(bool(p['submitted_at']) for p in participants if not p['exempted']),
                      total=sum(not p['exempted'] for p in participants), attendee_total=len(participants))
        result['question_types'] = batch.get('question_types') or [kind for kind in QUESTION_TYPES if any(q['type'] == kind for q in batch['questions'])]
        result.update(manual_count=sum(q.get('origin', 'ai') == 'manual' for q in batch['questions']),
                      ai_count=sum(q.get('origin', 'ai') == 'ai' for q in batch['questions']))
        if (batch['status'] in {'published', 'closed'} and len(all_attempts) != len(assigned_participants(batch))
                or batch['status'] == 'draft' and all_attempts):
            result['error'] = '历史分配恢复不完整，已暂停此批提醒与汇总；请同步恢复，不能重新抽题代替。'
        mine = next((p for p in attempts if p['open_id'] == actor['id']), None)
        if mine and (progress_only or compact) and not actor.get('shared_account'):
            mine = self.learning._get('sharing_attempt', mine['id'])
        if mine and not actor.get('shared_account'):
            result['paper'] = {k: mine.get(k, '' if k == 'submitted_at' else {}) for k in ('id', 'open_id', 'question_ids', 'draft_answers', 'submitted_at')}
            result['paper'].update(review_ids=mine.get('review_ids', []), progress_version=mine.get('progress_version', 0), question_count=len(mine['question_ids']), page_size=5)
        if actor.get('is_admin') and not progress_only:
            result['questions'] = copy.deepcopy(batch['questions'])
            result['source_text'] = (batch.get('source') or {}).get('text', '')
            result['sources'] = [{k: v for k, v in source.items() if k not in {'text', 'images'}} for source in (batch.get('source') or {}).get('sources', [])]
            from .sharing_images import public_images
            result['source_images'] = public_images(batch, editor=True)
        if actor.get('is_admin'):
            result['material_status'] = [{'id': key, **{k: value.get(k, '') for k in ('title', 'status', 'error')}}
                                         for key, value in (batch.get('material_state') or {}).items()]
        if not progress_only:
            own_questions = [copy.deepcopy(q) for q in batch['questions'] if mine and q['id'] in mine['question_ids']]
            for q in own_questions:
                q.pop('bank_ref', None)
                if not mine.get('submitted_at'):
                    for name in ('correct', 'reference_answer', 'explanation', 'evidence'): q.pop(name, None)
                else:
                    q['selected'] = mine['answers'][q['id']]
            result['my_questions' if actor.get('is_admin') else 'questions'] = own_questions
        from .sharing_images import public_images
        for question in result.get('questions', []) + result.get('my_questions', []):
            if question.get('image_ids'):
                question['images'] = public_images(batch, question['image_ids'])
        if not progress_only:
            result['evidence_locations'] = {q['id']: evidence_locations(batch, q) for q in result.get('questions', []) if q.get('evidence')}
        if actor.get('is_admin'):
            if not progress_only:
                fields = ('name', 'open_id', 'correct', 'submitted_at') if compact else ('name', 'open_id', 'question_ids', 'answers', 'correct', 'submitted_at')
                result['results'] = [{k: p.get(k) for k in fields} for p in attempts]
            if batch.get('exercise_kind') == 'quiz':
                return result
            with closing(self.learning._connect()) as conn:
                notices = [json.loads(row[0]) for row in conn.execute("""
                    SELECT payload FROM documents
                    WHERE kind='sharing_delivery' AND json_extract(payload,'$.kind')='weekly'
                      AND (json_extract(payload,'$.batch_id')=? OR EXISTS (
                          SELECT 1 FROM json_each(documents.payload, '$.reports') AS report
                          WHERE json_extract(report.value,'$.batch_id')=?
                      ))
                    ORDER BY updated DESC LIMIT 10
                """, (identity, identity))]
            result['weekly_reports'] = [{k: row.get(k) for k in ('date', 'end', 'part', 'parts', 'status', 'error', 'sent_at')} for row in notices]
            with closing(self.learning._connect()) as conn:
                uploads = [json.loads(row[0]) for row in conn.execute("SELECT payload FROM documents WHERE kind='sharing_delivery' AND json_extract(payload,'$.batch_id')=? AND json_extract(payload,'$.kind')='bank'", (identity,))]
            result['bank_sync'] = {'total': len(uploads), 'synced': sum(row['status'] == 'sent' for row in uploads),
                                  'failed': sum(row['status'] == 'failed' for row in uploads),
                                  'error': next((row.get('error', '') for row in uploads if row.get('error') and row['status'] != 'sent'), '')}
        return result

    def answer_detail(self, identity, actor, open_id):
        self.learning._admin(actor)
        self.batch(identity)
        if not isinstance(open_id, str) or not re.fullmatch(r'ou_[A-Za-z0-9]+', open_id):
            raise LearningError('答卷人员标识无效。')
        attempt = self.learning._get('sharing_attempt', key(identity, open_id))
        if not attempt or attempt.get('deleted_at') or attempt['batch_id'] != identity or attempt['open_id'] != open_id:
            raise LearningError('此批次没有该人员答卷。', 404)
        return {k: attempt.get(k) for k in ('name', 'open_id', 'question_ids', 'answers', 'correct', 'submitted_at')}

    def pending_for_user(self, actor):
        """Home shows only this account's active assignments, never the managed roster."""
        if actor.get('shared_account') or not actor.get('id'):
            return {'items': []}
        with closing(self.learning._connect()) as conn:
            rows = conn.execute("""
                SELECT b.key AS id, json_extract(b.payload,'$.title') AS title,
                       COALESCE(json_extract(b.payload,'$.exercise_kind'),'sharing') AS exercise_kind,
                       json_array_length(a.payload,'$.question_ids') AS question_count,
                       (SELECT count(*) FROM json_each(a.payload,'$.draft_answers')) AS answered,
                       COALESCE(json_array_length(a.payload,'$.review_ids'),0) AS review_count
                FROM documents b JOIN documents a ON a.kind='sharing_attempt'
                     AND json_extract(a.payload,'$.batch_id')=b.key AND json_extract(a.payload,'$.open_id')=?
                WHERE b.kind='sharing_batch' AND json_extract(b.payload,'$.status')='published'
                  AND COALESCE(json_extract(a.payload,'$.submitted_at'),'')=''
                  AND COALESCE(json_extract(a.payload,'$.deleted_at'),'')=''
                  AND EXISTS (SELECT 1 FROM json_each(b.payload,'$.participants') p WHERE json_extract(p.value,'$.open_id')=?)
                  AND NOT EXISTS (SELECT 1 FROM json_each(b.payload,'$.excluded_open_ids') x WHERE x.value=?)
                ORDER BY json_extract(b.payload,'$.published_at') DESC, b.key
            """, (actor['id'],) * 3)
            return {'items': [dict(row) for row in rows]}

    def listing(self, actor, page=1, exercise_kind='sharing', *, search='', status=''):
        if not isinstance(exercise_kind, str) or exercise_kind not in EXERCISE_LABELS:
            raise LearningError('练习类型无效。')
        if status not in ('', 'published', 'closed', 'draft', 'failed', 'generating') or len(search) > 200:
            raise LearningError('请检查练习状态或搜索内容。')
        try: page = max(1, min(10000, int(page)))
        except (TypeError, ValueError): raise LearningError('页码无效。') from None
        where, args = "kind='sharing_batch' AND COALESCE(json_extract(payload,'$.status'),'')!='deleted'", []
        # Existing manual exercises predate the discriminator and remain sharing exercises.
        where += " AND COALESCE(json_extract(payload,'$.exercise_kind'),'sharing')=?"
        args.append(exercise_kind)
        if search.strip():
            where += " AND instr(lower(json_extract(payload,'$.title')),lower(?))>0"
            args.append(search.strip())
        if status == 'generating':
            where += " AND json_extract(payload,'$.status') IN ('queued','generating')"
        elif status:
            where += " AND json_extract(payload,'$.status')=?"
            args.append(status)
        if not actor.get('is_admin'):
            where += " AND json_extract(payload,'$.status') IN ('published','closed') AND EXISTS (SELECT 1 FROM json_each(documents.payload,'$.participants') p WHERE "
            if actor.get('shared_account') and actor.get('scope'):
                where += "json_extract(p.value,'$.scope')=?)"; args.append(actor['scope'])
            else:
                where += "json_extract(p.value,'$.open_id')=?)"; args.append(actor['id'])
        with closing(self.learning._connect()) as conn:
            total = conn.execute('SELECT count(*) FROM documents WHERE ' + where, args).fetchone()[0]
            page = min(page, max(1, (total + 14) // 15))
            rows = conn.execute("SELECT json_object('id',key,'title',json_extract(payload,'$.title'),'status',json_extract(payload,'$.status'),'version',json_extract(payload,'$.version'),'created_at',json_extract(payload,'$.created_at'),'published_at',json_extract(payload,'$.published_at'),'question_count',json_array_length(payload,'$.questions'),'participants',json_extract(payload,'$.participants'),'excluded',json_extract(payload,'$.excluded_open_ids')) FROM documents WHERE " + where + ' ORDER BY updated DESC, key DESC LIMIT 15 OFFSET ?', [*args, (page - 1) * 15]).fetchall()
            items = [json.loads(row[0]) for row in rows]
            ids = [item['id'] for item in items]
            submitted, mine = set(), {}
            if ids:
                owner = '' if actor.get('shared_account') else actor['id']
                for bid, person, done, size, saved in conn.execute("""
                    SELECT json_extract(payload,'$.batch_id'), json_extract(payload,'$.open_id'),
                           json_extract(payload,'$.submitted_at'), json_array_length(payload,'$.question_ids'),
                           CASE WHEN json_extract(payload,'$.open_id')=? THEN
                             (SELECT count(*) FROM json_each(documents.payload,'$.draft_answers')) END
                    FROM documents WHERE kind='sharing_attempt'
                      AND COALESCE(json_extract(payload,'$.deleted_at'),'')=''
                      AND json_extract(payload,'$.batch_id') IN (""" + ','.join('?' for _ in ids) + ')', [owner, *ids]):
                    if done:
                        submitted.add((bid, person))
                    if owner and person == owner:
                        mine[bid] = {'submitted': bool(done), 'answered': size if done else saved, 'total': size}
        for item in items:
            excluded = set(item.pop('excluded') or [])
            people = [p for p in item.pop('participants') or [] if self.permitted(actor, p) and p['open_id'] not in excluded]
            if item['id'] in mine and any(p['open_id'] == actor['id'] for p in people):
                item['mine'] = mine[item['id']]
            item.update(exercise_kind=exercise_kind, total=len(people), completed=sum((item['id'], p['open_id']) in submitted for p in people))
        return {'items': items, 'total': total, 'page': page}

    def image(self, identity, image_id, actor):
        detail = self.detail(identity, actor)
        visible = detail.get('source_images', []) if actor.get('is_admin') else [
            image for question in detail.get('questions', []) for image in question.get('images', [])]
        if not any(image['id'] == image_id for image in visible):
            raise LearningError('无权查看此题图，或题图不属于当前题单。', 403)
        return next(image for image in self.batch(identity)['source']['images'] if image['id'] == image_id)

    def edit(self, identity, payload, actor):
        self.learning._admin(actor)
        with self.learning.transaction() as conn:
            batch = self.batch(identity, conn)
            if payload.get('version') != batch['version']:
                raise LearningError('批次已变化，请刷新后核对。', 409)
            if batch['status'] not in {'draft', 'failed'}:
                raise LearningError('只有待核对草稿可修改，已发布题目保持原快照。', 409)
            if 'participant_ids' in payload:
                ids = payload['participant_ids']
                if not isinstance(ids, list) or len(ids) > 500 or any(not isinstance(pid, str) for pid in ids) or len(set(ids)) != len(ids):
                    raise LearningError('补充人员名单无效。')
                directory = {person['id']: person for person in self.people()}
                if any(pid not in directory for pid in ids):
                    raise LearningError('补充人员已不在有效目录，请重新选择。', 409)
                known_ids = {person['open_id'] for person in batch['participants']}
                batch['participants'] += [directory[pid] for pid in ids if directory[pid]['open_id'] not in known_ids]
            excluded = payload.get('excluded_open_ids', batch.get('excluded_open_ids', []))
            known = {person['open_id'] for person in batch['participants']}
            if (not isinstance(excluded, list) or any(not isinstance(oid, str) or oid not in known for oid in excluded)
                    or len(set(excluded)) != len(excluded)):
                raise LearningError('免做人员必须从本批参会名单选择，且不能重复。')
            batch['questions'] = validate_questions(payload.get('questions'), batch.get('source', {}).get('text', ''), batch.get('question_types'),
                                                    draft=True, images=batch.get('source', {}).get('images', []), quiz=batch.get('exercise_kind') == 'quiz')
            if batch.get('exercise_kind') == 'quiz':
                self._check_quiz_sources(batch['questions'], conn)
            batch['excluded_open_ids'] = excluded
            if batch['status'] == 'failed':
                batch.update(status='draft', auto_generate=False, error='', progress='', generation_state={})
            batch['version'] += 1
            batch.update(edited_by=actor['id'], edited_at=stamp())
            self.learning._put('sharing_batch', identity, batch, conn)
        self.changed_batch(batch, now().date().isoformat())
        return self.detail(identity, actor)

    def enqueue(self, conn, kind, identity, **values):
        if not self.learning._get('sharing_delivery', identity, conn):
            self.learning._put('sharing_delivery', identity, {'id': identity, 'kind': kind, 'status': 'pending',
                'due_at': now().timestamp(), 'failures': 0, **values}, conn)

    @staticmethod
    def _check_card_size(sizing_batch, attempt):
        questions = sizing_batch['questions']
        source_questions = {q['id']: q for q in questions}
        completed = {**attempt, 'correct': sum(source_questions[qid]['type'] != 'interview' for qid in attempt['question_ids']),
                     'answers': {qid: ('答' * 1000 if source_questions[qid]['type'] == 'interview' else list(range(len(source_questions[qid]['options'])))) for qid in attempt['question_ids']}}
        for page in range((len(attempt['question_ids']) + 4) // 5):
            for card in (exercise_card(sizing_batch, attempt, page=page), exercise_card(sizing_batch, completed, result=True, page=page)):
                if len(json.dumps(card, ensure_ascii=False).encode()) > 28000:
                    raise LearningError('题目或解析过长，超过飞书每页5题卡片大小限制；请缩短后重新发布，尚未发送。')

    @staticmethod
    def _sizing_batch(batch, questions, app_id):
        # Reserve the full image-key size before publishing any recipient's paper.
        return {**batch, 'questions': questions, 'app_id': app_id, 'card_images': {
            image['id']: {'image_key': 'img_' + 'x' * 500, 'app_id': app_id, 'sha256': image['sha256']}
            for image in batch['source'].get('images', [])}}

    def revise(self, identity, payload, actor):
        """Correct a published paper in place without changing its assignments or sending cards."""
        self.learning._admin(actor)
        if not self.learning._restored:
            raise LearningError('学练历史数据尚未恢复完整，暂不能修改已发布试题。', 409)
        if payload.get('confirmed') is not True or set(payload) != {'version', 'questions', 'confirmed'}:
            raise LearningError('请核对修改范围和成绩影响后确认保存。')
        with self.learning.transaction() as conn:
            batch = self.batch(identity, conn)
            if batch['status'] not in {'published', 'closed'} or payload['version'] != batch['version']:
                raise LearningError('批次已变化，请重新读取后核对。', 409)
            old = batch['questions']
            incoming = payload['questions']
            if not isinstance(incoming, list) or len(old) != len(incoming):
                raise LearningError('发布后不能增删试题。')
            for i, (before, after) in enumerate(zip(old, incoming), 1):
                if (not isinstance(after, dict) or after.get('id') != before['id']
                        or after.get('type') != before['type']
                        or after.get('origin', 'ai') != before.get('origin', 'ai')
                        or after.get('bank_ref') != before.get('bank_ref')
                        or after.get('image_ids', []) != before.get('image_ids', [])
                        or not isinstance(after.get('options'), list)
                        or len(after['options']) != len(before['options'])):
                    raise LearningError(f'第{i}题的题号、题型、来源、题图和选项数量须保持不变。')
                if any(isinstance(opt, str) and opt.strip() in before['options'] and opt.strip() != before['options'][n]
                       for n, opt in enumerate(after['options'])):
                    raise LearningError(f'第{i}题不能调整原选项顺序，避免已有作答错位。')
            source = batch.get('source') or {}
            quiz = batch.get('exercise_kind') == 'quiz'
            questions = validate_questions(incoming, source.get('text', ''), batch.get('question_types'),
                                           images=source.get('images', []), quiz=quiz)
            changes = {q['id']: prev for prev, q in zip(old, questions) if prev != q}
            if not changes:
                raise LearningError('试题内容没有变化。')
            attempts = self.attempts(identity, conn)
            expected = {p['open_id'] for p in assigned_participants(batch)}
            if len(expected) != len(attempts) or expected != {a['open_id'] for a in attempts}:
                raise LearningError('本批答卷尚未恢复完整，未修改试题和成绩。', 409)
            by_id = {q['id']: q for q in questions}
            changed_keys = {qid for qid, prev in changes.items() if prev['correct'] != by_id[qid]['correct']}
            changed_text = {qid for qid, prev in changes.items()
                            if any(prev[k] != by_id[qid][k] for k in ('stem', 'options'))}
            sizing = self._sizing_batch(batch, questions, batch['app_id'])
            regraded = 0
            for attempt in attempts:
                ids = attempt['question_ids']
                if not changes.keys() & set(ids):
                    continue
                if not set(ids).issubset(by_id) or (attempt['submitted_at'] and set(ids) != set(attempt['answers'])):
                    raise LearningError('原答卷不完整，请先核对分题和提交记录。', 409)
                if attempt['submitted_at']:
                    if changed_keys.intersection(ids):
                        attempt.setdefault('original_correct', attempt['correct'])
                        score = sum(by_id[qid]['type'] != 'interview' and attempt['answers'][qid] == by_id[qid]['correct']
                                    for qid in ids)
                        regraded += int(score != attempt['correct'])
                        attempt['correct'] = score
                else:
                    # Keep draft data, including images. Require renewed page confirmation for changed prompts.
                    review = set(attempt.get('review_ids', [])) | changed_text.intersection(attempt.get('draft_answers', {}))
                    attempt['review_ids'] = [qid for qid in ids if qid in review]
                    attempt['progress_version'] = attempt.get('progress_version', 0) + 1
                    attempt['revision_progress'] = attempt['progress_version']
                self._check_card_size(sizing, attempt)
                if not attempt['submitted_at'] or changed_keys.intersection(ids):
                    self.learning._put('sharing_attempt', attempt['id'], attempt, conn)
            # Classroom questions live in the batch, never in the meeting minutes bank.
            bank_changes = {} if quiz else changes
            for qid, previous in bank_changes.items():
                jid = f'bank:{identity}:{qid}'
                job = self.learning._get('sharing_delivery', jid, conn)
                if not job or job.get('kind') != 'bank' or job.get('batch_id') != identity or job.get('question_id') != qid:
                    raise LearningError('原题库同步回执缺失，请先恢复历史记录。', 409)
                # A previous write may have committed even if its acknowledgement was lost.
                job.setdefault('previous_questions', []).append(previous)
                job.update(require_existing=bool(job.get('require_existing') or job.get('record_id') or job['status']=='sent'),
                           status='pending', due_at=now().timestamp(), failures=0, error='')
                self.learning._put('sharing_delivery', jid, job, conn)
            batch.update(version=batch['version']+1, questions=questions, revised_by=actor['id'],
                         revised_at=stamp(), revised_ids=list(changes))
            self.learning._put('sharing_batch', identity, batch, conn)
        self.changed_batch(batch, now().date().isoformat())
        return {'id': identity, 'changed': len(changes), 'regraded': regraded}

    def publish(self, identity, version, actor, app_id):
        self.learning._admin(actor)
        if not self.learning._restored:
            raise LearningError('学练历史数据尚未恢复完整，请先同步题库与人员，避免重复发布。', 409)
        if not app_id:
            raise LearningError('请先配置并连接飞书智能体及 card.action.trigger 回调。', 503)
        with self.learning.transaction() as conn:
            batch = self.batch(identity, conn)
            if batch['status'] == 'published': return {'id': identity, 'published': True}
            if batch['status'] != 'draft' or version != batch['version']:
                raise LearningError('仅可发布当前版本的已核对草稿。', 409)
            if self.attempts(identity, conn):
                raise LearningError('此批已有分配记录但发布状态尚未恢复完整，禁止重新抽题；请先恢复同步。', 409)
            quiz = batch.get('exercise_kind') == 'quiz'
            questions = validate_questions(batch['questions'], batch['source']['text'], batch.get('question_types'),
                                           images=batch['source'].get('images', []), quiz=quiz)
            if any(q.get('image_ids') for q in questions):
                url = self.learning.portal_url()
                if not url:
                    raise LearningError('题图需要可用的学练入口，请核对门户地址后发布。', 503)
                batch['image_page_url'] = url.rstrip('/') + exercise_path(batch)
            participants = assigned_participants(batch)
            if not participants: raise LearningError('请至少保留一位答题人。')
            if quiz:
                self._check_quiz_sources(questions, conn)
                directory = {p['person_id']: p['open_id'] for p in self.people()}
                if any(directory.get(p['person_id']) != p['open_id'] for p in participants):
                    raise LearningError('答题名单中有人员已停用或账号已变化，请核对后再发布。', 409)
            batch['date'] = now().date().isoformat()
            batch['business_date'] = batch['date']
            sizing_batch = self._sizing_batch(batch, questions, app_id)
            rng = random.SystemRandom()
            for person in participants:
                aid = key(identity, person['open_id'])
                attempt = {**person, 'id': aid, 'batch_id': identity, 'date': batch['date'], 'app_id': app_id,
                           'card_created_at': stamp(),
                           'question_ids': [q['id'] for q in questions] if quiz else sample_questions(questions, rng),
                           'ticket': secrets.token_urlsafe(32),
                           'answers': {}, 'correct': None, 'submitted_at': '', 'delivery_status': 'pending'}
                attempt.update(draft_answers={}, progress_version=0)
                self._check_card_size(sizing_batch, attempt)
                self.learning._put('sharing_attempt', aid, attempt, conn)
                self.enqueue(conn, 'paper', 'paper:' + aid, batch_id=identity, attempt_id=aid)
            if not quiz:
                for question in questions:
                    self.enqueue(conn, 'bank', f"bank:{identity}:{question['id']}", batch_id=identity, question_id=question['id'])
            batch.update(status='published', questions=questions, version=batch['version'] + 1,
                         published_at=stamp(), published_by=actor['id'], app_id=app_id)
            self.learning._put('sharing_batch', identity, batch, conn)
        self.changed_batch(batch, now().date().isoformat())
        return {'id': identity, 'published': True}

    def submit(self, value, fields, operator, app_id, allowed):
        aid = value.get('attempt_id')
        if not isinstance(aid, str) or not re.fullmatch(r'[a-f0-9]{32}', aid):
            raise LearningError('答题卡标识无效。', 400)
        with self.learning.transaction() as conn:
            attempt = self.learning._get('sharing_attempt', aid, conn)
            same_person = attempt and (operator.get('union_id') == attempt.get('union_id') if attempt.get('union_id') else operator.get('open_id') == attempt['open_id'])
            if (not attempt or attempt.get('deleted_at') or app_id != attempt['app_id'] or not same_person
                    or not isinstance(value.get('ticket'), str) or not re.fullmatch(r'[A-Za-z0-9_-]{43}', value['ticket'])
                    or not hmac.compare_digest(attempt['ticket'], value['ticket']) or not allowed(attempt['open_id'])):
                raise LearningError('仅当前仍有学练权限的参会人本人可提交，转发卡片不能代答。', 403)
            batch = self.batch(attempt['batch_id'], conn)
            from .feishu_card_lifetime import expired, EXPIRED_CARD_MESSAGE, expired_card
            if expired(attempt.get('card_created_at') or batch.get('published_at'), now=now().timestamp()):
                return {'ok': True, 'toast': EXPIRED_CARD_MESSAGE,
                        'card': expired_card(self.learning.portal_url().rstrip('/') + exercise_path(batch))}
            if attempt['submitted_at']:
                batch = self.batch(attempt['batch_id'], conn)
                return {'ok': True, 'toast': '已提交，保留首次成绩。请在灯塔查看答卷。' if attempt.get('notifications_recalled') else '已提交，保留首次成绩；答案已安排发送。',
                        'card': exercise_card(batch, attempt, result=True, page=value.get('target_page', value.get('page', 0)))}
            batch = self.batch(attempt['batch_id'], conn)
            if batch['status'] != 'published': raise LearningError('此批次已关闭，不能继续提交。', 409)
            if attempt.get('revision_progress') and (type(value.get('version')) is not int
                    or value['version'] < attempt['revision_progress']):
                return {'ok': True, 'toast': '试题已更新，未提交旧卡内容。请核对新版后再答题。',
                        'card': exercise_card(batch, attempt, page=value.get('page', 0))}
            payload = {'page': value.get('page', 0), 'answers': fields,
                       'version': value.get('version', attempt.get('progress_version', 0)),
                       'operation_id': value.get('operation_id', 'legacy-' + key(aid, json.dumps(fields, sort_keys=True))),
                       'submit': value.get('submit', True), 'target_page': value.get('target_page', value.get('page', 0))}
            result = self._save_answers(conn, batch, attempt, payload, operator.get('union_id') or operator.get('open_id'),
                                        card_input=True)
            target = payload['target_page']
            result['card'] = exercise_card(batch, attempt, result=bool(attempt['submitted_at']), page=target)
        self.changed_batch(batch, attempt['date'], now().date().isoformat())
        return result

    def answer(self, identity, payload, actor, allowed):
        if actor.get('shared_account') or not allowed(actor['id']):
            raise LearningError('仅当前有权限的本人可保存答题。', 403)
        with self.learning.transaction() as conn:
            batch = self.batch(identity, conn)
            attempt = self.learning._get('sharing_attempt', key(identity, actor['id']), conn)
            if not attempt or attempt.get('deleted_at') or attempt['open_id'] != actor['id']:
                raise LearningError('答卷不属于当前账号。', 403)
            if attempt['submitted_at']:
                return {'id': identity, 'submitted': True}
            if batch['status'] != 'published':
                raise LearningError('此批次已关闭，不能保存或提交。', 409)
            result = self._save_answers(conn, batch, attempt, payload, actor['id'])
        self.changed_batch(batch, attempt['date'], now().date().isoformat())
        return {**result, 'id': identity, 'submitted': bool(attempt['submitted_at'])}

    @staticmethod
    def _checked_answer(question, raw):
        if question['type'] == 'interview':
            if not isinstance(raw, str) or not raw.strip() or len(raw) > 1000:
                raise LearningError('请填写问答题答案，每题1至1000字。')
            return raw.strip()
        raw = [raw] if isinstance(raw, str) else raw
        if not isinstance(raw, list) or not raw or any(not isinstance(v, str) or v not in [str(i) for i in range(len(question['options']))] for v in raw):
            raise LearningError('答案选项无效，请重新选择。')
        selected = sorted({int(v) for v in raw})
        if question['type'] == 'single' and len(selected) != 1:
            raise LearningError('单选题只能选择一项。')
        return selected

    def _save_answers(self, conn, batch, attempt, payload, submitted_by, *, card_input=False):
        page, fields = payload.get('page', 0), payload.get('answers')
        pages = (len(attempt['question_ids']) + 4) // 5
        op = payload.get('operation_id')
        target = payload.get('target_page', page)
        if (type(page) is not int or not 0 <= page < pages or type(target) is not int or not 0 <= target < pages
                or not isinstance(op, str) or not re.fullmatch(r'[A-Za-z0-9_-]{16,80}', op)
                or type(payload.get('submit', False)) is not bool):
            raise LearningError('分页或操作编号无效。')
        expected = attempt['question_ids'][page * 5:page * 5 + 5]
        if not isinstance(fields, dict) or set(fields) - set(expected):
            raise LearningError('提交题目不属于本页答卷。')
        fingerprint = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        if attempt.get('revision_progress') and (type(payload.get('version')) is not int
                or payload['version'] < attempt['revision_progress']):
            raise LearningError('试题已更新，请核对新题后再保存。', 409)
        operations = attempt.setdefault('saved_operations', {})
        if op in operations:
            if operations[op] != fingerprint:
                raise LearningError('同一操作编号不能保存不同答案。', 409)
            return {'ok': True, 'toast': '本页进度已保存。', 'progress_version': attempt.get('progress_version', 0)}
        if type(payload.get('version')) is not int or payload['version'] != attempt.get('progress_version', 0):
            raise LearningError('答题进度已变化，请刷新后重试；未覆盖新答案。', 409)
        questions = {q['id']: q for q in batch['questions']}
        draft = dict(attempt.get('draft_answers', {}))
        for qid, raw in fields.items():
            previous = draft.get(qid)
            # Card inputs only carry text. Editing it must preserve images saved on the web.
            if card_input and questions[qid]['type'] == 'interview' and isinstance(previous, dict) and isinstance(raw, str):
                raw = {'text': raw, 'answer_image_ids': previous['answer_image_ids']}
            if questions[qid]['type'] == 'interview' and isinstance(raw, dict):
                from .learning_answer_images import resolve_answer_images
                text = raw.get('text', '')
                if not isinstance(text, str) or len(text) > 1000:
                    raise LearningError('问答题文字最多1000字。')
                images = resolve_answer_images(self.learning, raw.get('answer_image_ids'), conn, owner=attempt['open_id'],
                                              question_id=qid, batch_id=batch['id'])
                if images:
                    draft[qid] = {'text': text.strip(), 'answer_image_ids': [image['id'] for image in images],
                                  'answer_images': images}
                    continue
                raw = text.strip()
            if raw in ('', [], None) and not payload.get('submit'):
                draft.pop(qid, None)
            else:
                draft[qid] = self._checked_answer(questions[qid], raw)
        remaining = [qid for qid in attempt.get('review_ids', []) if qid not in fields]
        if remaining and payload.get('submit'):
            first = attempt['question_ids'].index(remaining[0]) // 5 + 1
            raise LearningError(f'第{first}页试题已更新，请核对并保存该页后再提交。')
        if 'review_ids' in attempt:
            attempt['review_ids'] = remaining
        if payload.get('submit') and set(draft) != set(attempt['question_ids']):
            raise LearningError(f"请完成全部{len(attempt['question_ids'])}道题后再提交；此前保存的进度仍保留。")
        if payload.get('submit'):
            # Images on an earlier page may have gone missing since the draft was saved.
            from .learning_answer_images import resolve_answer_images
            for qid, answer in draft.items():
                if qid not in fields and isinstance(answer, dict):
                    resolve_answer_images(self.learning, answer['answer_image_ids'], conn, owner=attempt['open_id'],
                                          question_id=qid, batch_id=batch['id'])
        attempt.update(draft_answers=draft, progress_version=attempt.get('progress_version', 0) + 1)
        operations[op] = fingerprint
        while len(operations) > 128:
            del operations[next(iter(operations))]
        if payload.get('submit'):
            correct = sum(q['type'] != 'interview' and draft[qid] == q['correct'] for qid, q in questions.items() if qid in attempt['question_ids'])
            attempt.update(answers=copy.deepcopy(draft), correct=correct, submitted_at=stamp(), submitted_by=submitted_by)
            if not attempt.get('notifications_recalled'):
                self.enqueue(conn, 'result', 'result:' + attempt['id'], batch_id=batch['id'], attempt_id=attempt['id'])
        self.learning._put('sharing_attempt', attempt['id'], attempt, conn)
        return {'ok': True, 'toast': ('已完成，请在灯塔查看答案与解析。' if attempt.get('notifications_recalled') else '已完成，参考答案将发送给你。') if attempt['submitted_at'] else '本页进度已保存，尚未完成整卷。',
                'progress_version': attempt['progress_version']}

    def schedule(self, current):
        day = current.date().isoformat()
        monday = current.date() - dt.timedelta(days=current.weekday())
        start, end = (monday - dt.timedelta(days=7)).isoformat(), (monday - dt.timedelta(days=1)).isoformat()
        weekly_due = current >= dt.datetime.combine(monday, dt.time.min, TZ)
        reminders_due = current.strftime('%H:%M') >= '13:00'
        weekly_enabled = (weekly_due and not getattr(self.learning, '_group_digest_enabled', False)
                          and self.learning.settings()['weekly_report_enabled'])
        with self.learning.transaction() as conn:
            # Weeks already queued by the old scheduler retain their original
            # receipts and message IDs, including unconfirmed attempts.
            build_report = weekly_enabled and not conn.execute("""
                SELECT 1 FROM documents
                WHERE kind='sharing_delivery' AND json_extract(payload,'$.kind')='weekly'
                  AND json_extract(payload,'$.date')=? LIMIT 1
            """, (start,)).fetchone()
            if not build_report and not reminders_due:
                return
            batches = [json.loads(row[0]) for row in conn.execute("""
                SELECT payload FROM documents
                WHERE kind='sharing_batch' AND json_extract(payload,'$.status') IN ('published','closed')
                ORDER BY json_extract(payload,'$.published_at'), key
            """)]
            reports = []
            incomplete = False
            for batch in batches:
                published = batch.get('published_at') or ''
                included = build_report and published_in_week(batch, start, end)
                send_reminders = batch['status'] == 'published' and reminders_due and bool(published)
                if not included and not send_reminders:
                    continue
                attempts = self.attempts(batch['id'], conn)
                assigned = len(assigned_participants(batch))
                if len(attempts) != assigned:
                    # Do not permanently freeze an incomplete weekly restore.
                    incomplete = incomplete or included
                    continue
                if send_reminders:
                    for item in attempts:
                        if not item['submitted_at'] and not item.get('notifications_recalled') and (published[:10] < day or published[11:16] < '13:00'):
                            self.enqueue(conn, 'reminder', f"reminder:{day}:{item['id']}", batch_id=batch['id'], attempt_id=item['id'], date=day)
                if not included:
                    continue
                reports.append(weekly_report(batch, attempts, end))
            if build_report and reports and not incomplete:
                self.enqueue(conn, 'weekly', f'weekly:{start}:group', date=start, end=end,
                             reports=reports, part=1, parts=1)


def exercise_card(batch, attempt, *, reminder=False, result=False, page=None):
    from .feishu_card_lifetime import expired, expired_card
    if expired(attempt.get('card_created_at') or batch.get('published_at'), now=now().timestamp()):
        return expired_card(batch.get('learning_url') or batch.get('image_page_url') or '')
    count = len(attempt['question_ids'])
    pages = max(1, (count + 4) // 5)
    if page is None:
        missing = next((i for i, qid in enumerate(attempt['question_ids']) if qid not in attempt.get('draft_answers', {})), 0)
        page = missing // 5
    if type(page) is not int or not 0 <= page < pages:
        raise LearningError('答卷页码无效。')
    label = EXERCISE_LABELS[batch.get('exercise_kind', 'sharing')]
    title = label + ' · ' + ('答题结果' if result else '未完成提醒' if reminder else f'{count}道题')
    elements = [{'tag': 'div', 'text': plain(batch['title'])}, {'tag': 'div', 'text': plain(attempt['name'] + (' · 已完成' if result else f' · 共{count}题，已保存{len(attempt.get("draft_answers", {}))}题') + f' · 第{page + 1}/{pages}页')}]
    if attempt.get('review_ids') and not result:
        numbers = '、'.join(str(attempt['question_ids'].index(qid)+1) for qid in attempt['review_ids'])
        elements.append({'tag': 'div', 'text': plain(f'第{numbers}题已修改，请核对原作答并保存对应页面。')})
    form = []
    questions = {q['id']: q for q in batch['questions']}
    image_hashes = {image['id']: image['sha256'] for image in batch.get('source', {}).get('images', [])}
    choices = sum(questions[qid]['type'] != 'interview' for qid in attempt['question_ids'])
    if result:
        score = f"选择题正确 {attempt['correct']}/{choices} 题 · 正确率 {attempt['correct'] * 100 / choices:g}%" if choices else '本次为问答题，不计算正确率。'
        if choices < count:
            score += f'\n问答题 {count - choices} 题已记录，请对照参考答案复习，不计入选择题正确率。'
        elements.append({'tag': 'div', 'text': plain(score)})
    for index, qid in enumerate(attempt['question_ids'][page * 5:page * 5 + 5], page * 5):
        q = questions[qid]
        heading = f"{index + 1}. {QUESTION_TYPES[q['type']]} · {q['stem']}"
        target = elements if result else form
        if result:
            basis = ('画像学练题库' if q.get('origin') == 'bank' else '专业经验人工题'
                     if q.get('origin') == 'manual' else '原文依据：' + q['evidence'])
            explanation = '\n'.join(filter(None, (q['explanation'], basis)))
        target.append({'tag': 'div', 'text': plain(heading)})
        inline_images = []
        for image_id in q.get('image_ids', []):
            item = batch.get('card_images', {}).get(image_id, {})
            if (item.get('app_id') == batch.get('app_id') and image_id in image_hashes
                    and item.get('sha256') == image_hashes[image_id] and isinstance(item.get('image_key'), str)
                    and re.fullmatch(r'img_[A-Za-z0-9_-]{1,500}', item['image_key'])):
                inline_images.append({'tag': 'img', 'img_key': item['image_key'], 'alt': plain(f'第{index + 1}题配图'),
                                      'scale_type': 'fit_horizontal', 'preview': True})
        target.extend(inline_images)
        if len(inline_images) < len(q.get('image_ids', [])) and batch.get('image_page_url'):
            target.append({'tag': 'div', 'text': {'tag': 'lark_md',
                'content': f"[查看第{index + 1}题图片（{len(q['image_ids'])}张）]({batch['image_page_url']})"}})
        if q['type'] == 'interview':
            written = (attempt['answers'] if result else attempt.get('draft_answers', {})).get(qid, '')
            text = written.get('text', '') if isinstance(written, dict) else written
            image_count = len(written.get('answer_image_ids', [])) if isinstance(written, dict) else 0
            if result:
                answer = text[:200] + ('…（完整作答已保存）' if len(text) > 200 else '')
                if image_count:
                    answer += ('\n' if answer else '') + f'作答图片 {image_count} 张，已保存在灯塔答卷中。'
                target.append({'tag': 'div', 'text': plain('你的作答：' + answer + '\n参考答案：' + q['reference_answer'] + '\n' + explanation)})
            else:
                target.append({'tag': 'input', 'name': qid, 'input_type': 'multiline_text', 'rows': 3,
                               'max_length': 1000, 'required': False, 'default_value': text, 'placeholder': plain('请输入文字答案，最多1000字')})
                if image_count:
                    target.append({'tag': 'div', 'text': plain(f'已保存 {image_count} 张作答图片')})
            continue
        if result:
            selected, correct = set(attempt['answers'][qid]), set(q['correct'])
            lines = []
            for i, text in enumerate(q['options']):
                text = re.sub(r'([\\`*_\[\]()!#])', r'\\\1', html.escape(text, quote=False))
                label = f'{chr(65 + i)}. {text}'
                if i in correct:
                    label = '<font color="green">' + label + (' 【正确·已选】' if i in selected else ' 【正确·漏选】') + '</font>'
                elif i in selected:
                    label = '<font color="red">' + label + ' 【错选】</font>'
                lines.append(label)
            target.append({'tag': 'markdown', 'content': '\n'.join(lines)})
            target.append({'tag': 'div', 'text': plain('你的选择：' + '、'.join(chr(65 + i) for i in attempt['answers'][qid])
                + '\n正确答案：' + '、'.join(chr(65 + i) for i in q['correct']) + '\n' + explanation)})
        else:
            target.append({'tag': 'div', 'text': plain('\n'.join(f'{chr(65 + i)}. {text}' for i, text in enumerate(q['options'])))})
            target.append({'tag': 'select_static' if q['type'] == 'single' else 'multi_select_static', 'name': qid,
                'required': False, 'placeholder': plain('请选择答案'),
                **({'initial_option': str(attempt['draft_answers'][qid][0])} if q['type'] == 'single' and attempt.get('draft_answers', {}).get(qid) else {}),
                **({'initial_options': [str(i) for i in attempt['draft_answers'][qid]]} if q['type'] == 'multiple' and attempt.get('draft_answers', {}).get(qid) else {}),
                'options': [{'text': plain(chr(65 + i)), 'value': str(i)} for i in range(len(q['options']))]})
    def button(label, target, complete=False):
        value = {'kind': 'sharing_exercise', 'attempt_id': attempt['id'], 'ticket': attempt['ticket'],
                 'page': page, 'target_page': target, 'submit': complete, 'version': attempt.get('progress_version', 0),
                 'operation_id': key(attempt['id'], str(page), str(target), str(complete), str(attempt.get('progress_version', 0)))}
        return {'tag': 'button', 'name': 'page_' + str(target) + ('_submit' if complete else ''),
                **({} if result else {'form_action_type': 'submit'}), 'type': 'primary' if complete else 'default',
                'text': plain(label), 'behaviors': [{'type': 'callback', 'value': value}]}
    controls = elements if result else form
    if page:
        controls.append(button('上一页' if result else '保存并上一页', page - 1))
    if page + 1 < pages:
        controls.append(button('下一页' if result else '保存并下一页', page + 1))
    elif not result:
        controls.append(button(f'提交全部{count}题', page, True))
    if not result:
        form.append(button('保存本页进度', page))
        elements.append({'tag': 'form', 'name': 'sharing_answers', 'elements': form})
    return {'schema': '2.0', 'header': {'title': plain(title), 'template': 'green' if result else 'blue'}, 'body': {'elements': elements}}


def sharing_weekly_group_card(job, url, *, limit=24):
    reports = job['reports']
    assigned = sum(report['assigned'] for report in reports)
    submitted = sum(report['submitted'] for report in reports)
    summary = (f"{job['date']} 至 {job['end']}\n"
               f"分享会 {len(reports)} 场 · 需答 {assigned} 人次 · 已答 {submitted} 人次 · 未答 {assigned - submitted} 人次")
    elements = [{'tag': 'div', 'text': plain(summary)}]
    for report in reports[:limit]:
        title = ' '.join(report['title'].split())
        if len(title) > 120:
            title = title[:120] + '…'
        attendance = f"参会 {report['attendees']} 人"
        exempt = report['attendees'] - report['assigned']
        if exempt:
            attendance += f" · 需答 {report['assigned']} 人 · 免做 {exempt} 人"
        waiting = report['assigned'] - report['submitted']
        average = report.get('average_accuracy')
        score = f"选择题首答平均正确率 {average:.1f}%" if average is not None else '暂无选择题首答成绩'
        elements.append({'tag': 'div', 'text': plain(
            f"{title}\n{attendance} · 已答 {report['submitted']} 人 · 未答 {waiting} 人\n"
            f"已答 {report['answered']} 题 · {score}"
        )})
    if not reports:
        elements.append({'tag': 'div', 'text': plain('本周没有需汇总的分享会练习。')})
    elif len(reports) > limit:
        elements.append({'tag': 'div', 'text': plain(f"其余 {len(reports) - limit} 场计入上方汇总，详情请进入分享会练习。")})
    elements.extend([
        {'tag': 'note', 'elements': [plain('各场成绩统计截至周末。平均正确率按有选择题成绩的人员等权计算。')]},
        {'tag': 'action', 'actions': [{
            'tag': 'button', 'type': 'primary', 'text': plain('查看分享会练习'),
            'url': url.rstrip('/') + '/learning?tab=sharing',
        }]},
    ])
    return {
        'config': {'wide_screen_mode': True},
        'header': {'title': plain('分享会练习 · 每周汇总'), 'template': 'blue'},
        'elements': elements,
    }


def weekly_card(job, batch, url):
    if 'reports' in job:
        return sharing_weekly_group_card(job, url)
    from .learning_engagement import summary_card
    card = summary_card({**job, 'scope': ''}, url)
    card['header']['title']['content'] = '分享会练习 · 每周汇总'
    count = sum(bool(p['answered']) for p in job['items'])
    attendance = f"参会 {len(job['items'])} 人"
    if batch.get('excluded_open_ids'):
        attendance = f"参会 {len(batch['participants'])} 人 · 需答 {len(assigned_participants(batch))} 人 · 免做 {len(batch['excluded_open_ids'])} 人"
    card['elements'].insert(0, {'tag': 'div', 'text': plain(batch['title'] + f"\n{attendance} · 已答 {count} 人 · 未答 {len(job['items']) - count} 人")})
    card['elements'][2]['fields'][0]['text']['content'] = f"**分配人数**\n{len(job['items'])} 人"
    grouping = f"第{job['part']}/{job['parts']}组，以下统计仅计本组。" if job.get('parts', 1) > 1 else ''
    card['elements'][-2] = {'tag': 'note', 'elements': [plain(grouping + f"截至{job['end']}的本批累计首答成绩；未提交显示为未答，不计入平均正确率，不混入每日15题统计。") ]}
    card['elements'][-1]['actions'][0].update(url=url + '/learning?tab=sharing', text=plain('查看分享会练习'))
    return card
