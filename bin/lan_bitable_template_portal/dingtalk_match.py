"""Conservative DingTalk identity checks, shared by live ingestion and historical review."""
import re
import unicodedata
from .dingtalk_connector import formatted
from .notice_history import ledger_timestamp


def canonical(text):
    return re.sub(r'\s+', '', unicodedata.normalize('NFKC', str(text or ''))).casefold().strip('；;。')


def title_key(text):
    value = re.sub(r'^(?:ea118(?:_c01)?机房|ea118-)+', '', canonical(text))
    value = re.sub(r'(?<=[a-eh])栋', '楼', value)
    value = re.sub(r'\(厂维暂自维\)$', '', value)
    return re.sub(r'通告$', '', value)


def same_period(item, actual):
    planned = item['window']
    if not all(actual) or not all(planned) or len(planned) != len(actual):
        return False
    if item['work'] == 'repair':
        return actual[0]//60000 == planned[0]//60000
    if formatted(actual[0]/1000)[:10] != formatted(planned[0]/1000)[:10]:
        return False
    if item['work'] == 'change':
        return abs(actual[0]-planned[0]) <= 12*3600000
    if item['work'] == 'maintenance' and actual[1:] == planned[1:]:
        return abs(actual[0]-planned[0]) <= 15*60000
    return planned == actual


def event_identity(service, metadata, fields, mapping):
    when = ledger_timestamp(service, fields.get(mapping['occurrence_time']))
    expected = service._repair_management_datetime_ms(metadata.get('occurrence_time'))
    plain = service._repair_management_plain_text
    return bool(when and expected and when//60000 == expected//60000
                and metadata.get('building') and metadata.get('level') and metadata.get('summary')
                and service._building_codes_from_value(fields.get(mapping['building'])) == [metadata['building']]
                and canonical(plain(fields.get(mapping['level']))) == canonical(metadata['level'])
                and canonical(plain(fields.get(mapping['alarm_desc']))) == canonical(metadata['summary']))


# Indexed progress times are stored as a numbered text history. Keep numbering,
# original line separators and every other timestamp byte-for-byte.
PROGRESS = re.compile(r'(?<!\d)20\d\d[-/]\d{1,2}[-/]\d{1,2}[ T]\d{1,2}:\d{2}(?::\d{2})?(?!\d)')


def progress_times(text):
    return [m[0] for m in PROGRESS.finditer(text)]


def replace_progress(text, index, stamp):
    matches = list(PROGRESS.finditer(text))
    if not 0 <= index < len(matches):
        raise ValueError('请选择要校正的进展时间。')
    match = matches[index]
    replacement = formatted(stamp)
    if '/' in match[0]:
        replacement = replacement.replace('-', '/')
    return text[:match.start()] + replacement + text[match.end():]
