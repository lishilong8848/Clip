'use strict';

const { createHash } = require('node:crypto');

// Feishu 库存盘点记录, verified after the 2026-12-04 historical correction.
// The digest covers stocktake type, inventory ID, original building and book quantity.
// The ten IDs absent from both months' formal results and the current inventory
// are kept in the frozen reference. Only their hashes are needed for this update.
const VERIFIED = {
  '2026-10': { sample: 410, review: 3476, digest: '91d9d1ee86dc71340febee70377c4699c8c4d5a2de5702bcc36426cfa0315239' },
  '2026-11': { sample: 425, review: 3614, digest: '3f916c419e3f65bfef38775de3f068781bbae9308b9fdfb296152291bbc5d6df' },
};
const ABSENT = new Set([
  '502350eca18a720059df6a8f49ef4ba81cd6067082458f3ba3e0e1f2a8a7127f',
  'c9b3aac2322fc2df54187dccaa31274fc8f061264d08246e926035e37791ee1b',
  '3eca20fdd7bae605a8c8c350dcbcd7e40af4370cb2f7c746717c1ebcd380990c',
  'b74ac5cab0e9610625395b602f12e80f8b55fe21bca365da05c9e1eedde61d1a',
  '810634003ccb958d2a4ec18eca943e0855f56ad873d164f9b7904ef5c653ddb8',
  '2256abbf6323ceb6357145bcaefcbf221dc7f9d471ef58f5086c7b50fe4a5b97',
  '8585e584ba24eb1ee8d973acba512a656ef5f8bca2ac0470fbd9cecfd4a17ce1',
  '239262470cf671d94477a0b8275d1fb2dbb01ba773607914684fd5ed4df6b6fa',
  '359958b0d702555dad93b69f4c365acf428e46a36e54d226650bbd772410bd5b',
  'a7dde56ec197936c24f5fca41ffe2f386c29dd2bc7979c805a9373fb0fa9f1e8',
]);
const sha256 = text => createHash('sha256').update(text).digest('hex');
const closedHistoryMonth = month => Object.hasOwn(VERIFIED, month);

function applyBalance(line) {
  const confirmed = line.status === 'confirmed';
  const quantity = line.inventory.quantity;
  const verifiedReceipt = line.sync?.status === 'success' && line.sync.version === line.version;
  if (confirmed && line.actualQuantity === quantity && verifiedReceipt) return line;
  return {
    ...line, status:'confirmed', actualQuantity:quantity,
    confirmer:confirmed ? line.confirmer : null,
    confirmedAt:confirmed ? line.confirmedAt : null,
    sync:verifiedReceipt ? line.sync : {
      version:line.version, status:'success', attempts:0, error:'', retryAt:null, syncedAt:'2026-12-04T20:49:06+08:00',
    },
  };
}

function pauseInheritedResult(line) {
  if (line.sync?.status === 'success' && line.sync.version === line.version) return line;
  const error = '历史回执待核对，未加入灯塔同步队列';
  if (line.sync?.version === line.version && line.sync.status === 'error' &&
      line.sync.attempts === 3 && line.sync.error === error) return line;
  return { ...line, sync:{version:line.version,status:'error',attempts:3,error,retryAt:null,syncedAt:null} };
}

function pauseSection(section) {
  if (!section) return section;
  const lines = section.lines.map(pauseInheritedResult);
  return lines.some((line, index) => line !== section.lines[index]) ? { ...section, lines } : section;
}

function closeSection(section, retained) {
  if (!section || !retained.length && !section.lines.length) return section;
  const lines = retained.map(applyBalance);
  const status = lines.length ? 'completed' : section.status;
  if (status === section.status && lines.length === section.lines.length &&
      lines.every((line, index) => line === section.lines[index])) return section;
  return { ...section, status, lines };
}

function applyClosedHistory(sheets, { freezeUnverified = false } = {}) {
  const updated = new Map();
  const mismatched = [];
  for (const [month, manifest] of Object.entries(VERIFIED)) {
    const selected = sheets.filter(sheet => sheet.month === month);
    if (!selected.length) continue;
    const keys = [];
    const counts = { sample:0, review:0 };
    const records = new Set();
    const retained = new Map();
    let valid = true;
    for (const sheet of selected) {
      const sections = { sample:sheet.lines, review:sheet.review?.lines || [] };
      const result = {};
      for (const [scope, lines] of Object.entries(sections)) {
        result[scope] = lines.filter(({ inventory }) => !ABSENT.has(sha256(inventory.recordId)));
        for (const line of result[scope]) {
          const { recordId, quantity } = line.inventory;
          if (records.has(recordId) || !Number.isFinite(quantity) || quantity < 0) valid = false;
          records.add(recordId);
          counts[scope]++;
          keys.push([scope, recordId, sheet.building, String(quantity)]);
        }
      }
      retained.set(sheet, result);
    }
    keys.sort((a, b) => a[0] === b[0] ? (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0) : a[0] < b[0] ? -1 : 1);
    if (!valid || counts.sample !== manifest.sample || counts.review !== manifest.review ||
        sha256(JSON.stringify(keys)) !== manifest.digest) {
      mismatched.push(month);
      if (freezeUnverified) {
        for (const sheet of selected) {
          const sample = pauseSection(sheet);
          const review = pauseSection(sheet.review);
          if (sample !== sheet || review !== sheet.review) updated.set(sheet, { ...sample, review });
        }
      }
      continue;
    }
    for (const [sheet, lines] of retained) {
      const sample = closeSection(sheet, lines.sample);
      const review = closeSection(sheet.review, lines.review);
      if (sample !== sheet || review !== sheet.review) updated.set(sheet, { ...sample, review });
    }
  }
  return { sheets:updated.size ? sheets.map(sheet => updated.get(sheet) || sheet) : sheets, mismatched };
}

module.exports = { applyClosedHistory, closedHistoryMonth, pauseInheritedResult };
