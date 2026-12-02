'use strict';

// This adapter exists solely for isolated tests. It has no network methods.
const person = { recordId: 'recFixtureApplicant', openId: 'ou_fixture_member', employeeNo: 'STK1',
  name: '盘点测试员工', building: 'A楼', position: '测试', specialty: '' };

const inventory = ['A楼', 'B楼'].flatMap((building) => [1, 2, 3].map((index) => ({
  recordId: 'recFixtureStock' + building[0] + index, building,
  sku: 'TEST' + index, name: '抽盘测试物品 ' + index,
  primaryCategory: '测试一级', secondaryCategory: '测试二级',
  quantity: index, unit: '台', location: '3F虚构库房-1架', specification: '测试型号',
  brand: '测试品牌', specialty: '配电',
})));

const source = {
  async snapshot(building) {
    const delay = Number(process.env.STOCKTAKE_ENGINE_FIXTURE_DELAY_MS);
    if (Number.isInteger(delay) && delay > 0 && delay <= 1000)
      await new Promise(resolve => setTimeout(resolve, delay));
    const items = inventory.filter(item => !building || item.building === building);
    return { items: structuredClone(items), movements: [] };
  },
  async current(item) {
    const current = inventory.find(record => record.recordId === item.recordId);
    if (!current) throw new Error('合成库存条目不存在');
    return structuredClone(current);
  },
  async currentMany(items) {
    return Promise.all(items.map(item => source.current(item)));
  },
};

const people = {
  async searchApplicants({ query }) {
    return !query || [person.name, person.employeeNo].some(value => value.includes(query)) ? [person] : [];
  },
  async resolveApplicantForBuilding(input) {
    if (!input || input.recordId !== person.recordId || input.openId !== person.openId)
      throw new Error('合成人员不存在');
    return person;
  },
};

module.exports = { person, source, people };
