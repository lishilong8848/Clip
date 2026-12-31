# 灯塔库存盘点本机引擎

盘点规则、账本、生成任务、批量确认和撤销、照片水印、结果回写及提醒在灯塔运行。首次发布包源自 173000，后续在本目录的 `development/src` 编辑及重建。灯塔绑定代码处理宿主授权、回环 HTTP、独立持久目录、能力开关和原生页面链接。

## 宿主启动

1. `unpack_runtime.py <engine-runtime-win64.zip> <SHA256> <私有缓存目录>` 校验与解包。SHA-256 由随包的 `runtime-bundle-proof.json` 提供。缓存名绑定内容摘要，更新时使用新的内容目录。便携整包和补丁仅包含 `engine.cjs`、`ledger_authority.cjs`、`fixture.cjs`、`reminder_authority.py`、`stocktake_authority.py`、`unpack_runtime.py`、运行时 ZIP 和摘要 JSON。其余构建和验收文件放在灯塔源码管理目录。
2. Windows 启动 `<解包目录>/node.exe <本目录>/engine.cjs`，把 `STOCKTAKE_ENGINE_RUNTIME` 指向解包目录。其他系统以同版本受信 Node 执行相同 JavaScript，原生 Chromium 和中文字体按宿主部署并验收。将子进程 stdout 的 `{"ready":true,"port":...}` 作为服务就绪记录。宿主必须持有管道 stdin 并设 `STOCKTAKE_ENGINE_SUPERVISED=1`。关闭 stdin 请求有序退出，等待 stdout 的 `{"stopped":true}` 及进程退出。
3. 设置 `STOCKTAKE_ENGINE_PORT=0`，由系统分配仅监听 `127.0.0.1` 的端口。`STOCKTAKE_ENGINE_KEY` 是宿主启动时生成的 32 字节随机数的小写十六进制表示。`STOCKTAKE_ENGINE_STORE` 指向目标私有持久目录中的 `inventory-stocktake-ledger.json`。图片按原约定存入同级的 `inventory-stocktake-photos/`。
4. 宿主从灯塔会话核验身份和页面权限，再将业务请求转发给子进程。仅转发本目录列出的 API。调用时覆盖 `Authorization: Bearer <STOCKTAKE_ENGINE_KEY>` 和 `X-Stocktake-Principal`。后一项是 UTF-8 的 `{ "principal": {...}, "actor": "..." }` 再作 base64url 编码，全部由宿主写入。禁止从浏览器透传任何内部认证头或权限对象。

`principal` 至少有 `role`、稳定 `accountId`、`purchaseBuilding`（可为 `null`），楼栋限制由 `buildings` 提供。可提供 `displayName`、`authorizationVersion`、`specialties` 和相同结构的 `effectiveAuthorization`。适用管理员、库房管理员、楼栋管理员和已授予盘点权限的专业主体系。引擎按账号、楼栋、专业、操作和当前任务核验。`actor` 可省略，此时由账号键生成稳定摘要。若要核对旧系统已受理请求，需要宿主提供该操作原认证身份绑定，禁止重放失败单自动推断。浏览器的 `scope=focus` 仅用于灯塔页面，业务 HTTP 和存储沿用 `sample`、`review`。

| 方法 | 端点 | 返回或权限 |
| --- | --- | --- |
| GET | `/health` | 仅内部认证；返回模式与冻结版本 |
| GET | `/api/inventory-management/stocktake/overview` | `month`，楼栋范围、生成状态 |
| GET | 同前缀 `sheet`、`export` | `month`、`building`、`scope`，台账快照；未生成 `200` 空响应，导出另有权限 |
| GET | 同前缀 `people` | `query`、`limit`，在职身份 |
| GET | 同前缀 `photo` | `month`、`building`、`recordId`、`scope=sample`、`id`、`variant`，流转带水印 JPEG |
| GET | 同前缀 `bulk-status`、`sync-status` | 楼栋范围及原任务所有者核验，当前同步状态 |
| POST | 同前缀 `generate`、`bulk-confirm`、`retry-sync` | `202`，用同一请求 ID 查原任务 |
| POST | 同前缀 `start`、`draft`、`confirm`、`refresh-line`、`complete`、`bulk-undo` | 使用原业务字段和预期版本，保留整条回执和原 201 兼容 |
| POST | 同前缀 `photo` | multipart，字段 `month`、`building`、`recordId`、`scope`、`source`、`clientMutationId` 和 `file` |

## 运行边界

正式模式按飞书库存台账记录 ID 更新当月未完成清单。打开页面后每 10 秒读取当前范围的待盘条目，切回页面时也会刷新。后台启动约 5 秒后首次核对，之后每轮完成约 60 秒后再扫描，用于发现新入账的库存和核实已删除记录。新增物资进入本楼尚未完成的库存核盘，不重抽本月样本。无权限、读取失败和空数量不作为零库存，只有明确删除且再次按 ID 核实的未填写条目可以移出。

已确认条目和历史月份保留原盘点快照。已填实盘的单位改变时保留原数和原单位，按当前单位重新填写后方可确认。管理员盘平跳过已有草稿和这些未重填的条目。清单更新后，旧批次须先查询原回执，只有原批次明确失败且未确认任何条目时才解除过期请求。

盘点账本的写入、读取和启动核验使用同一 128 MiB 上限。升级保留历史账本、已确认记录及原批次回执。账本超过 32 MiB 后，回滚至更早版本前须检查旧版容量限制。

库存读取、人员查询、结果回写和提醒共用灯塔 Qt 当前配置的飞书应用。宿主启动子进程时传入这一组凭据。库房多维表、人员表和结果表的标识只用于定位数据。主应用配置缺失时，正式盘点等待灯塔配置恢复。

- `STOCKTAKE_ENGINE_MODE=fixture` 使用合成库存及人员。`readonly` 提供快照预览。`active` 使用灯塔飞书应用和已授权楼栋办理。正式灯塔启用真实写入后，由宿主按已验证的部署主机选择 `active`，沿用原来接入的盘点数据目录；其它实例默认只读。
- 正式灯塔由宿主提供库存、入库、出库、人员和结果表的默认绑定。结果同步由 `STOCKTAKE_ENGINE_RESULT_SYNC` 控制，正式写入模式默认启用自动生成和提醒，可分别设置 `STOCKTAKE_ENGINE_AUTO_GENERATE=false` 或 `STOCKTAKE_ENGINE_REMINDERS=false` 关闭。接管时在私有数据目录归档原快照，原平台未完成的任务和投递回执保留供核查，只有灯塔实际接单形成的新任务进入工作队列。
- 每月 15 日北京时间 09:00 起生成本月清单并通知库房责任人。25 日 09:00 起只对未完成楼栋提醒库房责任人和本楼主管，按账号去重。服务恢复后按当月当前阶段补执行，进入升级阶段后不补发首轮提醒。
- 有生成清单权限的人员可在库存盘点页选择「发送盘点通知」，选一个或多个授权楼栋，确认后仅通知库房责任人。只处理当月已有的未完成任务，按楼栋显示结果。重试沿用原请求标识，新的手动通知与定时批次独立。
- 默认从库存多维表「配置楼栋负责人」按「楼栋」读取「库房责任人员」，可用 `STOCKTAKE_ENGINE_NOTICE_RESPONSIBILITIES` 指向灯塔运维维护的私有责任人文件，格式为 `{"appId":"cli_...","warehouseResponsibleByBuilding":{"A楼":["ou_..."]}}`。宿主每约 30 秒调用 `refresh_reminder_roster(auth, seed_path, snapshot_path, app_id)`，仅为名单中通过校验的账号生成提醒。查看资格接受旧模块 `inventory_stocktake` 或新仅读模块 `inventory_stocktake_read`，同时核对当前应用、在职状态及显式楼栋授权（含 ALL）。只有 `inventory_stocktake_manage` 的账号没有提醒资格。仅有 CAMPUS 不授予具体楼栋；工程师须有可识别的专业，提醒数量、未确认数量和链接由其可见盘点项决定。把私有快照路径传入子进程的 `STOCKTAKE_ENGINE_NOTICE_PRINCIPALS`。快照 70 秒过期。配置缺失、撤权及应用身份不一致时，提醒按待配置或待核对处理，页面仍可办理盘点。目标 `STOCKTAKE_ENGINE_PUBLIC_URL` 必须是 HTTPS 公开入口。提醒深链为 `/stocktake?scope=focus|review&month=YYYY-MM&building=楼栋&filter=pending`。
- 飞书应用需要明确的库房三表配置和在职人员 Base/Wiki 及表绑定，也可使用同源的合法链接。人员配置采用 `FEISHU_ACTIVE_EMPLOYEE_*`，兼容原 `FEISHU_PERSONNEL_MOVEMENT_*`、`FEISHU_ORG_*`、`FEISHU_ORGANIZATION_*` 别名。权限快照、账号、真实数据与照片留在私有持久目录。新照片依赖宿主 Chromium/Edge 和可渲染中文的字体。
- 同一台机器上的同一实际账本路径只能启动一个写实例。Windows 以独占命名管道实现，Linux 使用抽象本地 socket。进程异常终止也会由操作系统释放。启动另一个实例前必须完成旧进程退出；跨主机不要把同一账本通过网络共享同时写入。

## 历史接管与本机任务恢复

正常运行 `package_portable.py` 时，打包机从当前 Windows 账号的 `.nantong-private/stocktake-handoffs/stocktake-c39c505cfa681c8c/inventory-stocktake-ledger.json` 读取已核验原件，将加密快照随更新发布。正式灯塔更新重启后，只读服务核对本机是否为公网配置指定的部署主机，再用已配置的灯塔飞书应用凭据解封。使用与打包机一致的应用凭据，用户打开页面即可按权限查看盘点历史。

2026-10、2026-11 的历史盘平结果按已经回读的飞书月度数据核对库存条目 ID、盘点类型、原楼栋和台账数量。账本启用办理时通过原写入围栏一次落账，只读实例在读取时展示相同结果。原始快照继续保留，历史校正不会触发结果回推。

自动接入校验文件大小和 SHA-256，仅接受停写原件。该批次涵盖 2026 年 10 至 12 月，两类盘点各 21 张，无照片附件。已有账本时沿用原路径。首次接入的历史位于灯塔运行账号的 LocalAppData/ClipFlow/stocktake-history，由应用继续按楼栋和专业限制访问。需要从单独的私有交接目录接入时，正式机可以通过 `STOCKTAKE_HISTORY_SOURCE` 指定原始账本绝对路径。

取得独占写锁后，引擎先核查账本是否属于此安装、此账本路径、此模式及当前飞书应用。Windows 正式模式的检查点位于当前宿主用户的 LocalAppData/ClipFlow/stocktake-local-authority，须由宿主保护，禁止随外来账本复制或覆盖。检查点只有在全新账本上自动建立。每次持久事务先登记候选 SHA-256，再使用账本原有的原子替换，成功后提交检查点。若在两次提交之间中断，重启比较实际字节，只有前一已提交状态或该事务的候选状态可以继续。

本机新受理的生成、批量确认在同一账本事务中记录任务 ID、原变更号、受理账号或内置调度身份、授权快照摘要、月份、楼栋和请求预期版本。宿主提供授权版本号时一并保留。批量任务保留原明细版本和专业授权快照。检查点验证受理时的授权与数据完整性；恢复不会从姓名推导身份，也不会将旧身份重新授予当前人员。

既有账本缺少本安装检查点、路径或应用变化、内容被替换或回退时，历史文件不变，按只读方式提供查询。所有写请求被拒绝，批量、生成、结果同步和提醒均不启动。就绪回执的 `mode` 表示宿主请求的模式，`effectiveMode` 为实际能力，降级原因为 `readOnlyReason=unverified-ledger`。内部 `/health` 的 `mode` 也返回实际模式。已核对的迁移需要另行建立可信交接；本引擎不提供对现有历史账本补发本机凭证的开关。

## 灯塔源码重建

在 `development/src/server/modules/inventory-management` 修改业务。相对依赖与共享接口保留在同一源码闭包，`development/package-lock.json` 锁定编译与运行依赖。构建过程复用原部署的 TypeScript 选项，生成仅含引擎入口实际调用的闭包，曾迁移的源码 SHA 可在 `development/frozen-source-provenance.json` 核查。以下命令只用灯塔仓库与标准工具。

```powershell
Set-Location .\development
npm ci --ignore-scripts --no-audit --no-fund
npm run build -- ..\.stocktake-runtime-test ..\.stocktake-runtime-test.zip
Set-Location ..
$proof = Get-Content .\.stocktake-runtime-test.proof.json -Raw | ConvertFrom-Json
$env:STOCKTAKE_ENGINE_RUNTIME = (python .\unpack_runtime.py .\.stocktake-runtime-test.zip $proof.sha256 .\.stocktake-runtime-cache).Trim()
& "$env:STOCKTAKE_ENGINE_RUNTIME/node.exe" .\verify_engine.cjs --graceful-only
& "$env:STOCKTAKE_ENGINE_RUNTIME/node.exe" .\verify_takeover.cjs
python .\verify_reminder_authority.py --runtime "$env:STOCKTAKE_ENGINE_RUNTIME"
```

开发检查通过后，由发布流程同时更新 `engine-runtime-win64.zip` 和 `runtime-bundle-proof.json`。摘要文件的 `archive` 应与发布包名一致。原始 173000 内包提取入口仍可用于追溯历史发布物。独立合成测试核查启动及楼栋权限、生成与重复请求、水印图片、逐行及批量确认、撤销还原草稿、重启历史、只读访问、退出交接，以及责任人变更、撤权、配置缺失、应用变化和鉴权失败。
