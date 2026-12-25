# source-monitor — drpy 源检测监控

独立于 drpy-node 的源可用性监控服务：融合 drpy-node 全引擎 T4 接口与
tvbox-lan 可播性分级，补服务端定时调度、SQLite 历史与变化对比。

## 检测机制（判定依据）
检测不自己执行源代码，而是模拟播放器壳子，调用 drpy-node 本机 T4 接口
`http://127.0.0.1:5757/api/<module>?pwd=&do=&extend=`（与壳子请求同一运行时、
同一 ext 参数；catvod 改走 `do=cat`，dr2 为壳端引擎标不支持）。

每步判定（用上游真实返回值串联，不手推 ID）：
1. 首页：无参请求，HTTP 200 且 `class` 分类非空。失败后以 45s 超时重试一次。
2. 分类：`ac=list&t=<首页第一个真实 type_id>&pg=1`（失败试第二个分类），
   `list` 含有效项（过滤 no_data 占位）。
3. 详情：`ac=detail&ids=<分类第一项真实 vod_id>`，返回详情且 `vod_play_url` 非空为可播前提。
4. 搜索：多关键词链依次试（分类真实片名→类型词→斗罗大陆/海贼王/爱），
   任一 `list` 含有效项即通过，全失败隔 1.5s 重试首选词（上游搜索本身抖动）；
   单固定词会误判动漫/盘搜/短剧源。不支持搜索的源不扣分。
5. 播放：`play=<详情第一集地址>&flag=<线路>`，返回 url/jx/parse 任一，
   且直链媒体探活（m3u8 清单/Range 请求）不失败。

分级：详情+播放都通=可播；首页/分类/搜索任一通但链路不完整=半残；
首页（重试后）+分类+搜索全不通=不可用。单步超时 25s、并发 4，
避免慢源被误杀、避免检测本身压垮 drpyS。单轮不可用≠源已死，
面板显示连续失败轮数，多轮连续失败才建议处置。

- 源清单读 drpy-node 本地 `index.json`（在架源，含 ext；pwd 仅内存使用，面板永不回显）
- 检测本身只读；处置由用户在面板勾选决定（见回收站）

## 回收站
不可用源可由用户在面板勾选后移入对应引擎的回收站文件夹，随时可还原：
`py→py_bad`、`js→js_bad`、`php→php_bad`、`catvod→cat_bad`、`js_dr2→js_dr2_old`
（均在 `SPIDER_DIR` 下，缺失的回收站目录自动创建）。

- 只允许移动当前判定为不可用（dead）的源；可播/半残源拒绝移动
- 同一脚本被多个源共用（模板源）时拒绝移动，避免误伤
- 同名冲突加时间戳后缀，绝不覆盖；移动/还原都记入 SQLite `recycle_log`
- 移动后请 drpy-node 重新生成配置（index.json）；即使未刷新，
  面板也按脚本文件实际位置过滤，移入的源立即从在架清单消失、不再参与检测

## 运行
Node >= 22.5（用内置 node:sqlite），零第三方依赖。

```bash
node server.js            # 默认 :5780
pm2 start server.js --name source-monitor
```

环境变量：`PORT` `DRPY_BASE` `INDEX_JSON` `SPIDER_DIR` `DATA_DIR`
`CONCURRENCY`(3) `STEP_TIMEOUT_MS`(25000) `RETRY_TIMEOUT_MS`(45000) `QUICK_INTERVAL_H`(0=关闭定时快速检测)
`FULL_HOUR`(3) `FULL_MINUTE`(30) `MONITOR_TOKEN`

## 定时检测
面板「定时检测」卡片自由设置：开关、每天多个时间点（几点几分）、
周几检测（全选=每天，只选某几天=每周），关掉则不定时检测。
设置存 `data/schedule.json`，默认每天 03:30（FULL_HOUR/FULL_MINUTE 仅作首次默认）。
到点后 10 分钟窗口内触发一次，同一时刻当天只跑一次。

## 访问
首次启动在 `data/token.txt` 生成访问令牌（600 权限）。
用 `http://NAS_IP:5780/?token=<令牌>` 打开一次，之后 Cookie 记住 90 天。
不要把 5780 端口转发到公网。

## 接口
- `GET /api/status` 总览/引擎/趋势/变化
- `GET /api/sources?verdict=&lang=&q=` 源列表
- `GET /api/source/:key/history` 单源历史
- `POST /api/run {mode:"quick"|"full", keys?, limit?}` 手动触发
- `GET/POST /api/schedule {enabled, times:["03:30"], days:[0..6]}` 定时检测设置（0=周日）
- `GET /api/recycle` 回收站列表
- `POST /api/recycle {keys:[...]}` 勾选的不可用源移入回收站
- `POST /api/recycle/restore {items:[{lang,file}]}` 还原
