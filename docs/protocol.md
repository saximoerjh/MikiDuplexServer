# MikiClient 联调协议

字段以本仓库的 [FastAPI 路由](../miki_duplex/api/app.py)和 [RoomEvents](../miki_duplex/room/events.py) 实现为准。

## HTTPS 通话控制

每次携带 `Authorization: Bearer <设备凭证>`。服务端把凭证映射为账号、设备和时区。客户端不得上传 owner、设备身份、模型选择或房间名。请勿记录 Authorization、入房 JWT 或原始响应。

| 请求 | 调用时机与参数 |
| --- | --- |
| `POST /v1/calls` | 建话。无请求体，带唯一 `Idempotency-Key` 请求头，最长 128 字符。网络重试沿用同一键。用户重拨换新键 |
| `GET /v1/calls` | 查看本账号的活动通话，返回通话 ID、阶段、当前绑定版本。新电脑由此发现通话，读取不会接管 |
| `GET /v1/calls/{id}` | 确认通话状态。获准的设备可以取得新票。已有连接无需因原始票据到期反复查询 |
| `POST /v1/calls/{id}/join` | 用户点击接管后发 `{"takeover":true,"expected_binding_epoch":1}`。候选携带自己的短期票连接，不发轨，不读业务内容 |
| `DELETE /v1/calls/{id}?binding_epoch=2` | 当前端挂断，先停本地收发。旧端不能挂断已接管的通话 |

建话成功返回示例。字段内容为示意值。

```json
{
  "call_id": "c1",
  "binding_epoch": 1,
  "phase": "connecting",
  "url": "wss://rtc.example.test",
  "room": "call-c1",
  "identity": "pc-a",
  "agent_identity": "miki-c1",
  "token": "<short-lived>",
  "expires_in": 45
}
```

- `dispatching` 表示尚未确认派发，限频重取同一通话。没有票据时不连接。确认后 `connecting` 或 `active` 且有票即可入房，进入房间和作业准备并行。首票可能没有 `lease_epoch`，由已核验的 Agent 在该房间发出的首条 `call.state` 或经 HTTPS 再核验建立基线。
- `candidate` 返回候选的新版本号和禁收发的票。期间旧端照常通话。切换未决阶段包含 `isolating`、`isolated`、`committed` 和 `activating`。开通后客户端根据服务器下发的新权限及身份切换到当前端。遇到断线，先用 HTTPS 核对身份和当前版本。旧端不再自动连接。
- 挂断成功时 DELETE 仅返回 `{"phase":"closed"}`。查询已关闭通话的详情时，`reason="hangup"` 对应 `redial=false`，直接结束。其他关闭原因返回 `redial=true`，提示用户重拨。登录失败为 401，账号不可见或通话记录丢失为 404，绑定或并发冲突为 409，参数错误为 422，容量不足为 429。不要把重连变成一次新的 join。

## LiveKit 通道

入房前登记处理器。只处理当前房间中 SDK 确认来自 `agent_identity` 的消息。发送者缺失时丢弃并按需补快照。每次连接分配本地代次，旧 RPC 返回时再核对。所有业务事件均带 `call_id`、`lease_epoch`、`binding_epoch` 和 `type`。先比范围，再比序号。

| 通道 | 字段与处理 |
| --- | --- |
| 定向数据包 `miki.events` | UTF-8 JSON，可靠发送，只有短时 `avatar.cue` 可丢弃 |
| 定向文本流 `miki.caption` | 正文为文本增量。attributes 全是字符串，含范围、`type=caption`、`side=user/miki`、`turn_id` 或 `utterance_id`、`fragment`。按目标和数字片段序号合并 |
| RPC `miki.get_state` | 指定 Agent 身份，发送 `{}`。返回当前媒体和任务状态。只读，不返回天气结果、历史字幕或可执行命令。非当前端返回空对象或由 RTC 拒绝。大小上限按 UTF-8 为 15 KiB |
| 远端音轨 | 只订阅弥希的音轨。输出轨在接管时更换，核对 SDK 轨道与实际播放权限 |
| 麦克风 | 先设置本地订阅权限，关闭 allow_all_participants，只允许 `agent_identity`。获准后以 SOURCE_MICROPHONE 发布，换轨先撤旧轨。启用回声消除 |

`call.state` 用独立的 `media_seq`。只有 `output_subscribed` 且本地确实能播放才显示可听。只有 `input_subscribed` 且 `input_track_sid` 等于本地已授权、正在采集且未静音的轨道才显示可说。两者可以独立变化。轨道丢失立即清空对应就绪提示。准备切换时旧端可能收到 `call.handoff`，无需批准。

`task.updated` 带 `task_seq` 和 task。用 query_ref 定位行，按 version 与 task_id 拒绝旧版本。succeeded 表示结果可用，delivery 表示放行进度。finished 只证明服务器播放流程结束。缺号时暂存后续增量，拉取快照，丢弃不高于快照的任务事件，按连续序号重放状态。媒体另比 media_seq。快照不使任务重跑。truncated 为真时不推断未列出的任务已撤销。

```json
{
  "call_id": "c1",
  "lease_epoch": 1,
  "binding_epoch": 2,
  "media": {"media_seq": 5, "input_subscribed": false, "input_track_sid": "", "output_subscribed": true},
  "task_seq": 9,
  "tasks": [{"query_ref":"q1","task_id":"t2","version":2,"state":"succeeded","delivery":"pending"}],
  "truncated": false
}
```

`speech.started` 和 `speech.ended` 关联 utterance_id。收到 `speech.failed` 提示本轮未播完。客户端按实际播放音量驱动口型。暂停、静音、断线或换机时归零。动作 `avatar.cue` 带 `target={target_kind,target_id}`、seq、expression、gesture、intensity 和剩余 ttl_ms。turn 和 utterance 各自去重。取消 `avatar.cancel` 优先，先到也要记住，迟到的提示不执行。只在当前播放对应关系明确时映射本地资源，重连不补做动作。

使用天气时在客户端标注 [Open-Meteo](https://open-meteo.com/) 和 [GeoNames](https://www.geonames.org/)，说明数据经过中文摘要转换。部署前按[服务条件](https://open-meteo.com/en/terms)确认授权和配额。

## 服务端参数

| 项目 | 首版取值 |
| --- | --- |
| 派发 | 一次具名派发，异常按原房间、Agent 名称和关联值核对。45 秒内未领取就关房 |
| 作业 | 15 秒租期，正常每 4 秒串行续租。按发出时间计算并扣 750 毫秒余量。有效作业内 lease_epoch 固定为 1 |
| 接管 | 候选到场窗口 20 秒，开始隔离后共 12 秒。RTC 旧端离房通知最多等 6 秒。授权不明、旧身份回流则关房 |
| 上限 | 每个账号同时 4 通，控制进程最多 4096 条记录，关闭后保留 300 秒。每通最多 64 个查询引用、1024 个请求指纹，3 个并发查询，8 个回传名额 |
| 天气 | 工作超时 15 秒，缓存 10 分钟，每个作业每分钟最多 20 次上游 HTTP 请求，遵守 429 冷却。共享供应商账号的总配额另由部署方限制 |
| 打断 | 初始持续人声 500 毫秒，纯短附和 350 毫秒以内，后续等待 400 毫秒，误停恢复超时 2 秒 |

这些数值是当前实现的初值。语音阈值、用户等待体验及配额都需按实际运行验证。
