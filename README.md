# MikiDuplexServer

弥希（Miki）的桌面语音通话服务端。用户可以在弥希说话时插话，也可以一边等天气查询，一边继续聊天。FastAPI 管理通话和设备接管，LiveKit worker 在每个房间运行一份语音会话。

[运行与测试](#运行与测试) · [桌面接入协议](docs/protocol.md) · [服务架构](docs/plan.md) · [实测与复现](docs/verification.md) · [开发期评审](docs/reviews.md)

## 一通四轮对话

2026 年 12 月 27 日，同机 LiveKit 实房。测试客户端将合成语音按 20 ms 分帧发到麦克风轨道。服务端用 Qwen3-ASR-0.6B 识别、豆包 Seed Character 260628 对话、Breeze TTS 2 配合 Miki-BV2-LoRA 合成。下表按用户脚本和弥希字幕整理，时间取每段音轨的第一处有效声音。

![四轮对话时间轴，上图为用户和弥希的音量及天气任务，下图放大插话后原回复停止和报时开始的过程](docs/images/call-timeline.svg)

| 用户发言 | 弥希回复 |
| --- | --- |
| **0.75 s**　哈哈，我通过了面试！ | **3.90 s**　哇，恭喜你呀！接下来有什么打算，是准备入职还是先庆祝一下？ |
| **9.76 s**　谢谢弥希！顺便帮我查一下浙江杭州明天的天气吧，我想出去逛逛。 | **17.52 s**　好，我帮你查一下。<br>**20.44 s**　杭州，12 月 28 日，晴，−1.6 到 11 摄氏度，最高降水概率百分之 0。 |
| **28.40 s**　那你给我推荐几个杭州西湖附近好玩的地方吧，可以多说几个。 | **34.71 s**　杭州西湖周边好玩的地方还挺……（被打断） |
| **36.84 s**　等等，先不用说了，现在几点钟呀？ | **41.59 s**　2026 年 12 月 27 日，星期日，10 点 32 分（Asia/Shanghai）。 |

从建话到双向媒体就绪用了 1.397 秒，图中从就绪时开始计时。天气任务运行了 3.075 秒，期间弥希先出声回应。用户说“等等”后 500 毫秒，客户端收到的原回复音频已停。报时结束后，客户端在 47.541 秒收到关房确认。

[查看事件明细和计时口径](docs/verification.md#四轮实房记录)。天气为当次 [Open-Meteo](https://open-meteo.com/) 预报的中文摘要，地名来自 [GeoNames](https://www.geonames.org/)。同机数据不含跨机网络和实体声卡延迟。

## 代码组织

桌面端先向控制服务申请入房票据。房间作业订阅当前设备的麦克风，调用模型和工具，再将音频、字幕与动作提示发回桌面端。公共配置在 [`config.py`](miki_duplex/config.py)，测试与联调脚本在 [`tests/`](tests/)。

| 模块 | 职责 |
| --- | --- |
| [01 通话控制](miki_duplex/api/) | 校验桌面身份并管理通话生命周期、派发、租约与电脑主动接管。 |
| [02 房间作业](miki_duplex/worker/) | 领取并续租作业，隔离单设备音轨并编排换机时的切换与退出。 |
| [03 语音前台](miki_duplex/runtime/agent.py) | 组织语音识别、对话与合成主循环，过滤短附和并记录内存检查点。 |
| [04 模型适配](miki_duplex/adapters/models.py) | 按建话时固定的别名对接模型网关，负责识别、流式对话与流式合成。 |
| [05 话轮裁决](miki_duplex/runtime/turns.py) | 处理用户插话，让每版有效结果最多主动播报一次并支持按需复述。 |
| [06 异步任务](miki_duplex/runtime/tasks.py) | 管理慢查询的并发、去重、改口后的版本更新与取消，缓存已核验结果。 |
| [07 只读工具](miki_duplex/tools/gateway.py) | 按服务端身份校验权限，提供本地日期时间与城市天气查询摘要。 |
| [08 定向事件](miki_duplex/room/events.py) | 向当前设备发送媒体状态、字幕、任务进度与动作提示，并提供只读快照。 |

首版采用内存状态，仅在有效作业内支持电脑主动接管，作业或租约失效需重拨。跨作业无感恢复与并行模型动作策略留待后续实现。手机端、桌面渲染、客户端口型与独立模型网关部署不属于本仓库。

## 运行与测试

### 先跑本地测试

在仓库根目录使用 Python 3.12 和 [uv](https://docs.astral.sh/uv/)。首次同步需要下载依赖。常规测试使用临时回环服务，无需 GPU、在线密钥或 LiveKit Server。

```bash
uv sync --locked
uv run --frozen ruff format --check miki_duplex tests
uv run --frozen ruff check miki_duplex tests
uv run --frozen python -m unittest discover -s tests -q
```

要验证真实房间，可在 Linux 上准备 [LiveKit Server 1.14.1](https://github.com/livekit/livekit/releases/tag/v1.14.1)，运行以下命令。脚本自行启动临时服务，检查入房、媒体订阅、快照、换机和挂断。[传入 WAV](docs/verification.md#livekit-实房) 可进一步验证音频与字幕。

```bash
uv run --frozen python -m tests.room_smoke --server /path/to/livekit-server
```

### 本机接入真实模型

以下命令仅供同机联调，两个进程临时共用一份 `.env`。分开部署时使用下文的独立配置。

1. 启动 LiveKit Server。同机开发可用 `livekit-server --dev --bind 127.0.0.1`，仅限本地调试。使用匹配的开发凭证，并让回环连接绕过代理。
2. 启动独立的 [MikiPipelineModelServer](https://github.com/saximoerjh/MikiPipelineModelServer)。在**模型网关目录**配置模型和供应商密钥，执行 `uv run --env-file .env python -m miki serve ears chat voice`。默认别名依次对应识别、对话、合成。通话期间保持映射不变。若采用豆包，`ARK_API_KEY` 只放在网关。
3. 回到本仓库，在本地创建配置文件。

```bash
cp -n .env.example .env
chmod 600 .env
```

4. 按照 [配置模板](.env.example) 填好所有空值。两个进程共用 LiveKit 的 URL、API Key、Secret、Agent 名和内部令牌。用 `openssl rand -hex 32` 为 `MIKI_INTERNAL_TOKEN` 和每个设备的 `token` 分别生成独立值。两台电脑用相同 `owner` 和不同 `device` 才能接管。worker 的 `MIKI_API_KEY` 与模型网关一致。
5. 分别在两个终端启动控制服务和 worker。

```bash
uv run --frozen --env-file .env python -m miki_duplex.api
```

```bash
uv run --frozen --env-file .env python -m miki_duplex.worker start
```

控制服务默认监听 `127.0.0.1:8891`，worker 健康端口为 `8892`。桌面端按[接入协议](docs/protocol.md)请求 `POST /v1/calls`，持短期票据加入房间。worker 会检查模型类型和健康状态，`configured` 仅表示已配置，实际调用还需[单独验证](docs/verification.md#对接实际网关与天气)。

### 分进程部署

按 [模板](.env.example) 中的分组分别生成两个文件，权限均设为 `600`。启动命令中的 `--env-file .env` 按下表替换。

| 进程 | 参数 | 保留的配置 |
| --- | --- | --- |
| API | `--env-file .env.api` | Shared 和 API only，含设备映射，不含模型网关密钥 |
| worker | `--env-file .env.worker` | Shared 和 Worker only，含网关密钥，不含设备映射 |

跨机使用时，把 `LIVEKIT_PUBLIC_URL` 设为桌面端可达的 WSS 地址。通过 HTTPS 反向代理访问控制服务，同机代理可保留 `MIKI_API_HOST=127.0.0.1`。若 worker 独立部署，`MIKI_CONTROL_URL`、`LIVEKIT_URL` 和 `MIKI_MODEL_URL` 也应指向它能访问的服务地址。

保留单个 API 进程并关闭热重载。静态设备映射仅供联调。对外部署前接入正式登录系统，限制 `/internal/` 仅供受信任的 worker 访问。请勿在公开 Issue 中粘贴令牌、通话日志或录音。

## 许可

本仓库代码采用 [MIT 许可证](LICENSE)。模型权重、参考音频、音色与角色素材未随仓库分发。使用第三方模型和在线服务前，请核对各自的授权和[天气数据使用条件](https://open-meteo.com/en/terms)。
