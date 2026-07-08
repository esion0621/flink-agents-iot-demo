# Flink CogniPipe – IoT 设备故障自诊断系统

基于 **Apache Flink**（开源流处理框架）及 **Flink Agents** 设计理念实现的实时 AI Agent 演示项目。结合本地 Ollama 大模型，构建事件驱动型智能诊断管线。

> **注意**：本 Demo 尚处于早期阶段，后续会持续更新优化。欢迎 Star & Watch 关注进展。

---

## 设计理念

本项目遵循 **Flink Agents** 核心范式：

- **事件驱动** – Agent 消费实时告警流，每个事件触发一次完整的推理过程
- **ReAct 推理** – LLM 自主决策：观察(OBSERVE) → 推理(THINK) → 调工具(ACT) → 观察结果(OBSERVE)，循环直至得出结论
- **Tool 编排** – Agent 按需调用外部工具获取信息，模拟真实故障诊断流程
- **Flink 原生融合** – Agent 即 Flink 作业，继承 Checkpoint、容错、状态管理能力

> 与官方 `product-review` demo 的差异：本 demo 在不同业务场景下演示了 **多工具协同 + 深度 ReAct 循环 + 前端可观测**，展示 Flink Agents 在工业 IoT 领域的应用。

---

## 架构总览

<!-- INSERT_IMAGE: docs/architecture.png -->
```
┌──────────┐   POST /api/alerts   ┌──────────────┐   追加写入          ┌──────────────┐   轮询检测(2s)  ┌──────────────┐
│  浏览器   │ ──────────────────▶ │ Spring Boot  │ ────────────────▶ │ alerts_in     │ ──────────────▶ │              │
│ (HTML)   │                     │ (port 8888)  │   告警文件         │ .jsonl        │   PollingSource │   Flink     │
│          │ ◀── WebSocket ────── │              │ ◀──────────────── │              │                │   ReAct     │
│ 实时面板  │                     │  轮询扫描(2s)  │   读取诊断结果      │ diagnosis_out │ ◀────────────── │   Agent     │
└──────────┘                     └──────────────┘                    │ .jsonl        │   立即 flush    │   Job       │
                                                                      └──────────────┘                 └──────────────┘
                                                                                                            │
                                                                                                     调用 Tool(同步)
                                                                                                            │
                                                                                                   ┌────────────────┐
                                                                                                   │  Ollama 本地    │
                                                                                                   │  qwen2:0.5b    │
                                                                                                   │  localhost:11434│
                                                                                                   └────────────────┘
```

<!-- INSERT_IMAGE: docs/web-ui.png -->

## 业务场景

模拟智慧楼宇中 IoT 传感器持续上报异常指标。Agent 收到告警后，像一位值班运维工程师一样：

1. 查阅设备技术规格手册
2. 检查同区域相关传感器，判断是否区域性故障
3. 查询设备维保记录，判断是否超期服役
4. 综合所有证据，做出诊断并决定处置措施

### 处理的告警类型

| 设备类型 | 监控指标 | 典型异常 |
|---------|---------|---------|
| AHU 空调机组 | 振动 / 温度 | 轴承磨损、滤网堵塞 |
| Pump 水泵 | 振动 / 压力 | 叶轮故障、密封泄漏 |
| Chiller 冷冻机 | 压力 / 电流 | 冷媒泄漏、压缩机故障 |

---

## 技术栈

| 组件 | 选型 | 说明 |
|------|------|------|
| 流引擎 | Apache Flink 1.20.0 | 事件驱动 Agent 运行时 |
| LLM | Ollama + qwen2:0.5b | 本地推理，数据不出域，小内存 VM 友好 |
| Agent 模式 | ReAct (Reason + Act) | 自主推理 + Tool 调用循环 |
| HTTP | OkHttp 4.12 | 调用 Ollama OpenAI 兼容 API |
| Web 框架 | Spring Boot 3.3 | REST API + WebSocket |
| 前端 | 纯 HTML/CSS/JS | 零构建依赖 |
| 构建 | Maven 3.9 | JDK 21 |

---

## 项目结构

```
flink-agents-demo/
├── iot-agent-flink/                           # Flink Agent 作业模块
│   ├── pom.xml
│   └── src/main/java/com/example/iot/
│       ├── IoTDiagnosisJob.java               # Flink Job 主入口
│       ├── model/
│       │   ├── IoTAlertEvent.java             # 告警输入事件模型
│       │   └── DiagnosisResult.java           # 诊断输出模型
│       ├── agent/
│       │   ├── Tool.java                      # Tool 抽象接口 (对应 Flink Agents Tool)
│       │   ├── ToolRegistry.java              # Tool 注册中心
│       │   ├── OllamaClient.java              # LLM 客户端 (对应 ChatModel)
│       │   ├── ReActEngine.java               # ReAct 推理引擎核心
│       │   └── PollingFileSource.java         # 轮询式文件数据源
│       ├── tools/
│       │   ├── QueryDeviceSpecsTool.java      # Tool: 查询设备规格参数
│       │   ├── CheckRelatedSensorsTool.java   # Tool: 检查同区域关联传感器
│       │   └── GetMaintenanceHistoryTool.java # Tool: 查询设备维保记录
│       └── util/JsonUtil.java
│
├── iot-agent-web/                             # Spring Boot Web 前端
│   ├── pom.xml
│   └── src/main/java/com/example/web/
│       ├── WebServerApplication.java          # 启动类
│       ├── controller/AlertController.java    # POST /api/alerts, GET /api/history
│       ├── websocket/
│       │   ├── DiagnosisWebSocketHandler.java # WebSocket 实时推送
│       │   └── WebSocketConfig.java
│       ├── service/FileWatchService.java      # 轮询扫描诊断结果文件
│       └── resources/
│           ├── application.yml
│           └── static/index.html              # 单页面前端
│
├── iot-agent-data/                            # 共享数据目录
│   ├── alerts_in.jsonl                        # Agent 消费的告警文件
│   └── diagnosis_out/                         # Agent 输出的诊断结果
│       └── diagnosis_results.jsonl            # 诊断结果 JSONL 文件
│
└── README.md
```

---

## ReAct Agent 推理流程

<!-- INSERT_IMAGE: docs/react-loop.png -->

以一个实际告警为例，展示 Agent 的完整 ReAct 推理链：

```
[INPUT]  AHU-3F-07 振动值 8.7 (阈值 4.5)

[ITER 1] THINK: "振动异常，先查设备规格，了解额定参数"
         ACT:  → query_device_specs("AHU-3F-07")
         OBSERVE: ← {model: FP-102, rated_vibration: 3.0, install: 2023-06}

[ITER 2] THINK: "当前值远超额定值(3.0)，需判断是否区域性故障"
         ACT:  → check_related_sensors("AHU-3F-07")
         OBSERVE: ← {同区域AHU-3F-05/3F-06 均正常, 单点故障}

[ITER 3] THINK: "确认单点故障，查维保记录"
         ACT:  → get_maintenance_history("AHU-3F-07")
         OBSERVE: ← {超保养周期218天, 上次维修有轴承隐患提示}

[OUTPUT] ✅ 诊断: 轴承磨损(超保养周期)
         ✅ 处置: create_work_order, priority=MEDIUM
         证据链: [查规格→查关联→查维保]
```

---

## 快速开始

### 前置条件

- JDK 21
- Maven 3.9+
- Apache Flink 1.20.0（`~/flink-1.20.0/`）
- Ollama 已拉取 `qwen2:0.5b`

```bash
# 拉取模型（如果没有）
ollama pull qwen2:0.5b

# 验证 Ollama 模型可用
curl http://localhost:11434/v1/models
```

### 1. 编译项目

```bash
cd iot-agent-flink
mvn clean package -DskipTests

cd ../iot-agent-web
mvn clean package -DskipTests
```

### 2. 准备数据文件

```bash
# 创建空告警文件（Flink Job 会持续轮询）
touch iot-agent-data/alerts_in.jsonl
mkdir -p iot-agent-data/diagnosis_out
```

### 3. 启动 Web 前端

```bash
cd iot-agent-web
mvn spring-boot:run

# 浏览器打开 http://localhost:8888
```

<!-- INSERT_IMAGE: docs/web-ui-empty.png -->

### 4. 启动 Flink 集群 & 提交作业

```bash
# 启动 Flink
~/flink-1.20.0/bin/start-cluster.sh

# 提交 Agent 作业
~/flink-1.20.0/bin/flink run \
  -c com.example.iot.IoTDiagnosisJob \
  iot-agent-flink/target/iot-agent-flink-1.0-SNAPSHOT.jar

# 查看 Flink Web UI
# http://localhost:8081
```

### 5. 操作演示

1. 在浏览器页面点击 **「快速测试」** 按钮，一次提交 4 条模拟告警
2. 或手动填写表单提交单条告警
3. PollingFileSource 每 2 秒轮询检测新告警 → Agent 开始 ReAct 推理
4. 诊断结果立即写入 `diagnosis_out/diagnosis_results.jsonl`
5. FileWatchService 每 2 秒扫描文件 → WebSocket 推送到前端
6. 点 **「刷新历史」** 可查看所有历史诊断

<!-- INSERT_IMAGE: docs/web-ui-result.png -->

---

## 数据流关键实现细节

### PollingFileSource（代替 FileSource.monitorContinuously）

标准 FileSource 的 `monitorContinuously` 在文件初始为空时，后续追加检测不可靠。因此本项目使用自定义 `PollingFileSource`，用 `RandomAccessFile.seek()` 实现增量读取，每 2 秒轮询，hash 去重。

### Flat File Sink（代替 FileSink）

Flink 标准 `FileSink` 文件写入子目录且延迟提交（依赖滚动策略），不利于前端实时读取。本项目使用自定义 `RichSinkFunction`，每次诊断完成立即 `flush` 到 `diagnosis_results.jsonl`。

### FileWatchService（轮询扫描）

Spring Boot 端的 `FileWatchService` 每 2 秒递归扫描 `diagnosis_out/` 目录树，发现新行通过 WebSocket 推送前端。

---

## API 接口

| Method | Path | 说明 |
|--------|------|------|
| `POST` | `/api/alerts` | 提交单条告警 |
| `POST` | `/api/alerts/batch-test` | 批量提交 4 条模拟告警 |
| `GET` | `/api/history?limit=20` | 查询历史诊断结果 |
| `WS` | `/ws/diagnosis` | WebSocket，实时推送诊断结果 |

### 告警 JSON 格式

```json
{
  "device_id": "AHU-3F-07",
  "device_type": "air_handler",
  "metric": "vibration",
  "value": 8.7,
  "threshold": 4.5,
  "location": "3楼机房"
}
```

### 诊断结果 JSON 格式

```json
{
  "device_id": "AHU-3F-07",
  "root_cause": "轴承磨损，设备已超保养周期218天",
  "action": "create_work_order",
  "priority": "MEDIUM",
  "summary": "建议立即创建预防性维护工单，安排工程师检查轴承并执行保养",
  "evidence": [
    "CALL query_device_specs → 额定振动3.0，当前8.7超标",
    "CALL check_related_sensors → 同区域设备正常，确认单点故障",
    "CALL get_maintenance_history → 超保养周期218天"
  ]
}
```

---

## JDK 21 兼容

如果 Flink 启动时报 `InaccessibleObjectException`，在 `~/flink-1.20.0/conf/flink-conf.yaml` 中添加：

```yaml
env.java.opts.all: --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED
```

---

## 与 Flink Agents 官方示例的对比

| 维度 | 官方 product-review | 本项目 IoT Diagnosis |
|------|---------------------|---------------------|
| 业务领域 | 电商评论分析 | 工业 IoT 故障诊断 |
| Agent 类型 | ReActAgent / WorkflowAgent | ReActAgent |
| Tool 数量 | 1 个 | 3 个 |
| ReAct 循环深度 | 1-2 轮 | 3-4 轮 |
| 决策空间 | 二元（是否通知物流） | 多级（维修工单 / 紧急升级 / 仅监控） |
| 输出 | 评分 + 原因列表 | 结构化诊断报告（根因+证据链+处置） |
| 前端 | 无 | Spring Boot + WebSocket 实时面板 |
| 数据源 | FileSource.monitorContinuously | PollingFileSource（自定义轮询） |
| 结果输出 | FileSink | 自定义 RichSinkFunction（立即 flush） |
| LLM | 云端 API | 本地 Ollama qwen2:0.5b (数据不出域) |

---

## 核心代码说明

### Tool 抽象

```java
// 对应 Flink Agents 的 @Tool 装饰器
public interface Tool {
    String name();          // LLM 用此标识选择工具
    String description();   // 注入到 System Prompt 中
    String execute(Map<String, Object> params);  // 工具执行逻辑
}
```

### ReAct Engine

```java
// 对应 Flink Agents 的 ReActAgent 运行时
for (int iter = 1; iter <= MAX_ITERATIONS; iter++) {
    String response = llm.chat(systemPrompt, conversationHistory);
    Action action = parseResponse(response);  // tool_call 或 final_answer
    if ("final_answer".equals(action.type)) break;
    String toolResult = toolRegistry.get(action.tool).execute(action.input);
    conversationHistory.add("Tool result: " + toolResult);
}
```

### PollingFileSource

```java
// 每 2 秒轮询文件，RandomAccessFile.seek() 读取增量行
public void run(SourceContext<String> ctx) throws Exception {
    while (running) {
        readNewLines(ctx);
        Thread.sleep(2000);
    }
}
```

---

## 环境适配

如果项目目录或模型名不同，需要修改以下常量：

| 文件 | 常量 | 当前值 | 说明 |
|------|------|--------|------|
| `IoTDiagnosisJob.java:47` | `DATA_BASE` | `/home/flink/flink-agents-demo/iot-agent-data` | 共享数据目录绝对路径 |
| `IoTDiagnosisJob.java:53` | `OLLAMA_MODEL` | `qwen2:0.5b` | Ollama 模型名 |
| `IoTDiagnosisJob.java:52` | `OLLAMA_BASE_URL` | `http://localhost:11434/v1` | Ollama 服务地址 |
| `AlertController.java:27` | `DATA_DIR` | `/home/flink/flink-agents-demo/iot-agent-data` | 同上 |
| `FileWatchService.java:29` | `OUTPUT_DIR` | `/home/flink/flink-agents-demo/iot-agent-data/diagnosis_out` | 诊断输出目录 |
| `application.yml` | `server.port` | `8888` | Web 服务端口 |

```bash
# 确认 Ollama 模型名（可能与上述不同，以实际为准）
ollama list
```

---

## License

MIT

