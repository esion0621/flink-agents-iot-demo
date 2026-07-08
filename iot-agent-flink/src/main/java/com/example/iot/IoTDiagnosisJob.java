package com.example.iot;

import com.example.iot.agent.OllamaClient;
import com.example.iot.agent.PollingFileSource;
import com.example.iot.agent.ReActEngine;
import com.example.iot.agent.ToolRegistry;
import com.example.iot.model.DiagnosisResult;
import com.example.iot.model.IoTAlertEvent;
import com.example.iot.tools.CheckRelatedSensorsTool;
import com.example.iot.tools.GetMaintenanceHistoryTool;
import com.example.iot.tools.QueryDeviceSpecsTool;
import com.example.iot.util.JsonUtil;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

/**
 * IoT 设备故障自诊断 Flink Agent 作业。
 * <p>
 * 对应 Flink Agents 中的 Agent Job 主程序。
 * 从共享数据目录读取告警事件，经 ReAct Agent 推理后输出诊断结果。
 * <p>
 * 提交方式（需先 start-cluster）：
 * <pre>
 * flink run -c com.example.iot.IoTDiagnosisJob target/iot-agent-flink-1.0-SNAPSHOT.jar
 * </pre>
 */
public class IoTDiagnosisJob {

    private static final Logger LOG = LoggerFactory.getLogger(IoTDiagnosisJob.class);

    // 共享数据目录路径 — 与 Web 服务共用的读写文件
    // 如果项目放在其他目录，修改 DATA_BASE 为实际路径即可
    private static final String DATA_BASE = "/home/flink/flink-agents-demo/iot-agent-data";
    private static final String INPUT_FILE = DATA_BASE + "/alerts_in.jsonl";
    private static final String OUTPUT_DIR = DATA_BASE + "/diagnosis_out";

    // Ollama 配置 — 如果模型名不同，这里修改
    private static final String OLLAMA_BASE_URL = "http://localhost:11434/v1";
    private static final String OLLAMA_MODEL = "qwen2:0.5b";

    public static void main(String[] args) throws Exception {
        LOG.info("============================================================");
        LOG.info("  IoT Agent Flink Job Starting...");
        LOG.info("  Input:  {}", INPUT_FILE);
        LOG.info("  Output: {}", OUTPUT_DIR);
        LOG.info("  LLM:    {} @ {}", OLLAMA_MODEL, OLLAMA_BASE_URL);
        LOG.info("============================================================");

        // ========== 1. Flink 环境 ==========
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);  // 单并行度适合演示

        // ========== 2. 预构建 System Prompt（纯字符串，可序列化）==========
        ToolRegistry toolRegistryForPrompt = new ToolRegistry()
                .register(new QueryDeviceSpecsTool())
                .register(new CheckRelatedSensorsTool())
                .register(new GetMaintenanceHistoryTool());
        String systemPrompt = buildSystemPrompt(toolRegistryForPrompt);

        // ========== 3. 数据源：轮询式文件源，每 2 秒检测新行 ==========
        DataStream<String> rawLines = env
                .addSource(new PollingFileSource(INPUT_FILE))
                .name("iot-alert-source");

        // ========== 4. 解析 JSON → IoTAlertEvent，跳过空行 ==========
        DataStream<IoTAlertEvent> alertStream = rawLines
                .filter(line -> line != null && !line.trim().isEmpty())
                .map(line -> {
                    try {
                        return JsonUtil.fromJson(line.trim(), IoTAlertEvent.class);
                    } catch (Exception e) {
                        LOG.warn("Failed to parse input line: {}", line, e);
                        return null;
                    }
                })
                .filter(event -> event != null)
                .name("json-parser");

        // ========== 5. ReAct Agent 推理 —— RichMapFunction 在 open() 中初始化引擎 ==========
        DataStream<DiagnosisResult> diagnosisStream = alertStream
                .map(new RichMapFunction<IoTAlertEvent, DiagnosisResult>() {

                    private transient ReActEngine reactEngine;

                    @Override
                    public void open(Configuration parameters) {
                        OllamaClient llm = new OllamaClient(OLLAMA_BASE_URL, OLLAMA_MODEL, 300);
                        ToolRegistry tools = new ToolRegistry()
                                .register(new QueryDeviceSpecsTool())
                                .register(new CheckRelatedSensorsTool())
                                .register(new GetMaintenanceHistoryTool());
                        this.reactEngine = new ReActEngine(llm, tools, systemPrompt);
                    }

                    @Override
                    public DiagnosisResult map(IoTAlertEvent event) throws Exception {
                        LOG.info("Processing alert: {}", event);
                        try {
                            DiagnosisResult result = reactEngine.diagnose(event);
                            LOG.info("Diagnosis complete: device={}, action={}, priority={}, cause={}",
                                    result.getDeviceId(), result.getAction(),
                                    result.getPriority(), result.getRootCause());
                            return result;
                        } catch (Exception e) {
                            LOG.error("Diagnosis failed for {}", event.getDeviceId(), e);
                            return new DiagnosisResult(
                                    event.getDeviceId(), "ReAct engine error: " + e.getMessage(),
                                    "escalate", "HIGH",
                                    "Agent internal error, manual review required",
                                    java.util.Collections.emptyList());
                        }
                    }
                })
                .name("react-agent");

        // ========== 6. 输出为 JSON 行 ==========
        DataStream<String> jsonOutput = diagnosisStream
                .map(JsonUtil::toJson)
                .name("json-serializer");

        // 自定义 Sink：每条结果立即追加写入 flat JSONL 文件
        String outputFile = OUTPUT_DIR + "/diagnosis_results.jsonl";
        jsonOutput.addSink(new RichSinkFunction<String>() {

            @Override
            public void open(Configuration parameters) throws Exception {
                java.nio.file.Path dir = Paths.get(OUTPUT_DIR);
                Files.createDirectories(dir);
            }

            @Override
            public void invoke(String value) throws Exception {
                Files.writeString(
                        Paths.get(outputFile),
                        value + System.lineSeparator(),
                        StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                LOG.info("Sink wrote: {}", value.length() > 80 ? value.substring(0, 80) + "..." : value);
            }
        }).name("flat-file-sink");

        // 同时打印到控制台（Flink TaskManager stdout）
        jsonOutput.print().name("console-print");

        // ========== 7. 执行 ==========
        env.execute("IoT Diagnosis ReAct Agent");
    }

    /** 构建 System Prompt，注入工具列表（精简版，适配小模型） */
    private static String buildSystemPrompt(ToolRegistry toolRegistry) {
        return """
                You are an IoT diagnosis agent. Analyze sensor alerts and determine root cause.

                Available tools:
                %s

                Output ONLY valid JSON, no other text. Use one of these two formats:

                To use a tool:
                {"type":"tool_call","tool":"TNAME","input":{"device_id":"ID"},"thought":"reason"}

                Final diagnosis:
                {"type":"final_answer","root_cause":"cause","diagnosis_action":"create_work_order/escalate/monitor_only","priority":"HIGH/MEDIUM/LOW","summary":"text","evidence":["step1"],"thought":"reason"}

                Decision: safety threat=escalate+HIGH, repairable=create_work_order+MEDIUM, noise=monitor_only+LOW.
                """.formatted(toolRegistry.buildToolsDescription());
    }
}

