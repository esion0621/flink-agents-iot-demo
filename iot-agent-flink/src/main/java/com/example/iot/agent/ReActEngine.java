package com.example.iot.agent;

import com.example.iot.model.DiagnosisResult;
import com.example.iot.model.IoTAlertEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;

/**
 * ReAct 推理引擎 —— 实现 observe → think → act → observe 循环。
 * <p>
 * 对应 Flink Agents 中 ReActAgent 的运行时核心。
 * 对每个 IoTAlertEvent 执行完整的 ReAct 循环直到得出最终结论。
 */
public class ReActEngine {

    private static final Logger LOG = LoggerFactory.getLogger(ReActEngine.class);

    private static final int MAX_ITERATIONS = 6;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final OllamaClient llm;
    private final ToolRegistry toolRegistry;
    private final String systemPrompt;

    public ReActEngine(OllamaClient llm, ToolRegistry toolRegistry, String systemPrompt) {
        this.llm = llm;
        this.toolRegistry = toolRegistry;
        this.systemPrompt = systemPrompt;
    }

    /**
     * 对一个告警事件执行完整 ReAct 推理，返回诊断结果。
     */
    public DiagnosisResult diagnose(IoTAlertEvent event) throws IOException {
        List<Map<String, String>> history = new ArrayList<>();
        List<String> evidence = new ArrayList<>();

        // 构建初始 user message
        String userMsg = buildUserMessage(event);
        history.add(Map.of("role", "user", "content", userMsg));

        for (int iteration = 1; iteration <= MAX_ITERATIONS; iteration++) {
            LOG.info("[ReAct ITER {}] device={} | metric={}", iteration, event.getDeviceId(), event.getMetric());

            // 1. 调用 LLM
            List<Map<String, String>> fullMessages = new ArrayList<>();
            fullMessages.add(Map.of("role", "system", "content", systemPrompt));
            fullMessages.addAll(history);

            String llmResponse = llm.chat(fullMessages);
            history.add(Map.of("role", "assistant", "content", llmResponse));
            LOG.info("[ReAct ITER {}] LLM response (first 200 chars): {}", iteration,
                    llmResponse.length() > 200 ? llmResponse.substring(0, 200) + "..." : llmResponse);

            // 2. 解析 LLM 响应
            ReActAction action = parseResponse(llmResponse);
            if (action == null) {
                evidence.add("LLM response parse failed, forcing final answer");
                return buildFallbackResult(event, "LLM response could not be parsed", evidence);
            }

            // 3. 判断是 tool_call 还是 final_answer
            if ("final_answer".equals(action.type)) {
                return buildResult(event, action, evidence);
            }

            if ("tool_call".equals(action.type)) {
                String toolResult = executeTool(action, evidence);
                history.add(Map.of("role", "user", "content",
                        "Tool [" + action.tool + "] result:\n" + toolResult));
                // 继续循环
                continue;
            }

            // 未知 action type
            evidence.add("Unknown action type: " + action.type);
        }

        // 超过最大迭代次数
        LOG.warn("[ReAct] Max iterations reached for device={}", event.getDeviceId());
        return buildFallbackResult(event, "ReAct loop exceeded max iterations", evidence);
    }

    // ==================== 内部方法 ====================

    /** 构建初始 user 消息 */
    private String buildUserMessage(IoTAlertEvent event) {
        return String.format("""
                An IoT sensor alert has been triggered:

                Device ID: %s
                Device Type: %s
                Alert Metric: %s
                Current Value: %.2f
                Threshold: %.2f
                Location: %s

                Analyze this alert step by step. You may call tools to gather more data.
                When you have enough information, output a final diagnosis in JSON format.
                """,
                event.getDeviceId(), event.getDeviceType(), event.getMetric(),
                event.getValue(), event.getThreshold(), event.getLocation());
    }

    /** 解析 LLM 返回，提取 action */
    private ReActAction parseResponse(String rawResponse) {
        try {
            // 尝试从响应中提取 JSON
            String json = extractJson(rawResponse);
            if (json == null) {
                // 如果无法提取 JSON，当作 final_answer 处理
                return new ReActAction("final_answer", "direct",
                        Map.of("summary", rawResponse.trim()), rawResponse.trim());
            }

            JsonNode root = MAPPER.readTree(json);
            String type = root.has("type") ? root.get("type").asText()
                    : root.has("action") ? root.get("action").asText() : "final_answer";

            if ("tool_call".equals(type)) {
                String tool = root.has("tool") ? root.get("tool").asText() : "";
                JsonNode inputNode = root.has("input") ? root.get("input") : MAPPER.createObjectNode();
                @SuppressWarnings("unchecked")
                Map<String, Object> input = MAPPER.convertValue(inputNode, Map.class);
                String thought = root.has("thought") ? root.get("thought").asText() : "";
                return new ReActAction("tool_call", tool, input, thought);
            }

            // final_answer: diagnosis_action 是新 Key，action 是旧 Key 的兼容回退
            Map<String, Object> result = new LinkedHashMap<>();
            if (root.has("root_cause")) result.put("root_cause", root.get("root_cause").asText());
            if (root.has("diagnosis_action")) result.put("action", root.get("diagnosis_action").asText());
            else if (root.has("action") && !"final_answer".equals(root.get("action").asText()))
                result.put("action", root.get("action").asText());
            if (root.has("priority")) result.put("priority", root.get("priority").asText());
            if (root.has("summary")) result.put("summary", root.get("summary").asText());
            if (root.has("evidence") && root.get("evidence").isArray()) {
                List<String> ev = new ArrayList<>();
                root.get("evidence").forEach(n -> ev.add(n.asText()));
                result.put("evidence", ev);
            }
            return new ReActAction("final_answer", "direct", result,
                    root.has("thought") ? root.get("thought").asText() : "");

        } catch (JsonProcessingException e) {
            LOG.warn("[ReAct] Failed to parse LLM response as JSON: {}", rawResponse.substring(0, Math.min(200, rawResponse.length())));
            return new ReActAction("final_answer", "direct",
                    Map.of("summary", rawResponse.trim()), rawResponse.trim());
        }
    }

    /** 从 LLM 文本中提取 JSON 块 */
    private String extractJson(String text) {
        // 优先找 ```json ... ``` 代码块
        int start = text.indexOf("```json");
        if (start != -1) {
            start = text.indexOf("\n", start) + 1;
            int end = text.indexOf("```", start);
            if (end != -1) return text.substring(start, end).trim();
        }
        // 再找 { ... } 最外层
        int braceStart = text.indexOf('{');
        if (braceStart == -1) return null;
        int depth = 0;
        for (int i = braceStart; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '{') depth++;
            else if (c == '}') {
                depth--;
                if (depth == 0) return text.substring(braceStart, i + 1).trim();
            }
        }
        return null;
    }

    /** 执行 Tool 并记录证据 */
    private String executeTool(ReActAction action, List<String> evidence) {
        String toolName = action.tool;
        LOG.info("[ReAct] Calling tool: {}", toolName);

        if (!toolRegistry.contains(toolName)) {
            String err = "Tool not found: " + toolName;
            evidence.add("CALL " + toolName + " → ERROR: " + err);
            return "Error: " + err;
        }

        try {
            String result = toolRegistry.get(toolName).execute(action.input);
            evidence.add("CALL " + toolName + " → " + (result.length() > 150 ? result.substring(0, 150) + "..." : result));
            return result;
        } catch (Exception e) {
            String err = "Tool execution failed: " + e.getMessage();
            evidence.add("CALL " + toolName + " → ERROR: " + err);
            return "Error: " + err;
        }
    }

    /** 构建最终诊断结果 */
    @SuppressWarnings("unchecked")
    private DiagnosisResult buildResult(IoTAlertEvent event, ReActAction action, List<String> evidence) {
        // parseResponse 可能把 final_answer 数据存在 result 或 input 中
        Map<String, Object> data = action.result != null ? action.result : action.input;
        if (data == null) data = Map.of("summary", action.thought);
        String rootCause = (String) data.getOrDefault("root_cause", "unknown");
        String act = (String) data.getOrDefault("action", "monitor_only");
        String priority = (String) data.getOrDefault("priority", "LOW");
        String summary = (String) data.getOrDefault("summary", action.thought);

        List<String> resultEvidence = new ArrayList<>(evidence);
        if (data.containsKey("evidence") && data.get("evidence") instanceof List<?> evList) {
            for (Object e : evList) {
                if (e instanceof String s) resultEvidence.add("LLM: " + s);
            }
        }

        return new DiagnosisResult(event.getDeviceId(), rootCause, act, priority, summary, resultEvidence);
    }

    /** 兜底结果 */
    private DiagnosisResult buildFallbackResult(IoTAlertEvent event, String reason, List<String> evidence) {
        return new DiagnosisResult(event.getDeviceId(), reason, "escalate",
                "HIGH", "ReAct engine could not complete diagnosis. Manual review required.", evidence);
    }

    // ==================== 内部类 ====================

    private static class ReActAction {
        final String type;            // "tool_call" | "final_answer"
        final String tool;            // tool name (if tool_call)
        final Map<String, Object> input;   // tool input (if tool_call)
        final Map<String, Object> result;  // final result (if final_answer)
        final String thought;         // LLM 的推理文本

        ReActAction(String type, String tool, Map<String, Object> input, String thought) {
            this.type = type;
            this.tool = tool;
            this.input = input;
            this.result = null;
            this.thought = thought;
        }
    }
}

