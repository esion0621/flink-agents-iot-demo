package com.example.iot.agent;

import java.util.*;
import java.util.stream.Collectors;

/**
 * ToolRegistry —— 对应 Flink Agents 中的资源管理。
 * 注册所有可用 Tool，并在 ReAct 循环中被 Engine 调用。
 */
public class ToolRegistry {

    private final Map<String, Tool> tools = new LinkedHashMap<>();

    public ToolRegistry register(Tool tool) {
        tools.put(tool.name(), tool);
        return this;
    }

    public Tool get(String name) {
        return tools.get(name);
    }

    public boolean contains(String name) {
        return tools.containsKey(name);
    }

    /** 生成注入 Prompt 的工具列表说明 */
    public String buildToolsDescription() {
        return tools.values().stream()
                .map(t -> String.format(
                        "- %s: %s%n  Parameters: %s",
                        t.name(), t.description(), t.parameterSchema()))
                .collect(Collectors.joining("\n"));
    }

    public Map<String, Tool> getAll() {
        return Collections.unmodifiableMap(tools);
    }
}
