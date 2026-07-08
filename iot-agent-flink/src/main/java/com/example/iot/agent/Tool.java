package com.example.iot.agent;

import java.util.Map;

/**
 * Tool 抽象 —— 对应 Flink Agents 中的 Tool 概念。
 * Agent 在 ReAct 循环中可以调用 Tool 获取外部信息。
 */
public interface Tool {

    /** Tool 名称，LLM 通过此名称决定调用哪个工具 */
    String name();

    /** Tool 描述，会嵌入 Prompt 中告知 LLM */
    String description();

    /** 执行工具，输入参数 Map，返回字符串结果 */
    String execute(Map<String, Object> params);

    /** 参数 Schema 的 JSON 描述，帮助 LLM 理解如何传参 */
    default String parameterSchema() {
        return "{}";
    }
}
