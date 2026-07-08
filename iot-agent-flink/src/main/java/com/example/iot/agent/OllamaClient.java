package com.example.iot.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import okhttp3.*;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Ollama HTTP 客户端 —— 通过 OpenAI 兼容接口调用本地 qwen 模型。
 * <p>
 * 对应 Flink Agents 中的 ChatModel 概念，封装 LLM 推理。
 */
public class OllamaClient {

    private static final MediaType JSON = MediaType.get("application/json; charset=utf-8");

    private final String baseUrl;
    private final String model;
    private final OkHttpClient httpClient;
    private final ObjectMapper mapper;

    public OllamaClient(String baseUrl, String model, long timeoutSeconds) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl : baseUrl + "/";
        this.model = model;
        this.httpClient = new OkHttpClient.Builder()
                .connectTimeout(timeoutSeconds, TimeUnit.SECONDS)
                .readTimeout(timeoutSeconds, TimeUnit.SECONDS)
                .writeTimeout(timeoutSeconds, TimeUnit.SECONDS)
                .build();
        this.mapper = new ObjectMapper();
    }

    /**
     * 默认构造：连接 localhost:11434，超时 120 秒
     */
    public OllamaClient(String model) {
        this("http://localhost:11434/v1", model, 120);
    }

    /**
     * 同步对话接口。传入消息列表（system + user），返回 LLM 文本。
     */
    public String chat(List<Map<String, String>> messages) throws IOException {
        ObjectNode body = mapper.createObjectNode();
        body.put("model", model);
        body.put("temperature", 0.3);
        body.put("max_tokens", 1024);

        ArrayNode msgs = body.putArray("messages");
        for (Map<String, String> m : messages) {
            ObjectNode msg = msgs.addObject();
            msg.put("role", m.get("role"));
            msg.put("content", m.get("content"));
        }

        Request request = new Request.Builder()
                .url(baseUrl + "chat/completions")
                .header("Authorization", "Bearer ollama")
                .post(RequestBody.create(body.toString(), JSON))
                .build();

        try (Response response = httpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Ollama API error: " + response.code()
                        + " " + response.message());
            }
            String respBody = response.body() != null ? response.body().string() : "";
            JsonNode root = mapper.readTree(respBody);
            return root.path("choices").get(0)
                    .path("message").path("content").asText();
        }
    }

    /** 简便方法：单轮 system + user 对话 */
    public String chatSimple(String systemPrompt, String userMessage) throws IOException {
        List<Map<String, String>> messages = List.of(
                Map.of("role", "system", "content", systemPrompt),
                Map.of("role", "user", "content", userMessage)
        );
        return chat(messages);
    }
}
