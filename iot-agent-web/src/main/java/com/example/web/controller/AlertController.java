package com.example.web.controller;

import org.springframework.web.bind.annotation.*;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * 告警事件 REST 控制器。
 * <p>
 * POST /api/alerts  →  接收前端提交的告警，写入 alerts_in.jsonl 供 Flink 消费
 * GET  /api/history →  返回 diagnosis_out 目录下的历史诊断结果
 */
@RestController
@RequestMapping("/api")
public class AlertController {

    // 共享数据目录 — 如果项目放在其他目录，修改为实际路径
    private static final String DATA_DIR = "/home/flink/flink-agents-demo/iot-agent-data";
    private static final Path INPUT_FILE = Paths.get(DATA_DIR, "alerts_in.jsonl");
    private static final Path OUTPUT_DIR = Paths.get(DATA_DIR, "diagnosis_out");

    /**
     * 提交 IoT 告警
     */
    @PostMapping("/alerts")
    public Map<String, Object> submitAlert(@RequestBody Map<String, Object> alert) {
        try {
            // 补全 timestamp
            if (!alert.containsKey("timestamp") || alert.get("timestamp") == null) {
                alert.put("timestamp", LocalDateTime.now()
                        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss")));
            }

            String jsonLine = new com.fasterxml.jackson.databind.ObjectMapper()
                    .writeValueAsString(alert) + "\n";

            Files.writeString(INPUT_FILE, jsonLine, StandardOpenOption.CREATE, StandardOpenOption.APPEND);

            return Map.of(
                    "success", true,
                    "message", "Alert submitted successfully",
                    "device_id", alert.getOrDefault("device_id", "unknown")
            );
        } catch (IOException e) {
            return Map.of("success", false, "message", "Failed to write alert: " + e.getMessage());
        }
    }

    /**
     * 批量提交示例告警（用于快速测试）
     */
    @PostMapping("/alerts/batch-test")
    public Map<String, Object> submitBatchTest() {
        List<Map<String, Object>> testAlerts = List.of(
                createAlert("AHU-3F-07", "air_handler", "vibration", 8.7, 4.5, "3楼机房"),
                createAlert("PUMP-B1-01", "pump", "vibration", 5.2, 3.5, "B1水泵房"),
                createAlert("CHILLER-ROOF-01", "chiller", "pressure", 0.85, 0.7, "屋顶冷冻站"),
                createAlert("AHU-3F-05", "air_handler", "temperature", 32.0, 30.0, "3楼机房")
        );

        try {
            FileWriter fw = new FileWriter(INPUT_FILE.toFile(), true);
            PrintWriter pw = new PrintWriter(fw);
            for (Map<String, Object> alert : testAlerts) {
                if (!alert.containsKey("timestamp")) {
                    alert.put("timestamp", LocalDateTime.now()
                            .format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss")));
                }
                pw.println(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(alert));
            }
            pw.flush();
            pw.close();

            return Map.of("success", true, "message", testAlerts.size() + " test alerts submitted",
                    "alerts", testAlerts);
        } catch (IOException e) {
            return Map.of("success", false, "message", "Batch submit failed: " + e.getMessage());
        }
    }

    /**
     * 查询最近 N 条诊断历史
     */
    @GetMapping("/history")
    public List<Map<String, Object>> getHistory(@RequestParam(defaultValue = "20") int limit) {
        List<Map<String, Object>> results = new ArrayList<>();
        if (!Files.exists(OUTPUT_DIR)) return results;

        try {
            // 列出 diagnosis_out 目录下所有非隐藏文件
            Files.list(OUTPUT_DIR)
                    .filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().startsWith("."))
                    .sorted((a, b) -> {
                        try { return Files.getLastModifiedTime(b).compareTo(Files.getLastModifiedTime(a)); }
                        catch (IOException e) { return 0; }
                    })
                    .limit(5)
                    .forEach(file -> {
                        try {
                            List<String> lines = Files.readAllLines(file);
                            for (int i = lines.size() - 1; i >= 0 && results.size() < limit; i--) {
                                String line = lines.get(i).trim();
                                if (!line.isEmpty()) {
                                    @SuppressWarnings("unchecked")
                                    Map<String, Object> obj = new com.fasterxml.jackson.databind.ObjectMapper()
                                            .readValue(line, Map.class);
                                    results.add(obj);
                                }
                            }
                        } catch (IOException ignored) {}
                    });
        } catch (IOException e) {
            return List.of(Map.of("error", "Failed to read history: " + e.getMessage()));
        }
        return results;
    }

    private Map<String, Object> createAlert(String deviceId, String deviceType,
                                             String metric, double value, double threshold, String location) {
        Map<String, Object> alert = new LinkedHashMap<>();
        alert.put("device_id", deviceId);
        alert.put("device_type", deviceType);
        alert.put("metric", metric);
        alert.put("value", value);
        alert.put("threshold", threshold);
        alert.put("location", location);
        return alert;
    }
}

