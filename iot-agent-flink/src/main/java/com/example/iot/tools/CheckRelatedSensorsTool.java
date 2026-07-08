package com.example.iot.tools;

import com.example.iot.agent.Tool;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Map;

/**
 * Tool: 查询同区域关联传感器的当前读数。
 */
public class CheckRelatedSensorsTool implements Tool {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String name() {
        return "check_related_sensors";
    }

    @Override
    public String description() {
        return "查询同区域其他传感器的当前读数，用于判断是区域性故障还是单点故障";
    }

    @Override
    public String parameterSchema() {
        return "{\"device_id\": \"string, 设备ID\"}";
    }

    @Override
    public String execute(Map<String, Object> params) {
        String deviceId = (String) params.getOrDefault("device_id", "unknown");
        return generateRelatedSensors(deviceId);
    }

    /** Mock: 根据设备 ID 生成同区域传感器数据 */
    private String generateRelatedSensors(String deviceId) {
        try {
            ObjectNode root = MAPPER.createObjectNode();

            // 根据设备 ID 推断区域
            String region;
            if (deviceId.contains("3F")) {
                region = "3F-机房";
                root.put("region", region);
                ArrayNode sensors = root.putArray("sensors");
                addSensor(sensors, "AHU-3F-05", "vibration", 3.2, 4.5, "normal");
                addSensor(sensors, "AHU-3F-06", "vibration", 3.8, 4.5, "normal");
                addSensor(sensors, "TEMP-3F-01", "temperature", 24.5, 35.0, "normal");
                addSensor(sensors, "CURRENT-3F-01", "current", 8.2, 15.0, "normal");
            } else if (deviceId.contains("B1")) {
                region = "B1-水泵房";
                root.put("region", region);
                ArrayNode sensors = root.putArray("sensors");
                addSensor(sensors, "PUMP-B1-02", "vibration", 2.1, 3.5, "normal");
                addSensor(sensors, "PUMP-B1-03", "vibration", 2.3, 3.5, "normal");
                addSensor(sensors, "FLOW-B1-01", "flow_rate", 42.0, 55.0, "normal");
            } else if (deviceId.contains("ROOF")) {
                region = "屋顶-冷冻站";
                root.put("region", region);
                ArrayNode sensors = root.putArray("sensors");
                addSensor(sensors, "CHILLER-ROOF-02", "vibration", 5.2, 6.0, "normal");
                addSensor(sensors, "CHILLER-ROOF-03", "vibration", 4.8, 6.0, "normal");
                addSensor(sensors, "AMBIENT-ROOF", "temperature", 38.5, 45.0, "normal");
            } else {
                region = "Unknown";
                root.put("region", region);
                root.putArray("sensors");
                root.put("note", "No related sensors found for this device location");
            }

            return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(root);
        } catch (Exception e) {
            return "{\"error\": \"Failed to query related sensors: " + e.getMessage() + "\"}";
        }
    }

    private void addSensor(ArrayNode sensors, String id, String metric,
                           double value, double threshold, String status) {
        ObjectNode s = sensors.addObject();
        s.put("id", id);
        s.put("metric", metric);
        s.put("value", value);
        s.put("threshold", threshold);
        s.put("status", status);
    }
}
