package com.example.iot.tools;

import com.example.iot.agent.Tool;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Map;

/**
 * Tool: 查询设备规格参数（Mock 实现，对应 Flink Agents 中的 FunctionTool）。
 */
public class QueryDeviceSpecsTool implements Tool {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String name() {
        return "query_device_specs";
    }

    @Override
    public String description() {
        return "查询设备的型号、额定参数、安装日期等规格信息";
    }

    @Override
    public String parameterSchema() {
        return "{\"device_id\": \"string, 设备ID\"}";
    }

    @Override
    public String execute(Map<String, Object> params) {
        String deviceId = (String) params.getOrDefault("device_id", "unknown");
        return generateSpecs(deviceId);
    }

    /** Mock 设备规格数据库 */
    private String generateSpecs(String deviceId) {
        try {
            ObjectNode spec = MAPPER.createObjectNode();
            spec.put("device_id", deviceId);

            if (deviceId.contains("AHU")) {
                spec.put("model", "风机盘管 FP-102");
                spec.put("rated_vibration", 3.0);
                spec.put("rated_temp_range", "18-26°C");
                spec.put("rated_power", "2.2kW");
                spec.put("install_date", "2023-06-15");
                spec.put("last_calibration", "2025-12-01");
                spec.put("life_expectancy_years", 8);
            } else if (deviceId.contains("PUMP")) {
                spec.put("model", "离心泵 CP-55");
                spec.put("rated_vibration", 2.5);
                spec.put("rated_pressure", "0.6MPa");
                spec.put("rated_power", "7.5kW");
                spec.put("install_date", "2022-03-20");
                spec.put("last_calibration", "2025-09-15");
                spec.put("life_expectancy_years", 10);
            } else if (deviceId.contains("CHILLER")) {
                spec.put("model", "螺杆式冷水机组 SC-200");
                spec.put("rated_vibration", 4.0);
                spec.put("rated_temp_out", "7°C");
                spec.put("rated_power", "55kW");
                spec.put("install_date", "2021-11-01");
                spec.put("last_calibration", "2025-06-20");
                spec.put("life_expectancy_years", 15);
            } else {
                spec.put("model", "通用设备 Generic-01");
                spec.put("rated_vibration", 3.5);
                spec.put("rated_power", "1.5kW");
                spec.put("install_date", "2024-01-01");
                spec.put("last_calibration", "2025-01-01");
                spec.put("life_expectancy_years", 5);
            }

            return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(spec);
        } catch (Exception e) {
            return "{\"error\": \"Failed to query device specs: " + e.getMessage() + "\"}";
        }
    }
}
