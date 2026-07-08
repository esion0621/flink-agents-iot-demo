package com.example.iot.tools;

import com.example.iot.agent.Tool;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Tool: 查询设备维保记录。
 */
public class GetMaintenanceHistoryTool implements Tool {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String name() {
        return "get_maintenance_history";
    }

    @Override
    public String description() {
        return "查询设备的历史维修和保养记录";
    }

    @Override
    public String parameterSchema() {
        return "{\"device_id\": \"string, 设备ID\"}";
    }

    @Override
    public String execute(Map<String, Object> params) {
        String deviceId = (String) params.getOrDefault("device_id", "unknown");
        return generateHistory(deviceId);
    }

    /** Mock: 根据设备 ID 生成维保历史 */
    private String generateHistory(String deviceId) {
        try {
            ObjectNode root = MAPPER.createObjectNode();
            root.put("device_id", deviceId);

            ArrayNode records = root.putArray("records");

            // 随机决定该设备是否有近期维保记录
            int rand = ThreadLocalRandom.current().nextInt(4);

            if (rand == 0) {
                // 情况1: 最近保养过，正常
                ObjectNode r1 = records.addObject();
                r1.put("date", "2026-06-20");
                r1.put("type", "maintenance");
                r1.put("detail", "季度常规保养，包括轴承润滑、皮带检查、滤网更换");
                r1.put("engineer", "王工");
                ObjectNode r2 = records.addObject();
                r2.put("date", "2026-03-15");
                r2.put("type", "maintenance");
                r2.put("detail", "季度保养，振动值正常范围");
                r2.put("engineer", "李工");
                root.put("days_since_last_maintenance", 17);
                root.put("status", "well_maintained");
            } else if (rand == 1) {
                // 情况2: 超过保养周期
                ObjectNode r1 = records.addObject();
                r1.put("date", "2025-12-01");
                r1.put("type", "maintenance");
                r1.put("detail", "定期保养");
                r1.put("engineer", "王工");
                ObjectNode r2 = records.addObject();
                r2.put("date", "2025-09-12");
                r2.put("type", "repair");
                r2.put("detail", "更换传动皮带，轴承有轻微异响建议关注");
                r2.put("engineer", "张工");
                root.put("days_since_last_maintenance", 218);
                root.put("status", "overdue");
                root.put("note", "已超过规范保养周期(90天)，上次维修记录中有轴承隐患提示");
            } else if (rand == 2) {
                // 情况3: 多次报修历史
                ObjectNode r1 = records.addObject();
                r1.put("date", "2026-06-28");
                r1.put("type", "repair");
                r1.put("detail", "报修：振动异常，临时调整后恢复");
                r1.put("engineer", "赵工");
                ObjectNode r2 = records.addObject();
                r2.put("date", "2026-05-10");
                r2.put("type", "repair");
                r2.put("detail", "报修：噪音过大，更换轴承");
                r2.put("engineer", "王工");
                ObjectNode r3 = records.addObject();
                r3.put("date", "2026-02-20");
                r3.put("type", "repair");
                r3.put("detail", "报修：设备停机，电机过热保护触发");
                r3.put("engineer", "李工");
                root.put("days_since_last_maintenance", 9);
                root.put("status", "frequent_repairs");
                root.put("note", "近半年报修3次，存在重复性故障模式，建议深度排查");
            } else {
                // 情况4: 无近期记录
                root.putArray("records");   // 空数组
                root.put("days_since_last_maintenance", 365);
                root.put("status", "unknown");
                root.put("note", "系统中未找到该设备近一年的维保记录，可能需要补录或新设备");
            }

            return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(root);
        } catch (Exception e) {
            return "{\"error\": \"Failed to query maintenance history: " + e.getMessage() + "\"}";
        }
    }
}

