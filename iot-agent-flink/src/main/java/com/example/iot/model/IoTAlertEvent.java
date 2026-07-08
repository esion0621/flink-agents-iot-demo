package com.example.iot.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * IoT 设备异常告警事件 —— Agent 的输入事件。
 * <p>
 * 模拟智慧楼宇中传感器上报的异常指标，由外部系统（或前端页面）产生，
 * 通过文件源流入 Flink Agent 作业。
 */
public class IoTAlertEvent {

    @JsonProperty("device_id")
    private String deviceId;

    @JsonProperty("device_type")
    private String deviceType;        // air_handler / pump / chiller / smoke_detector

    @JsonProperty("metric")
    private String metric;            // vibration / temperature / pressure / current

    @JsonProperty("value")
    private double value;

    @JsonProperty("threshold")
    private double threshold;

    @JsonProperty("location")
    private String location;

    @JsonProperty("timestamp")
    private String timestamp;

    public IoTAlertEvent() {}

    public IoTAlertEvent(String deviceId, String deviceType, String metric,
                         double value, double threshold, String location, String timestamp) {
        this.deviceId = deviceId;
        this.deviceType = deviceType;
        this.metric = metric;
        this.value = value;
        this.threshold = threshold;
        this.location = location;
        this.timestamp = timestamp;
    }

    // ---------- Getters / Setters ----------

    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public String getDeviceType() { return deviceType; }
    public void setDeviceType(String deviceType) { this.deviceType = deviceType; }

    public String getMetric() { return metric; }
    public void setMetric(String metric) { this.metric = metric; }

    public double getValue() { return value; }
    public void setValue(double value) { this.value = value; }

    public double getThreshold() { return threshold; }
    public void setThreshold(double threshold) { this.threshold = threshold; }

    public String getLocation() { return location; }
    public void setLocation(String location) { this.location = location; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    @Override
    public String toString() {
        return String.format("[IoTAlert] %s | %s | %s=%.2f(threshold=%.2f) | %s",
                deviceId, deviceType, metric, value, threshold, location);
    }
}
