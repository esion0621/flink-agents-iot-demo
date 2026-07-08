package com.example.iot.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * Agent 诊断结果 —— ReAct 循环结束后的最终输出。
 */
public class DiagnosisResult {

    @JsonProperty("device_id")
    private String deviceId;

    @JsonProperty("root_cause")
    private String rootCause;

    @JsonProperty("action")
    private String action;          // create_work_order / escalate / monitor_only

    @JsonProperty("priority")
    private String priority;        // HIGH / MEDIUM / LOW

    @JsonProperty("summary")
    private String summary;

    @JsonProperty("evidence")
    private List<String> evidence;  // 推理过程中收集的证据链

    public DiagnosisResult() {}

    public DiagnosisResult(String deviceId, String rootCause, String action,
                           String priority, String summary, List<String> evidence) {
        this.deviceId = deviceId;
        this.rootCause = rootCause;
        this.action = action;
        this.priority = priority;
        this.summary = summary;
        this.evidence = evidence;
    }

    // ---------- Getters / Setters ----------

    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public String getRootCause() { return rootCause; }
    public void setRootCause(String rootCause) { this.rootCause = rootCause; }

    public String getAction() { return action; }
    public void setAction(String action) { this.action = action; }

    public String getPriority() { return priority; }
    public void setPriority(String priority) { this.priority = priority; }

    public String getSummary() { return summary; }
    public void setSummary(String summary) { this.summary = summary; }

    public List<String> getEvidence() { return evidence; }
    public void setEvidence(List<String> evidence) { this.evidence = evidence; }
}
