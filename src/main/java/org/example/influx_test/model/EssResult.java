package org.example.influx_test.model;

import com.influxdb.query.FluxRecord;
import lombok.Data;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Map;

@Data
public class EssResult {

    private LocalDateTime time;   // DB 저장용, UTC 기준
    private Boolean alarm;
    private Double current;
    private String essId;
    private Double health;
    private String siteId;
    private Double soc;
    private String status;
    private Double temperature;
    private Double voltage;


    public EssResult(Map<String, Integer> columns, Object[] values) {
        this.time = getLocalDateTime(columns, values, "time");
        this.alarm = getBoolean(columns, values, "alarm");
        this.current = getDouble(columns, values, "current");
        this.essId = getString(columns, values, "ess_id");
        this.health = getDouble(columns, values, "health");
        this.siteId = getString(columns, values, "site_id");
        this.soc = getDouble(columns, values, "soc");
        this.status = getString(columns, values, "status");
        this.temperature = getDouble(columns, values, "temperature");
        this.voltage = getDouble(columns, values, "voltage");
    }

    private LocalDateTime getLocalDateTime(Map<String, Integer> columns, Object[] values, String key) {
        Integer idx = columns.get(key);
        if (idx != null && idx < values.length && values[idx] != null) {
            long ns = Long.parseLong(values[idx].toString());
            return LocalDateTime.ofInstant(Instant.ofEpochSecond(ns / 1_000_000_000L), ZoneOffset.UTC);
        }
        return null;
    }

    private Boolean getBoolean(Map<String, Integer> columns, Object[] values, String key) {
        Integer idx = columns.get(key);
        if (idx != null && idx < values.length && values[idx] != null) {
            return Boolean.valueOf(values[idx].toString());
        }
        return null;
    }

    private Double getDouble(Map<String, Integer> columns, Object[] values, String key) {
        Integer idx = columns.get(key);
        if (idx != null && idx < values.length && values[idx] != null) {
            return Double.valueOf(values[idx].toString());
        }
        return null;
    }

    private String getString(Map<String, Integer> columns, Object[] values, String key) {
        Integer idx = columns.get(key);
        if (idx != null && idx < values.length && values[idx] != null) {
            return values[idx].toString();
        }
        return null;
    }
}
