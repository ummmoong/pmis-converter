package com.kdn.pmisconverter.support;

import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.TimeZone;

/**
 * SW1에서 produce한 flat JSON을 태그별로 분리
 * DAY 컬럼을 timestamp로 사용, 나머지 컬럼을 각각 태그로 분리
 */
@Component
public class RecordSeparate {
    private static final Logger logger = LoggerFactory.getLogger(RecordSeparate.class);

    private static final ThreadLocal<SimpleDateFormat> FMT_DATETIME = ThreadLocal.withInitial(() -> {
        SimpleDateFormat fmt = new SimpleDateFormat("yyyyMMddHHmmss");
        fmt.setTimeZone(TimeZone.getTimeZone("UTC"));
        return fmt;
    });

    private static final ThreadLocal<SimpleDateFormat> FMT_DATE_STR = ThreadLocal.withInitial(() ->
        new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
    );

    /**
     * flat JSON → 태그별 JSONObject 리스트로 분리
     * @param message Kafka value (flat JSON)
     * @param timeColumn DAY 등 시간 컬럼명
     * @param excludeKeys 제외할 컬럼 목록 (STATUS1 등)
     * @return 태그별 분리된 JSONObject 리스트
     */
    public List<JSONObject> doSeparate(String message, String timeColumn, List<String> excludeKeys) {
        List<JSONObject> result = new ArrayList<>();

        if (message == null || message.isEmpty()) return result;

        JSONObject json = (JSONObject) JSONValue.parse(message);
        if (json == null) return result;

        // DAY 컬럼 파싱 (Unix timestamp ms 또는 날짜 문자열)
        String oriTime = null;
        Object timeObj = json.get(timeColumn);
        if (timeObj == null) return result;

        try {
            if (timeObj instanceof Long || timeObj instanceof Integer) {
                // Unix timestamp ms
                long ts = ((Number) timeObj).longValue();
                oriTime = FMT_DATETIME.get().format(new Date(ts));
            } else {
                // "yyyy-MM-dd HH:mm:ss" 문자열
                String timeStr = timeObj.toString();
                Date d = FMT_DATE_STR.get().parse(timeStr);
                oriTime = FMT_DATETIME.get().format(d);
            }
        } catch (Exception e) {
            logger.error("Time parsing error: {}", timeObj, e);
            return result;
        }

        // 수집 시각 (현재 시각)
        String colTime = FMT_DATETIME.get().format(new Date());

        // 나머지 컬럼 태그로 분리
        Set<String> keys = json.keySet();
        for (String key : keys) {
            if (key.equals(timeColumn)) continue;
            if (excludeKeys != null && excludeKeys.contains(key)) continue;

            Object val = json.get(key);
            if (val == null) continue;

            JSONObject tagJson = new JSONObject();
            tagJson.put("org_tag", key);
            tagJson.put("Val", String.valueOf(val));
            tagJson.put("OriTime", oriTime);
            tagJson.put("ColTime", colTime);
            tagJson.put("Qual", "Good");
            result.add(tagJson);
        }

        return result;
    }
}
