package com.kdn.pmisconverter.support;

import com.kdn.pmisconverter.mapper.Tag;
import org.json.simple.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.TimeZone;

@Component
public class RecordConvert {
    private static final Logger logger = LoggerFactory.getLogger(RecordConvert.class);

    private static final ThreadLocal<SimpleDateFormat> FMT_IN = ThreadLocal.withInitial(() -> {
        SimpleDateFormat fmt = new SimpleDateFormat("yyyyMMddHHmmss");
        fmt.setTimeZone(TimeZone.getTimeZone("UTC"));
        return fmt;
    });

    private static final ThreadLocal<SimpleDateFormat> FMT_OUT = ThreadLocal.withInitial(() -> {
        SimpleDateFormat fmt = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        fmt.setTimeZone(TimeZone.getTimeZone("UTC"));
        return fmt;
    });

    private String changeTimeFormat(String input) {
        try {
            Date date = FMT_IN.get().parse(input);
            return FMT_OUT.get().format(date);
        } catch (ParseException e) {
            logger.error("Time format error: {}", input);
            return input;
        }
    }

    public String doConvert(String orgTag, JSONObject tagJson, Tag tag) {
        String val     = ((String) tagJson.get("Val")).trim();
        String oriTime = changeTimeFormat((String) tagJson.get("OriTime"));
        String colTime = changeTimeFormat((String) tagJson.get("ColTime"));
        String qual    = (String) tagJson.get("Qual");

        return new StringBuilder(256)
                .append("{\"Val\":\"").append(val)
                .append("\",\"SensorType\":\"null\"")
                .append(",\"std_tag\":\"").append(tag.getStdTag())
                .append("\",\"OriTime\":\"").append(oriTime)
                .append("\",\"ColTime\":\"").append(colTime)
                .append("\",\"Qual\":\"").append(qual)
                .append("\",\"org_tag\":\"").append(orgTag)
                .append("\",\"PlantCode\":\"").append(tag.getPlantCode())
                .append("\"}")
                .toString();
    }

    public String doConvertNoMaster(String orgTag, JSONObject tagJson) {
        String val     = ((String) tagJson.get("Val")).trim();
        String oriTime = changeTimeFormat((String) tagJson.get("OriTime"));
        String colTime = changeTimeFormat((String) tagJson.get("ColTime"));
        String qual    = (String) tagJson.get("Qual");

        return new StringBuilder(256)
                .append("{\"Val\":\"").append(val)
                .append("\",\"SensorType\":\"null\"")
                .append(",\"std_tag\":\"").append(orgTag)
                .append("\",\"OriTime\":\"").append(oriTime)
                .append("\",\"ColTime\":\"").append(colTime)
                .append("\",\"Qual\":\"").append(qual)
                .append("\",\"org_tag\":\"").append(orgTag)
                .append("\",\"PlantCode\":\"null\"}")
                .toString();
    }
}
