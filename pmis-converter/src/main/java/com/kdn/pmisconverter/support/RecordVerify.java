package com.kdn.pmisconverter.support;

import com.kdn.pmisconverter.mapper.Tag;
import org.json.simple.JSONObject;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.regex.Pattern;

import static com.kdn.pmisconverter.support.RecordType.*;

@Component
public class RecordVerify {
    private final List<String> requiredKeys = Arrays.asList("ColTime", "OriTime", "Val", "Qual");
    private final Pattern TIME_PATTERN = Pattern.compile("^\\d{14}(\\.\\d{3})?$");
    private final Pattern VAL_PATTERN = Pattern.compile("^(?:-?\\d+|-?\\d+\\.\\d+|-?\\d+(?:\\.\\d+)?[eE][-+]?\\d+)$");

    public RecordType isValid(String orgTag, JSONObject tagJson, HashMap<String, Tag> tagMap) {
        if (orgTag == null || orgTag.isEmpty()) return ERROR;
        if (!tagJson.keySet().containsAll(requiredKeys)) return ERROR;

        String oriTime = (String) tagJson.get("OriTime");
        String colTime = (String) tagJson.get("ColTime");
        if (!TIME_PATTERN.matcher(oriTime).matches()) return ERROR;
        if (!TIME_PATTERN.matcher(colTime).matches()) return ERROR;

        if (!tagMap.containsKey(orgTag)) return NOMASTER;

        String val = (String) tagJson.get("Val");
        if (tagMap.get(orgTag).getDataType() == 1) {
            if (!VAL_PATTERN.matcher(val.trim()).matches()) return ERROR;
        }

        return VALID;
    }
}
