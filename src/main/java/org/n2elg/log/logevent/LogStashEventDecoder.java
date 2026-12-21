package org.n2elg.log.logevent;

import static tools.jackson.core.json.JsonReadFeature.ALLOW_BACKSLASH_ESCAPING_ANY_CHARACTER;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.module.blackbird.BlackbirdModule;

@Slf4j
public class LogStashEventDecoder {

    private static final String SYSTEM_LINE_SEPARATOR = System.lineSeparator();
    private final ObjectReader jsonReader;

    public LogStashEventDecoder(){
        ObjectMapper mapper = JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .addModule(new BlackbirdModule())
                .build();
        this.jsonReader = mapper.readerFor(new TypeReference<LogstashEvent>(){})
                .with(ALLOW_BACKSLASH_ESCAPING_ANY_CHARACTER);
    }

    public BatchObjectLogEvent decode(String jsonPayload){
        List<LogstashEvent> result = new ArrayList<>();
        String lineSeparator = getLineSeparator(jsonPayload);
        String[] jsonStrings = jsonPayload.split(lineSeparator);
        log.debug("{} log events are received", jsonStrings.length);
        Arrays.stream(jsonStrings).forEach(jsonString -> {
            if (!jsonString.isBlank()) {
                try {
                    LogstashEvent logEvent = jsonReader.readValue(jsonString);
                    result.add(logEvent);
                } catch (JacksonException e) {
                    log.warn("Fail to deserialize this log event {} with line separator 0x{}", jsonString, lineSeparator);
                }
            }
        });
        return new BatchObjectLogEvent(result,lineSeparator);
    }

    /**
     * Windows/Linux/MacOS line separator
     */
    protected String getLineSeparator(String message) {
        for (int i = 0; i < message.length(); i++) {
            char c = message.charAt(i);
            // Windows Line Separator: \r\n or MacOS Line Separator: \r
            if (c == '\r') {
                return message.startsWith("\n", i + 1) ? "\r\n" : "\r";
            }
            // Linux Line Separator
            if (c == '\n') {
                return "\n";
            }
        }
        return SYSTEM_LINE_SEPARATOR;
    }
    
}
