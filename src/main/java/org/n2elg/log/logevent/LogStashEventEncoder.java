package org.n2elg.log.logevent;

import static tools.jackson.core.json.JsonReadFeature.ALLOW_BACKSLASH_ESCAPING_ANY_CHARACTER;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.module.blackbird.BlackbirdModule;

public class LogStashLogEventEncoder {

    private final ObjectWriter jsonWriter;

    public LogStashLogEventEncoder(){
        ObjectMapper mapper = JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .addModule(new BlackbirdModule())
                .build();
        this.jsonWriter = mapper.writerFor(new TypeReference<LogstashLogEvent>(){})
                .with(ALLOW_BACKSLASH_ESCAPING_ANY_CHARACTER);
    }

    public String decode(LogstashLogEvent logEvent) {
        try {
            return jsonWriter.writeValueAsString(logEvent);
        } catch (Exception e) {
            throw new RuntimeException("Fail to serialize this log event" + logEvent.toString(), e);
        }
    }

}
