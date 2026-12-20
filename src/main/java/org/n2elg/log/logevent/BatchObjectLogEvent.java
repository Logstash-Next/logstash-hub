package org.n2elg.log.logevent;

import java.util.List;

public record BatchObjectLogEvent(List<LogstashLogEvent> logObjects, String lineSeparator) {

}
