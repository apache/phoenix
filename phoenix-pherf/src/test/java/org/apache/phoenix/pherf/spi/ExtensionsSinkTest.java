/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.phoenix.pherf.spi;

import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Property;
import org.junit.Test;

/**
 * Verifies that a metrics sink that repeatedly fails logs only a single warning rather than one
 * warning per operation, and that the sink continues to receive every subsequent record.
 */
public class ExtensionsSinkTest {
  /** Models a metrics sink that fails on every record, as when its endpoint is unreachable. */
  private static final class FailingSink implements MetricsSink {
    private int calls;

    @Override
    public void record(String name, Map<String, String> tags, long value) {
      calls++;
      throw new IllegalStateException("the endpoint is unreachable");
    }
  }

  @Test
  public void testFailingSinkIsLoggedOnce() {
    List<LogEvent> events = new ArrayList<>();
    AbstractAppender appender =
      new AbstractAppender("sinks", null, null, true, Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          events.add(event.toImmutable());
        }
      };
    appender.start();
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    Configuration configuration = context.getConfiguration();
    configuration.getRootLogger().addAppender(appender, null, null);
    context.updateLoggers();
    FailingSink sink = new FailingSink();
    try {
      for (int i = 0; i < 100; i++) {
        Extensions.record(Collections.<MetricsSink> singletonList(sink), "query",
          Extensions.tags("name", "q"), 1, 1);
      }
    } finally {
      configuration.getRootLogger().removeAppender(appender.getName());
      context.updateLoggers();
      appender.stop();
    }
    int warnings = 0;
    for (LogEvent event : events) {
      if (
        event.getLoggerName().equals(Extensions.class.getName())
          && event.getLevel().isMoreSpecificThan(Level.WARN)
      ) {
        warnings++;
      }
    }
    assertEquals(1, warnings);
    assertEquals(100, sink.calls);
  }
}
