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
package org.apache.phoenix.mapreduce;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parses the row keys and ranges given to {@link PhoenixSyncTableTool} in row-key mode. A key is
 * written the way {@code Bytes.toStringBinary} prints it: printable ASCII as itself and every other
 * byte as an uppercase {@code \xNN} escape, one key per line. A range is a line with two keys
 * separated by a tab, {@code START<TAB>END}, and includes both ends. A real tab byte inside a key
 * is written {@code \x09}, so the separator cannot be mistaken for key content.
 * <p>
 * This is deliberately stricter than {@code Bytes.toBytesBinary}, which silently keeps a truncated
 * or lower-case escape as literal characters and truncates non-ASCII characters to 8 bits. A typo
 * that decodes to a different, valid key would be absent on both clusters and so be reported as
 * verified, which is the one failure an operator cannot see. Because {@code toStringBinary} always
 * emits uppercase {@code \xNN}, the strictness rejects nothing it can produce.
 */
final class RowKeyParser {

  private static final Logger LOGGER = LoggerFactory.getLogger(RowKeyParser.class);

  /**
   * Longest key accepted. A key, or the end of a range, is scanned up to {@code K + 0x00}, and that
   * stop row must itself fit in an HBase row, which is at most {@link HConstants#MAX_ROW_LENGTH}.
   */
  static final int MAX_KEY_LENGTH = HConstants.MAX_ROW_LENGTH - 1;

  private RowKeyParser() {
  }

  /**
   * Decodes one key. Does not strip anything: a space is a legal key byte, so surrounding spaces
   * are part of the key.
   * @param line One key in {@code toStringBinary} form, without a line terminator
   * @return The decoded key, between 1 and {@link #MAX_KEY_LENGTH} bytes
   * @throws IllegalArgumentException if the key is empty, too long, or malformed. The message gives
   *                                  the reason and the 1-based column, and the caller adds where
   *                                  the key came from.
   */
  static byte[] parseLine(String line) {
    if (line.isEmpty()) {
      throw new IllegalArgumentException("row key is empty");
    }
    byte[] decoded = new byte[line.length()];
    int length = 0;
    for (int i = 0; i < line.length(); i++) {
      char c = line.charAt(i);
      if (c < ' ' || c > '~') {
        throw new IllegalArgumentException(String.format(
          "column %d: character U+%04X is not printable ASCII, write it as a \\xNN escape", i + 1,
          (int) c));
      }
      if (c == '\\') {
        // A backslash is only ever the start of \xNN. A literal backslash is written as \x5C.
        if (i + 3 >= line.length() || line.charAt(i + 1) != 'x') {
          throw new IllegalArgumentException(String.format(
            "column %d: a backslash must start a \\xNN escape (a literal backslash is \\x5C)",
            i + 1));
        }
        int high = hexValue(line.charAt(i + 2));
        int low = hexValue(line.charAt(i + 3));
        if (high < 0 || low < 0) {
          throw new IllegalArgumentException(String.format(
            "column %d: \\x must be followed by two uppercase hex digits (0-9, A-F)", i + 1));
        }
        decoded[length++] = (byte) ((high << 4) | low);
        i += 3;
      } else {
        decoded[length++] = (byte) c;
      }
    }
    if (length > MAX_KEY_LENGTH) {
      throw new IllegalArgumentException(
        String.format("row key is %d bytes, the maximum is %d", length, MAX_KEY_LENGTH));
    }
    return Arrays.copyOf(decoded, length);
  }

  /** Value of an uppercase hex digit, or -1 if {@code c} is not one. */
  private static int hexValue(char c) {
    if (c >= '0' && c <= '9') {
      return c - '0';
    }
    if (c >= 'A' && c <= 'F') {
      return c - 'A' + 10;
    }
    return -1;
  }

  /**
   * Decodes one line: a single key, which is the range of that one key, or {@code START<TAB>END}.
   * @param line A key or a range, without a line terminator
   * @return The range the line stands for
   * @throws IllegalArgumentException if either key is malformed or empty, the line has more than
   *                                  one tab, or the start is after the end. The message says which
   *                                  key is at fault, and the caller adds where the line came from.
   */
  static RowKeyRange parseRange(String line) {
    int tab = line.indexOf('\t');
    if (tab < 0) {
      return RowKeyRange.point(parseLine(line));
    }
    if (line.indexOf('\t', tab + 1) >= 0) {
      throw new IllegalArgumentException(
        "a range is START<TAB>END, with exactly one tab, but this line has more than one");
    }
    return RowKeyRange.of(parseBound("start", line.substring(0, tab)),
      parseBound("end", line.substring(tab + 1)));
  }

  private static byte[] parseBound(String which, String key) {
    try {
      return parseLine(key);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(which + " key: " + e.getMessage(), e);
    }
  }

  /** True if a space is the first or last character of a key on the line. */
  private static boolean hasEdgeSpace(String line) {
    int tab = line.indexOf('\t');
    if (tab >= 0) {
      boolean spaceBeforeTab = tab > 0 && line.charAt(tab - 1) == ' ';
      boolean spaceAfterTab = tab + 1 < line.length() && line.charAt(tab + 1) == ' ';
      if (spaceBeforeTab || spaceAfterTab) {
        return true;
      }
    }
    return line.charAt(0) == ' ' || line.charAt(line.length() - 1) == ' ';
  }

  /**
   * Reads every key and range from {@code reader}, one per line. Only line terminators are
   * stripped. Empty lines are skipped, and so are whitespace-only lines (with a warning). A key
   * with a leading or trailing space is kept as written, with a warning, because the space is part
   * of the key.
   * @param reader Source of keys and ranges. Read to the end but not closed.
   * @param source Where they came from, used in error messages and logs
   * @return The ranges in input order, possibly overlapping or duplicated. Never empty.
   * @throws IOException if a line is malformed (the message names the source and line number), or
   *                     if there are none
   */
  static List<RowKeyRange> parse(Reader reader, String source) throws IOException {
    BufferedReader lines = new BufferedReader(reader);
    List<RowKeyRange> ranges = new ArrayList<>();
    int lineNumber = 0;
    String line;
    while ((line = lines.readLine()) != null) {
      lineNumber++;
      if (line.isEmpty()) {
        continue;
      }
      if (line.trim().isEmpty()) {
        LOGGER.warn("{}: line {} holds only whitespace and is skipped", source, lineNumber);
        continue;
      }
      if (hasEdgeSpace(line)) {
        LOGGER.warn("{}: line {} has a key that starts or ends with a space, which is kept as part "
          + "of the key", source, lineNumber);
      }
      try {
        ranges.add(parseRange(line));
      } catch (IllegalArgumentException e) {
        throw new IOException(
          String.format("Invalid row key in %s, line %d: %s", source, lineNumber, e.getMessage()),
          e);
      }
    }
    if (ranges.isEmpty()) {
      throw new IOException(String.format("No row keys or ranges found in %s", source));
    }
    return ranges;
  }

  /**
   * Reads the keys and ranges configured for row-key mode, from either the inline list or the file.
   * @param conf Job configuration
   * @return The ranges in input order, possibly overlapping or duplicated. Never empty.
   * @throws IOException if both or neither source is set, the file cannot be read, or a line is
   *                     malformed
   */
  static List<RowKeyRange> readRanges(Configuration conf) throws IOException {
    String file = PhoenixSyncTableTool.getPhoenixSyncTableRowKeysFile(conf);
    String inline = PhoenixSyncTableTool.getPhoenixSyncTableRowKeysInline(conf);
    boolean hasFile = StringUtils.isNotBlank(file);
    boolean hasInline = StringUtils.isNotBlank(inline);
    if (hasFile && hasInline) {
      throw new IOException(String.format("Set only one of %s and %s",
        PhoenixSyncTableTool.PHOENIX_SYNC_TABLE_ROW_KEYS_FILE,
        PhoenixSyncTableTool.PHOENIX_SYNC_TABLE_ROW_KEYS_INLINE));
    }
    if (hasInline) {
      return parse(new StringReader(inline), "the inline row keys and ranges");
    }
    if (hasFile) {
      Path path = new Path(file);
      FileSystem fileSystem = path.getFileSystem(conf);
      try (Reader reader = new InputStreamReader(fileSystem.open(path), StandardCharsets.UTF_8)) {
        return parse(reader, "row keys file " + file);
      }
    }
    throw new IOException(String.format("Row-key mode needs %s or %s",
      PhoenixSyncTableTool.PHOENIX_SYNC_TABLE_ROW_KEYS_FILE,
      PhoenixSyncTableTool.PHOENIX_SYNC_TABLE_ROW_KEYS_INLINE));
  }
}
