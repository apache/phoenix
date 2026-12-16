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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for {@link RowKeyParser}, which decodes the row keys given to PhoenixSyncTableTool.
 */
public class RowKeyParserTest {

  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();

  private static void assertRejected(String line, String expectedMessagePart) {
    try {
      RowKeyParser.parseLine(line);
      fail("Expected the key to be rejected: " + line);
    } catch (IllegalArgumentException e) {
      assertTrue("Message should contain '" + expectedMessagePart + "' but was: " + e.getMessage(),
        e.getMessage().contains(expectedMessagePart));
    }
  }

  private static List<byte[]> parse(String text) throws IOException {
    return RowKeyParser.parse(new StringReader(text), "test source");
  }

  private static String repeat(String s, int times) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < times; i++) {
      sb.append(s);
    }
    return sb.toString();
  }

  @Test
  public void testParseLineRoundTripsEveryByteValue() {
    byte[] everyByte = new byte[256];
    for (int i = 0; i < 256; i++) {
      everyByte[i] = (byte) i;
      byte[] single = { (byte) i };
      assertArrayEquals("Byte " + i + " should survive toStringBinary and back", single,
        RowKeyParser.parseLine(Bytes.toStringBinary(single)));
    }
    assertArrayEquals(everyByte, RowKeyParser.parseLine(Bytes.toStringBinary(everyByte)));
  }

  @Test
  public void testParseLineKeepsPrintableTextAndSpacesAsIs() {
    assertArrayEquals(Bytes.toBytes(" a b "), RowKeyParser.parseLine(" a b "));
    assertArrayEquals(Bytes.toBytes("a${user.name}b"), RowKeyParser.parseLine("a${user.name}b"));
  }

  @Test
  public void testParseLineDecodesEscapes() {
    assertArrayEquals(new byte[] { 0x00, (byte) 0xFF, 'a' }, RowKeyParser.parseLine("\\x00\\xFFa"));
    // A literal backslash can only be written as \x5C
    assertArrayEquals(new byte[] { 'a', '\\', 'b' }, RowKeyParser.parseLine("a\\x5Cb"));
  }

  @Test
  public void testParseLineRejectsMalformedEscapes() {
    assertRejected("\\x4", "column 1");
    assertRejected("ab\\x", "column 3");
    assertRejected("ab\\", "column 3");
    assertRejected("\\xZZ", "uppercase hex");
    assertRejected("a\\x4G", "column 2");
    // Bytes.toBytesBinary would accept these two, as literal characters
    assertRejected("\\xab", "uppercase hex");
    assertRejected("a\\b", "column 2");
  }

  @Test
  public void testParseLineRejectsNonPrintableAndNonAscii() {
    assertRejected("a\tb", "column 2");
    assertRejected("\u00E9", "U+00E9");
    assertRejected("\uFEFFabc", "U+FEFF");
    assertRejected("a\u007Fb", "U+007F");
  }

  @Test
  public void testParseLineRejectsEmptyKey() {
    assertRejected("", "empty");
  }

  @Test
  public void testParseLineEnforcesMaximumKeyLength() {
    assertEquals(32766, RowKeyParser.parseLine(repeat("a", 32766)).length);
    assertEquals(32766, RowKeyParser.parseLine(repeat("\\x00", 32766)).length);
    assertRejected(repeat("a", 32767), "maximum is 32766");
    assertRejected(repeat("\\x00", 32767), "maximum is 32766");
  }

  @Test
  public void testParseSplitsOnAnyLineTerminatorAndKeepsOrder() throws Exception {
    List<byte[]> keys = parse("a\nb\r\nc\rd\n");
    assertEquals(4, keys.size());
    assertArrayEquals(Bytes.toBytes("a"), keys.get(0));
    assertArrayEquals(Bytes.toBytes("b"), keys.get(1));
    assertArrayEquals(Bytes.toBytes("c"), keys.get(2));
    assertArrayEquals(Bytes.toBytes("d"), keys.get(3));
  }

  @Test
  public void testParseSkipsBlankLinesAndKeepsEdgeSpaces() throws Exception {
    List<byte[]> keys = parse("a\n\n   \n\t\n b \n");
    assertEquals(2, keys.size());
    assertArrayEquals(Bytes.toBytes("a"), keys.get(0));
    assertArrayEquals("Spaces around a key are part of the key", Bytes.toBytes(" b "), keys.get(1));
  }

  @Test
  public void testParseErrorNamesSourceAndLineNumber() {
    try {
      parse("ok\n\nbad\\x4\n");
      fail("Expected the malformed key to be rejected");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("test source"));
      assertTrue(e.getMessage(), e.getMessage().contains("line 3"));
      assertTrue(e.getCause() instanceof IllegalArgumentException);
    }
    try {
      parse("\uFEFFabc\n");
      fail("Expected a byte order mark to be rejected");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("line 1"));
    }
  }

  @Test
  public void testParseRejectsInputWithNoKeys() {
    for (String text : new String[] { "", "\n", " \n\t\n" }) {
      try {
        parse(text);
        fail("Expected no keys to be an error for: '" + text + "'");
      } catch (IOException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("No row keys"));
        assertTrue(e.getMessage(), e.getMessage().contains("test source"));
      }
    }
  }

  @Test
  public void testReadKeysFromInlineValueDoesNotExpandVariables() throws Exception {
    Configuration conf = new Configuration();
    // get() would turn ${user.name} into the current user, which is a different key
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysInline(conf, "a${user.name}b\n\\x00\\xFF");
    List<byte[]> keys = RowKeyParser.readKeys(conf);
    assertEquals(2, keys.size());
    assertArrayEquals(Bytes.toBytes("a${user.name}b"), keys.get(0));
    assertArrayEquals(new byte[] { 0x00, (byte) 0xFF }, keys.get(1));
  }

  @Test
  public void testReadKeysFromFile() throws Exception {
    File file = tempFolder.newFile("keys.txt");
    Files.write(file.toPath(), "row1\n\\x00\\x01\r\nrow3\n".getBytes(StandardCharsets.UTF_8));
    Configuration conf = new Configuration();
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysFile(conf, file.getAbsolutePath());

    List<byte[]> keys = RowKeyParser.readKeys(conf);

    assertEquals(3, keys.size());
    assertArrayEquals(Bytes.toBytes("row1"), keys.get(0));
    assertArrayEquals(new byte[] { 0x00, 0x01 }, keys.get(1));
    assertArrayEquals(Bytes.toBytes("row3"), keys.get(2));
  }

  @Test
  public void testReadKeysFileErrorNamesTheFile() throws Exception {
    File file = tempFolder.newFile("bad-keys.txt");
    Files.write(file.toPath(), "row1\n\\xZZ\n".getBytes(StandardCharsets.UTF_8));
    Configuration conf = new Configuration();
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysFile(conf, file.getAbsolutePath());

    try {
      RowKeyParser.readKeys(conf);
      fail("Expected the malformed key to be rejected");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("bad-keys.txt"));
      assertTrue(e.getMessage(), e.getMessage().contains("line 2"));
    }
  }

  @Test
  public void testReadKeysRejectsBothSourcesAndNeitherSource() throws Exception {
    Configuration both = new Configuration();
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysFile(both, "/tmp/keys.txt");
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysInline(both, "a");
    try {
      RowKeyParser.readKeys(both);
      fail("Expected both sources to be rejected");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("only one"));
    }

    try {
      RowKeyParser.readKeys(new Configuration());
      fail("Expected no source to be rejected");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("needs"));
    }
  }
}
