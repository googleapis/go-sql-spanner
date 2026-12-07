/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.spannerlib.internal;

import com.google.common.base.Preconditions;
import com.sun.jna.Structure;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/** {@link GoString} is the Java representation of a Go string. */
public class GoString extends Structure implements Structure.ByValue {
  // JNA does not allow these fields to be final.

  /** The pointer to the actual string data. */
  public String p;

  /** The utf8-encoded length of the string. */
  public long n;

  public GoString(String p) {
    // Force JNA to marshal `p` as UTF-8 instead of `jna.encoding` / the JVM default charset,
    // so the native byte buffer matches the UTF-8 byte length we store in `n` below.
    setStringEncoding(StandardCharsets.UTF_8.name());
    this.p = Preconditions.checkNotNull(p);
    this.n = p.getBytes(StandardCharsets.UTF_8).length;
  }

  @Override
  protected List<String> getFieldOrder() {
    return Arrays.asList("p", "n");
  }
}
