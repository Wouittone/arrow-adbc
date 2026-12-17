/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.arrow.adbc.driver.ffm;

import java.lang.foreign.MemorySegment;
import org.apache.arrow.adbc.core.AdbcException;
import org.apache.arrow.adbc.core.TypedKey;

final class FfmOptions {
  private FfmOptions() {}

  static <T> T get(String kind, MemorySegment object, TypedKey<T> key) throws AdbcException {
    String name = key.getKey();
    Object value =
        switch (key.getType()) {
          case Class<?> type when type == String.class -> NativeAdbc.getOption(kind, object, name);
          case Class<?> type when type == Long.class -> NativeAdbc.getOptionInt(kind, object, name);
          case Class<?> type when type == Integer.class ->
              Math.toIntExact(NativeAdbc.getOptionInt(kind, object, name));
          case Class<?> type when type == Double.class ->
              NativeAdbc.getOptionDouble(kind, object, name);
          case Class<?> type when type == Float.class ->
              (float) NativeAdbc.getOptionDouble(kind, object, name);
          case Class<?> type when type == byte[].class ->
              NativeAdbc.getOptionBytes(kind, object, name);
          case Class<?> type when type == Boolean.class ->
              switch (NativeAdbc.getOption(kind, object, name)) {
                case String text when "true".equalsIgnoreCase(text) -> true;
                case String text when "false".equalsIgnoreCase(text) -> false;
                case String text ->
                    throw AdbcException.invalidArgument(
                        "[ffm] invalid boolean option value for " + name + ": " + text);
              };
          default ->
              throw AdbcException.notImplemented(
                  "[ffm] unsupported option type " + key.getType().getName());
        };
    return key.cast(value);
  }

  static <T> void set(String kind, MemorySegment object, TypedKey<T> key, T value)
      throws AdbcException {
    String name = key.getKey();
    switch (value) {
      case null -> NativeAdbc.setOption(kind, object, name, null);
      case String text -> NativeAdbc.setOption(kind, object, name, text);
      case Integer number -> NativeAdbc.setOptionInt(kind, object, name, number);
      case Long number -> NativeAdbc.setOptionInt(kind, object, name, number);
      case Float number -> NativeAdbc.setOptionDouble(kind, object, name, number);
      case Double number -> NativeAdbc.setOptionDouble(kind, object, name, number);
      case Boolean flag -> NativeAdbc.setOption(kind, object, name, flag.toString());
      case byte[] bytes -> NativeAdbc.setOptionBytes(kind, object, name, bytes);
      default ->
          throw AdbcException.notImplemented("[ffm] unsupported option type " + value.getClass());
    }
  }
}
