/*
 * Copyright © 2026 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.flinkrunner.connector.camel.source.file;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * The file versions a file-mode source has read, each with the last time a listing contained it.
 * The fetcher keeps one that runs ahead, and the split state one that follows what was emitted; the
 * same rules age both.
 *
 * <p>Where each new file is a unit, a version stays until no listing has contained it for the
 * retention. Where a unit is everything there is to read, the versions of the latest unit replace
 * all others: a listing unit holds every file of its listing, and a URL has one current version, so
 * content that changes back to an earlier version is read again.
 */
final class SeenSet {

  private final Map<String, Long> lastListed;
  private final boolean latestUnitOnly;

  /**
   * @param latestUnitOnly whether a unit replaces the versions seen before it
   */
  SeenSet(Map<String, Long> lastListed, boolean latestUnitOnly) {
    this.lastListed = new HashMap<>(lastListed);
    this.latestUnitOnly = latestUnitOnly;
  }

  boolean contains(String version) {
    return lastListed.containsKey(version);
  }

  Set<String> versions() {
    return Collections.unmodifiableSet(lastListed.keySet());
  }

  /** The versions of a unit are seen from {@code at}. */
  void unitRead(Set<String> versions, long at) {
    if (latestUnitOnly) {
      lastListed.clear();
    }
    versions.forEach(version -> lastListed.put(version, at));
  }

  /**
   * A listing contained these versions at {@code at}. Versions no listing has contained for {@code
   * retentionMs} are forgotten.
   */
  void listed(Set<String> versions, long at, long retentionMs) {
    for (String version : versions) {
      lastListed.computeIfPresent(version, (key, before) -> at);
    }
    lastListed.values().removeIf(before -> before < at - retentionMs);
  }

  Map<String, Long> toMap() {
    return Map.copyOf(lastListed);
  }
}
