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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.flinkrunner.camel.Bind;
import com.datasqrl.flinkrunner.camel.FileSource;
import com.datasqrl.flinkrunner.connector.camel.source.FailOnceAfterCheckpoint;
import com.datasqrl.flinkrunner.connector.camel.source.PolledRecords;
import com.datasqrl.flinkrunner.connector.camel.source.PolledRecords.Polled;
import com.datasqrl.flinkrunner.connector.camel.source.TestHttpServer;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.camel.Exchange;
import org.apache.camel.component.file.GenericFileFilter;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ExceptionUtils;
import org.apache.sshd.common.file.virtualfs.VirtualFileSystemFactory;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.keyprovider.SimpleGeneratorHostKeyProvider;
import org.apache.sshd.sftp.server.SftpSubsystemFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs file mode against local directories, an embedded SFTP server and a local HTTP server. Every
 * line of a file is one record, emitted as {@code file:line}.
 */
class CamelFileSourceIT {

  @TempDir Path dir;

  @Test
  void givenNewFileVersions_whenPolling_thenEachIsReadOnceWithItsOwnTimestampAndFilesStay()
      throws Exception {
    writeFile("a.txt", "a1", "a2");
    writeFile("b.txt", "b1");
    Thread writer =
        afterRecords(
            3,
            () -> {
              writeFile("c.txt", "c1");
              // Replaced in place: a new version, read again.
              writeFile("a.txt", "a1", "a2", "a3");
              bumpMtime("a.txt");
            });

    List<Polled> polled =
        run(
            builder("file:" + dir + "?readLockCheckInterval=20")
                .pollInterval(Duration.ofMillis(50))
                .pollWatermarks(true),
            writer,
            seen -> values(seen).contains("a.txt:a3") && values(seen).contains("c.txt:c1"));

    // Polls in between saw the same versions and read nothing again.
    assertThat(values(polled).subList(0, 3)).containsExactly("a.txt:a1", "a.txt:a2", "b.txt:b1");
    assertThat(values(polled).subList(3, polled.size()).stream().sorted().toList())
        .containsExactly("a.txt:a1", "a.txt:a2", "a.txt:a3", "c.txt:c1");
    Map<String, Set<Long>> unitsByFile = timestampsByFile(polled);
    // a.txt was read twice, each time as its own unit.
    assertThat(unitsByFile.get("a.txt")).as("" + unitsByFile).hasSize(2);
    assertThat(unitsByFile.get("b.txt")).hasSize(1);
    assertThat(timestamps(polled)).as("one timestamp per unit: " + polled).hasSize(4);
    // Each unit's watermark comes before the next unit's first row, and no row is late.
    long previousT = Long.MIN_VALUE;
    for (Polled record : polled) {
      if (record.timestamp() != previousT && previousT != Long.MIN_VALUE) {
        assertThat(record.watermark())
            .as("%s of %s", record, polled)
            .isBetween(previousT, record.timestamp() - 1);
      }
      previousT = record.timestamp();
    }
    assertThat(filesIn(dir)).containsExactlyInAnyOrder("a.txt", "b.txt", "c.txt");
  }

  @Test
  void givenBacklog_whenReadingBounded_thenOnePollListsTheLocationForAllOfIt() throws Exception {
    int files = 300;
    IntStream.range(0, files)
        .forEach(i -> writeFile(String.format("f%03d.txt", i), String.format("r%03d", i)));
    CountingLines.FILTERED.set(0);

    List<Polled> polled =
        run(
            CamelFileSource.builder(new CountingLines("file:" + dir + "?filter=#counting"))
                .readiness(CamelFileSource.Readiness.none())
                .fetchTimeout(Duration.ofMillis(100))
                .bounded(true),
            null,
            seen -> false);

    assertThat(values(polled)).hasSize(files).isSorted();
    // One poll takes every file, and the next finds nothing left: two listings, where listing
    // once per file would be one more than there are files.
    assertThat(CountingLines.FILTERED.get()).isEqualTo(2 * files);
  }

  @Test
  void givenConverter_whenReadingAFile_thenItSeesTheFileAndRowOfEveryRecord() throws Exception {
    writeFile("a.txt", "x", "skip", "y");

    List<Polled> polled =
        run(
            CamelFileSource.builder(
                    new SkippingLines("file:" + dir),
                    (value, context) ->
                        context.exchange().getMessage().getHeader(Exchange.FILE_NAME, String.class)
                            + ":"
                            + context.row()
                            + ":"
                            + value,
                    Types.STRING)
                .readiness(CamelFileSource.Readiness.none())
                .fetchTimeout(Duration.ofMillis(100))
                .bounded(true),
            null,
            seen -> false);

    assertThat(values(polled)).containsExactly("a.txt:1:x", "a.txt:3:y");
  }

  @Test
  void givenHalfEmittedFile_whenRestoring_thenRereadFromTheStartWithTheSameTimestamp()
      throws Exception {
    writeFile("big.txt", IntStream.range(0, 2_000).mapToObj(i -> "row" + i).toArray(String[]::new));
    writeFile("small.txt", "s1");
    FailOnceAfterCheckpoint.reset();

    StreamExecutionEnvironment env = env(FailOnceAfterCheckpoint.withOneRestart());
    env.enableCheckpointing(50);
    List<Polled> polled =
        PolledRecords.collect(
            env,
            builder("file:" + dir)
                .readiness(CamelFileSource.Readiness.none())
                .bounded(true)
                .build(),
            stream -> stream.map(new FailOnceAfterCheckpoint<>(600, 1)),
            seen -> false);

    assertThat(FailOnceAfterCheckpoint.failed()).isTrue();
    Set<String> expected = new TreeSet<>();
    IntStream.range(0, 2_000).forEach(i -> expected.add("big.txt:row" + i));
    expected.add("small.txt:s1");
    assertThat(new TreeSet<>(values(polled))).isEqualTo(expected);
    Map<String, Set<Long>> unitsByFile = timestampsByFile(polled);
    assertThat(unitsByFile.get("big.txt"))
        .as("re-read with a new timestamp: " + unitsByFile)
        .hasSize(1);
    assertThat(unitsByFile.get("small.txt").iterator().next())
        .isGreaterThan(unitsByFile.get("big.txt").iterator().next());
    assertThat(polled)
        .as("nothing was re-read: " + polled.size())
        .hasSizeGreaterThan(expected.size());
  }

  @Test
  void givenListingUnit_whenTheListingChanges_thenEveryFileIsReadAgain() throws Exception {
    writeFile("part-1.csv", "p1");
    writeFile("part-2.csv", "p2");
    Thread writer = afterRecords(2, () -> writeFile("part-3.csv", "p3"));

    List<Polled> polled =
        run(
            builder("file:" + dir)
                .readiness(CamelFileSource.Readiness.none())
                .snapshotUnit(CamelFileSource.SnapshotUnit.LISTING)
                .pollInterval(Duration.ofMillis(50))
                .pollWatermarks(true),
            writer,
            seen -> seen.size() >= 5);

    Map<Long, Set<String>> byUnit = new TreeMap<>();
    for (Polled record : polled) {
      byUnit.computeIfAbsent(record.timestamp(), t -> new TreeSet<>()).add(record.value());
    }
    assertThat(new ArrayList<>(byUnit.values()))
        .isEqualTo(
            List.of(
                Set.of("part-1.csv:p1", "part-2.csv:p2"),
                Set.of("part-1.csv:p1", "part-2.csv:p2", "part-3.csv:p3")));
    long firstUnit = byUnit.keySet().iterator().next();
    polled.stream()
        .filter(record -> record.timestamp() != firstUnit)
        .forEach(
            record -> assertThat(record.watermark()).isBetween(firstUnit, record.timestamp() - 1));
  }

  @Test
  void givenFileWithoutItsTriggerFile_whenPolling_thenHeldBackUntilTheTriggerExists()
      throws Exception {
    writeFile("gl.dat", "posting");
    AtomicReference<Long> triggeredAt = new AtomicReference<>();
    Thread trigger =
        new Thread(
            () -> {
              sleep(1_000);
              triggeredAt.set(System.currentTimeMillis());
              writeFile("gl.dat.done");
            });

    List<Polled> polled =
        run(
            builder("file:" + dir)
                .readiness(CamelFileSource.Readiness.trigger(".done"))
                .pollInterval(Duration.ofMillis(50)),
            trigger,
            seen -> !seen.isEmpty());

    assertThat(values(polled)).containsExactly("gl.dat:posting");
    assertThat(polled.get(0).timestamp())
        .as("read before its trigger file")
        .isGreaterThanOrEqualTo(triggeredAt.get());
  }

  @Test
  void givenMinRowRatio_whenAUnitShrinksBelowIt_thenFails() throws Exception {
    writeFile("2026-10-01.csv", "r1", "r2", "r3", "r4", "r5");
    writeFile("2026-10-02.csv", "r1");

    assertThatThrownBy(
            () ->
                run(
                    builder("file:" + dir)
                        .readiness(CamelFileSource.Readiness.none())
                        .minRowRatio(0.5)
                        .bounded(true),
                    null,
                    seen -> false))
        .isInstanceOf(Exception.class)
        .satisfies(
            e ->
                assertThat(
                        ExceptionUtils.findThrowableWithMessage(
                            e, "has 1 rows, fewer than 0.5 of the previous unit's 5"))
                    .as(ExceptionUtils.stringifyException(e))
                    .isPresent());
  }

  @Test
  void givenEndpointThatWouldModifyTheLocation_whenRunning_thenRejected() {
    assertThatThrownBy(
            () -> run(builder("file:" + dir + "?delete=true").bounded(true), null, seen -> false))
        .isInstanceOf(Exception.class)
        .satisfies(
            e ->
                assertThat(
                        ExceptionUtils.findThrowableWithMessage(
                            e, "never modifies the source location"))
                    .as(ExceptionUtils.stringifyException(e))
                    .isPresent());
  }

  /** In ack mode, SFTP delivered a file waiting for its ack again on every poll. */
  @Test
  void givenSftpLocation_whenPolling_thenEachFileIsReadOnce() throws Exception {
    Path root = Files.createDirectories(dir.resolve("sftp"));
    Path inbox = Files.createDirectories(root.resolve("inbox"));
    SshServer sftp = SshServer.setUpDefaultServer();
    sftp.setHost("localhost");
    sftp.setPort(0);
    sftp.setKeyPairProvider(new SimpleGeneratorHostKeyProvider(dir.resolve("hostkey.ser")));
    sftp.setPasswordAuthenticator((user, password, session) -> "secret".equals(password));
    sftp.setSubsystemFactories(List.of(new SftpSubsystemFactory()));
    sftp.setFileSystemFactory(new VirtualFileSystemFactory(root));
    sftp.start();
    try {
      Files.writeString(inbox.resolve("a.txt"), "a1\na2\n");
      Files.writeString(inbox.resolve("b.txt"), "b1\n");
      Thread writer =
          afterRecords(
              3,
              () -> {
                // Several polls go by before the last file arrives.
                sleep(500);
                writeQuietly(inbox.resolve("z.txt"), "z1\n");
              });
      String uri =
          "sftp://tester@localhost:"
              + sftp.getPort()
              + "/inbox?password=secret"
              + "&strictHostKeyChecking=no&useUserKnownHostsFile=false"
              + "&readLockCheckInterval=50";

      List<Polled> polled =
          run(
              builder(uri).pollInterval(Duration.ofMillis(50)),
              writer,
              seen -> values(seen).contains("z.txt:z1"));

      assertThat(values(polled)).containsExactly("a.txt:a1", "a.txt:a2", "b.txt:b1", "z.txt:z1");
      assertThat(filesIn(inbox)).containsExactlyInAnyOrder("a.txt", "b.txt", "z.txt");
    } finally {
      sftp.stop();
    }
  }

  @Test
  void givenUrl_whenPolling_thenReadAgainOnlyWhenItsContentChanges() throws Exception {
    AtomicReference<String> content = new AtomicReference<>("v1-a\nv1-b\n");
    AtomicReference<String> etag = new AtomicReference<>("\"1\"");
    AtomicInteger notModified = new AtomicInteger();
    try (TestHttpServer server =
        new TestHttpServer(
            "/sdn.csv",
            request -> {
              if (etag.get().equals(request.headers().getFirst("If-None-Match"))) {
                notModified.incrementAndGet();
                return new TestHttpServer.Response(304, "", Map.of("ETag", etag.get()));
              }
              return new TestHttpServer.Response(200, content.get(), Map.of("ETag", etag.get()));
            })) {
      Thread publisher =
          afterRecords(
              2,
              () -> {
                while (notModified.get() < 2) {
                  sleep(10);
                }
                // Republished unchanged: a new ETag but the same content.
                etag.set("\"2\"");
                while (notModified.get() < 4) {
                  sleep(10);
                }
                content.set("v2-a\n");
                etag.set("\"3\"");
              });

      List<Polled> polled =
          run(
              builder(server.url("/sdn.csv")).pollInterval(Duration.ofMillis(50)),
              publisher,
              seen -> values(seen).contains("/sdn.csv:v2-a"));

      assertThat(values(polled)).containsExactly("/sdn.csv:v1-a", "/sdn.csv:v1-b", "/sdn.csv:v2-a");
      assertThat(notModified.get()).isGreaterThanOrEqualTo(4);
    }
  }

  @Test
  void givenUrlContentThatChangesBack_whenPolling_thenEarlierContentIsReadAgain() throws Exception {
    AtomicReference<String> content = new AtomicReference<>("a\n");
    try (TestHttpServer server =
        new TestHttpServer(
            "/doc", request -> new TestHttpServer.Response(200, content.get(), Map.of()))) {
      Thread publisher =
          afterRecords(
              1,
              () -> {
                content.set("b\n");
                PolledRecords.awaitCollected(2);
                content.set("a\n");
                PolledRecords.awaitCollected(3);
                content.set("c\n");
              });

      List<Polled> polled =
          run(
              builder(server.url("/doc")).pollInterval(Duration.ofMillis(50)),
              publisher,
              seen -> values(seen).contains("/doc:c"));

      assertThat(values(polled)).containsExactly("/doc:a", "/doc:b", "/doc:a", "/doc:c");
    }
  }

  @Test
  void givenSecondInput_whenReadingWithWatermarks_thenIdleBetweenPollsAndNoRowIsLate()
      throws Exception {
    PolledRecords.resetCollected();
    Thread writer =
        new Thread(
            () -> {
              // The location stays empty until the operator's watermark has moved without it.
              PolledRecords.awaitOperatorWatermark();
              writeFile("a.txt", "a1", "a2");
              PolledRecords.awaitCollected(2);
              writeFile("b.txt", "b1");
            });
    writer.setDaemon(true);
    writer.start();

    List<Polled> seen =
        PolledRecords.collectBesideClock(
            env(new Configuration()),
            CamelFileSource.builder(new SlowLines("file:" + dir + "?readLockCheckInterval=20"))
                .fetchTimeout(Duration.ofMillis(100))
                .pollInterval(Duration.ofMillis(50))
                .pollWatermarks(true)
                .build(),
            all -> values(PolledRecords.records(all)).contains("b1"));

    assertThat(PolledRecords.ticksBeforeFirstRecord(seen))
        .as("the operator's watermark while the location had nothing new")
        .anyMatch(tick -> tick.watermark() > Long.MIN_VALUE);
    List<Polled> records = PolledRecords.records(seen);
    assertThat(records).as("records behind the operator's watermark").noneMatch(Polled::isLate);
    assertThat(timestamps(records)).as("units with records").hasSize(2);
  }

  @Test
  void givenSeenSetOfLatestUnitOnly_whenUnitIsRead_thenEarlierVersionsAreForgotten() {
    SeenSet seen = new SeenSet(Map.of(), true);

    seen.unitRead(Set.of("doc@sha256:a"), 1_000);
    seen.unitRead(Set.of("doc@sha256:b"), 2_000);

    assertThat(seen.versions()).containsExactly("doc@sha256:b");
    assertThat(seen.contains("doc@sha256:a")).isFalse();
  }

  @Test
  void givenVersionNoListingContains_whenTheRetentionPasses_thenSplitStateEvictsIt()
      throws Exception {
    FileSplitState state = new FileSplitState(FileSplit.initial(), false);
    state.unitStarted(1_000, "a@1@1");
    state.unitCompleted(1_000, Set.of("a@1@1"), 3, 10_000);
    state.unitStarted(1_001, "b@1@1");
    state.unitCompleted(1_001, Set.of("b@1@1"), 3, 10_000);
    state.unitStarted(1_002, "c@1@1");

    // b is still listed; a isn't, and goes once the retention has passed.
    state.listed(Set.of("b@1@1"), 15_000, 10_000);
    assertThat(state.toSplit().seen().keySet()).containsExactlyInAnyOrder("a@1@1", "b@1@1");
    state.listed(Set.of("b@1@1"), 21_000, 10_000);
    assertThat(state.toSplit().seen().keySet()).containsExactly("b@1@1");

    FileSplit split = state.toSplit();
    assertThat(split.unitT()).isEqualTo(1_002);
    assertThat(split.unitKey()).isEqualTo("c@1@1");
    assertThat(
            FileSplitSerializer.INSTANCE.deserialize(
                1, FileSplitSerializer.INSTANCE.serialize(split)))
        .isEqualTo(split);
  }

  // --- fixtures

  /** Every line of a file is a record, emitted as {@code name:line}. */
  static final class Lines implements FileSource<String, String> {

    private final String location;

    Lines(String location) {
      this.location = location;
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public Iterable<String> records(Exchange file) {
      // A URL's name is the URL; keep only its path.
      String name = file.getMessage().getHeader(Exchange.FILE_NAME, String.class);
      String prefix = name.replaceFirst("^https?://[^/]+", "") + ":";
      return file.getMessage().getBody(String.class).lines().map(line -> prefix + line).toList();
    }

    @Override
    public String map(String line) {
      return line;
    }
  }

  /**
   * Every line of a file is a record. Parsing takes longer than the second input's watermark trails
   * the wall clock, as a download would.
   */
  static final class SlowLines implements FileSource<String, String> {

    private final String location;

    SlowLines(String location) {
      this.location = location;
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public Iterable<String> records(Exchange file) throws InterruptedException {
      Thread.sleep(3 * PolledRecords.CLOCK_LAG.toMillis());
      return file.getMessage().getBody(String.class).lines().toList();
    }

    @Override
    public String map(String line) {
      return line;
    }
  }

  /** Every line of a file is a record, and its location counts the files it filters. */
  public static final class CountingLines implements FileSource<String, String> {

    static final AtomicInteger FILTERED = new AtomicInteger();

    private final String location;

    CountingLines(String location) {
      this.location = location;
    }

    @Bind("counting")
    public GenericFileFilter<Object> counting() {
      return file -> {
        FILTERED.incrementAndGet();
        return true;
      };
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public Iterable<String> records(Exchange file) {
      return file.getMessage().getBody(String.class).lines().toList();
    }

    @Override
    public String map(String line) {
      return line;
    }
  }

  /** Every line of a file is a record, emitted as is; the line {@code skip} is dropped. */
  static final class SkippingLines implements FileSource<String, String> {

    private final String location;

    SkippingLines(String location) {
      this.location = location;
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public Iterable<String> records(Exchange file) {
      return file.getMessage().getBody(String.class).lines().toList();
    }

    @Override
    public String map(String line) {
      return "skip".equals(line) ? null : line;
    }
  }

  private static CamelFileSource.Builder<String, String, String> builder(String location) {
    return CamelFileSource.builder(new Lines(location)).fetchTimeout(Duration.ofMillis(100));
  }

  private static List<Polled> run(
      CamelFileSource.Builder<String, String, String> builder,
      Thread sideEffect,
      Predicate<List<Polled>> done)
      throws Exception {
    PolledRecords.resetCollected();
    if (sideEffect != null) {
      sideEffect.setDaemon(true);
      sideEffect.start();
    }
    return PolledRecords.collect(env(new Configuration()), builder.build(), done);
  }

  /**
   * Runs {@code action} once the test has collected {@code count} records. Not started until the
   * job runs.
   */
  private static Thread afterRecords(int count, Runnable action) {
    return new Thread(
        () -> {
          PolledRecords.awaitCollected(count);
          action.run();
        });
  }

  private void writeFile(String name, String... lines) {
    writeQuietly(dir.resolve(name), lines.length == 0 ? "" : String.join("\n", lines) + "\n");
  }

  private void bumpMtime(String name) {
    try {
      Path path = dir.resolve(name);
      Files.setLastModifiedTime(
          path, FileTime.fromMillis(Files.getLastModifiedTime(path).toMillis() + 2_000));
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void writeQuietly(Path path, String content) {
    try {
      Files.writeString(path, content);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Set<String> filesIn(Path directory) throws IOException {
    try (Stream<Path> files = Files.list(directory)) {
      return files
          .filter(Files::isRegularFile)
          .map(p -> p.getFileName().toString())
          .collect(Collectors.toCollection(TreeSet::new));
    }
  }

  private static StreamExecutionEnvironment env(Configuration config) {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
    env.setParallelism(1);
    return env;
  }

  private static List<String> values(List<Polled> polled) {
    return polled.stream().map(Polled::value).toList();
  }

  private static Set<Long> timestamps(List<Polled> polled) {
    return polled.stream().map(Polled::timestamp).collect(Collectors.toSet());
  }

  private static Map<String, Set<Long>> timestampsByFile(List<Polled> polled) {
    Map<String, Set<Long>> byFile = new HashMap<>();
    for (Polled record : polled) {
      byFile
          .computeIfAbsent(record.value().split(":")[0], f -> new TreeSet<>())
          .add(record.timestamp());
    }
    return byFile;
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
