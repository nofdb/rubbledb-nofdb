/**
 * Copyright (c) 2010 Yahoo! Inc., 2016-2020 YCSB contributors. All rights reserved.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */

package site.ycsb;

import java.util.Map;

import site.ycsb.measurements.Measurements;
import site.ycsb.workloads.CoreWorkload;

import org.apache.htrace.core.TraceScope;
import org.apache.htrace.core.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.io.*;
import static java.nio.charset.StandardCharsets.UTF_8;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import site.ycsb.RubbleKvStoreServiceGrpc.RubbleKvStoreServiceStub;

import java.util.concurrent.TimeUnit;
import java.sql.Timestamp;

/**
 * Wrapper around a "real" DB that measures latencies and counts return codes.
 * Also reports latency separately between OK and failed operations.
 */
public class DBWrapper extends DB {
  private final DB db;
  private final Measurements measurements;
  private final Tracer tracer;

  private boolean reportLatencyForEachError = false;
  private Set<String> latencyTrackedErrors = new HashSet<String>();

  private static final String REPORT_LATENCY_FOR_EACH_ERROR_PROPERTY = "reportlatencyforeacherror";
  private static final String REPORT_LATENCY_FOR_EACH_ERROR_PROPERTY_DEFAULT = "false";

  private static final String LATENCY_TRACKED_ERRORS_PROPERTY = "latencytrackederrors";

  private static final AtomicBoolean LOG_REPORT_CONFIG = new AtomicBoolean(false);
  private static final AtomicBoolean LOG_RUBBLE_CONFIG = new AtomicBoolean(false);
  private static final long DEFAULT_RUBBLE_REPLY_TIMEOUT_MS = 120000L;
  private static final long DEFAULT_RUBBLE_CHANNEL_SHUTDOWN_TIMEOUT_MS = 200L;
  private static final long DEFAULT_RUBBLE_CHANNEL_SHUTDOWN_NOW_TIMEOUT_MS = 1000L;

  private final String scopeStringCleanup;
  private final String scopeStringDelete;
  private final String scopeStringInit;
  private final String scopeStringInsert;
  private final String scopeStringRead;
  private final String scopeStringScan;
  private final String scopeStringUpdate;

  // [Rubble]
  private int shardNum;
  private int clientIdx;
  private boolean onCompletedCalled = false;
  private boolean terminationSent = false;
  private StreamObserver<Op>[][] requestObserver;
  private int[][] opsSentByStream;
  private final Object opsDoneMonitor = new Object();
  private final AtomicLong opsdone = new AtomicLong(0L);
  private final AtomicLong opssent = new AtomicLong(0L);
  private static final LongAccumulator BATCH_ID = new LongAccumulator(Long::sum, 0L);
  private static final long INVALID_KEYNUM = -1;
  private int opcount;
  private ManagedChannel channel;
  private RubbleKvStoreServiceStub asyncStub;
  private static final Logger LOGGER = LoggerFactory.getLogger(DBWrapper.class);
  // write batch
  private OpType[][] writeTypes;
  private String[][] writeKeys;
  private String[][] writeVals;
  private long[][] writeKeynums;
  private int[] writeBatchSize;
  // read batch
  private OpType[][] readTypes;
  private String[][] readKeys;
  private int[][] scanRecordCnts;
  private int[] readBatchSize;
  private boolean needReInit;
  private long replyTimeoutNanos;
  private long channelShutdownTimeoutMs;
  private volatile RuntimeException asyncFailure;
  private volatile boolean channelClosing = false;
  private CoreWorkload workload;
  // [Rubble]

  public DBWrapper(final DB db, final Tracer tracer) {
    this.db = db;
    measurements = Measurements.getMeasurements();
    this.tracer = tracer;
    final String simple = db.getClass().getSimpleName();
    scopeStringCleanup = simple + "#cleanup";
    scopeStringDelete = simple + "#delete";
    scopeStringInit = simple + "#init";
    scopeStringInsert = simple + "#insert";
    scopeStringRead = simple + "#read";
    scopeStringScan = simple + "#scan";
    scopeStringUpdate = simple + "#update";
  }

  // [Rubble]
  public int getOpsDone() {
    return (int) opsdone.get();
  }

  // For read-modify-write ops
  public void decreaseOpsDone() {
    opsdone.addAndGet(-1);
    opssent.addAndGet(-1);
  }

  public void setClientIdx(int clientidx) {
    this.clientIdx = clientidx;
  }

  public void setOpCount(int c) {
    this.opcount = c;
  }

  public void setWorkload(CoreWorkload w) {
    this.workload = w;
  }

  public void awaitOpsDone(int expectedOpsDone) {
    long startNanos = System.nanoTime();
    long deadline = startNanos + replyTimeoutNanos;

    synchronized (opsDoneMonitor) {
      while (opsdone.get() < expectedOpsDone) {
        checkAsyncFailure();

        long waitNanos = 0;
        if (replyTimeoutNanos > 0) {
          waitNanos = deadline - System.nanoTime();
          if (waitNanos <= 0) {
            throw new RuntimeException("Timed out waiting for RubbleDB replies: client=" + clientIdx
                + " expectedOpsDone=" + expectedOpsDone
                + " actualOpsDone=" + opsdone.get()
                + " opsSent=" + opssent.get()
                + " streamState=" + streamState()
                + " timeoutMs=" + TimeUnit.NANOSECONDS.toMillis(replyTimeoutNanos));
          }
        }

        try {
          if (replyTimeoutNanos > 0) {
            TimeUnit.NANOSECONDS.timedWait(opsDoneMonitor, waitNanos);
          } else {
            opsDoneMonitor.wait();
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException("Interrupted while waiting for RubbleDB replies: client=" + clientIdx
              + " expectedOpsDone=" + expectedOpsDone
              + " actualOpsDone=" + opsdone.get()
              + " opsSent=" + opssent.get(), e);
        }
      }
    }

    checkAsyncFailure();
  }

  private void markOpsDone(int count) {
    opsdone.addAndGet(count);
    synchronized (opsDoneMonitor) {
      opsDoneMonitor.notifyAll();
    }
  }

  private void checkAsyncFailure() {
    RuntimeException failure = asyncFailure;
    if (failure != null) {
      throw failure;
    }
  }

  private String streamState() {
    StringBuilder sb = new StringBuilder();
    sb.append("[");
    for (int shard = 0; shard < shardNum; shard++) {
      if (shard > 0) {
        sb.append(",");
      }
      sb.append("shard").append(shard)
        .append("{readSent=").append(opsSentByStream[shard][0])
        .append(",writeSent=").append(opsSentByStream[shard][1])
        .append("}");
    }
    sb.append("]");
    return sb.toString();
  }

  private void recordAsyncFailure(String context, Throwable t) {
    String message = "RubbleDB async reply failure at " + context
        + " client=" + clientIdx
        + " opsDone=" + getOpsDone()
        + " opsSent=" + opssent.get()
        + " opcount=" + opcount;
    RuntimeException failure = (t == null)
        ? new RuntimeException(message)
        : new RuntimeException(message, t);
    if (asyncFailure == null) {
      asyncFailure = failure;
    }
    needReInit = true;
    synchronized (opsDoneMonitor) {
      opsDoneMonitor.notifyAll();
    }
  }

  private boolean isExpectedChannelClose(Throwable t) {
    if (!channelClosing || opsdone.get() < opssent.get()) {
      return false;
    }

    io.grpc.Status.Code code = io.grpc.Status.fromThrowable(t).getCode();
    return code == io.grpc.Status.Code.UNAVAILABLE || code == io.grpc.Status.Code.CANCELLED;
  }

  private static long rubbleLongProperty(Properties properties, String propertyName,
                                         String envName, long defaultValue) {
    String value = properties.getProperty(propertyName);
    if (value == null || value.trim().isEmpty()) {
      value = System.getenv(envName);
    }
    if (value == null || value.trim().isEmpty()) {
      return defaultValue;
    }
    try {
      return Long.parseLong(value.trim());
    } catch (NumberFormatException e) {
      LOGGER.warn("Invalid RubbleDB long property {} / {}={}, using default {}",
          propertyName, envName, value, defaultValue);
      return defaultValue;
    }
  }
  // [Rubble]

  /**
   * Set the properties for this DB.
   */
  public void setProperties(Properties p) {
    db.setProperties(p);
  }

  /**
   * Get the set of properties for this DB.
   */
  public Properties getProperties() {
    return db.getProperties();
  }

  private StreamObserver<OpReply> buildReplyObserver(int shardIdx, int clientId, boolean isWrite) {
    return new StreamObserver<OpReply>() {
      private int shard = shardIdx;
      private int client = clientId;
      private boolean write = isWrite;

      private String logString(String prefix) {
        Timestamp timestamp = new Timestamp(System.currentTimeMillis());
        return prefix + " shard: " + shard + " client: " + client + " write:" + write + " " + timestamp;
      }
      
      @Override
      public void onNext(OpReply reply) {
        //LOGGER.info("receive reply from replicator");
        int batchSize = reply.getRepliesCount();
        long latency = (System.nanoTime() - reply.getTime()) / 1000;
        for (int i = 0; i < batchSize; i++) {
          String suffix = "";
          if (!reply.getReplies(i).getOk()) {
            // LOGGER.error(reply.getReplies(i).getStatus());
            suffix = "-FAILED";
          }
          switch (reply.getReplies(i).getType()) {
            case GET:
              synchronized(measurements) {
                measurements.measure("READ" + suffix, (int)latency);
              }
              break;
            case SCAN:
            synchronized(measurements) {
                measurements.measure("SCAN" + suffix, (int)latency);
              }
              break;
            case UPDATE:
              synchronized(measurements) {
                measurements.measure("UPDATE" + suffix, (int)latency);
              }
              break;
            case PUT:
              synchronized(measurements) {
                measurements.measure("INSERT" + suffix, (int)latency);
              }
              long keynum = reply.getReplies(i).getKeynum();
              if (!workload.isTwitterWorkload() && keynum != INVALID_KEYNUM) {
                workload.acknowledge(keynum);
              }
              break;
            default:
              LOGGER.error("Unsupported type!");
              break;
          }
        }

        markOpsDone(batchSize);

        // The final reply may arrive while sendBatch() is still sending the
        // termination messages. Close the streams in cleanup() after the
        // client thread has observed all replies.
      }

      @Override
      public void onError(Throwable t) {
        if (isExpectedChannelClose(t)) {
          LOGGER.debug("Ignoring expected RubbleDB reply observer close during cleanup: shard={} client={} write={}",
              shard, client, write);
          return;
        }
        System.out.println(logString("replyObserver.onError"));
        LOGGER.error("Encountered error in sendReply", t);
        recordAsyncFailure(logString("replyObserver.onError"), t);
      }

      @Override
      public void onCompleted() {
        if (opsdone.get() != opcount) {
          needReInit = true;
          recordAsyncFailure(logString("replyObserver.onCompletedBeforeOpcount"), null);
        }
        System.out.println(logString("replyObserver.onCompleted"));
        // LIMITER.release();
      }
    };
  }

  /**
   * Initialize any state for this DB.
   * Called once per DB instance; there is one DB instance per client thread.
   */
  public void init() throws DBException {
    try (final TraceScope span = tracer.newScope(scopeStringInit)) {
      db.init();

      this.reportLatencyForEachError = Boolean.parseBoolean(getProperties().
          getProperty(REPORT_LATENCY_FOR_EACH_ERROR_PROPERTY,
              REPORT_LATENCY_FOR_EACH_ERROR_PROPERTY_DEFAULT));

      if (!reportLatencyForEachError) {
        String latencyTrackedErrorsProperty = getProperties().getProperty(LATENCY_TRACKED_ERRORS_PROPERTY, null);
        if (latencyTrackedErrorsProperty != null) {
          this.latencyTrackedErrors = new HashSet<String>(Arrays.asList(
              latencyTrackedErrorsProperty.split(",")));
        }
      }

      if (LOG_REPORT_CONFIG.compareAndSet(false, true)) {
        System.err.println("DBWrapper: report latency for each error is " +
            this.reportLatencyForEachError + " and specific error codes to track" +
            " for latency are: " + this.latencyTrackedErrors.toString());
      }

      long replyTimeoutMs = rubbleLongProperty(getProperties(), "rubble.reply.timeout.ms",
          "RUBBLE_REPLY_TIMEOUT_MS", DEFAULT_RUBBLE_REPLY_TIMEOUT_MS);
      if (replyTimeoutMs < 0) {
        replyTimeoutMs = DEFAULT_RUBBLE_REPLY_TIMEOUT_MS;
      }
      replyTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(replyTimeoutMs);
      channelShutdownTimeoutMs = rubbleLongProperty(getProperties(), "rubble.channel.shutdown.timeout.ms",
          "RUBBLE_CHANNEL_SHUTDOWN_TIMEOUT_MS", DEFAULT_RUBBLE_CHANNEL_SHUTDOWN_TIMEOUT_MS);
      if (channelShutdownTimeoutMs < 0) {
        channelShutdownTimeoutMs = DEFAULT_RUBBLE_CHANNEL_SHUTDOWN_TIMEOUT_MS;
      }
      if (LOG_RUBBLE_CONFIG.compareAndSet(false, true)) {
        System.err.println("DBWrapper: RubbleDB reply timeout ms is " + replyTimeoutMs);
        System.err.println("DBWrapper: RubbleDB channel shutdown timeout ms is " + channelShutdownTimeoutMs);
      }
    }

    // [Rubble]
    channel = ManagedChannelBuilder.forTarget(getProperties().getProperty("replicator")).usePlaintext().build();
    asyncStub = RubbleKvStoreServiceGrpc.newStub(channel);
    needReInit = false;
    shardNum = Integer.parseInt(getProperties().getProperty("shard"));
    requestObserver = new StreamObserver[shardNum][2]; // one for write and one for read
    opsSentByStream = new int[shardNum][2];
    for (int i = 0; i < shardNum; i++) {
      requestObserver[i][0] = asyncStub.doOp(buildReplyObserver(i, clientIdx, false));
      requestObserver[i][1] = asyncStub.doOp(buildReplyObserver(i, clientIdx, true));
    }
    writeTypes = new OpType[shardNum][DB.BATCHSIZE];
    writeKeys  = new String[shardNum][DB.BATCHSIZE];
    writeVals  = new String[shardNum][DB.BATCHSIZE];
    writeKeynums = new long[shardNum][DB.BATCHSIZE];
    writeBatchSize = new int[shardNum];
    readTypes = new OpType[shardNum][DB.BATCHSIZE];
    readKeys  = new String[shardNum][DB.BATCHSIZE];
    scanRecordCnts = new int[shardNum][DB.BATCHSIZE];
    readBatchSize = new int[shardNum];
    // [Rubble]
  }

  /**
   * Cleanup any state for this DB.
   * Called once per DB instance; there is one DB instance per client thread.
   */
  public void cleanup() throws DBException {
    try (final TraceScope span = tracer.newScope(scopeStringCleanup)) {
      long ist = measurements.getIntendedStartTimeNs();
      long st = System.nanoTime();

      // [Rubble]
      try {
        channelClosing = true;
        completeRequestObservers();
        if (channel != null) {
          channel.shutdown();
          if (!channel.awaitTermination(channelShutdownTimeoutMs, TimeUnit.MILLISECONDS)) {
            channel.shutdownNow().awaitTermination(DEFAULT_RUBBLE_CHANNEL_SHUTDOWN_NOW_TIMEOUT_MS,
                TimeUnit.MILLISECONDS);
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        if (channel != null) {
          channel.shutdownNow();
        }
      } catch (Exception e) {
        LOGGER.error("Failed to shutdown gRPC channel", e);
      }
      // [Rubble]

      db.cleanup();
      long en = System.nanoTime();
      measure("CLEANUP", Status.OK, ist, st, en);
    }
  }

  // [Rubble]
  public void sendBatch(boolean isWrite, int shardIdx) throws Exception {
    checkAsyncFailure();
    int isWriteInt = isWrite ? 1 : 0;
    int batchSize = isWrite ? writeBatchSize[shardIdx] : readBatchSize[shardIdx];
    assert(batchSize <= DB.BATCHSIZE);
    if (batchSize == 0) {
      return;
    }

    Op.Builder builder = Op.newBuilder();
    SingleOp.Builder opBuilder = SingleOp.newBuilder();
    builder.setHasEdits(false);
    builder.setShardIdx(shardIdx);
    builder.setClientIdx(clientIdx);
    for (int i = 0; i < batchSize; i++) {
      opBuilder.setType(isWrite ? writeTypes[shardIdx][i] : readTypes[shardIdx][i]);
      opBuilder.setKey(isWrite ? writeKeys[shardIdx][i] : readKeys[shardIdx][i]);
      if (isWrite) {
        opBuilder.setValue(writeVals[shardIdx][i]);
        opBuilder.setKeynum(writeKeynums[shardIdx][i]);
      }
      opBuilder.setTargetMemId(0);
      if (opBuilder.getType() == OpType.SCAN) {
        opBuilder.setRecordCnt(scanRecordCnts[shardIdx][i]);
      }
      builder.addOps(opBuilder.build());
    }

    builder.setTime(System.nanoTime());
    BATCH_ID.accumulate(1);
    builder.setId(BATCH_ID.intValue());
    if (needReInit) {
      requestObserver[shardIdx][isWriteInt] = asyncStub.doOp(buildReplyObserver(shardIdx, clientIdx, isWrite));
      needReInit = false;
    }
    try {
      requestObserver[shardIdx][isWriteInt].onNext(builder.build());
    } catch (RuntimeException e) {
      recordAsyncFailure("requestObserver.onNext shard=" + shardIdx + " write=" + isWrite, e);
      throw e;
    }
    opsSentByStream[shardIdx][isWriteInt] += batchSize;
    if (isWrite) {
      writeBatchSize[shardIdx] = 0;
    } else {
      readBatchSize[shardIdx] = 0;
    }
    opssent.addAndGet(batchSize);
    if (opssent.get() == opcount) {
      sendTerminationMessages();
    }
  }

  private void waitForOperationReply(int expectedOpsDone) {
    awaitOpsDone(expectedOpsDone);
  }

  private void sendTerminationMessages() {
    synchronized(requestObserver) {
      if (terminationSent) {
        return;
      }

      for (int i = 0; i < shardNum; i++) {
        for (int j = 0; j < 2; j++) {
          if (opsSentByStream[i][j] == 0) {
            continue;
          }

          Op.Builder builder = Op.newBuilder();
          SingleOp.Builder opBuilder = SingleOp.newBuilder();
          opBuilder.setType(j == 1 ? OpType.PUT : OpType.GET);
          opBuilder.setKey("__rubble_termination__");
          opBuilder.setValue("");
          opBuilder.setTargetMemId(0);
          builder.setHasEdits(false);
          builder.setShardIdx(i);
          builder.setClientIdx(clientIdx);
          builder.setTime(System.nanoTime());
          builder.setId(-1);
          builder.addOps(opBuilder.build());
          requestObserver[i][j].onNext(builder.build());
          System.out.println("Client " + clientIdx + " sends TerminationMsg to shard " + i + " write=" + (j == 1));
        }
      }
      terminationSent = true;
    }
  }

  private void completeRequestObservers() {
    synchronized(requestObserver) {
      if (onCompletedCalled) {
        return;
      }

      for (int i = 0; i < shardNum; i++) {
        for (int j = 0; j < 2; j++) {
          if (opsSentByStream[i][j] == 0) {
            continue;
          }
          try {
            requestObserver[i][j].onCompleted();
          } catch (RuntimeException e) {
            LOGGER.warn("Failed to complete RubbleDB request observer shard={} write={}",
                i, j == 1, e);
          }
        }
      }
      onCompletedCalled = true;
      System.out.println("requestObserver.onCompleted client: " + clientIdx);
    }
  }
  // [Rubble]

  /**
   * Read a record from the database. Each field/value pair from the result
   * will be stored in a HashMap.
   *
   * @param table The name of the table
   * @param key The record key of the record to read.
   * @param fields The list of fields to read, or null for all of them
   * @param result A HashMap of field/value pairs for the result
   * @return The result of the operation.
   */
  public Status read(String table, String key, Set<String> fields,
                     Map<String, ByteIterator> result) {
    try (final TraceScope span = tracer.newScope(scopeStringRead)) {
      long ist = measurements.getIntendedStartTimeNs();
      long st = System.nanoTime();
      int expectedOpsDone = getOpsDone() + 1;
      Status res = Status.OK;
      // [Rubble]: send this op to replicator
      try {
        // int idx = (int)(Long.parseLong(key.substring(4)) % shardNum);
        int idx = Math.abs(key.hashCode()) % shardNum;
        readTypes[idx][readBatchSize[idx]] = OpType.GET;
        readKeys[idx][readBatchSize[idx]] = key;
        readBatchSize[idx]++;
        sendBatch(false, idx);
        waitForOperationReply(expectedOpsDone);
      } catch (Exception e) { 
        e.printStackTrace();
        res = Status.ERROR;
      }
      long en = System.nanoTime();
      // measure("READ", res, ist, st, en);
      measurements.reportStatus("READ", res);
      return res;
      // [Rubble]
    }
  }

  /**
   * Perform a range scan for a set of records in the database.
   * Each field/value pair from the result will be stored in a HashMap.
   *
   * @param table The name of the table
   * @param startkey The record key of the first record to read.
   * @param recordcount The number of records to read
   * @param fields The list of fields to read, or null for all of them
   * @param result A Vector of HashMaps, where each HashMap is a set field/value pairs for one record
   * @return The result of the operation.
   */
  public Status scan(String table, String startkey, int recordcount,
                     Set<String> fields, Vector<HashMap<String, ByteIterator>> result) {
    try (final TraceScope span = tracer.newScope(scopeStringScan)) {
      long ist = measurements.getIntendedStartTimeNs();
      long st = System.nanoTime();
      int expectedOpsDone = getOpsDone() + 1;
      Status res = Status.OK;
      // Status res = db.scan(table, startkey, recordcount, fields, result)

      // [Rubble]: send this op to replicator
      try {
        // int idx = (int)(Long.parseLong(startkey.substring(4)) % shardNum);
        int idx = Math.abs(startkey.hashCode()) % shardNum;
        readTypes[idx][readBatchSize[idx]] = OpType.SCAN;
        readKeys[idx][readBatchSize[idx]] = startkey;
        scanRecordCnts[idx][readBatchSize[idx]] = recordcount;
        readBatchSize[idx]++;
        sendBatch(false, idx);
        waitForOperationReply(expectedOpsDone);
      } catch (Exception e) {
        e.printStackTrace();
        res = Status.ERROR;
      }
      long en = System.nanoTime();
    //   measure("SCAN", res, ist, st, en);
      measurements.reportStatus("SCAN", res);
      return res;
      // [Rubble]
    }
  }

  private void measure(String op, Status result, long intendedStartTimeNanos,
                       long startTimeNanos, long endTimeNanos) {
    String measurementName = op;
    if (result == null || !result.isOk()) {
      if (this.reportLatencyForEachError ||
          this.latencyTrackedErrors.contains(result.getName())) {
        measurementName = op + "-" + result.getName();
      } else {
        measurementName = op + "-FAILED";
      }
    }
    measurements.measure(measurementName,
        (int) ((endTimeNanos - startTimeNanos) / 1000));
    measurements.measureIntended(measurementName,
        (int) ((endTimeNanos - intendedStartTimeNanos) / 1000));
  }

  /**
   * Update a record in the database. Any field/value pairs in the specified values HashMap will be written into the
   * record with the specified record key, overwriting any existing values with the same field name.
   *
   * @param table The name of the table
   * @param key The record key of the record to write.
   * @param values A HashMap of field/value pairs to update in the record
   * @return The result of the operation.
   */
  public Status update(String table, String key,
                       Map<String, ByteIterator> values) {
    try (final TraceScope span = tracer.newScope(scopeStringUpdate)) {
      long ist = measurements.getIntendedStartTimeNs();
      long st = System.nanoTime();
      int expectedOpsDone = getOpsDone() + 1;
      Status res = Status.OK;
      // [Rubble]: send this op to replicator
      try {
        // int idx = (int)(Long.parseLong(key.substring(4)) % shardNum);
        int idx = Math.abs(key.hashCode()) % shardNum;
        writeTypes[idx][writeBatchSize[idx]] = OpType.UPDATE;
        writeKeys[idx][writeBatchSize[idx]] = key;
        writeVals[idx][writeBatchSize[idx]] = new String(serializeValues(values));
        writeBatchSize[idx]++;
        sendBatch(true, idx);
        waitForOperationReply(expectedOpsDone);
      } catch (Exception e) {
        e.printStackTrace();
        res = Status.ERROR;
      }
      long en = System.nanoTime();
      // measure("UPDATE", res, ist, st, en);
      measurements.reportStatus("UPDATE", res);
      return res;
      // [Rubble]
    }
  }

  /**
   * Insert a record in the database. Any field/value pairs in the specified
   * values HashMap will be written into the record with the specified
   * record key.
   *
   * @param table The name of the table
   * @param key The record key of the record to insert.
   * @param values A HashMap of field/value pairs to insert in the record
   * @return The result of the operation.
   */
  public Status insert(String table, String key,
                       Map<String, ByteIterator> values) {
    return insert(table, key, values, INVALID_KEYNUM, "");
  }

  public Status insert(String table, String key, String value) {
    return insert(table, key, null, INVALID_KEYNUM, value);
  }

  public Status insert(String table, String key,
                       Map<String, ByteIterator> values, long keynum, String valueStr) {
    try (final TraceScope span = tracer.newScope(scopeStringInsert)) {
      long ist = measurements.getIntendedStartTimeNs();
      long st = System.nanoTime();
      int expectedOpsDone = getOpsDone() + 1;
      Status res = Status.OK;

      // [Rubble]: send this op to replicator
      try {
        // int idx = (int)(Long.parseLong(key.substring(4)) % shardNum);
        int idx = Math.abs(key.hashCode()) % shardNum;
        writeTypes[idx][writeBatchSize[idx]] = OpType.PUT;
        writeKeys[idx][writeBatchSize[idx]] = key;
        if (valueStr.isEmpty()) {
          writeVals[idx][writeBatchSize[idx]] = new String(serializeValues(values));
        } else {
          writeVals[idx][writeBatchSize[idx]] = valueStr;
        }
        writeKeynums[idx][writeBatchSize[idx]] = keynum;
        writeBatchSize[idx]++;
        sendBatch(true, idx);
        waitForOperationReply(expectedOpsDone);
      } catch (Exception e) {
        e.printStackTrace();
        res = Status.ERROR;
      }
      long en = System.nanoTime();
      // measure("INSERT", res, ist, st, en);
      measurements.reportStatus("INSERT", res);
      return res;
      // [Rubble]
    }
  }

  /**
   * Delete a record from the database.
   *
   * @param table The name of the table
   * @param key The record key of the record to delete.
   * @return The result of the operation.
   */
  public Status delete(String table, String key) {
    try (final TraceScope span = tracer.newScope(scopeStringDelete)) {
      long ist = measurements.getIntendedStartTimeNs();
      long st = System.nanoTime();
      Status res = db.delete(table, key);
      long en = System.nanoTime();
      measure("DELETE", res, ist, st, en);
      measurements.reportStatus("DELETE", res);
      return res;
    }
  }

  private byte[] serializeValues(final Map<String, ByteIterator> values) throws IOException {
    try(final ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
      final ByteBuffer buf = ByteBuffer.allocate(4);

      for(final Map.Entry<String, ByteIterator> value : values.entrySet()) {
        final byte[] keyBytes = value.getKey().getBytes(UTF_8);
        final byte[] valueBytes = value.getValue().toArray();

        buf.putInt(keyBytes.length);
        baos.write(buf.array());
        baos.write(keyBytes);

        buf.clear();

        buf.putInt(valueBytes.length);
        baos.write(buf.array());
        baos.write(valueBytes);

        buf.clear();
      }
      return baos.toByteArray();
    }
  }
}
