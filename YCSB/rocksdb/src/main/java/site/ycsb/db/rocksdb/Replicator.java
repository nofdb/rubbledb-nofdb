package site.ycsb.db.rocksdb;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import site.ycsb.*;
import site.ycsb.RubbleKvStoreServiceGrpc.RubbleKvStoreServiceStub;
import site.ycsb.RubbleKvStoreServiceGrpc.RubbleKvStoreServiceBlockingStub;

import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import static java.nio.charset.StandardCharsets.UTF_8;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.List;
import java.sql.Timestamp;


/**
 * Replicator in chain replication.
 *
 * @author Haoyu Li.
 */
public class Replicator {
  private static final String DEFAULT_RUBBLE_SSH_OPTS =
      "-o BatchMode=yes " +
      "-o ConnectTimeout=10 " +
      "-o ServerAliveInterval=30 " +
      "-o ServerAliveCountMax=6 " +
      "-o StrictHostKeyChecking=no " +
      "-o UserKnownHostsFile=/dev/null " +
      "-o LogLevel=ERROR";
  private static final long DEFAULT_RUBBLE_SSH_RETRY_SLEEP_MS = 1000L;
  private final int shardNum;
  private final int clientNum;
  private static Properties props;
  private final int port;
  private final Server server;
  private final ManagedChannel[] headChannel;
  private final ManagedChannel[] tailChannel;
  private static RubbleKvStoreServiceStub[] headStub; // added static
  private static RubbleKvStoreServiceStub[] tailStub;
  private final StreamObserver[][][] observerMap; // keys are [shardIdx][clientIdx][isWrite]
  private final ExecutorService threadPoolExecutor = Executors.newFixedThreadPool(16);
  private static final Logger LOGGER = LoggerFactory.getLogger(Replicator.class);

  // HEARTBEAT
  private static List<List<ManagedChannel>> channels;
  private static int[] replicationFactor;
  private static long needRestart = 0;
  private final LongAccumulator opssent = new LongAccumulator(Long::sum, 0L); 
  private final LongAccumulator maxThreads = new LongAccumulator(Long::sum, 0L);
  private final Thread[] recoverThreads;
  private final boolean recoveryEnabled;
  private volatile boolean stopping = false;
  // HEARTBEAT
  private static final Object BREAKDOWN_LOCK = new Object();
  private static boolean breakdownConfigured = false;
  private static boolean breakdownEnabled = false;
  private static long breakdownSampleStartOp = 1L;
  private static long breakdownSampleLimit = 0L;
  private static String breakdownPhase = "unknown";
  private static String breakdownClockDomain = "unknown";
  private static String breakdownNodeId = "unknown";
  private static String breakdownProcessId = "unknown";
  private static BufferedWriter breakdownWriter = null;
  private static final boolean RUBBLE_CLOCK_NATIVE_LOADED = loadRubbleClockNative();

  private static String propertyOrEnv(String property, String env, String fallback) {
    String value = props == null ? null : props.getProperty(property);
    if (value != null && !value.trim().isEmpty()) {
      return value.trim();
    }
    value = System.getenv(env);
    if (value != null && !value.trim().isEmpty()) {
      return value.trim();
    }
    return fallback;
  }

  private static boolean boolValue(String value) {
    return "1".equals(value) || "true".equalsIgnoreCase(value)
        || "yes".equalsIgnoreCase(value) || "on".equalsIgnoreCase(value);
  }

  private static long longPropertyOrEnv(String property, String env, long fallback) {
    String value = propertyOrEnv(property, env, Long.toString(fallback));
    try {
      return Long.parseLong(value);
    } catch (NumberFormatException e) {
      LOGGER.warn("Invalid RubbleDB long property {} / {}={}, using default {}",
          property, env, value, fallback);
      return fallback;
    }
  }

  private static String sanitizeFilePart(String value) {
    return value.replaceAll("[^A-Za-z0-9_.-]", "_");
  }

  private static String processNamePart() {
    return sanitizeFilePart(ManagementFactory.getRuntimeMXBean().getName());
  }

  private static native long nofdbClockRealtimeNs();

  private static boolean loadRubbleClockNative() {
    String explicitLib = System.getenv("NOFDB_EVAL_SYNC_CLOCK_LIB");
    if (explicitLib != null && !explicitLib.trim().isEmpty()) {
      try {
        System.load(explicitLib.trim());
        return true;
      } catch (Throwable t) {
        return false;
      }
    }
    try {
      System.loadLibrary("nofdb_eval_sync_clock");
      return true;
    } catch (Throwable t) {
      return false;
    }
  }

  private static long rubbleNowNs() {
    if (RUBBLE_CLOCK_NATIVE_LOADED) {
      long value = nofdbClockRealtimeNs();
      if (value > 0L) {
        return value;
      }
    }
    return System.currentTimeMillis() * 1000000L;
  }

  private static String rubbleClockDomainPrefix(String component) {
    return (RUBBLE_CLOCK_NATIVE_LOADED ? "ptp_realtime:" : "fallback_realtime_ms:")
        + component + ":";
  }

  private static void configureBreakdownLogger() {
    synchronized (BREAKDOWN_LOCK) {
      if (breakdownConfigured) {
        return;
      }
      breakdownConfigured = true;
      breakdownEnabled = boolValue(propertyOrEnv("rubble.latency.breakdown",
          "RUBBLE_LATENCY_BREAKDOWN", "false"));
      breakdownSampleStartOp = longPropertyOrEnv("rubble.breakdown.sample.start.op",
          "RUBBLE_BREAKDOWN_SAMPLE_START_OP", 1L);
      if (breakdownSampleStartOp < 1L) {
        breakdownSampleStartOp = 1L;
      }
      breakdownSampleLimit = longPropertyOrEnv("rubble.breakdown.sample.limit",
          "RUBBLE_BREAKDOWN_SAMPLE_LIMIT", 0L);
      breakdownPhase = propertyOrEnv("rubble.phase", "RUBBLE_PHASE", "unknown");
      breakdownProcessId = processNamePart();
      breakdownNodeId = propertyOrEnv("rubble.node.id", "RUBBLE_LOCAL_NODE_ID", "replicator");
      breakdownClockDomain = rubbleClockDomainPrefix("replicator") + breakdownNodeId + ":" + breakdownProcessId;
      if (!breakdownEnabled) {
        return;
      }

      String dirValue = propertyOrEnv("rubble.breakdown.dir", "RUBBLE_BREAKDOWN_DIR",
          "/users/root/outputs/breakdown");
      try {
        Path dir = Paths.get(dirValue);
        Files.createDirectories(dir);
        Path file = dir.resolve("replicator_" + processNamePart() + ".tsv");
        breakdownWriter = Files.newBufferedWriter(file, UTF_8,
            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        breakdownWriter.write("source\trole\tevent\tphase\top_id\tclient_send_ns\tshard\tclient\tis_write\t"
            + "op_type\tkey_hash\tstart_ns\tend_ns\tduration_ns\tclock_domain\tnode_id\tprocess_id\t"
            + "ref_start_ns\tref_end_ns\toffset_to_client_ns\toffset_error_ns\ttarget_addr\n");
        breakdownWriter.flush();
        LOGGER.info("RubbleDB latency breakdown enabled sample_start_op={} sample_limit={} phase={}",
            breakdownSampleStartOp, breakdownSampleLimit, breakdownPhase);
      } catch (IOException e) {
        breakdownEnabled = false;
        LOGGER.warn("Failed to initialize RubbleDB replicator latency breakdown logger", e);
      }
    }
  }

  private static boolean shouldLogBreakdown(int opId) {
    if (!breakdownEnabled || opId < breakdownSampleStartOp) {
      return false;
    }
    if (breakdownSampleLimit <= 0) {
      return true;
    }
    return opId < breakdownSampleStartOp + breakdownSampleLimit;
  }

  private static TraceSpan traceSpan(String source, String role, String event,
                                     long startNs, long endNs) {
    return TraceSpan.newBuilder()
        .setSource(source)
        .setRole(role)
        .setEvent(event)
        .setDurationNs(Math.max(0L, endNs - startNs))
        .setStartNs(startNs)
        .setEndNs(endNs)
        .setClockDomain(breakdownClockDomain)
        .setNodeId(breakdownNodeId)
        .setProcessId(breakdownProcessId)
        .build();
  }

  private static Op addTraceSpan(Op request, String source, String role, String event,
                                 long startNs, long endNs) {
    if (request == null || !shouldLogBreakdown(request.getId())) {
      return request;
    }
    return request.toBuilder()
        .addTraceSpans(traceSpan(source, role, event, startNs, endNs))
        .build();
  }

  private static OpReply addTraceSpan(OpReply reply, String source, String role, String event,
                                      long startNs, long endNs) {
    if (reply == null || !shouldLogBreakdown(reply.getId())) {
      return reply;
    }
    return reply.toBuilder()
        .addTraceSpans(traceSpan(source, role, event, startNs, endNs))
        .build();
  }

  private static String localBreakdownMetaSuffix() {
    return "\t" + breakdownClockDomain
        + "\t" + breakdownNodeId
        + "\t" + breakdownProcessId
        + "\t0\t0\t0\t0\t";
  }

  private static void logBreakdown(String event, Op request, long startNs, long endNs) {
    if (request == null || !shouldLogBreakdown(request.getId())) {
      return;
    }
    String opType = "UNKNOWN";
    int keyHash = 0;
    boolean isWrite = false;
    if (request.getOpsCount() > 0) {
      SingleOp op = request.getOps(0);
      opType = op.getType().name();
      keyHash = op.getKey().hashCode();
      isWrite = op.getType() != OpType.GET && op.getType() != OpType.SCAN;
    }
    writeBreakdownLine("replicator\treplicator\t" + event + "\t" + breakdownPhase
        + "\t" + request.getId()
        + "\t" + request.getTime()
        + "\t" + request.getShardIdx()
        + "\t" + request.getClientIdx()
        + "\t" + (isWrite ? 1 : 0)
        + "\t" + opType
        + "\t" + keyHash
        + "\t" + startNs
        + "\t" + endNs
        + "\t" + Math.max(0L, endNs - startNs)
        + localBreakdownMetaSuffix()
        + "\n");
  }

  private static void logBreakdown(String event, OpReply reply, long startNs, long endNs) {
    if (reply == null || reply.getRepliesCount() == 0 || !breakdownEnabled) {
      return;
    }
    int opId = reply.getId() == 0 ? -1 : reply.getId();
    if (!shouldLogBreakdown(opId)) {
      return;
    }
    SingleOpReply op = reply.getReplies(0);
    boolean isWrite = op.getType() != OpType.GET && op.getType() != OpType.SCAN;
    writeBreakdownLine("replicator\treplicator\t" + event + "\t" + breakdownPhase
        + "\t" + opId
        + "\t" + reply.getTime()
        + "\t" + reply.getShardIdx()
        + "\t" + reply.getClientIdx()
        + "\t" + (isWrite ? 1 : 0)
        + "\t" + op.getType().name()
        + "\t" + op.getKey().hashCode()
        + "\t" + startNs
        + "\t" + endNs
        + "\t" + Math.max(0L, endNs - startNs)
        + localBreakdownMetaSuffix()
        + "\n");
  }

  private static void writeBreakdownLine(String line) {
    if (!breakdownEnabled) {
      return;
    }
    synchronized (BREAKDOWN_LOCK) {
      if (breakdownWriter == null) {
        return;
      }
      try {
        breakdownWriter.write(line);
        breakdownWriter.flush();
      } catch (IOException e) {
        breakdownEnabled = false;
        LOGGER.warn("Failed to write RubbleDB replicator latency breakdown log", e);
      }
    }
  }

  private static String[] configuredRubbleNodeIps(int rf) {
    String configured = propertyOrEnv("rubble.node.ips", "RUBBLE_NODE_IPS", "");
    if (!configured.isEmpty()) {
      String[] parts = configured.trim().split("[,\\s]+");
      if (parts.length >= rf) {
        return parts;
      }
    }

    String[] defaults = new String[rf];
    for (int i = 0; i < rf; i++) {
      defaults[i] = "10.10.1." + (i + 2);
    }
    return defaults;
  }

  private static String configuredRubbleNodeIp(int idx, int rf) {
    return configuredRubbleNodeIps(rf)[idx];
  }

  private static String configuredRubbleNodeIpsCsv(int rf) {
    String[] ips = configuredRubbleNodeIps(rf);
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < ips.length; i++) {
      if (i > 0) {
        builder.append(",");
      }
      builder.append(ips[i]);
    }
    return builder.toString();
  }

  private static String configuredReplicatorAddr() {
    return propertyOrEnv("rubble.replicator.addr", "RUBBLE_REPLICATOR_ADDR", "10.10.1.1:50040");
  }

  private static String configuredSshOpts() {
    return propertyOrEnv("rubble.ssh.opts", "RUBBLE_SSH_OPTS", DEFAULT_RUBBLE_SSH_OPTS);
  }

  private static long configuredSshRetrySleepMs() {
    String value = propertyOrEnv("rubble.ssh.retry.sleep.ms", "RUBBLE_SSH_RETRY_SLEEP_MS",
        Long.toString(DEFAULT_RUBBLE_SSH_RETRY_SLEEP_MS));
    try {
      return Long.parseLong(value);
    } catch (NumberFormatException e) {
      return DEFAULT_RUBBLE_SSH_RETRY_SLEEP_MS;
    }
  }

  private static String shellQuote(String value) {
    return "'" + value.replace("'", "'\"'\"'") + "'";
  }

  private static String sshCommand(String ip, String remoteCommand) {
    String opts = configuredSshOpts();
    if (opts == null) {
      opts = "";
    }
    opts = opts.trim();
    String optsPart = opts.isEmpty() ? "" : " " + opts;
    return "ssh" + optsPart + " " + shellQuote("root@" + ip) + " " + shellQuote(remoteCommand);
  }
  
  public Replicator() throws IOException {
    configureBreakdownLogger();
    this.shardNum = Integer.parseInt(props.getProperty("shard"));
    this.clientNum = Integer.parseInt(props.getProperty("client"));
    String[] headNode = new String[shardNum];
    String[] tailNode = new String [shardNum];
    this.headChannel = new ManagedChannel[shardNum];
    this.tailChannel = new ManagedChannel[shardNum];
    this.headStub = new RubbleKvStoreServiceStub[shardNum];
    this.tailStub = new RubbleKvStoreServiceStub[shardNum];
    this.observerMap = new StreamObserver[shardNum][clientNum][2];
    this.port = Integer.parseInt(props.getProperty("port"));
    ServerBuilder serverBuilder = ServerBuilder.forPort(port).addService(new RubbleKvStoreService());
    serverBuilder.maxInboundMessageSize(128 * 1024 * 1024);
    this.server = serverBuilder.build();
    this.recoverThreads = new Thread[shardNum];
    this.recoveryEnabled = Boolean.parseBoolean(
        propertyOrEnv("rubble.recovery.enabled", "RUBBLE_RECOVERY_ENABLED", "true"));
    for (int i = 0; i < shardNum; i++) {
      headNode[i] = props.getProperty("head"+i);
      tailNode[i] = props.getProperty("tail"+i);
      
      this.headChannel[i] = ManagedChannelBuilder.forTarget(headNode[i]).usePlaintext().build();
      this.tailChannel[i] = ManagedChannelBuilder.forTarget(tailNode[i]).usePlaintext().build();
      this.headStub[i] = RubbleKvStoreServiceGrpc.newStub(this.headChannel[i]);
      this.tailStub[i] = RubbleKvStoreServiceGrpc.newStub(this.tailChannel[i]);

      if (recoveryEnabled) {
        // We only support tail recovery right now
        // TODO: support head and middle failures
        this.recoverThreads[i] = new Thread(new RecoverThread(i, tailNode[i]));
        this.recoverThreads[i].setName("rubble-recover-" + i);
        this.recoverThreads[i].setDaemon(true);
      }
    }
  }

  public void start() throws IOException {
    server.start();
    LOGGER.info("Server started, listening on " + port);

    if (recoveryEnabled) {
      for (int i = 0; i < shardNum; i++) {
        recoverThreads[i].start();
      }
    } else {
      LOGGER.info("RubbleDB recovery monitor disabled");
    }

    Runtime.getRuntime().addShutdownHook(new Thread() {
      @Override
      public void run() {
        System.err.println("*** shutting down gRPC server since JVM is shutting down");
        try {
          Replicator.this.stop();
        } catch (InterruptedException e) {
          e.printStackTrace(System.err);
        }
        System.err.println("*** server shut down");
      }
    });
  }

  public void stop() throws InterruptedException {
    stopping = true;
    for (int i = 0; i < shardNum; i++) {
      if (recoverThreads[i] != null) {
        recoverThreads[i].interrupt();
      }
    }
    if (server != null) {
      threadPoolExecutor.shutdownNow();
      server.shutdown().awaitTermination(30, TimeUnit.SECONDS);
    }
    for (int i = 0; i < shardNum; i++) {
      if (headChannel[i] != null) {
        headChannel[i].shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
      }
      if (tailChannel[i] != null) {
        tailChannel[i].shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
      }
    }
    for (int i = 0; i < shardNum; i++) {
      if (recoverThreads[i] != null) {
        recoverThreads[i].join(1000);
      }
    }
    synchronized (BREAKDOWN_LOCK) {
      if (breakdownWriter != null) {
        try {
          breakdownWriter.flush();
          breakdownWriter.close();
        } catch (IOException e) {
          LOGGER.warn("Failed to close RubbleDB replicator latency breakdown logger", e);
        } finally {
          breakdownWriter = null;
        }
      }
    }
  }

  private void blockUntilShutdown() throws InterruptedException {
    if (server != null) {
      server.awaitTermination();
    }
  }
  
  public static void main(String[] args) throws Exception {
    //LOGGER.info("Replicator started");
    props = Client.parseArguments(args);
    Replicator server = new Replicator();
    server.start();
    server.blockUntilShutdown();
  }

  private class RubbleKvStoreService extends RubbleKvStoreServiceGrpc.RubbleKvStoreServiceImplBase {
    private final LongAccumulator observerAccumulator = new LongAccumulator(Long::sum, 0L);

    RubbleKvStoreService() {}

    @Override
    public void timeSync(TimeSyncRequest request, StreamObserver<TimeSyncReply> responseObserver) {
      long receiveNs = rubbleNowNs();
      TimeSyncReply reply = TimeSyncReply.newBuilder()
          .setClockDomain(breakdownClockDomain)
          .setNodeId(breakdownNodeId)
          .setProcessId(breakdownProcessId)
          .setRemoteReceiveNs(receiveNs)
          .setRemoteSendNs(rubbleNowNs())
          .setRequesterSendNs(request.getRequesterSendNs())
          .setSequence(request.getSequence())
          .build();
      responseObserver.onNext(reply);
      responseObserver.onCompleted();
    }

    @Override
    public StreamObserver<OpReply> sendReply(final StreamObserver<Reply> responseObserver) {
      return new StreamObserver<OpReply>() {
        private boolean isWrite;
        private int shardIdx = -1;
        private int clientIdx = -1;
        private int isWriteInt = -1;

        private String logString(String prefix) {
          Timestamp timestamp = new Timestamp(System.currentTimeMillis());
          return prefix + " shard: " + shardIdx + " client: " + clientIdx + " write:" + isWrite + " " + timestamp;
        }

        @Override
        public void onNext(OpReply reply) {
          long receiveNs = rubbleNowNs();
          reply = addTraceSpan(reply, "replicator", "replicator",
              "replicator_tail_reply_receive", receiveNs, receiveNs);
          logBreakdown("replicator_tail_reply_receive", reply, receiveNs, receiveNs);
          if (reply.getRepliesCount() == 0) {
            LOGGER.error("Empty RubbleDB reply from tail: shard={} client={}",
                reply.getShardIdx(), reply.getClientIdx());
            return;
          }
          if (shardIdx == -1) {
            shardIdx   = reply.getShardIdx();
            clientIdx  = reply.getClientIdx();
            isWrite    = reply.getReplies(0).getType() != OpType.GET &&
              reply.getReplies(0).getType() != OpType.SCAN;
            isWriteInt = isWrite ? 1 : 0;
          }
          assert(shardIdx  == reply.getShardIdx());
          assert(clientIdx == reply.getClientIdx());
          assert(isWrite   == (reply.getReplies(0).getType() != OpType.GET &&
            reply.getReplies(0).getType() != OpType.SCAN));
          StreamObserver<OpReply> observer;
          synchronized (observerMap) {
            observer = observerMap[shardIdx][clientIdx][isWriteInt];
          }
          if (observer == null) {
            LOGGER.error("Missing RubbleDB reply observer: shard={} client={} write={} replies={}",
                shardIdx, clientIdx, isWrite, reply.getRepliesCount());
            return;
          }
          try {
            long forwardStartNs = rubbleNowNs();
            OpReply tracedReply = addTraceSpan(reply, "replicator", "replicator",
                "replicator_reply_to_client_marker", forwardStartNs, forwardStartNs);
            observer.onNext(tracedReply);
            long forwardEndNs = rubbleNowNs();
            logBreakdown("replicator_reply_to_client", reply, forwardStartNs, forwardEndNs);
          } catch (RuntimeException e) {
            LOGGER.error("Failed to forward RubbleDB reply: shard={} client={} write={} replies={}",
                shardIdx, clientIdx, isWrite, reply.getRepliesCount(), e);
            throw e;
          }
        }

        @Override
        public void onError(Throwable t) {
          System.out.println(logString("sendReply.onError"));
          LOGGER.error("Encountered error in sendReply", t);
        }

        @Override
        public void onCompleted() {
          // This stream is opened by the tail db_node only to carry replies back
          // to the replicator. The tail may close and reopen it after a transient
          // write failure. Do not complete the YCSB client's doOp response stream
          // here; that stream is owned by doOp() and is closed only when the
          // client request stream itself completes.
          responseObserver.onCompleted();
          System.out.println(logString("sendReply.onCompleted"));
        }
      };
    }

    @Override
    public StreamObserver<Op> doOp(final StreamObserver<OpReply> responseObserver) {
      return new StreamObserver<Op>() {
        private boolean isWrite;
        private int shardIdx = -1;
        private int clientIdx = -1;
        private int isWriteInt = -1;

        private StreamObserver<Op> headObserver = null;
        private StreamObserver<Op> tailObserver = null;
        private StreamObserver<OpReply> headReplyObserver = null;
        private StreamObserver<OpReply> tailReplyObserver = null;
        private ClientCallStreamObserver<Op> headCallObserver = null;
        private ClientCallStreamObserver<Op> tailCallObserver = null;
        private boolean downstreamClosed = false;

        private String logString(String prefix) {
          Timestamp timestamp = new Timestamp(System.currentTimeMillis());
          return prefix + " shard: " + shardIdx + " client: " + clientIdx + " write:" + isWrite + " " + timestamp;
        }

        private void buildObserver(boolean isHead) {
          StreamObserver<OpReply> observer = new StreamObserver<OpReply>() {
              private int shard = shardIdx;
              private int client = clientIdx;
              private boolean write = isHead;

              private String logString(String prefix) {
                Timestamp timestamp = new Timestamp(System.currentTimeMillis());
                return prefix + " shard: " + shard + " client: " + client + " write:" + write + " " + timestamp;
              }
                          
              @Override
              public void onNext(OpReply reply) {
                LOGGER.error("[dumbObserver.onNext] should not reach here");
              }

              @Override
              public void onError(Throwable t) {
                System.out.println(logString("dumbObserver.onError"));
              }

              @Override
              public void onCompleted() {
                System.out.println(logString("dumbObserver.onCompleted"));
              }
          };

          if (isHead) {
            headReplyObserver = observer;
          } else {
            tailReplyObserver = observer;
          }
        }

        private void closeDownstreamStreams(String reason) {
          if (downstreamClosed) {
            return;
          }
          downstreamClosed = true;
          if (shardIdx >= 0 && clientIdx >= 0 && isWriteInt >= 0) {
            synchronized (observerMap) {
              if (observerMap[shardIdx][clientIdx][isWriteInt] == responseObserver) {
                observerMap[shardIdx][clientIdx][isWriteInt] = null;
              }
            }
          }
          if (tailObserver != null) {
            tailObserver.onCompleted();
            System.out.println(logString("tailObserver.onCompleted " + reason));
          }
          if (headObserver != null) {
            headObserver.onCompleted();
            System.out.println(logString("headObserver.onCompleted " + reason));
          }
        }

        @Override
        public void onNext(Op request) {
          long receiveNs = rubbleNowNs();
          request = addTraceSpan(request, "replicator", "replicator",
              "replicator_receive", receiveNs, receiveNs);
          logBreakdown("replicator_receive", request, receiveNs, receiveNs);
          if (shardIdx == -1) {
            shardIdx   = request.getShardIdx();
            clientIdx  = request.getClientIdx();
            isWrite    = request.getOps(0).getType() != OpType.GET &&
              request.getOps(0).getType() != OpType.SCAN;
            isWriteInt = isWrite ? 1 : 0;
          }
          assert(shardIdx  == request.getShardIdx());
          assert(clientIdx == request.getClientIdx());
          assert(isWrite   == (request.getOps(0).getType() != OpType.GET &&
            request.getOps(0).getType() != OpType.SCAN));

          synchronized (observerMap) {
            if (responseObserver != observerMap[shardIdx][clientIdx][isWriteInt]) {
              System.out.println("observerMap[" + shardIdx + "] " + "[" + clientIdx + "] " + "[" + isWriteInt + "] " +
                  "changes from " + observerMap[shardIdx][clientIdx][isWriteInt] + " to " + responseObserver);
              observerMap[shardIdx][clientIdx][isWriteInt] = responseObserver;
            }
          }

          if (!isWrite) {
            if (tailObserver == null) {
              buildObserver(isWrite);
              tailObserver = tailStub[shardIdx].doOp(tailReplyObserver);
              tailCallObserver = (ClientCallStreamObserver<Op>)tailObserver;
              observerAccumulator.accumulate(1);
              if (observerAccumulator.longValue() > maxThreads.longValue()) {
                maxThreads.accumulate(1);
              }
              System.out.println("observerAccumulator " + observerAccumulator.longValue() + " shard " + shardIdx);
            }
            while (!tailCallObserver.isReady()) {
              try {
                Thread.sleep(1);
              } catch (InterruptedException e) {
                e.printStackTrace();
              }
            }
            long forwardStartNs = rubbleNowNs();
            tailObserver.onNext(request);
            long forwardEndNs = rubbleNowNs();
            logBreakdown("replicator_forward_tail", request, forwardStartNs, forwardEndNs);
          } else {
            if (headObserver == null) {
              buildObserver(isWrite);
              headObserver = headStub[shardIdx].doOp(headReplyObserver);
              headCallObserver = (ClientCallStreamObserver<Op>)headObserver;
              observerAccumulator.accumulate(1);
              if (observerAccumulator.longValue() > maxThreads.longValue()) {
                maxThreads.accumulate(1);
              }
              System.out.println("observerAccumulator " + observerAccumulator.longValue() + " shard " + shardIdx);
            }

            if (needRestart > 0) {
              buildObserver(true);
              headObserver = headStub[shardIdx].doOp(headReplyObserver);
              needRestart--;
              System.out.println("Restarting head observer");
            }

            while (!headCallObserver.isReady()) {
              try {
                Thread.sleep(1);
              } catch (InterruptedException e) {
                e.printStackTrace();
              }
            }
            long forwardStartNs = rubbleNowNs();
            headObserver.onNext(request);
            long forwardEndNs = rubbleNowNs();
            logBreakdown("replicator_forward_head", request, forwardStartNs, forwardEndNs);
            opssent.accumulate(request.getOpsCount());
          }

          // also send termination message to the head to clean all buffered requests in
          // secondaries because read threads don't buffer anything
          if (request.getId() == -1) {
            if (request.getOps(0).getType() == OpType.GET && headObserver != null) {
              synchronized (headObserver) {
                headObserver.onNext(request);
              }
            } 
          }
        }

        @Override
        public void onError(Throwable t) {
          System.out.println(logString("doOp.onError"));
          LOGGER.error("Encountered error in doOp", t);
          closeDownstreamStreams("after doOp.onError");
        }

        @Override
        public void onCompleted() {
          closeDownstreamStreams("after doOp.onCompleted");
        }
      };
    }
  }

  private class RecoverThread implements Runnable {
    private final int rf;
    private final int sid;
    private final String ip;
    private ManagedChannel newTailChannel = null;
    private ManagedChannel newHeadChannel = null;
    private RubbleKvStoreServiceBlockingStub newTailStub = null;
    private RubbleKvStoreServiceBlockingStub newHeadStub = null;


    public RecoverThread(int sid, String ip) {
      this.sid = sid;
      int idx = ip.indexOf(':');
      this.ip = ip.substring(0, idx); 
      this.rf = Integer.parseInt(Replicator.props.getProperty("replica"));
    }

    public void run() {
      while (!stopping && !Thread.currentThread().isInterrupted()) {
        if (!detect(true)) {
          return;
        }
        if (!detect(false)) {
          return;
        }
        if (stopping || Thread.currentThread().isInterrupted()) {
          return;
        }
        recover();
      }
    }

    private boolean detect(boolean alive) {
      while (!stopping && !Thread.currentThread().isInterrupted()) {
        Process process = null;
        try {
          String neg = alive ? "" : "!";

          String remoteCommand =
              "while true; do " +
              "    if " + neg + " ps aux | grep 'db_node 5005" + sid + "' | grep -v grep > /dev/null; then " +
              "      break; " +
              "    fi; " +
              "    sleep 1; " +
              "done";
          String cmd = sshCommand(ip, remoteCommand);

          System.out.println("Detecting " + cmd);

          ProcessBuilder builder = new ProcessBuilder("sh", "-c", cmd);
          builder.inheritIO();
          process = builder.start();

          while (!process.waitFor(200, TimeUnit.MILLISECONDS)) {
            if (stopping || Thread.currentThread().isInterrupted()) {
              process.destroyForcibly();
              return false;
            }
          }
          int exitCode = process.exitValue();

          System.out.println("Detected shard " + sid + " alive " + alive + " on " + ip + " with code " + exitCode);
          if (exitCode == 0) {
            return true;
          }

          System.err.println("SSH detect command failed for shard " + sid + " on " + ip +
              " with code " + exitCode + "; retrying without triggering recovery");
          Thread.sleep(configuredSshRetrySleepMs());
        } catch (IOException e) {
          e.printStackTrace();
          if (stopping || Thread.currentThread().isInterrupted()) {
            return false;
          }
          try {
            Thread.sleep(configuredSshRetrySleepMs());
          } catch (InterruptedException interrupted) {
            if (process != null) {
              process.destroyForcibly();
            }
            Thread.currentThread().interrupt();
            return false;
          }
        } catch (InterruptedException e) {
          if (process != null) {
            process.destroyForcibly();
          }
          Thread.currentThread().interrupt();
          return false;
        }
      }
      return false;
    }

    private void initStub() {
      if (newTailChannel == null) {
        String newTailAddr = getAddr(rf - 2);
        newTailChannel = ManagedChannelBuilder.forTarget(newTailAddr).usePlaintext().build();
      }
      if (newTailStub == null) {
        newTailStub = RubbleKvStoreServiceGrpc.newBlockingStub(newTailChannel);
      }
      if (newHeadChannel == null) {
        String newHeadAddr = Replicator.props.getProperty("head"+sid);
        newHeadChannel = ManagedChannelBuilder.forTarget(newHeadAddr).usePlaintext().build();
      }
      if (newHeadStub == null) {
        newHeadStub = RubbleKvStoreServiceGrpc.newBlockingStub(newHeadChannel);
      }
    }

    private void recover() {
      initStub();
      removeTail();
      insertTail();
    }

    String getAddr(int rid) {
      String a = configuredRubbleNodeIp((sid + rid) % rf, rf);
      String p = "5005" + sid;

      if (rid == 0) {
        System.out.println("[getPrimaryAddr] " + a + ":" + p);
      } else if (rid == rf - 2) {
        System.out.println("[getNewTailAddr] " + a + ":" + p);
      } else {
        System.err.println("Should not reach here: sid = " + sid + " rid = " + rid);
      }
      return a + ":" + p;
    }

    private void removeTail() {
      // 0. Prepare the recover message
      RecoverRequest request = RecoverRequest.newBuilder()
          .setAction(Action.REMOVE_TAIL)
          .setMemId(-1)
          .build();

      // 1. Tell the second last node to be the new tail
      newTailStub.recover(request);
      System.out.println("[removeTail] Tell new tail to remove the failed tail");

      // 2. Tell the primary not to ship SST to the old tail
      newHeadStub.recover(request);
      System.out.println("[removeTail] Tell new head to remove the failed tail");
    }

    private boolean launchTail() {
      try {        
        String dbDir = "/mnt/data/db/shard-" + sid;
        String rubbleDir = "/mnt/data/rocksdb/rubble";
        String cgroupOpts = "cgexec -g cpuset:rubble-cpu -g memory:rubble-mem";
        String log = "shard-" + sid + ".out";
        String listenPort = "5005" + sid;
        String targetAddr = configuredReplicatorAddr();
        String nodeIps = configuredRubbleNodeIpsCsv(rf);
        String rubbleEnv = "RUBBLE_REPLICATOR_ADDR=" + shellQuote(targetAddr) +
            " RUBBLE_NODE_IPS=" + shellQuote(nodeIps) +
            " RUBBLE_RF=" + rf +
            " RUBBLE_LOCAL_IP=" + shellQuote(ip);
        String primaryIp = getAddr(0);
        int rid = rf - 1;

        String remoteCommand =
            "cd " + dbDir + "; " +
            "rm -rf db/* sst_dir/* shard-" + sid + ".out; " +
            "cd " + rubbleDir + "; " +
            "rm -rf log/* core*; " +
            "ulimit -n 999999; ulimit -c unlimited; " +
            "nohup sudo env " + rubbleEnv + " " + cgroupOpts +
            " ./db_node " + listenPort + " " + targetAddr + " " + sid + " " + rid + " " + rf + " " + primaryIp + 
            " > " + log + " 2>&1 &";
        String cmd = sshCommand(ip, remoteCommand);

        System.out.println("Launching new tail " + cmd);

        ProcessBuilder builder = new ProcessBuilder("sh", "-c", cmd);
        builder.inheritIO();
        Process process = builder.start();
        
        int exitCode = process.waitFor();

        System.out.println("Launched new tail for shard " + sid + " on " + ip + " with code " + exitCode);
        return exitCode == 0;
      } catch (IOException e) {
        e.printStackTrace();
        return false;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
    }

    private void insertTail() {
      // 0. Prepare the recover message
      RecoverRequest request = RecoverRequest.newBuilder()
          .setAction(Action.INSERT_TAIL)
          .setMemId(-1)
          .build();

      // 1. Launch a fresh node as the new tail
      if (!launchTail()) {
        System.err.println("[insertTail] Failed to launch new tail for shard " + sid +
            " on " + ip + "; skip INSERT_TAIL");
        return;
      }

      // 2. Tell the old tail to sync with the new tail
      newTailStub.recover(request);
      System.out.println("[insertTail] Tell old tail to insert the new tail");

      // 3. Tell the primary to sync the SST bit map
      // newHeadStub.recover(request);
    }
  }
}
