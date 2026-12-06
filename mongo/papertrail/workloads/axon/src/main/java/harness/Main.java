package harness;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandSucceededEvent;
import org.axonframework.commandhandling.CommandHandler;
import org.axonframework.commandhandling.gateway.CommandGateway;
import org.axonframework.config.AggregateConfigurer;
import org.axonframework.config.Configuration;
import org.axonframework.config.Configurer;
import org.axonframework.config.DefaultConfigurer;
import org.axonframework.eventhandling.EventHandler;
import org.axonframework.eventhandling.TrackingEventProcessorConfiguration;
import org.axonframework.eventsourcing.EventCountSnapshotTriggerDefinition;
import org.axonframework.eventsourcing.EventSourcingHandler;
import org.axonframework.eventsourcing.eventstore.DomainEventStream;
import org.axonframework.extensions.mongo.DefaultMongoTemplate;
import org.axonframework.extensions.mongo.MongoTemplate;
import org.axonframework.extensions.mongo.eventhandling.saga.repository.MongoSagaStore;
import org.axonframework.extensions.mongo.eventsourcing.eventstore.MongoEventStorageEngine;
import org.axonframework.extensions.mongo.eventsourcing.tokenstore.MongoTokenStore;
import org.axonframework.modelling.command.AggregateIdentifier;
import org.axonframework.modelling.command.TargetAggregateIdentifier;
import org.axonframework.modelling.saga.EndSaga;
import org.axonframework.modelling.saga.SagaEventHandler;
import org.axonframework.modelling.saga.StartSaga;
import org.axonframework.serialization.json.JacksonSerializer;
import org.bson.BsonDocument;
import org.bson.BsonValue;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.axonframework.modelling.command.AggregateLifecycle.apply;

/**
 * Runs Axon 4.12 with its MongoDB extension, unmodified, against a MongoDB-compatible server and logs every
 * command the driver sends: one JSON line per command, with a summary of its reply or the failure.
 *
 * <p>Arguments: the server's URI and the log's path. With {@code -DdeadLetters=true}, the "flaky" processing
 * group also gets a dead-letter queue.
 */
public class Main {

    // ---- commands and events ----
    public record OpenAccount(@TargetAggregateIdentifier String id) {}
    public record Deposit(@TargetAggregateIdentifier String id, long amount) {}
    public record Withdraw(@TargetAggregateIdentifier String id, long amount, String transferId) {}
    public record CreditTransfer(@TargetAggregateIdentifier String id, long amount, String transferId) {}

    public record AccountOpened(String id) {}
    public record Deposited(String id, long amount) {}
    public record Withdrawn(String id, long amount, String transferId) {}
    public record TransferCredited(String id, long amount, String transferId) {}

    public static class Account {
        @AggregateIdentifier
        private String id;
        private long balance;

        protected Account() {}

        @CommandHandler
        public Account(OpenAccount cmd) {
            apply(new AccountOpened(cmd.id()));
        }

        @CommandHandler
        public void handle(Deposit cmd) {
            apply(new Deposited(cmd.id(), cmd.amount()));
        }

        @CommandHandler
        public void handle(Withdraw cmd) {
            apply(new Withdrawn(cmd.id(), cmd.amount(), cmd.transferId()));
        }

        @CommandHandler
        public void handle(CreditTransfer cmd) {
            apply(new TransferCredited(cmd.id(), cmd.amount(), cmd.transferId()));
        }

        @EventSourcingHandler
        void on(AccountOpened e) { id = e.id(); }

        @EventSourcingHandler
        void on(Deposited e) { balance += e.amount(); }

        @EventSourcingHandler
        void on(Withdrawn e) { balance -= e.amount(); }

        @EventSourcingHandler
        void on(TransferCredited e) { balance += e.amount(); }
    }

    /** A saga per transfer: started by the withdrawal, credits the target, ends on the credit. */
    public static class TransferSaga {
        public String transferId;
        public String target;
        public long amount;

        @StartSaga
        @SagaEventHandler(associationProperty = "transferId")
        public void on(Withdrawn e, CommandGateway gateway) {
            transferId = e.transferId();
            amount = e.amount();
            target = TARGETS.get(e.transferId());
            gateway.send(new CreditTransfer(target, amount, transferId));
        }

        @EndSaga
        @SagaEventHandler(associationProperty = "transferId")
        public void on(TransferCredited e) {
            HANDLED_SAGA_ENDS.incrementAndGet();
        }
    }

    public static class Projection {
        @EventHandler
        public void on(Deposited e) { PROJECTED.incrementAndGet(); }
    }

    /**
     * Fails the first time it sees every fifth deposit of account-1, so those (and the rest of account-1's
     * sequence) land in the dead-letter queue, and succeeds when the queue retries them.
     */
    @org.axonframework.config.ProcessingGroup("flaky")
    public static class Flaky {
        @EventHandler
        public void on(Deposited e, @org.axonframework.eventhandling.SequenceNumber long seq) {
            if (e.id().equals("account-1") && seq % 5 == 0 && FAILED.add(seq)) {
                throw new IllegalStateException("flaky " + seq);
            }
            FLAKY.incrementAndGet();
        }
    }

    static final AtomicInteger FLAKY = new AtomicInteger();
    static final java.util.Set<Long> FAILED = java.util.concurrent.ConcurrentHashMap.newKeySet();
    static final java.util.Map<String, String> TARGETS = new java.util.concurrent.ConcurrentHashMap<>();
    static final AtomicInteger PROJECTED = new AtomicInteger();
    static final AtomicInteger HANDLED_SAGA_ENDS = new AtomicInteger();

    // ---- the command log ----
    static final Set<String> NOISE = Set.of("lsid", "$db", "$clusterTime", "$readPreference", "apiVersion");

    static final class Recorder implements CommandListener {
        private final PrintWriter out;
        private final java.util.Map<Integer, String> started = new java.util.concurrent.ConcurrentHashMap<>();

        Recorder(PrintWriter out) { this.out = out; }

        @Override
        public void commandStarted(CommandStartedEvent event) {
            BsonDocument cmd = new BsonDocument();
            event.getCommand().forEach((k, v) -> { if (!NOISE.contains(k)) cmd.put(k, v); });
            started.put(event.getRequestId(), cmd.toJson());
        }

        @Override
        public synchronized void commandSucceeded(CommandSucceededEvent event) {
            String cmd = started.remove(event.getRequestId());
            BsonDocument reply = event.getResponse();
            BsonDocument summary = new BsonDocument();
            for (String key : new String[]{"ok", "n", "nModified", "code", "errmsg", "writeErrors", "writeConcernError"}) {
                BsonValue v = reply.get(key);
                if (v != null) summary.put(key, v);
            }
            if (reply.containsKey("cursor")) {
                BsonDocument cursor = reply.getDocument("cursor");
                String batch = cursor.containsKey("firstBatch") ? "firstBatch" : "nextBatch";
                summary.put("batchLen", new org.bson.BsonInt32(cursor.getArray(batch).size()));
                summary.put("cursorId", cursor.get("id"));
            }
            if (reply.containsKey("value")) summary.put("valueNull", org.bson.BsonBoolean.valueOf(reply.isNull("value")));
            if (cmd == null || cmd.startsWith("{\"hello\"") || cmd.startsWith("{\"isMaster\"")) return;
            out.println("{\"command\": " + cmd + ", \"reply\": " + summary.toJson() + "}");
        }

        @Override
        public synchronized void commandFailed(CommandFailedEvent event) {
            String cmd = started.remove(event.getRequestId());
            String msg = event.getThrowable().toString().replace("\\", "\\\\").replace("\"", "\\\"");
            out.println("{\"command\": " + cmd + ", \"failed\": \"" + msg + "\"}");
        }
    }

    public static void main(String[] args) throws Exception {
        String uri = args.length > 0 ? args[0] : "mongodb://localhost:27017";
        String logPath = args.length > 1 ? args[1] : "commands.jsonl";
        int accounts = 5, deposits = 60, transfers = 10;

        try (PrintWriter out = new PrintWriter(new FileWriter(logPath), true)) {
            Recorder recorder = new Recorder(out);
            MongoClient client = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(uri))
                    .addCommandListener(recorder)
                    .build());
            MongoTemplate template = DefaultMongoTemplate.builder().mongoDatabase(client, "axon").build();

            ObjectMapper mapper = new ObjectMapper()
                    .setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY)
                    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
            JacksonSerializer serializer = JacksonSerializer.builder().objectMapper(mapper).build();

            MongoEventStorageEngine engine = MongoEventStorageEngine.builder()
                    .mongoTemplate(template)
                    .eventSerializer(serializer)
                    .snapshotSerializer(serializer)
                    .build();

            Configurer configurer = DefaultConfigurer.defaultConfiguration()
                    .configureSerializer(c -> serializer)
                    .configureEventSerializer(c -> serializer)
                    .configureMessageSerializer(c -> serializer)
                    .configureEmbeddedEventStore(c -> engine)
                    .configureAggregate(AggregateConfigurer.defaultConfiguration(Account.class)
                            .configureSnapshotTrigger(c -> new EventCountSnapshotTriggerDefinition(
                                    c.snapshotter(), 25)));
            configurer.eventProcessing()
                    .registerTokenStore(c -> MongoTokenStore.builder()
                            .mongoTemplate(template)
                            .serializer(serializer)
                            .claimTimeout(Duration.ofSeconds(10))
                            .build())
                    .registerTrackingEventProcessorConfiguration(
                            c -> TrackingEventProcessorConfiguration.forParallelProcessing(2)
                                    .andInitialSegmentsCount(2))
                    .usingTrackingEventProcessors()
                    .registerEventHandler(c -> new Projection())
                    .registerSaga(TransferSaga.class, sc -> sc.configureSagaStore(c -> MongoSagaStore.builder()
                            .mongoTemplate(template)
                            .serializer(serializer)
                            .build()));

            if (Boolean.getBoolean("deadLetters")) {
                configurer.eventProcessing()
                        .registerEventHandler(c -> new Flaky())
                        .registerDeadLetterQueue("flaky", c -> org.axonframework.extensions.mongo.eventhandling
                                .deadletter.MongoSequencedDeadLetterQueue.builder()
                                .processingGroup("flaky")
                                .mongoTemplate(template)
                                .serializer(serializer)
                                .build());
            }

            Configuration config = configurer.start();
            CommandGateway gateway = config.commandGateway();

            String[] ids = new String[accounts];
            for (int a = 0; a < accounts; a++) {
                ids[a] = "account-" + a;
                gateway.sendAndWait(new OpenAccount(ids[a]));
            }
            for (int d = 0; d < deposits; d++) {
                for (String id : ids) gateway.sendAndWait(new Deposit(id, 10));
            }
            for (int t = 0; t < transfers; t++) {
                String transferId = "transfer-" + t;
                TARGETS.put(transferId, ids[(t + 1) % accounts]);
                gateway.sendAndWait(new Withdraw(ids[t % accounts], 5, transferId));
            }

            long deadline = System.currentTimeMillis() + 60_000;
            while ((PROJECTED.get() < accounts * deposits || HANDLED_SAGA_ENDS.get() < transfers)
                    && System.currentTimeMillis() < deadline) {
                TimeUnit.MILLISECONDS.sleep(200);
            }
            TimeUnit.SECONDS.sleep(3);
            System.out.println("flaky handled=" + FLAKY.get());

            if (Boolean.getBoolean("deadLetters")) {
                var queue = config.eventProcessingConfiguration().deadLetterQueue("flaky").orElseThrow();
                System.out.println("dead letters: sequences=" + queue.amountOfSequences()
                        + " account-1=" + queue.sequenceSize("account-1"));
                queue.deadLetters().forEach(sequence -> sequence.forEach(letter -> { }));
                var processor = config.eventProcessingConfiguration().sequencedDeadLetterProcessor("flaky")
                        .orElseThrow();
                // Each retry fails again at the next fifth deposit, which the handler hasn't seen yet.
                int attempts = 0, succeeded = 0;
                while (attempts < 30 && queue.amountOfSequences() > 0) {
                    attempts++;
                    if (processor.processAny()) succeeded++;
                }
                System.out.println("dead letters: attempts=" + attempts + " succeeded=" + succeeded
                        + " flaky handled=" + FLAKY.get() + " sequences left=" + queue.amountOfSequences());
            }
            System.out.println("projected=" + PROJECTED.get() + " sagaEnds=" + HANDLED_SAGA_ENDS.get());

            // Direct reads the engine offers.
            System.out.println("lastSequenceNumberFor=" + engine.lastSequenceNumberFor(ids[0]));
            DomainEventStream stream = engine.readEvents(ids[0], 100);
            long n = stream.asStream().count();
            System.out.println("readEvents from 100: " + n);
            System.out.println("snapshot present=" + engine.readSnapshot(ids[0]).isPresent());
            System.out.println("tailToken=" + engine.createTailToken());
            System.out.println("headToken=" + engine.createHeadToken());

            config.shutdown();
            client.close();
        }
    }
}
