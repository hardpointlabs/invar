package harness;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;

/**
 * Axon's two reads from the tail of the event stream, against 110 MB of events: more document bytes than
 * an in-memory sort may hold. Writes to the database {@code sortcap}.
 */
public class SortCap {
    public static void main(String[] args) {
        try (MongoClient client = MongoClients.create(args.length > 0 ? args[0] : "mongodb://127.0.0.1:27017")) {
            MongoCollection<Document> events = client.getDatabase("sortcap").getCollection("domainevents");
            events.drop();
            events.createIndex(new Document("timestamp", 1).append("sequenceNumber", 1),
                    new com.mongodb.client.model.IndexOptions().name("orderedEventStreamIndex"));
            String payload = "x".repeat(100_000);
            for (int batch = 0; batch < 11; batch++) {
                List<Document> docs = new ArrayList<>();
                for (int i = 0; i < 100; i++) {
                    int n = batch * 100 + i;
                    docs.add(new Document("aggregateIdentifier", "a" + (n % 10)).append("sequenceNumber", (long) (n / 10))
                            .append("timestamp", String.format("2026-01-01T00:%02d:%02d.000Z", n / 60 % 60, n % 60) + n)
                            .append("serializedPayload", payload));
                }
                events.insertMany(docs);
            }
            Document sort = new Document("timestamp", 1).append("sequenceNumber", 1);
            run("tail stream", () -> events.find().sort(sort).batchSize(100).first());
            run("tail token", () -> events.find().sort(new Document("timestamp", 1)).limit(1).first());
            run("tail stream, hinted", () -> events.find().sort(sort).hint(sort).batchSize(100).first());
        }
    }

    static void run(String name, java.util.function.Supplier<Document> read) {
        long started = System.currentTimeMillis();
        try {
            Document d = read.get();
            System.out.println(name + ": ok, first timestamp " + d.getString("timestamp") + " in "
                    + (System.currentTimeMillis() - started) + " ms");
        } catch (Exception e) {
            System.out.println(name + ": FAILED " + e.getMessage().substring(0, Math.min(200, e.getMessage().length())));
        }
    }
}
