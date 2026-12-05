package harness;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.Document;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Explains one sample of each read shape (and each write's filter, as a find) in a command log. */
public class Explain {
    public static void main(String[] args) throws Exception {
        Map<String, BsonDocument> samples = new LinkedHashMap<>();
        for (String line : Files.readAllLines(Path.of(args[0]))) {
            BsonDocument cmd = BsonDocument.parse(line).getDocument("command");
            String name = cmd.getFirstKey();
            BsonDocument find = new BsonDocument("find", cmd.get(name));
            switch (name) {
                case "find" -> {
                    for (String k : new String[]{"filter", "sort", "limit", "projection"})
                        if (cmd.containsKey(k)) find.put(k, cmd.get(k));
                }
                case "update", "delete" -> {
                    BsonDocument st = cmd.getArray(name.equals("update") ? "updates" : "deletes").get(0).asDocument();
                    find.put("filter", st.get("q"));
                }
                case "findAndModify" -> {
                    find.put("filter", cmd.get("query"));
                    if (cmd.containsKey("sort")) find.put("sort", cmd.get("sort"));
                }
                default -> { continue; }
            }
            String key = name + " " + shape(find);
            samples.putIfAbsent(key, find);
        }
        try (MongoClient client = MongoClients.create(args.length > 1 ? args[1] : "mongodb://127.0.0.1:27017")) {
            MongoDatabase db = client.getDatabase("axon");
            for (var e : samples.entrySet()) {
                Document reply = db.runCommand(new Document("explain", e.getValue())
                        .append("verbosity", "executionStats"));
                Document stats = (Document) reply.get("executionStats");
                System.out.println(e.getKey().substring(0, Math.min(200, e.getKey().length())));
                System.out.println("  plan:     " + summary((Document) ((Document) reply.get("queryPlanner")).get("winningPlan")));
                System.out.println("  returned=" + stats.get("nReturned") + " keys=" + stats.get("totalKeysExamined")
                        + " docs=" + stats.get("totalDocsExamined"));
            }
        }
    }

    static String summary(Document stage) {
        StringBuilder s = new StringBuilder(stage.getString("stage"));
        if (stage.containsKey("indexName")) {
            s.append("(").append(stage.getString("indexName")).append(" ")
             .append(((Document) stage.get("indexUsage")).get("bounds")).append(")");
        }
        if (stage.containsKey("sortKey")) s.append(stage.get("sortKey"));
        if (stage.containsKey("inputStage")) s.append(" <- ").append(summary((Document) stage.get("inputStage")));
        if (stage.containsKey("inputStages")) {
            s.append(" <- [");
            for (Object o : (java.util.List<?>) stage.get("inputStages")) s.append(summary((Document) o)).append(", ");
            s.append("]");
        }
        return s.toString();
    }

    static String shape(BsonValue v) {
        if (v.isDocument()) {
            StringBuilder s = new StringBuilder("{");
            for (var e : v.asDocument().entrySet()) s.append(e.getKey()).append(":").append(shape(e.getValue())).append(",");
            return s.append("}").toString();
        }
        if (v.isArray()) return v.asArray().isEmpty() ? "[]" : "[" + shape(v.asArray().get(0)) + (v.asArray().size() > 1 && v.asArray().get(1).isDocument() ? "," + shape(v.asArray().get(1)) : "") + "...]";
        return v.getBsonType().name();
    }
}
