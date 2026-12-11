package io.csc.model;

import com.alibaba.nacos.plugin.config.constants.ConfigChangeExecuteTypes;
import com.alibaba.nacos.plugin.config.constants.ConfigChangePointCutTypes;
import com.alibaba.nacos.plugin.config.model.ConfigChangeRequest;
import com.alibaba.nacos.plugin.config.model.ConfigChangeResponse;
import com.alibaba.nacos.plugin.config.spi.ConfigChangePluginService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

public final class ModelPlugin implements ConfigChangePluginService {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private record Rule(String type, Pattern pattern) {}
    private final String namespace;
    private final Map<String, Map<String, Rule>> models;
    private final String jdbcUrl;

    public ModelPlugin() {
        this(System.getProperty("csc.namespace"), System.getProperty("csc.rules"), System.getenv("CSC_RULES_JDBC_URL"));
    }

    ModelPlugin(String namespace, String file) {
        this(namespace, file, null);
    }

    ModelPlugin(String namespace, String file, String jdbcUrl) {
        this.namespace = namespace;
        this.jdbcUrl = jdbcUrl;
        if (jdbcUrl != null) {
            models = null;
            return;
        }
        Map<String, Map<String, Rule>> snapshot = null;
        try {
            JsonNode root = JSON.readTree(Path.of(file).toFile());
            require(namespace != null && namespace.equals(root.path("namespace").textValue()), "namespace");
            require(root.path("models").isObject() && root.path("constraints").isObject(), "rules");
            Map<String, Pattern> patterns = new HashMap<>();
            root.get("constraints").fields().forEachRemaining(e -> patterns.put(e.getKey(),
                    Pattern.compile(e.getValue().required("pattern").textValue())));
            Map<String, Map<String, Rule>> result = new HashMap<>();
            for (JsonNode model : root.get("models")) {
                String category = model.required("category").textValue();
                require(category != null && !category.isBlank() && !result.containsKey(category), "category");
                Map<String, Rule> fields = new HashMap<>();
                model.fields().forEachRemaining(e -> {
                    if (e.getKey().equals("category")) return;
                    require(!e.getKey().equals("configId"), "reserved field");
                    String type = e.getValue().required("type").textValue();
                    Pattern pattern = patterns.get(type);
                    String value = e.getValue().required("value").textValue();
                    require(pattern != null && value != null && pattern.matcher(value).matches(), e.getKey());
                    fields.put(e.getKey(), new Rule(type, pattern));
                });
                result.put(category, Map.copyOf(fields));
            }
            snapshot = Map.copyOf(result);
        } catch (Exception ex) {
            System.getLogger(ModelPlugin.class.getName()).log(System.Logger.Level.ERROR,
                    "CSC rule snapshot unavailable: " + ex.getClass().getSimpleName());
        }
        models = snapshot;
    }

    @Override public void execute(ConfigChangeRequest request, ConfigChangeResponse response) {
        try {
            require(namespace != null && !namespace.isBlank(), "managed namespace unavailable");
            String tenant = (String) request.getArg("namespaceId");
            if (tenant == null || tenant.isEmpty()) tenant = "public";
            if (!Arrays.asList(namespace.split(",")).contains(tenant)) return;
            require(jdbcUrl != null || models != null, "rule snapshot unavailable");
            require(request.getArg("content") instanceof String, "content");
            JsonNode body = JSON.readTree((String) request.getArg("content"));
            require(body != null && body.isObject(), "expected JSON object");
            String id = body.path("configId").textValue();
            require(id != null && id.equals(request.getArg("dataId")), "configId mismatch");
            String category = body.path("category").textValue();
            require(category != null && category.split("\\.", 2)[0].equals(request.getArg("group")), "category/group mismatch");
            Map<String, Rule> fields = jdbcUrl == null ? models.get(category)
                    : databaseRules(tenant, (String) request.getArg("group"), id, category);
            require(fields != null, "unknown category");
            for (var field : fields.entrySet()) {
                JsonNode input = body.path(field.getKey());
                Rule rule = field.getValue();
                String value = input.path("value").textValue();
                require(input.size() == 2 && rule.type.equals(input.path("type").textValue())
                        && value != null && rule.pattern.matcher(value).matches(), "invalid field: " + field.getKey());
            }
            require(body.size() == fields.size() + 2, "unexpected field");
        } catch (SQLException ex) {
            reject(response, "model database unavailable");
        } catch (JsonProcessingException ex) {
            reject(response, "invalid JSON");
        } catch (IllegalArgumentException ex) {
            reject(response, ex.getMessage());
        }
    }

    static void checkStoredCategory(String content, String category) throws JsonProcessingException {
        JsonNode stored = content == null ? null : JSON.readTree(content);
        require(stored != null && category.equals(stored.path("category").textValue()), "existing category mismatch");
    }

    private Map<String, Rule> databaseRules(String tenant, String group, String id, String category)
            throws SQLException, JsonProcessingException {
        String query = "SELECT f.key, f.value->>'type', c.pattern FROM csc_model m "
                + "LEFT JOIN LATERAL jsonb_each(m.fields) f ON true "
                + "LEFT JOIN csc_constraint c ON c.type=f.value->>'type' WHERE m.category=?";
        try (var conn = DriverManager.getConnection(jdbcUrl, System.getenv("CSC_RULES_USER"),
                System.getenv("CSC_RULES_PASSWORD")); var stmt = conn.prepareStatement(query)) {
            try (var old = conn.prepareStatement("SELECT content FROM config_info WHERE data_id=? AND group_id=? "
                    + "AND (tenant_id=? OR (?='public' AND tenant_id=''))")) {
                old.setQueryTimeout(5);
                old.setString(1, id);
                old.setString(2, group);
                old.setString(3, tenant);
                old.setString(4, tenant);
                try (var rows = old.executeQuery()) {
                    while (rows.next()) checkStoredCategory(rows.getString(1), category);
                }
            }
            stmt.setQueryTimeout(5);
            stmt.setString(1, category);
            try (var rows = stmt.executeQuery()) {
                require(rows.next(), "unknown category");
                Map<String, Rule> result = new HashMap<>();
                do {
                    if (rows.getString(1) != null) {
                        require(rows.getString(3) != null, "missing constraint");
                        result.put(rows.getString(1), new Rule(rows.getString(2), Pattern.compile(rows.getString(3))));
                    }
                } while (rows.next());
                return result;
            }
        }
    }

    private static void require(boolean valid, String message) {
        if (!valid) throw new IllegalArgumentException(message);
    }

    private static void reject(ConfigChangeResponse response, String message) {
        response.setSuccess(false);
        response.setMsg(message);
    }

    @Override public String getServiceType() { return "csc-model"; }
    @Override public int getOrder() { return 0; }
    @Override public ConfigChangeExecuteTypes executeType() { return ConfigChangeExecuteTypes.EXECUTE_BEFORE_TYPE; }
    @Override public ConfigChangePointCutTypes[] pointcutMethodNames() {
        return new ConfigChangePointCutTypes[]{ConfigChangePointCutTypes.PUBLISH_BY_HTTP,
                ConfigChangePointCutTypes.PUBLISH_BY_RPC, ConfigChangePointCutTypes.PUBLISH_BY_UNKNOWN};
    }
}
