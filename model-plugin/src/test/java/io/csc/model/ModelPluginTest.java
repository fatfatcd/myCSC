package io.csc.model;

import com.alibaba.nacos.plugin.config.constants.ConfigChangePointCutTypes;
import com.alibaba.nacos.plugin.config.constants.ConfigChangeExecuteTypes;
import com.alibaba.nacos.plugin.config.model.ConfigChangeRequest;
import com.alibaba.nacos.plugin.config.model.ConfigChangeResponse;
import com.alibaba.nacos.plugin.config.spi.ConfigChangePluginService;
import java.nio.file.Path;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class ModelPluginTest {
    private static final String VALID = "{\"category\":\"machine.virtual\",\"configId\":\"m1\",\"machinePort\":{\"type\":\"port\",\"value\":\"443\"}}";
    private final ModelPlugin plugin = new ModelPlugin("demo", "example-rules.json");

    private ConfigChangeResponse publish(ModelPlugin target, String ns, String group, String id, String body) {
        var point = ConfigChangePointCutTypes.PUBLISH_BY_RPC;
        var request = new ConfigChangeRequest(point);
        request.setArg("namespaceId", ns);
        request.setArg("group", group);
        request.setArg("dataId", id);
        request.setArg("content", body);
        var response = new ConfigChangeResponse(point);
        // ConfigChangeAspect starts the before-plugin chain in the success state.
        response.setSuccess(true);
        target.execute(request, response);
        return response;
    }

    private void rejected(String body, String error) {
        var result = publish(plugin, "demo", "machine", "m1", body);
        assertFalse(result.isSuccess());
        assertEquals(error, result.getMsg());
    }

    @ParameterizedTest @ValueSource(strings = {"1", "443", "65535"})
    void acceptsValidPorts(String port) {
        var result = publish(plugin, "demo", "machine", "m1", VALID.replace("443", port));
        assertTrue(result.isSuccess(), result.getMsg());
    }

    @ParameterizedTest @ValueSource(strings = {"0", "65536", "-1", "abc", "443x"})
    void rejectsInvalidPorts(String port) {
        rejected(VALID.replace("443", port), "invalid field: machinePort");
    }

    @Test void enforcesServerSchema() {
        rejected(VALID.replace("\"port\"", "\"string\""), "invalid field: machinePort");
        rejected(VALID.replace("\"443\"", "443"), "invalid field: machinePort");
        rejected(VALID.replace("machinePort", "extra"), "invalid field: machinePort");
        rejected(VALID.replace("\"configId\"", "\"extra\":1,\"configId\""), "unexpected field");
        rejected(VALID.replace("machine.virtual", "machine.unknown"), "unknown category");
    }

    @Test void checksIdentityAndSyntax() {
        rejected(VALID.replace("m1", "m2"), "configId mismatch");
        rejected(VALID.replace("machine.virtual", "other.virtual"), "category/group mismatch");
        rejected(VALID.replace("\"configId\"", "\"configId\":\"old\",\"configId\""), "invalid JSON");
        rejected(VALID + " {}", "invalid JSON");
    }

    @Test void protectsStoredCategory() throws Exception {
        ModelPlugin.checkStoredCategory(VALID, "machine.virtual");
        assertThrows(IllegalArgumentException.class, () -> ModelPlugin.checkStoredCategory(VALID, "machine"));
        assertThrows(IllegalArgumentException.class, () -> ModelPlugin.checkStoredCategory("{}", "machine"));
        assertThrows(com.fasterxml.jackson.core.JsonProcessingException.class,
                () -> ModelPlugin.checkStoredCategory("{", "machine"));
    }

    @Test void missingRulesFailClosedOnlyForManagedTenant(@TempDir Path dir) {
        var broken = new ModelPlugin("demo", dir.resolve("missing.json").toString());
        var result = publish(broken, "demo", "machine", "m1", VALID);
        assertFalse(result.isSuccess());
        assertEquals("rule snapshot unavailable", result.getMsg());
        assertTrue(publish(broken, "unmanaged", "machine", "m1", "not JSON").isSuccess());
    }

    @Test void registersBeforePluginForAllPublishSources() {
        assertTrue(ServiceLoader.load(ConfigChangePluginService.class).stream()
                .anyMatch(provider -> provider.type().equals(ModelPlugin.class)));
        assertEquals(ConfigChangeExecuteTypes.EXECUTE_BEFORE_TYPE, plugin.executeType());
        assertArrayEquals(new ConfigChangePointCutTypes[]{ConfigChangePointCutTypes.PUBLISH_BY_HTTP,
                ConfigChangePointCutTypes.PUBLISH_BY_RPC, ConfigChangePointCutTypes.PUBLISH_BY_UNKNOWN},
                plugin.pointcutMethodNames());
    }
}
