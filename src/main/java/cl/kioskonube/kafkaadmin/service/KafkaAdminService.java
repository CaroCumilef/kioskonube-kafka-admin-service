package cl.kioskonube.kafkaadmin.service;

import cl.kioskonube.kafkaadmin.config.TopicosProperties;
import cl.kioskonube.kafkaadmin.dto.CrearTopicoRequest;
import cl.kioskonube.kafkaadmin.dto.GrupoConsumidorResponse;
import cl.kioskonube.kafkaadmin.dto.TopicoResponse;
import cl.kioskonube.kafkaadmin.dto.ValidacionKafka;
import cl.kioskonube.kafkaadmin.exception.KafkaAdminException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Lógica de administración de la plataforma Kafka (tópicos, configuraciones y consumer groups).
 * El controller solo delega en esta clase.
 */
@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    private final AdminClient admin;
    private final long timeout;

    public KafkaAdminService(AdminClient admin, TopicosProperties props) {
        this.admin = admin;
        this.timeout = props.timeoutSegundos();
    }

    // ------------------------------------------------------------ tópicos

    public List<String> listarTopicos() {
        Collection<String> nombres = esperar(admin.listTopics(new ListTopicsOptions().listInternal(false)).names());
        return nombres.stream().sorted().toList();
    }

    public TopicoResponse describir(String nombre) {
        TopicDescription d = esperar(admin.describeTopics(List.of(nombre)).allTopicNames()).get(nombre);
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        Config config = esperar(admin.describeConfigs(List.of(recurso)).all()).get(recurso);

        Map<String, String> configuraciones = new TreeMap<>();
        for (ConfigEntry e : config.entries()) {
            if (ValidacionKafka.CONFIGURACIONES_PERMITIDAS.contains(e.name())) {
                configuraciones.put(e.name(), e.value());
            }
        }
        List<TopicoResponse.ParticionResponse> particiones = d.partitions().stream()
                .map(p -> new TopicoResponse.ParticionResponse(
                        p.partition(),
                        p.leader() == null ? null : p.leader().id(),
                        p.replicas().stream().map(Node::id).toList(),
                        p.isr().stream().map(Node::id).toList()))
                .toList();
        int replicas = d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
        return new TopicoResponse(nombre, particiones.size(), replicas, particiones, configuraciones);
    }

    public TopicoResponse crear(CrearTopicoRequest req) {
        Map<String, String> configs = validarConfiguraciones(req.configuraciones());
        NewTopic topico = new NewTopic(req.nombre(), Optional.of(req.particiones()), Optional.of((short) req.replicas()))
                .configs(configs);
        esperar(admin.createTopics(List.of(topico)).all());
        log.info("Tópico creado nombre={} particiones={} replicas={} configs={}",
                req.nombre(), req.particiones(), req.replicas(), configs);
        return describir(req.nombre());
    }

    public TopicoResponse modificarConfiguraciones(String nombre, Map<String, String> cambios) {
        Map<String, String> configs = validarConfiguraciones(cambios);
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        List<AlterConfigOp> operaciones = configs.entrySet().stream()
                .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();
        Map<ConfigResource, Collection<AlterConfigOp>> peticion = new HashMap<>();
        peticion.put(recurso, operaciones);
        esperar(admin.incrementalAlterConfigs(peticion).all());
        log.info("Configuración modificada tópico={} cambios={}", nombre, configs);
        return describir(nombre);
    }

    public TopicoResponse aumentarParticiones(String nombre, int total) {
        esperar(admin.createPartitions(Map.of(nombre, NewPartitions.increaseTo(total))).all());
        log.info("Particiones aumentadas tópico={} total={}", nombre, total);
        return describir(nombre);
    }

    public void eliminar(String nombre) {
        if (nombre.startsWith("__")) {
            throw new KafkaAdminException(HttpStatus.FORBIDDEN, "No se permite eliminar tópicos internos de Kafka");
        }
        esperar(admin.deleteTopics(List.of(nombre)).all());
        log.warn("Tópico eliminado nombre={}", nombre);
    }

    // ------------------------------------------------------- consumer groups

    public List<GrupoConsumidorResponse> listarGrupos() {
        Collection<ConsumerGroupListing> grupos = esperar(admin.listConsumerGroups().all());
        return grupos.stream()
                .map(ConsumerGroupListing::groupId)
                .sorted()
                .map(this::describirGrupo)
                .toList();
    }

    public GrupoConsumidorResponse describirGrupo(String grupo) {
        ConsumerGroupDescription d = esperar(admin.describeConsumerGroups(List.of(grupo)).all()).get(grupo);
        Map<TopicPartition, OffsetAndMetadata> confirmados =
                esperar(admin.listConsumerGroupOffsets(grupo).partitionsToOffsetAndMetadata());

        Map<TopicPartition, OffsetSpec> pedir = new HashMap<>();
        confirmados.keySet().forEach(tp -> pedir.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> finales =
                pedir.isEmpty() ? Map.of() : esperar(admin.listOffsets(pedir).all());

        List<GrupoConsumidorResponse.OffsetResponse> offsets = confirmados.entrySet().stream()
                .filter(e -> e.getValue() != null)
                .map(e -> {
                    long confirmado = e.getValue().offset();
                    long ultimo = finales.containsKey(e.getKey()) ? finales.get(e.getKey()).offset() : confirmado;
                    return new GrupoConsumidorResponse.OffsetResponse(
                            e.getKey().topic(), e.getKey().partition(), confirmado, ultimo, Math.max(0, ultimo - confirmado));
                })
                .sorted(Comparator.comparing(GrupoConsumidorResponse.OffsetResponse::topico)
                        .thenComparingInt(GrupoConsumidorResponse.OffsetResponse::particion))
                .toList();

        List<GrupoConsumidorResponse.MiembroResponse> miembros = d.members().stream()
                .map(m -> new GrupoConsumidorResponse.MiembroResponse(
                        m.consumerId(), m.clientId(), m.host(),
                        m.assignment().topicPartitions().stream()
                                .map(tp -> tp.topic() + "-" + tp.partition()).sorted().toList()))
                .toList();

        long lagTotal = offsets.stream().mapToLong(GrupoConsumidorResponse.OffsetResponse::lag).sum();
        return new GrupoConsumidorResponse(grupo, String.valueOf(d.state()), miembros.size(), lagTotal, miembros, offsets);
    }

    // ------------------------------------------------------------ apoyo

    private Map<String, String> validarConfiguraciones(Map<String, String> configs) {
        if (configs == null) {
            return Map.of();
        }
        for (String clave : configs.keySet()) {
            if (!ValidacionKafka.CONFIGURACIONES_PERMITIDAS.contains(clave)) {
                throw new KafkaAdminException(HttpStatus.BAD_REQUEST,
                        "Configuración no permitida: " + clave + ". Permitidas: " + ValidacionKafka.CONFIGURACIONES_PERMITIDAS);
            }
            if (configs.get(clave) == null || configs.get(clave).isBlank()) {
                throw new KafkaAdminException(HttpStatus.BAD_REQUEST, "La configuración " + clave + " no puede estar vacía");
            }
        }
        return configs;
    }

    /** Espera el resultado del AdminClient y traduce los errores de Kafka a respuestas HTTP. */
    private <T> T esperar(KafkaFuture<T> futuro) {
        try {
            return futuro.get(timeout, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaAdminException(HttpStatus.SERVICE_UNAVAILABLE, "Operación interrumpida");
        } catch (TimeoutException e) {
            throw new KafkaAdminException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka no respondió a tiempo");
        } catch (ExecutionException e) {
            Throwable causa = e.getCause();
            log.error("Error de Kafka: {}", causa == null ? e.getMessage() : causa.getMessage());
            if (causa instanceof TopicExistsException) {
                throw new KafkaAdminException(HttpStatus.CONFLICT, "El tópico ya existe");
            }
            if (causa instanceof UnknownTopicOrPartitionException) {
                throw new KafkaAdminException(HttpStatus.NOT_FOUND, "El tópico no existe");
            }
            if (causa instanceof GroupIdNotFoundException) {
                throw new KafkaAdminException(HttpStatus.NOT_FOUND, "El consumer group no existe");
            }
            if (causa instanceof InvalidReplicationFactorException || causa instanceof InvalidPartitionsException) {
                throw new KafkaAdminException(HttpStatus.BAD_REQUEST, causa.getMessage());
            }
            throw new KafkaAdminException(HttpStatus.BAD_REQUEST, causa == null ? e.getMessage() : causa.getMessage());
        }
    }
}
