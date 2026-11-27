package cl.kioskonube.kafkaadmin.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Map;

/**
 * Configuración del cliente de administración de Kafka.
 * - Declara los tópicos del sistema (KafkaAdmin los crea al iniciar si no existen).
 * - Expone un AdminClient para las operaciones del API REST.
 */
@Configuration
public class KafkaAdminConfig {

    @Bean
    public KafkaAdmin.NewTopics topicosKioskoNube(TopicosProperties props) {
        NewTopic[] topicos = props.topicos().stream()
                .map(t -> TopicBuilder.name(t.nombre())
                        .partitions(t.particiones())
                        .replicas(t.replicas())
                        .configs(t.configuraciones() == null ? Map.of() : t.configuraciones())
                        .build())
                .toArray(NewTopic[]::new);
        return new KafkaAdmin.NewTopics(topicos);
    }

    @Bean(destroyMethod = "close")
    public AdminClient adminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
