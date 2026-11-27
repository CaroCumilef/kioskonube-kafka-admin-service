package cl.kioskonube.kafkaadmin.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.List;
import java.util.Map;

/**
 * Tópicos declarados en application.yml (kioskonube.kafka.topicos).
 * Se crean al iniciar el servicio si no existen.
 */
@Validated
@ConfigurationProperties(prefix = "kioskonube.kafka")
public record TopicosProperties(
        @Min(1) int timeoutSegundos,
        @Valid List<Topico> topicos
) {
    public record Topico(
            @NotBlank String nombre,
            @Min(1) @Max(50) int particiones,
            @Min(1) @Max(3) int replicas,
            Map<String, String> configuraciones
    ) {
    }
}
