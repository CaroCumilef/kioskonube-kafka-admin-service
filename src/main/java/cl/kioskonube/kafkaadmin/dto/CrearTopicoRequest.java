package cl.kioskonube.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

import java.util.Map;

public record CrearTopicoRequest(
        @NotBlank(message = "El nombre del tópico es obligatorio")
        @Pattern(regexp = ValidacionKafka.NOMBRE_REGEX, message = ValidacionKafka.NOMBRE_MENSAJE)
        String nombre,

        @Min(value = 1, message = "Debe tener al menos 1 partición")
        @Max(value = 50, message = "Máximo 50 particiones")
        int particiones,

        @Min(value = 1, message = "El factor de replicación mínimo es 1")
        @Max(value = 3, message = "El clúster tiene 3 brokers: el factor de replicación máximo es 3")
        int replicas,

        Map<String, String> configuraciones
) {
}
