package cl.kioskonube.kafkaadmin.dto;

import jakarta.validation.constraints.NotEmpty;

import java.util.Map;

public record ModificarConfiguracionRequest(
        @NotEmpty(message = "Debe indicar al menos una configuración")
        Map<String, String> configuraciones
) {
}
