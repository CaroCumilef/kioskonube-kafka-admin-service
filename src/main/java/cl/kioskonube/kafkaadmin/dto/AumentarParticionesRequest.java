package cl.kioskonube.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

/** Kafka solo permite AUMENTAR particiones, nunca disminuirlas. */
public record AumentarParticionesRequest(
        @Min(value = 2, message = "El total de particiones debe ser al menos 2")
        @Max(value = 50, message = "Máximo 50 particiones")
        int total
) {
}
