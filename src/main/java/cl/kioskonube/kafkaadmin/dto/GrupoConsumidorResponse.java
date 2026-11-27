package cl.kioskonube.kafkaadmin.dto;

import java.util.List;

public record GrupoConsumidorResponse(
        String grupo,
        String estado,
        int miembros,
        long lagTotal,
        List<MiembroResponse> detalleMiembros,
        List<OffsetResponse> offsets
) {
    public record MiembroResponse(String consumerId, String clientId, String host, List<String> particionesAsignadas) {
    }

    /** offsetConfirmado = hasta dónde leyó el grupo; ultimoOffset = último mensaje escrito; lag = diferencia */
    public record OffsetResponse(String topico, int particion, long offsetConfirmado, long ultimoOffset, long lag) {
    }
}
