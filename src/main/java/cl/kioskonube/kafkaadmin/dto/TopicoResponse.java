package cl.kioskonube.kafkaadmin.dto;

import java.util.List;
import java.util.Map;

public record TopicoResponse(
        String nombre,
        int particiones,
        int replicas,
        List<ParticionResponse> detalleParticiones,
        Map<String, String> configuraciones
) {
    public record ParticionResponse(int particion, Integer lider, List<Integer> replicas, List<Integer> enSincronia) {
    }
}
