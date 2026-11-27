package cl.kioskonube.kafkaadmin.dto;

import java.util.Set;

/** Reglas de validación compartidas por los DTO de administración. */
public final class ValidacionKafka {

    public static final String NOMBRE_REGEX = "^[a-zA-Z0-9._-]{1,200}$";
    public static final String NOMBRE_MENSAJE = "El nombre solo admite letras, números, punto, guion y guion bajo (máx. 200)";

    /** Configuraciones de tópico que este administrador permite cambiar. */
    public static final Set<String> CONFIGURACIONES_PERMITIDAS = Set.of(
            "retention.ms", "retention.bytes", "cleanup.policy", "min.insync.replicas",
            "segment.ms", "max.message.bytes", "compression.type");

    private ValidacionKafka() {
    }
}
