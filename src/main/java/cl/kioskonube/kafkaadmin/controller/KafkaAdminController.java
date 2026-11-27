package cl.kioskonube.kafkaadmin.controller;

import cl.kioskonube.kafkaadmin.dto.AumentarParticionesRequest;
import cl.kioskonube.kafkaadmin.dto.CrearTopicoRequest;
import cl.kioskonube.kafkaadmin.dto.GrupoConsumidorResponse;
import cl.kioskonube.kafkaadmin.dto.ModificarConfiguracionRequest;
import cl.kioskonube.kafkaadmin.dto.TopicoResponse;
import cl.kioskonube.kafkaadmin.dto.ValidacionKafka;
import cl.kioskonube.kafkaadmin.service.KafkaAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** API REST de administración de Kafka (solo ADMIN). */
@RestController
public class KafkaAdminController {

    private final KafkaAdminService service;

    public KafkaAdminController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping("/topics")
    public List<String> listarTopicos() {
        return service.listarTopicos();
    }

    @GetMapping("/topics/{nombre}")
    public TopicoResponse describir(@PathVariable @Pattern(regexp = ValidacionKafka.NOMBRE_REGEX, message = ValidacionKafka.NOMBRE_MENSAJE) String nombre) {
        return service.describir(nombre);
    }

    @PostMapping("/topics")
    public ResponseEntity<TopicoResponse> crear(@Valid @RequestBody CrearTopicoRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.crear(request));
    }

    @PatchMapping("/topics/{nombre}/configuraciones")
    public TopicoResponse modificarConfiguraciones(
            @PathVariable @Pattern(regexp = ValidacionKafka.NOMBRE_REGEX, message = ValidacionKafka.NOMBRE_MENSAJE) String nombre,
            @Valid @RequestBody ModificarConfiguracionRequest request) {
        return service.modificarConfiguraciones(nombre, request.configuraciones());
    }

    @PostMapping("/topics/{nombre}/particiones")
    public TopicoResponse aumentarParticiones(
            @PathVariable @Pattern(regexp = ValidacionKafka.NOMBRE_REGEX, message = ValidacionKafka.NOMBRE_MENSAJE) String nombre,
            @Valid @RequestBody AumentarParticionesRequest request) {
        return service.aumentarParticiones(nombre, request.total());
    }

    @DeleteMapping("/topics/{nombre}")
    public ResponseEntity<Void> eliminar(@PathVariable @Pattern(regexp = ValidacionKafka.NOMBRE_REGEX, message = ValidacionKafka.NOMBRE_MENSAJE) String nombre) {
        service.eliminar(nombre);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/consumer-groups")
    public List<GrupoConsumidorResponse> listarGrupos() {
        return service.listarGrupos();
    }

    @GetMapping("/consumer-groups/{grupo}")
    public GrupoConsumidorResponse describirGrupo(@PathVariable @Pattern(regexp = ValidacionKafka.NOMBRE_REGEX, message = ValidacionKafka.NOMBRE_MENSAJE) String grupo) {
        return service.describirGrupo(grupo);
    }
}
