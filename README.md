# kioskonube-kafka-admin-service (puerto 8089)

Microservicio administrador de Kafka (solo rol ADMIN, JWT de Cognito).

| Método | Ruta | Descripción |
|---|---|---|
| GET | /topics | Listar tópicos |
| GET | /topics/{nombre} | Particiones, líder, réplicas, ISR y configuraciones |
| POST | /topics | Crear tópico (`nombre`, `particiones`, `replicas`, `configuraciones`) |
| PATCH | /topics/{nombre}/configuraciones | Modificar retention.ms, cleanup.policy, min.insync.replicas, ... |
| POST | /topics/{nombre}/particiones | Aumentar particiones (`total`) |
| DELETE | /topics/{nombre} | Eliminar tópico |
| GET | /consumer-groups | Grupos con estado, miembros y lag |
| GET | /consumer-groups/{grupo} | Offsets confirmados, último offset y lag por partición |

Al iniciar declara los tópicos de `application.yml` (3 particiones, 3 réplicas, retención por flujo).
