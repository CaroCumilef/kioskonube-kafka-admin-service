package cl.kioskonube.kafkaadmin;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class KioskonubeKafkaAdminServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(KioskonubeKafkaAdminServiceApplication.class, args);
    }
}
