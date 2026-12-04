package dualwrite;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class App {

    public static void main(String[] args) {
        SpringApplication.run(App.class, args);
    }

    // created at startup if the broker doesn't have it yet
    @Bean
    NewTopic transfers() {
        return new NewTopic(TransferService.TOPIC, 1, (short) 1);
    }
}
